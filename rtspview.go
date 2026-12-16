// Package rtspview 把「RTSP→WebRTC 單畫面直通」包裝成可重用的元件：
// 給定一支 RTSP 來源（live 固定 URL 或 playback 依時間組裝），即可透過
// WebSocket 與瀏覽器完成 WebRTC 訊號交換，將視訊 RTP 零轉碼直通給觀看者。
//
// 設計重點（來自 camrtc 與 mbController 現場的實戰經驗）：
//   - 零轉碼：H.264 / H.265 皆原樣轉送 RTP，CPU 幾乎零負擔。
//   - GOP 快取：新觀看者連上即從最近的關鍵影格重播，秒開、免等下一個 I-frame。
//   - Live 共用：同一 Key 的多個觀看者共用一條 RTSP 拉流（fan-out）。
//   - Playback 獨立：每個回放 session 各自一條，重連時自動往前續播不回跳。
//
// 本套件不涉及攝影機管理、帳密、權限或頁面路由——這些由呼叫端決定，
// 透過 Request.Build 回呼把「要播哪支 RTSP」交回呼叫端組裝。
package rtspview

import (
	"context"
	"strings"
	"time"

	"github.com/ka1hung/rtspview/producer"
	"github.com/ka1hung/rtspview/stream"

	"github.com/pion/rtp"
	"github.com/pion/webrtc/v4"
)

// Mode 區分即時（live）與回放（playback）。
type Mode int

const (
	// ModeLive：即時串流。同一 Key 的觀看者共用一條拉流；連上即重播 GOP 快取秒開。
	ModeLive Mode = iota
	// ModePlayback：回放串流。每個 session 獨立；延後到連線完成才起播（避免協商
	// 期間累積的 backlog 在連線瞬間突發灌入造成回跳），重連時自動往前續播。
	ModePlayback
)

// Options 為 Server 的設定，皆為選用（零值即有合理預設）。
type Options struct {
	// Registry 為共用的 Stream 登錄表。傳入既有 Registry 可與其他元件（如在線
	// 探測器）共用同一份狀態；為 nil 時自動建立一個。
	Registry *stream.Registry

	// ICEServers 為每個 PeerConnection 使用的 STUN/TURN（靜態）。純內網可留空，
	// 僅以 host 候選連通。動態設定請改用 ICEServersFunc。
	ICEServers []webrtc.ICEServer
	// ICEServersFunc 於每次連線時取得 ICE 設定（可反映線上可變設定）；設定後
	// 取代 ICEServers。
	ICEServersFunc func() []webrtc.ICEServer

	// AllowOrigins 為允許的 WebSocket 來源 host 樣式（同源永遠允許）。含 "*"
	// 表放行任何來源。動態設定請改用 AllowOriginsFunc。
	AllowOrigins []string
	// AllowOriginsFunc 於每次連線時取得允許來源（可反映線上可變設定）；設定後
	// 取代 AllowOrigins。
	AllowOriginsFunc func() []string

	// ICEGatherTimeout 為等待 ICE 候選收集的上限（預設 2s）。純內網 host 候選
	// 瞬間就緒，不應為等 STUN 逾時而卡住。
	ICEGatherTimeout time.Duration

	// UDPPort 為 WebRTC 影音的固定 UDP 埠（ICE UDP Mux）。
	// 0＝pion 預設（每條連線隨機臨時埠——Windows 防火牆需對執行檔放行，
	// debug 建置檔名每次都變、規則永遠失效）；>0＝所有 PeerConnection 共用
	// 這一個 UDP 埠，防火牆只需放行單一埠。綁定失敗時記錄並退回隨機埠。
	UDPPort int

	// GOPPackets 為每條 stream 的關鍵影格快取上限（封包數，預設 8192）。長 GOP
	// 會占較多記憶體，建議於攝影機端把 I-frame 間隔設為 1～2s。
	GOPPackets int

	// Logf 為日誌輸出（預設 log.Printf；傳入 no-op 可靜音）。
	Logf func(format string, args ...any)
}

// Server 持有共用的 Registry 與設定，可服務多個 WebRTC 觀看者。
// 以 New 建立，並發安全。
type Server struct {
	reg  *stream.Registry
	opts Options
	api  *webrtc.API     // UDPPort 模式的自訂 API（nil＝pion 預設，隨機臨時埠）
	mux  *safePacketConn // UDPPort 模式的共用影音 socket（nil＝未啟用）
}

// New 依 Options 建立 Server（未設定的欄位套用預設值）。
func New(opts Options) *Server {
	if opts.Registry == nil {
		opts.Registry = stream.NewRegistry()
	}
	if opts.ICEGatherTimeout <= 0 {
		opts.ICEGatherTimeout = 2 * time.Second
	}
	if opts.GOPPackets <= 0 {
		opts.GOPPackets = 8192
	}
	if opts.Logf == nil {
		opts.Logf = func(string, ...any) {}
	}
	s := &Server{reg: opts.Registry, opts: opts}

	// 固定 UDP 埠（ICE UDP Mux）：所有 PeerConnection 的影音共用一個埠，
	// 防火牆只需放行 UDP <port> 一條規則（隨機臨時埠會被 Windows 防火牆擋掉，
	// 且 debug 建置的執行檔名每次都變，按 exe 放行的規則永遠失效）。
	//
	// socket 以 listenUDPMux 開啟：套用 SIO_UDP_CONNRESET 並包上 safePacketConn，
	// 使「單一觀看者離線引發的 ICMP 錯誤」不會把整個共用 mux 打死（見 udpmux.go）。
	if opts.UDPPort > 0 {
		conn, err := listenUDPMux(opts.UDPPort, opts.Logf)
		if err != nil {
			opts.Logf("rtspview: UDP mux port %d 綁定失敗（退回隨機臨時埠）: %v", opts.UDPPort, err)
		} else {
			se := webrtc.SettingEngine{}
			se.SetICEUDPMux(webrtc.NewICEUDPMux(nil, conn))
			s.api = webrtc.NewAPI(webrtc.WithSettingEngine(se))
			s.mux = conn
			opts.Logf("rtspview: WebRTC 影音固定走 UDP %d（防火牆放行此埠即可）", opts.UDPPort)
		}
	}
	return s
}

// Registry 回傳底層的 Stream 登錄表，供共用狀態（如在線探測、監控）。
func (s *Server) Registry() *stream.Registry { return s.reg }

// Stats 回傳目前活躍 stream 數與總觀看人數（監控用）。
func (s *Server) Stats() stream.Stats { return s.reg.Stats() }

// Streams 回傳目前所有活躍 stream 的摘要。
func (s *Server) Streams() []stream.Snapshot { return s.reg.List() }

// MuxErrors 回傳共用影音 UDP socket 已吸收的錯誤次數（診斷用）。
// 未啟用固定埠時回 0。長時間為 0 表示現場沒有踩到對端離線引發的 ICMP 錯誤。
func (s *Server) MuxErrors() uint64 {
	if s.mux == nil {
		return 0
	}
	return s.mux.Swallowed()
}

// DropCam 拆除某台攝影機目前所有的 stream（live 與各 playback session），
// 並通知其觀看者連線已失效。用於攝影機設定變更後讓串流以新設定重建：
// 既有 stream 會沿用建立當下的來源 URL / 帳密 / 編碼，不主動拆除就會一直用舊的。
// 回傳被拆除的 stream 數。
func (s *Server) DropCam(camID string) int { return s.reg.DropByCamID(camID) }

// Request 描述一次觀看請求。
type Request struct {
	// Key 為 stream 識別鍵，決定共用與否：
	//   - Live：同一攝影機的多個觀看者請用相同 Key 以共用拉流（如 "live/cam1"）。
	//   - Playback：每個 session 請用唯一 Key（如含隨機字尾），避免互相干擾。
	Key string

	// Tag 為分組識別（如攝影機 id），會記入 Streams() 摘要，供外部狀態彙整
	// （例如在線探測以 Tag 對應實體裝置）。留空時預設沿用 Key。
	Tag string

	// Mode 為 ModeLive 或 ModePlayback。
	Mode Mode

	// Seek 為回放的起始時間（Live 忽略）。Build 會以此時間組裝 RTSP URL；
	// 回放重連時自動往前推進已過的牆鐘時間，續播而非回跳。
	Seek time.Time

	// Build 回傳指定時間對應的 RTSP URL。
	//   - Live：忽略 seek，回傳固定的即時來源 URL。
	//   - Playback：回傳以 seek 組裝（時間 token 已替換）的回放 URL。
	// 僅在新建/重連 stream 時呼叫；同 Key 既有 stream 沿用不再呼叫。
	Build func(seek time.Time) (string, error)

	// Codec 為呼叫端指定的來源視訊編碼："h264" / "h265"；其餘（含空字串、"auto"）
	// 皆為自動偵測。指定後不再依賴偵測結果決定編碼，避免來源一時無回應時猜錯，
	// 使該 stream 一輩子用錯編碼（見 streamVideoCap）。
	Codec string
}

// streamVideoCap 決定此 stream 的視訊編碼能力。
//
// 既有 stream 直接沿用（同一條 stream 的編碼一經建立即固定）。新 stream 則依
// req.Codec：
//
//   - "h265"：直接採用，完全不必偵測（H.265 不需 profile-level-id）——少一次
//     對 NVR 的 DESCRIBE，起播更快，也不會有偵測失敗猜錯的問題。
//   - "h264"：採用 H.264，但仍偵測一次以取得來源 SPS 推導的 profile-level-id
//     （宣告錯 profile 會連得上卻解不出畫面）；偵測不到時退回 Baseline。
//   - 其他（auto）：完全依偵測結果；偵測失敗時沿用既有行為預設 H.264。
func (s *Server) streamVideoCap(key, probeURL, hint string) webrtc.RTPCodecCapability {
	if st, ok := s.reg.Get(key); ok {
		return st.VideoCap()
	}

	switch strings.ToLower(strings.TrimSpace(hint)) {
	case "h265":
		s.opts.Logf("rtspview %s: 依攝影機設定直接採用 H.265（免偵測）", key)
		return codecCapability(producer.CodecH265, "")

	case "h264":
		codec, h264Profile, err := producer.Probe(probeURL)
		if err != nil {
			s.opts.Logf("rtspview %s: 依攝影機設定採用 H.264；profile 偵測失敗退回 Baseline: %v", key, err)
			return codecCapability(producer.CodecH264, "")
		}
		if codec != producer.CodecH264 {
			// 使用者指定優先，但這通常代表設定填錯，值得留一行提醒。
			s.opts.Logf("rtspview %s: 攝影機設定為 H.264，但來源偵測為 %s（依設定採用 H.264）", key, codec)
		}
		return codecCapability(producer.CodecH264, h264Profile)
	}

	codec, h264Profile, err := producer.Probe(probeURL)
	if err != nil {
		s.opts.Logf("rtspview %s: codec 偵測失敗，預設 H.264（來源或暫時離線；可在攝影機設定指定編碼避免猜錯）: %v", key, err)
		codec = producer.CodecH264
	}
	return codecCapability(codec, h264Profile)
}

// factory 依請求與編碼建立直通來源工廠。Live 每次重連都用 Build(Seek) 取得固定
// URL；Playback 則以 reseek 來源續播。
func (s *Server) factory(req Request, codec producer.Codec) stream.SourceFactory {
	return func(out func(*rtp.Packet)) (stream.Source, error) {
		return &rtspSource{
			mode:  req.Mode,
			base:  req.Seek,
			build: req.Build,
			codec: codec,
			out:   out,
			name:  req.Key,
			logf:  s.opts.Logf,
		}, nil
	}
}

// codecCapability 將偵測到的來源編碼對應為 WebRTC track 的宣告能力。
//
// pion v4 預設 MediaEngine 已註冊 H.265（payload 116），故 H.265 直通無需自訂
// MediaEngine；瀏覽器需支援（Chrome 136+ / Safari 18+）。
//
// h264Profile 為來源 SPS 推導出的 profile-level-id（見 Probe），用來宣告與來源相符
// 的 H.264 profile：直通不轉碼，若宣告成 Baseline 卻送 High profile 影像，瀏覽器會
// 以 Baseline 解碼器解 High 位元流而解不出畫面。空字串（偵測不到）時退回 Baseline。
func codecCapability(c producer.Codec, h264Profile string) webrtc.RTPCodecCapability {
	if c == producer.CodecH265 {
		return webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeH265, ClockRate: 90000}
	}
	return webrtc.RTPCodecCapability{
		MimeType:    webrtc.MimeTypeH264,
		ClockRate:   90000,
		SDPFmtpLine: "level-asymmetry-allowed=1;packetization-mode=1;profile-level-id=" + h264ProfileLevelID(h264Profile),
	}
}

// h264ProfileLevelID 把來源 SPS 的 profile-level-id 正規化成 pion 預設 MediaEngine
// 有註冊的值（見 mediaengine.go RegisterDefaultCodecs），以保證能與瀏覽器協商成功：
//
//   - Baseline / Constrained Baseline（profile_idc 0x42）→ 42e01f（沿用原宣告，行為不變）
//   - Main（0x4d）→ 4d001f
//   - High（0x64）→ 64001f
//
// level 一律採 pion 註冊的 1f（3.1）；level-asymmetry-allowed=1 使實際 level 較低的來源
// 仍相容。未知或無法解析者退回 Baseline（維持既有相容行為）。
func h264ProfileLevelID(sourceProfile string) string {
	if len(sourceProfile) < 2 {
		return "42e01f"
	}
	switch strings.ToLower(sourceProfile[:2]) {
	case "4d":
		return "4d001f"
	case "64":
		return "64001f"
	default: // 42（baseline）與其餘一律沿用 baseline 宣告
		return "42e01f"
	}
}

// codecFromCap 由 track 能力反推來源編碼，供沿用既有 stream 編碼時重建 producer。
func codecFromCap(cap webrtc.RTPCodecCapability) producer.Codec {
	if cap.MimeType == webrtc.MimeTypeH265 {
		return producer.CodecH265
	}
	return producer.CodecH264
}

// originPatterns 取得允許的來源 host 樣式與是否放行任何來源。
func (s *Server) originPatterns() (patterns []string, allowAny bool) {
	list := s.opts.AllowOrigins
	if s.opts.AllowOriginsFunc != nil {
		list = s.opts.AllowOriginsFunc()
	}
	for _, o := range list {
		if o == "*" {
			allowAny = true
			continue
		}
		host := o
		if i := strings.Index(host, "://"); i >= 0 {
			host = host[i+3:]
		}
		patterns = append(patterns, host)
	}
	return patterns, allowAny
}

// iceServers 取得本次連線使用的 ICE 設定（過濾掉沒有 URL 的項目）。
func (s *Server) iceServers() []webrtc.ICEServer {
	list := s.opts.ICEServers
	if s.opts.ICEServersFunc != nil {
		list = s.opts.ICEServersFunc()
	}
	out := make([]webrtc.ICEServer, 0, len(list))
	for _, srv := range list {
		if len(srv.URLs) == 0 {
			continue
		}
		out = append(out, srv)
	}
	return out
}

// rtspSource 為直通來源包裝：Live 每次 Run 都用 base 組裝固定 URL；Playback 首次
// 從 base 起播，之後每次重連把 seek 推進到 base + 自首次起播以來經過的牆鐘時間，
// 使畫面續播而非從頭重播（避免回跳）。
//
// Stream 的重連迴圈為單一 goroutine 序列呼叫 Run，故 started 無需額外同步。
type rtspSource struct {
	mode    Mode
	base    time.Time
	build   func(seek time.Time) (string, error)
	codec   producer.Codec
	out     func(*rtp.Packet)
	name    string                           // 日誌識別（stream key）
	logf    func(format string, args ...any) // 日誌輸出
	started time.Time
}

func (r *rtspSource) Run(ctx context.Context) error {
	seek := r.base
	if r.mode == ModePlayback {
		if r.started.IsZero() {
			r.started = time.Now()
		} else {
			seek = r.base.Add(time.Since(r.started))
		}
	}
	url, err := r.build(seek)
	if err != nil {
		return err
	}
	inner := &producer.RTSP{URL: url, Codec: r.codec, Out: r.out, Name: r.name, Logf: r.logf}
	return inner.Run(ctx)
}
