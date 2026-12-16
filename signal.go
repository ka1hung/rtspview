package rtspview

import (
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/ka1hung/rtspview/stream"

	"github.com/gorilla/websocket"
	"github.com/pion/webrtc/v4"
)

const (
	// wsHandshakeTimeout 為 WS 升級與「等瀏覽器送 offer」的逾時上限。
	wsHandshakeTimeout = 15 * time.Second
	// wsPongWait 為兩次 Pong 之間容許的最長間隔；逾時即視為死連線、讓
	// ReadMessage 回錯誤，handler return 觸發清理鏈回收 producer。
	wsPongWait = 10 * time.Second
	// wsPingInterval 為主動送 Ping 的週期（須小於 wsPongWait）。
	wsPingInterval = 3 * time.Second
	// wsWriteTimeout 為單次寫入（answer / ping / error）的逾時上限。
	wsWriteTimeout = 5 * time.Second
)

// errExpectOffer 表示瀏覽器未先送出 offer。
var errExpectOffer = errors.New("預期 offer")

// signalMsg 為 WS 上交換的訊號訊息（SDP）。
type signalMsg struct {
	Type  string `json:"type"`
	SDP   string `json:"sdp,omitempty"`
	Error string `json:"error,omitempty"`
}

// upgrader 依目前允許來源設定建立 gorilla 升級器。
//
// gorilla 預設的 CheckOrigin 只放行同源；此處放寬為「同源 + 設定的白名單 host
// + 無 Origin（非瀏覽器）」，含 "*" 則放行任意來源（對應 coder 的 InsecureSkipVerify）。
func (s *Server) upgrader() *websocket.Upgrader {
	patterns, allowAny := s.originPatterns()
	return &websocket.Upgrader{
		HandshakeTimeout: wsHandshakeTimeout,
		CheckOrigin: func(r *http.Request) bool {
			if allowAny {
				return true
			}
			origin := r.Header.Get("Origin")
			if origin == "" {
				return true // 非瀏覽器或同源請求
			}
			host := originHost(origin)
			if strings.EqualFold(host, r.Host) {
				return true // 同源永遠允許
			}
			for _, p := range patterns {
				if strings.EqualFold(p, host) {
					return true
				}
			}
			return false
		},
	}
}

// originHost 取出 Origin 標頭中的 host（去掉 scheme 與後續路徑）。
func originHost(origin string) string {
	h := origin
	if i := strings.Index(h, "://"); i >= 0 {
		h = h[i+3:]
	}
	if i := strings.IndexByte(h, '/'); i >= 0 {
		h = h[:i]
	}
	return h
}

// Serve 接管 HTTP 請求，升級為 WebSocket 並完成 WebRTC 訊號交換，將 req 指定的
// RTSP 來源直通給瀏覽器，直到連線結束或對端離線。
//
// 呼叫端負責：解析自家的查詢參數/路徑、權限驗證，再組出 Request（含 Build 回呼）。
// 本方法負責：編碼偵測、訂閱共用 stream、建立 PeerConnection、offer/answer、
// ICE 收集、心跳偵測與資源回收。
//
// WS 採 gorilla/websocket（與本專案其餘端點一致）。gorilla 為 deadline 制（無
// context）：以 ReadDeadline + Pong handler 偵測死連線，取代 coder 版的 ctx 取消。
func (s *Server) Serve(w http.ResponseWriter, r *http.Request, req Request) {
	if req.Build == nil {
		http.Error(w, "rtspview: Request.Build 不可為 nil", http.StatusInternalServerError)
		return
	}

	// 以初始 seek 組裝 URL，供編碼偵測；組裝失敗即時回報（如回放來源未設定）。
	probeURL, err := req.Build(req.Seek)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	conn, err := s.upgrader().Upgrade(w, r, nil)
	if err != nil {
		s.opts.Logf("rtspview %s: ws upgrade: %v", req.Key, err)
		return
	}
	defer conn.Close()
	s.opts.Logf("rtspview %s: 觀看者連入", req.Key)

	fail := func(stage string, err error) {
		s.opts.Logf("rtspview %s: %s 失敗: %v", req.Key, stage, err)
		_ = writeSignal(conn, signalMsg{Type: "error", Error: err.Error()})
	}

	// 先決定 track 編碼（沿用既有 stream、依攝影機指定，或偵測來源），
	// 再以相符編碼建立直通 factory。
	videoCap := s.streamVideoCap(req.Key, probeURL, req.Codec)
	factory := s.factory(req, codecFromCap(videoCap))

	sm := stream.ModeLive
	if req.Mode == ModePlayback {
		sm = stream.ModePlayback
	}

	tag := req.Tag
	if tag == "" {
		tag = req.Key
	}

	st, consumer, err := s.reg.Subscribe(req.Key, tag, sm, s.opts.GOPPackets, videoCap, factory)
	if err != nil {
		fail("subscribe", err)
		return
	}
	defer s.reg.Unsubscribe(req.Key, consumer)

	pc, err := s.newPeerConnection()
	if err != nil {
		fail("建立 PeerConnection", err)
		return
	}
	defer pc.Close()

	sender, err := pc.AddTrack(consumer.Track)
	if err != nil {
		fail("AddTrack", err)
		return
	}
	go drainRTCP(sender)

	// 連線完成後開始送媒體（先重播 GOP 快取，再轉即時）；異常則關閉連線，
	// 讓下方 read loop 的 ReadMessage 解除阻塞並觸發 defer 回收鏈。
	pc.OnConnectionStateChange(func(state webrtc.PeerConnectionState) {
		s.opts.Logf("rtspview %s: pc %s", req.Key, state)
		switch state {
		case webrtc.PeerConnectionStateConnected:
			st.StartConsumer(consumer)
		case webrtc.PeerConnectionStateFailed,
			webrtc.PeerConnectionStateClosed,
			webrtc.PeerConnectionStateDisconnected:
			conn.Close()
		}
	})

	// 等瀏覽器送 offer（含握手逾時）。
	_ = conn.SetReadDeadline(time.Now().Add(wsHandshakeTimeout))
	offer, err := readSignal(conn)
	if err != nil {
		return
	}
	if offer.Type != "offer" {
		fail("協商", errExpectOffer)
		return
	}

	if err := pc.SetRemoteDescription(webrtc.SessionDescription{
		Type: webrtc.SDPTypeOffer, SDP: offer.SDP,
	}); err != nil {
		fail("SetRemoteDescription", err)
		return
	}

	answer, err := pc.CreateAnswer(nil)
	if err != nil {
		fail("CreateAnswer", err)
		return
	}
	gatherComplete := webrtc.GatheringCompletePromise(pc)
	if err := pc.SetLocalDescription(answer); err != nil {
		fail("SetLocalDescription", err)
		return
	}
	// 等 ICE 收集完成，但設上限：純內網連不到 STUN 時，host 候選其實瞬間就緒，
	// 不該為了等 STUN 逾時而卡住數十秒（這正是內網起播慢的主因）。
	select {
	case <-gatherComplete:
	case <-time.After(s.opts.ICEGatherTimeout):
		s.opts.Logf("rtspview %s: ICE 收集逾時(%s)，以現有候選送出 answer", req.Key, s.opts.ICEGatherTimeout)
	}

	if err := writeSignal(conn, signalMsg{
		Type: "answer", SDP: pc.LocalDescription().SDP,
	}); err != nil {
		return
	}

	// 心跳：收到 Pong 即延長 read deadline；對端死掉 → 收不到 Pong → read 逾時
	// 自動 return → defer 鏈回收 producer。送 Ping 用 WriteControl（可與讀並發）。
	_ = conn.SetReadDeadline(time.Now().Add(wsPongWait))
	conn.SetPongHandler(func(string) error {
		return conn.SetReadDeadline(time.Now().Add(wsPongWait))
	})

	done := make(chan struct{})
	defer close(done)

	// stream 被主動拆除（如攝影機設定變更）時收線，讓瀏覽器自動重連並以新設定重建。
	go func() {
		select {
		case <-consumer.Done():
			s.opts.Logf("rtspview %s: 來源設定已變更，收線讓對端重連", req.Key)
			conn.Close()
		case <-done:
		}
	}()

	go func() {
		t := time.NewTicker(wsPingInterval)
		defer t.Stop()
		for {
			select {
			case <-done:
				return
			case <-t.C:
				if err := conn.WriteControl(websocket.PingMessage, nil, time.Now().Add(wsWriteTimeout)); err != nil {
					s.opts.Logf("rtspview %s: 心跳寫入失敗，回收: %v", req.Key, err)
					conn.Close()
					return
				}
			}
		}
	}()

	// 讀迴圈：持續讀直到對端關閉或逾時（Pong 由 handler 延長 deadline）。
	for {
		if _, err := readSignal(conn); err != nil {
			return
		}
	}
}

// newPeerConnection 以設定的 ICE 伺服器建立 PeerConnection。
// UDPPort 模式走自訂 API（單一 UDP 埠 mux），否則用 pion 預設（隨機臨時埠）。
func (s *Server) newPeerConnection() (*webrtc.PeerConnection, error) {
	cfg := webrtc.Configuration{ICEServers: s.iceServers()}
	if s.api != nil {
		return s.api.NewPeerConnection(cfg)
	}
	return webrtc.NewPeerConnection(cfg)
}

// drainRTCP 持續讀取 sender 的 RTCP 回饋並丟棄，避免阻塞。
func drainRTCP(sender *webrtc.RTPSender) {
	buf := make([]byte, 1500)
	for {
		if _, _, err := sender.Read(buf); err != nil {
			return
		}
	}
}

// readSignal 讀取一則訊號訊息（阻塞，直到收到、連線關閉或讀取逾時）。
func readSignal(conn *websocket.Conn) (signalMsg, error) {
	_, data, err := conn.ReadMessage()
	if err != nil {
		return signalMsg{}, err
	}
	var m signalMsg
	if err := json.Unmarshal(data, &m); err != nil {
		return signalMsg{}, err
	}
	return m, nil
}

// writeSignal 送出一則訊號訊息（含寫入逾時）。
func writeSignal(conn *websocket.Conn, m signalMsg) error {
	data, err := json.Marshal(m)
	if err != nil {
		return err
	}
	_ = conn.SetWriteDeadline(time.Now().Add(wsWriteTimeout))
	return conn.WriteMessage(websocket.TextMessage, data)
}
