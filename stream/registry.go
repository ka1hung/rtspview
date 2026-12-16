package stream

import (
	"strings"
	"sync"

	"github.com/pion/rtp"
	"github.com/pion/webrtc/v4"
)

// SourceFactory 由上層提供，依封包輸出函式（fan-out sink）建立來源（如 RTSP producer）。
type SourceFactory func(out func(*rtp.Packet)) (Source, error)

// Registry 以 Key 管理活躍 Stream 的生命週期。
//
// Live 共用：同一 camid 的多個觀看者共用一條 Stream（fan-out）。
// Playback 獨立：每個回放 session 各自一條 Stream（key 含 session id）。
type Registry struct {
	mu      sync.Mutex
	streams map[string]*Stream
}

// NewRegistry 建立空的 Registry。
func NewRegistry() *Registry {
	return &Registry{streams: make(map[string]*Stream)}
}

// Subscribe 取得（或建立並啟動）指定 key 的 Stream，並登記一個 Consumer。
// 首位觀看者會觸發 producer 啟動；factory 僅在 Stream 尚未存在時被呼叫。
// ringSize 為 preload 緩衝封包數、videoCap 為 track 編碼能力（皆僅在新建 Stream 時生效）。
func (r *Registry) Subscribe(key, camid string, mode Mode, ringSize int, videoCap webrtc.RTPCodecCapability, factory SourceFactory) (*Stream, *Consumer, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	s, ok := r.streams[key]
	if !ok {
		s = newStream(key, camid, mode, ringSize, videoCap)
		src, err := factory(s.Broadcast)
		if err != nil {
			return nil, nil, err
		}
		s.source = src
		s.setState(StateConnecting)
		r.streams[key] = s
	}

	c, _, err := s.addConsumer()
	if err != nil {
		if len(s.consumers) == 0 && !s.pinned {
			delete(r.streams, key)
		}
		return nil, nil, err
	}
	// live：立即起播（與 WebRTC 協商並行，起播快）。
	// playback（lazyStart）：延後到 PeerConnection 連線完成（StartConsumer）才起播，
	// 避免協商期間累積 backlog 在連線瞬間突發灌入造成畫面回跳/閃爍。
	if !s.lazyStart {
		s.ensureStarted()
	}
	return s, c, nil
}

// Prewarm 建立並啟動一條常駐（pinned）Stream，即使無觀看者也持續拉流並快取關鍵影格。
// 之後真正的觀看者 Subscribe 同一 key 時即可立即出畫。已存在則略過。
func (r *Registry) Prewarm(key, camid string, mode Mode, gopMax int, videoCap webrtc.RTPCodecCapability, factory SourceFactory) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	if _, ok := r.streams[key]; ok {
		return nil
	}
	s := newStream(key, camid, mode, gopMax, videoCap)
	src, err := factory(s.Broadcast)
	if err != nil {
		return err
	}
	s.source = src
	s.pinned = true
	s.setState(StateConnecting)
	r.streams[key] = s
	s.ensureStarted()
	return nil
}

// Unsubscribe 移除一個 Consumer；若該 Stream 觀看者歸零且非常駐，則停止 producer 並移除。
//
// 只有「確實從這條 stream 移除了這個 consumer」才會判斷歸零：同一把 key 可能已被
// DropByCamID 拆掉並由後續觀看者重建，舊 consumer 的 Unsubscribe 會落在新 stream 上，
// 不分辨就會把剛建好、還沒有人的新 stream 誤停掉。
func (r *Registry) Unsubscribe(key string, c *Consumer) {
	r.mu.Lock()
	defer r.mu.Unlock()

	s, ok := r.streams[key]
	if !ok {
		return
	}
	removed, empty := s.removeConsumer(c)
	if removed && empty && !s.pinned {
		s.stop()
		delete(r.streams, key)
	}
}

// DropByCamID 拆除某台攝影機目前所有的 stream（live 與各 playback session），
// 回傳被拆除的條數。
//
// 用於攝影機設定變更：Stream 建立時就把來源 URL、帳密與視訊編碼固定下來
// （Subscribe 對既有 key 不會重跑 factory，也不重新偵測編碼），因此只要還有人在看，
// 舊設定就會一直沿用下去。主動拆除並通知觀看者收線，瀏覽器重連時即以新設定重建。
func (r *Registry) DropByCamID(camid string) int {
	r.mu.Lock()
	defer r.mu.Unlock()

	n := 0
	for key, s := range r.streams {
		if s.CamID != camid {
			continue
		}
		s.drop()
		delete(r.streams, key)
		n++
	}
	return n
}

// Get 依 key 取得 Stream。
func (r *Registry) Get(key string) (*Stream, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	s, ok := r.streams[key]
	return s, ok
}

// Snapshot 為對外回報用的 Stream 摘要。
type Snapshot struct {
	Key     string `json:"key"`
	CamID   string `json:"camid"`
	Mode    string `json:"mode"`
	State   string `json:"state"`
	Viewers int    `json:"viewers"`
	// Codec 為此 stream 直通的視訊編碼（h264 / h265）。同一條 stream 一經建立即固定，
	// 所有觀看者共用；UI 顯示出來便於對照「實際直通的編碼」是否與攝影機相符。
	Codec string `json:"codec"`
	// Since 為 stream 建立時刻（unix 秒），供 UI 顯示已持續多久。
	Since int64 `json:"since"`
	// Pinned 表示常駐（預熱）stream，觀看者歸零也不回收。
	Pinned bool `json:"pinned"`
	// Paced 表示偵測到回放來源突發送出（部分 NVR 讀檔灌流），已啟用依時間戳整流。
	Paced bool `json:"paced"`
}

// List 回傳目前所有活躍 Stream 的摘要。
func (r *Registry) List() []Snapshot {
	r.mu.Lock()
	defer r.mu.Unlock()

	out := make([]Snapshot, 0, len(r.streams))
	for _, s := range r.streams {
		out = append(out, Snapshot{
			Key:     s.Key,
			CamID:   s.CamID,
			Mode:    s.Mode.String(),
			State:   s.State().String(),
			Viewers: s.Viewers(),
			Codec:   codecName(s.VideoCap().MimeType),
			Since:   s.CreatedAt().Unix(),
			Pinned:  s.pinned,
			Paced:   s.Paced(),
		})
	}
	return out
}

// codecName 把 track 的 MIME 型別轉成 UI 好讀的短名（h264 / h265）。
func codecName(mime string) string {
	switch mime {
	case webrtc.MimeTypeH265:
		return "h265"
	case webrtc.MimeTypeH264:
		return "h264"
	default:
		return strings.ToLower(strings.TrimPrefix(mime, "video/"))
	}
}

// Stats 為監控用的彙總（M6 /api/metrics）。
type Stats struct {
	Streams int `json:"streams"`
	Viewers int `json:"viewers"`
}

// Stats 回傳目前活躍 stream 數與總觀看人數。
func (r *Registry) Stats() Stats {
	r.mu.Lock()
	defer r.mu.Unlock()
	st := Stats{Streams: len(r.streams)}
	for _, s := range r.streams {
		st.Viewers += s.Viewers()
	}
	return st
}
