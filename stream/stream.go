package stream

import (
	"context"
	"log"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pion/rtp"
	"github.com/pion/webrtc/v4"
)

// Source 為串流來源（如 RTSP producer）。Run 應持續產生封包直到 ctx 取消或發生錯誤。
type Source interface {
	Run(ctx context.Context) error
}

// Consumer 代表單一觀看者：擁有自己的 WebRTC track，由 Stream fan-out 寫入。
type Consumer struct {
	Track *webrtc.TrackLocalStaticRTP

	mu   sync.Mutex
	live bool // Start() 後才為 true，避免協商完成前寫入

	// done 於「此 stream 被外部拆除」時關閉（如攝影機設定變更）。觀看者端據此
	// 主動收線，讓瀏覽器重連並以新設定重建 stream；否則畫面會靜靜停格到天荒地老。
	done     chan struct{}
	doneOnce sync.Once
}

// Done 回傳「此觀看者已被作廢」的通知通道（stream 被拆除時關閉）。
func (c *Consumer) Done() <-chan struct{} { return c.done }

// invalidate 關閉 done（可重複呼叫）。
func (c *Consumer) invalidate() { c.doneOnce.Do(func() { close(c.done) }) }

// write 在 live 狀態下將封包送往此觀看者。
func (c *Consumer) write(pkt *rtp.Packet) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.live {
		_ = c.Track.WriteRTP(pkt)
	}
}

// Stream 代表一條活躍串流：單一來源（Producer）對多個觀看者（Consumer）fan-out。
//
// 每個 Consumer 擁有獨立 track；新觀看者連線完成後會先重播 ring buffer
// 中最近的封包（preload 秒開），再接上即時封包。
type Stream struct {
	Key   string
	CamID string
	Mode  Mode

	// videoCap 為此 stream 視訊 track 宣告的編碼能力（H.264 或 H.265），
	// 於建立 stream 時依來源偵測結果帶入，所有觀看者的 track 共用同一編碼（直通）。
	videoCap webrtc.RTPCodecCapability

	source Source
	gop    *GOPCache

	// createdAt 為此 stream 建立時刻（診斷用：UI 顯示已持續多久）。
	createdAt time.Time

	state  atomic.Int32 // State
	cancel context.CancelFunc

	// pinned 為 true 時，即使觀看者歸零也不停止 producer（預熱/常駐）。
	pinned bool
	// lazyStart 為 true（playback）時，producer 延後到第一個 Consumer 的
	// PeerConnection 連線完成才啟動，避免協商期間累積 backlog 在連線瞬間
	// 突發灌入瀏覽器造成畫面回跳/閃爍。
	lazyStart bool
	// pacer（僅 playback）：預設直通；偵測到 NVR 回放以 GOP 為單位突發送出時，
	// 改依 RTP timestamp 攤平後再 fan-out，否則瀏覽器快轉＋停格（見 pacer.go）。live 為 nil。
	pacer *pacer

	mu          sync.Mutex
	consumers   map[*Consumer]struct{}
	startedFlag bool // producer 是否已啟動（s.mu 保護）
	stopped     bool // 已停止後不再啟動，避免起播後無人接收而洩漏（s.mu 保護）
}

// newStream 由 Registry 建立。gopMax 為 GOP 快取的封包數上限；
// videoCap 為視訊 track 宣告的編碼能力（由來源偵測結果決定，見 api 層）。
func newStream(key, camid string, mode Mode, gopMax int, videoCap webrtc.RTPCodecCapability) *Stream {
	s := &Stream{
		Key:       key,
		CamID:     camid,
		Mode:      mode,
		videoCap:  videoCap,
		gop:       NewGOPCache(gopMax, videoCap.MimeType == webrtc.MimeTypeH265),
		consumers: make(map[*Consumer]struct{}),
		lazyStart: mode == ModePlayback,
		createdAt: time.Now(),
	}
	if mode == ModePlayback {
		s.pacer = newPacer(key, s.emit)
	}
	return s
}

// CreatedAt 回傳此 stream 的建立時刻。
func (s *Stream) CreatedAt() time.Time { return s.createdAt }

// VideoCap 回傳此 stream 視訊 track 的編碼能力，供新觀看者沿用同一編碼（直通）。
func (s *Stream) VideoCap() webrtc.RTPCodecCapability { return s.videoCap }

// newVideoTrack 以指定編碼能力建立視訊 track（H.264 或 H.265，直通協商）。
func newVideoTrack(id string, cap webrtc.RTPCodecCapability) (*webrtc.TrackLocalStaticRTP, error) {
	return webrtc.NewTrackLocalStaticRTP(cap, "video", id)
}

// Paced 回報此 stream 是否因偵測到回放突發而啟用整流（UI 診斷用）。
func (s *Stream) Paced() bool { return s.pacer != nil && s.pacer.isActive() }

// State 回傳目前連線狀態。
func (s *Stream) State() State { return State(s.state.Load()) }

func (s *Stream) setState(st State) { s.state.Store(int32(st)) }

// Broadcast 由 producer 呼叫：記錄到 GOP 快取並 fan-out 給所有觀看者。
// 收到任何媒體封包即代表來源真正連通 → 標記 StateConnected，
// 這是在線判斷（health prober）唯一可信的「正在串流」信號。
// playback 先經 pacer 依 timestamp 攤平節奏再 emit。
func (s *Stream) Broadcast(pkt *rtp.Packet) {
	if s.State() != StateConnected {
		s.setState(StateConnected)
	}
	if s.pacer != nil {
		s.pacer.push(pkt)
		return
	}
	s.emit(pkt)
}

// emit 記錄到 GOP 快取並 fan-out 給所有觀看者。
func (s *Stream) emit(pkt *rtp.Packet) {
	s.gop.Push(pkt)
	s.mu.Lock()
	for c := range s.consumers {
		c.write(pkt)
	}
	s.mu.Unlock()
}

// addConsumer 建立並登記一個觀看者，回傳是否為第一個（需啟動 Producer）。
func (s *Stream) addConsumer() (*Consumer, bool, error) {
	track, err := newVideoTrack(s.Key, s.videoCap)
	if err != nil {
		return nil, false, err
	}
	c := &Consumer{Track: track, done: make(chan struct{})}
	s.mu.Lock()
	s.consumers[c] = struct{}{}
	first := len(s.consumers) == 1
	s.mu.Unlock()
	return c, first, nil
}

// removeConsumer 移除觀看者，回傳「確實移除了」以及「移除後是否已歸零」。
//
// 回傳 removed 是必要的：stream 可能已被拆除重建（同一把 key 換了新的 Stream
// 物件），此時舊觀看者的 Unsubscribe 會落到新 stream 上；若不分辨就直接看
// len(consumers)==0，會把一條剛建好、還沒有人的新 stream 誤停掉。
func (s *Stream) removeConsumer(c *Consumer) (removed, empty bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.consumers[c]; !ok {
		return false, false
	}
	delete(s.consumers, c)
	return true, len(s.consumers) == 0
}

// invalidateConsumers 通知所有觀看者此 stream 已作廢（見 Consumer.done）。
func (s *Stream) invalidateConsumers() {
	s.mu.Lock()
	defer s.mu.Unlock()
	for c := range s.consumers {
		c.invalidate()
	}
}

// StartConsumer 在 PeerConnection 連線完成後呼叫。
//
//   - playback（lazyStart）：先把此 consumer 設為 live，再啟動 producer，
//     使來源的第一個關鍵影格直接即時送達，不經 GOP backlog 突發
//     → 無回跳、無閃爍（起播略慢一個 NVR 連線時間，可接受）。
//   - live（共用）：producer 早已在跑，重播最近的 GOP（自關鍵影格起）
//     讓畫面立即解碼，再轉為即時。
func (s *Stream) StartConsumer(c *Consumer) {
	if s.lazyStart {
		c.mu.Lock()
		c.live = true
		c.mu.Unlock()
		s.ensureStarted()
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, pkt := range s.gop.Snapshot() {
		_ = c.Track.WriteRTP(pkt)
	}
	c.live = true
}

// ensureStarted 啟動 producer（僅一次）。若 stream 已停止則不啟動，
// 避免「連線完成」與「觀看者離線」競態時起播後無人接收而洩漏。
func (s *Stream) ensureStarted() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopped || s.startedFlag {
		return
	}
	s.startedFlag = true
	s.start()
}

// Viewers 回傳目前觀看者數。
func (s *Stream) Viewers() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.consumers)
}

// start 啟動 producer goroutine，含指數退避重連（M5）。
func (s *Stream) start() {
	ctx, cancel := context.WithCancel(context.Background())
	s.cancel = cancel

	if s.pacer != nil {
		go s.pacer.run()
		go func() { <-ctx.Done(); s.pacer.close() }()
	}

	go func() {
		backoff := newBackoff()
		for {
			s.setState(StateConnecting)
			// 新連線的 timestamp 基準不同：清掉舊佇列重新定錨。重連的 seek 以
			// 牆鐘推進，經 pacer 後牆鐘＝觀看者實際看到的位置，丟掉佇列不漏畫面。
			if s.pacer != nil {
				s.pacer.reset()
			}
			started := time.Now()
			err := s.source.Run(ctx)

			if ctx.Err() != nil { // 觀看者歸零，正常結束
				s.setState(StateClosed)
				return
			}
			// 若先前連線維持夠久（視為曾成功），重連退避歸零。
			if time.Since(started) > backoffMax {
				backoff.reset()
			}
			d := backoff.next()
			log.Printf("stream %s: source error: %v（%s 後重連）", s.Key, err, d)
			s.setState(StateReconnecting)

			select {
			case <-ctx.Done():
				s.setState(StateClosed)
				return
			case <-backoff.timer(d):
			}
		}
	}()
}

// drop 拆除此 stream：停掉 producer，並通知所有觀看者連線已失效（讓它們收線重連）。
// 用於「設定已變更、這條 stream 內容過時」的情境，與觀看者歸零的自然回收（stop）不同。
func (s *Stream) drop() {
	s.stop()
	s.invalidateConsumers()
}

// stop 停止 producer，並標記為已停止（之後 ensureStarted 不再啟動）。
func (s *Stream) stop() {
	s.mu.Lock()
	s.stopped = true
	cancel := s.cancel
	s.mu.Unlock()
	if cancel != nil {
		cancel()
	}
}
