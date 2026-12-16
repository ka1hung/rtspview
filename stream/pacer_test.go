package stream

import (
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/pion/rtp"
	"github.com/pion/webrtc/v4"
)

type sink struct {
	mu  sync.Mutex
	at  []time.Duration
	ts  []uint32
	t0  time.Time
	got chan struct{}
}

func newSink() *sink { return &sink{t0: time.Now(), got: make(chan struct{}, 4096)} }

func (k *sink) out(p *rtp.Packet) {
	k.mu.Lock()
	k.at = append(k.at, time.Since(k.t0))
	k.ts = append(k.ts, p.Timestamp)
	k.mu.Unlock()
	k.got <- struct{}{}
}

func (k *sink) wait(t *testing.T, n int, d time.Duration) {
	t.Helper()
	deadline := time.After(d)
	for i := 0; i < n; i++ {
		select {
		case <-k.got:
		case <-deadline:
			t.Fatalf("只收到 %d/%d 個封包", i, n)
		}
	}
}

func pkt(ts uint32) *rtp.Packet { return &rtp.Packet{Header: rtp.Header{Timestamp: ts}} }

// startPacer 起一個 pacer；forced=true 直接進入整流（測整流規則本身）。
func startPacer(t *testing.T, k *sink, forced bool) *pacer {
	p := newPacer("test", k.out)
	p.active = forced
	go p.run()
	t.Cleanup(p.close)
	return p
}

func medianGap(at []time.Duration) time.Duration {
	gaps := make([]time.Duration, 0, len(at))
	for i := 1; i < len(at); i++ {
		gaps = append(gaps, at[i]-at[i-1])
	}
	sort.Slice(gaps, func(a, b int) bool { return gaps[a] < gaps[b] })
	return gaps[len(gaps)/2]
}

// ===== 特例判定 =====

// 即時節奏的正常來源：全程直通、不啟用整流、不加延遲。
func TestPacerRealtimeSourceStaysPassthrough(t *testing.T) {
	k := newSink()
	p := startPacer(t, k, false)
	for i := 0; i < 30; i++ {
		before := time.Since(k.t0)
		p.push(pkt(uint32(i * 3000)))
		k.mu.Lock()
		lag := k.at[len(k.at)-1] - before
		k.mu.Unlock()
		if lag > 5*time.Millisecond {
			t.Fatalf("直通第 %d 格延遲 %v", i, lag)
		}
		time.Sleep(33 * time.Millisecond)
	}
	if p.isActive() {
		t.Fatal("即時來源被誤判為突發")
	}
}

// NVR 回放實測形態：一整個 GOP（~1 秒畫面）瞬間灌入 → 判定為特例並攤平。
// 舊程式（照收照送）下這批會在數毫秒內全部送出。
func TestPacerDetectsBurstAndSpreads(t *testing.T) {
	k := newSink()
	p := startPacer(t, k, false)
	const frames, step = 30, 3000 // 30 格 × 33ms ≈ 1 秒畫面
	for i := 0; i < frames; i++ {
		p.push(pkt(uint32(1000 + i*step)))
	}
	k.wait(t, frames, 3*time.Second)
	if !p.isActive() {
		t.Fatal("突發來源未被判定")
	}
	span := k.at[frames-1] - k.at[0]
	want := time.Duration((frames - 1) * step * int(time.Second) / 90000)
	if span < want-60*time.Millisecond || span > want+150*time.Millisecond {
		t.Fatalf("突發未攤平：%d 格送出耗時 %v，應約 %v（依原時間軸）", frames, span, want)
	}
}

// 回放 seek / 換段造成 timestamp 大跳，不可誤判為突發。
func TestPacerTimestampJumpNotBurst(t *testing.T) {
	k := newSink()
	p := startPacer(t, k, false)
	p.push(pkt(0))
	base := uint32(90000 * 30) // +30 秒
	for i := 0; i < 20; i++ {
		p.push(pkt(base + uint32(i*3000)))
		time.Sleep(33 * time.Millisecond)
	}
	if p.isActive() {
		t.Fatal("timestamp 跳號被誤判為突發")
	}
}

// 判定後 reset（重連）仍保持整流：同一台 NVR 重連一樣會突發。
func TestPacerActiveSurvivesReset(t *testing.T) {
	k := newSink()
	p := startPacer(t, k, true)
	p.reset()
	if !p.isActive() {
		t.Fatal("reset 後整流被關掉")
	}
}

// ===== 整流規則 =====

// 同一 timestamp 的多個封包（一個影格的分片）要一起送，不可被拆開等待。
func TestPacerSameFrameTogether(t *testing.T) {
	k := newSink()
	p := startPacer(t, k, true)
	for i := 0; i < 25; i++ {
		p.push(pkt(5000))
	}
	k.wait(t, 25, time.Second)
	if d := k.at[24] - k.at[0]; d > 20*time.Millisecond {
		t.Fatalf("同一影格分片拖了 %v", d)
	}
}

// 整流中突發灌入：依 timestamp 節奏放行（看中位數：Windows 計時器粒度 ~15ms 會抖）。
func TestPacerSpreadsWhenActive(t *testing.T) {
	k := newSink()
	p := startPacer(t, k, true)
	for i := 0; i < 20; i++ {
		p.push(pkt(uint32(i * 3000)))
	}
	k.wait(t, 20, 3*time.Second)
	if med := medianGap(k.at); med < 25*time.Millisecond {
		t.Fatalf("影格間隔中位數只有 %v（應約 33ms）", med)
	}
}

// timestamp 往前跳（換段）不可讓畫面停格等待。
func TestPacerReanchorsOnJump(t *testing.T) {
	k := newSink()
	p := startPacer(t, k, true)
	p.push(pkt(0))
	p.push(pkt(90000 * 30)) // +30 秒
	p.push(pkt(90000*30 + 3000))
	k.wait(t, 3, time.Second)
	if k.at[1]-k.at[0] > 100*time.Millisecond {
		t.Fatalf("跳號後停格 %v", k.at[1]-k.at[0])
	}
}

// 來源卡住後恢復：遲到的那格立即送、之後依新錨點節奏走，不追趕突發。
func TestPacerLateDoesNotBurst(t *testing.T) {
	k := newSink()
	p := startPacer(t, k, true)
	p.push(pkt(0))
	k.wait(t, 1, time.Second)
	time.Sleep(500 * time.Millisecond) // 來源卡 0.5 秒，但 timestamp 只前進 33ms
	for i := 1; i <= 10; i++ {
		p.push(pkt(uint32(i * 3000)))
	}
	k.wait(t, 10, 2*time.Second)
	if span := k.at[10] - k.at[1]; span < 250*time.Millisecond {
		t.Fatalf("卡頓恢復後突發追趕：9 格只花 %v", span)
	}
}

// reset 清空舊佇列並重新定錨（重連後新 timestamp 基準）。
func TestPacerReset(t *testing.T) {
	k := newSink()
	p := startPacer(t, k, true)
	p.push(pkt(0))
	k.wait(t, 1, time.Second)
	for i := 1; i <= 50; i++ {
		p.push(pkt(uint32(i * 9000))) // 5 秒的佇列
	}
	time.Sleep(50 * time.Millisecond)
	p.reset()
	p.push(pkt(777777))
	k.wait(t, 1, 500*time.Millisecond)
	k.mu.Lock()
	defer k.mu.Unlock()
	if last := k.ts[len(k.ts)-1]; last != 777777 {
		t.Fatalf("reset 後仍在送舊佇列（ts=%d）", last)
	}
}

// 佇列滿時 push 阻塞，close 必須能喚醒（避免 stream 停止時 producer 卡死）。
func TestPacerCloseUnblocksPush(t *testing.T) {
	p := newPacer("test", func(*rtp.Packet) {})
	p.active = true
	p.maxQueue = 2
	p.push(pkt(0))
	p.push(pkt(1))
	done := make(chan struct{})
	go func() { p.push(pkt(2)); close(done) }()
	time.Sleep(30 * time.Millisecond)
	p.close()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("close 未喚醒阻塞的 push")
	}
}

func TestPacerOnlyForPlayback(t *testing.T) {
	cap := webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeH264}
	if newStream("a", "c", ModeLive, 10, cap).pacer != nil {
		t.Fatal("live 不應 pacing")
	}
	s := newStream("b", "c", ModePlayback, 10, cap)
	if s.pacer == nil {
		t.Fatal("playback 應掛 pacer")
	}
	if s.Paced() {
		t.Fatal("未偵測前不應顯示整流")
	}
}
