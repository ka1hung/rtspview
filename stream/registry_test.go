package stream

import (
	"context"
	"testing"

	"github.com/pion/rtp"
	"github.com/pion/webrtc/v4"
)

// blockingSource 模擬 producer：跑到 ctx 取消為止，並記錄是否已停止。
type blockingSource struct{ stopped chan struct{} }

func (b *blockingSource) Run(ctx context.Context) error {
	<-ctx.Done()
	close(b.stopped)
	return ctx.Err()
}

func newBlockingFactory() (SourceFactory, *blockingSource) {
	src := &blockingSource{stopped: make(chan struct{})}
	return func(func(*rtp.Packet)) (Source, error) { return src, nil }, src
}

var testCap = webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeH264, ClockRate: 90000}

func subscribe(t *testing.T, r *Registry, key, camid string) (*Stream, *Consumer) {
	t.Helper()
	f, _ := newBlockingFactory()
	s, c, err := r.Subscribe(key, camid, ModeLive, 64, testCap, f)
	if err != nil {
		t.Fatalf("subscribe %s: %v", key, err)
	}
	return s, c
}

// TestDropByCamIDDropsOnlyThatCamera 驗證設定變更時的精準拆流：只拆該台
// （live 與各 playback session 都拆），別台不受影響，且觀看者會收到失效通知。
func TestDropByCamIDDropsOnlyThatCamera(t *testing.T) {
	r := NewRegistry()
	_, c1 := subscribe(t, r, "live/cam1", "cam1")
	_, c2 := subscribe(t, r, "pb/cam1/sess", "cam1")
	_, other := subscribe(t, r, "live/cam2", "cam2")

	if n := r.DropByCamID("cam1"); n != 2 {
		t.Fatalf("預期拆除 2 條 cam1 的 stream，實得 %d", n)
	}
	for name, c := range map[string]*Consumer{"live": c1, "playback": c2} {
		select {
		case <-c.Done():
		default:
			t.Errorf("%s 觀看者未收到失效通知（不收線就會靜靜停格）", name)
		}
	}
	if _, ok := r.Get("live/cam1"); ok {
		t.Error("cam1 的 stream 應已從 registry 移除")
	}
	if _, ok := r.Get("live/cam2"); !ok {
		t.Error("別台攝影機的 stream 不該被波及")
	}
	select {
	case <-other.Done():
		t.Error("別台的觀看者不該被收線")
	default:
	}
}

// TestRemoveConsumerRejectsStaleConsumer 守住「拆除重建」的核心不變量：
// 一個 consumer 只能從**自己所屬**的那條 stream 被移除。
//
// 同一把 key 被 DropByCamID 拆掉後會由後續觀看者重建成另一個 Stream 物件，
// 舊觀看者姍姍來遲的 Unsubscribe 因此會落到新 stream 上。若不分辨「這個 consumer
// 本來就不在這條 stream」，就會回報「移除後歸零」，把一條剛建好、還沒有人的新
// stream 誤停掉——而這條 stream 正要給重連回來的觀看者用。
//
// 以舊版寫法（delete 後直接看 len==0）跑這個測試會紅。
func TestRemoveConsumerRejectsStaleConsumer(t *testing.T) {
	r := NewRegistry()
	_, staleConsumer := subscribe(t, r, "live/cam1", "cam1")
	r.DropByCamID("cam1")

	// 重建後的新 stream，此刻還沒有任何觀看者。
	fresh := newStream("live/cam1", "cam1", ModeLive, 64, testCap)

	removed, empty := fresh.removeConsumer(staleConsumer)
	if removed {
		t.Error("不屬於這條 stream 的 consumer 不該被回報為已移除")
	}
	if empty {
		t.Error("回報歸零會讓 registry 停掉這條剛建好的 stream")
	}
}

// TestUnsubscribeStaleConsumerKeepsNewStream 從 Registry 層再確認一次同一件事：
// 舊觀看者離線不得影響重建後的 stream。
func TestUnsubscribeStaleConsumerKeepsNewStream(t *testing.T) {
	r := NewRegistry()
	old, staleConsumer := subscribe(t, r, "live/cam1", "cam1")

	r.DropByCamID("cam1")

	fresh, _ := subscribe(t, r, "live/cam1", "cam1") // 同 key，新的 Stream 物件
	if fresh == old {
		t.Fatal("重建後應是新的 Stream 物件")
	}

	r.Unsubscribe("live/cam1", staleConsumer) // 舊觀看者現在才離線

	got, ok := r.Get("live/cam1")
	if !ok {
		t.Fatal("新 stream 被舊觀看者的 Unsubscribe 誤停了")
	}
	if got != fresh {
		t.Fatal("registry 中的 stream 不是重建後那條")
	}
	if v := got.Viewers(); v != 1 {
		t.Errorf("新 stream 觀看人數應為 1，實得 %d", v)
	}
}
