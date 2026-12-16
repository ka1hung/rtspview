package stream

import (
	"testing"

	"github.com/pion/rtp"
)

// 建立帶指定 NAL 型別與 timestamp 的封包（單一 NAL，非分片）。
func nalPkt(nalType byte, ts uint32) *rtp.Packet {
	return &rtp.Packet{
		Header:  rtp.Header{Timestamp: ts},
		Payload: []byte{nalType & 0x1F}, // forbidden/nri 設 0，低 5 位為型別
	}
}

func TestNalType(t *testing.T) {
	cases := []struct {
		name    string
		payload []byte
		want    byte
	}{
		{"單一 IDR", []byte{0x65}, 5},            // 0x65 & 0x1F = 5
		{"單一 SPS", []byte{0x67}, 7},            // 7
		{"單一非IDR", []byte{0x61}, 1},            // 1
		{"FU-A 分片 IDR", []byte{0x7C, 0x85}, 5}, // 0x7C&0x1F=28(FU-A), 0x85&0x1F=5
		{"FU-A 分片 P", []byte{0x7C, 0x81}, 1},   // 0x81&0x1F=1
		{"空 payload", []byte{}, 0},
	}
	for _, c := range cases {
		if got := nalType(c.payload); got != c.want {
			t.Errorf("%s: nalType=%d, 預期 %d", c.name, got, c.want)
		}
	}
}

func TestGOPCacheResetsOnNewKeyframe(t *testing.T) {
	g := NewGOPCache(100, false)

	// 第一個 GOP：SPS(ts=100) PPS IDR + 兩個 P 幀
	g.Push(nalPkt(7, 100)) // SPS -> 開始緩存
	g.Push(nalPkt(8, 100)) // PPS（同 ts，不重置）
	g.Push(nalPkt(5, 100)) // IDR（同 ts，不重置）
	g.Push(nalPkt(1, 200)) // P 幀
	g.Push(nalPkt(1, 300)) // P 幀
	if g.Len() != 5 {
		t.Fatalf("第一個 GOP 應有 5 個封包，得 %d", g.Len())
	}

	// 新關鍵影格（不同 ts）→ 應清空重緩存
	g.Push(nalPkt(7, 400)) // 新 SPS
	g.Push(nalPkt(5, 400)) // 新 IDR
	if g.Len() != 2 {
		t.Fatalf("新 GOP 後應只剩 2 個封包，得 %d", g.Len())
	}
	snap := g.Snapshot()
	if nalType(snap[0].Payload) != 7 {
		t.Errorf("快取應從 SPS(關鍵影格)起，得型別 %d", nalType(snap[0].Payload))
	}
}

func TestGOPCacheIgnoresUntilFirstKeyframe(t *testing.T) {
	g := NewGOPCache(100, false)
	g.Push(nalPkt(1, 10)) // 還沒看到關鍵影格的 P 幀 → 不緩存
	g.Push(nalPkt(1, 20))
	if g.Len() != 0 {
		t.Fatalf("關鍵影格前不應緩存，得 %d", g.Len())
	}
	g.Push(nalPkt(5, 30)) // 關鍵影格 → 開始
	g.Push(nalPkt(1, 40))
	if g.Len() != 2 {
		t.Fatalf("關鍵影格後應緩存，得 %d", g.Len())
	}
}

// hevcPkt 建立帶指定 H.265 NAL 型別與 timestamp 的封包（單一 NAL，非分片）。
// H.265 NAL header 第一位元組的型別在 (b>>1)&0x3F，故型別需左移一位。
func hevcPkt(nalType byte, ts uint32) *rtp.Packet {
	return &rtp.Packet{
		Header:  rtp.Header{Timestamp: ts},
		Payload: []byte{nalType << 1, 0x01}, // 2 位元組 NAL header
	}
}

func TestNalType265(t *testing.T) {
	cases := []struct {
		name    string
		payload []byte
		want    byte
	}{
		{"單一 IDR_W_RADL", []byte{19 << 1, 0x01}, 19},
		{"單一 VPS", []byte{32 << 1, 0x01}, 32},
		{"單一 SPS", []byte{33 << 1, 0x01}, 33},
		{"單一 TRAIL_R", []byte{1 << 1, 0x01}, 1},
		{"FU 分片 IDR", []byte{49 << 1, 0x01, 0x80 | 19}, 19}, // S=1, FuType=19
		{"FU 分片 P", []byte{49 << 1, 0x01, 0x80 | 1}, 1},
		{"太短", []byte{0x40}, 0},
	}
	for _, c := range cases {
		if got := nalType265(c.payload); got != c.want {
			t.Errorf("%s: nalType265=%d, 預期 %d", c.name, got, c.want)
		}
	}
}

func TestGOPCacheH265DetectsKeyframe(t *testing.T) {
	g := NewGOPCache(100, true)
	g.Push(hevcPkt(1, 10)) // 關鍵影格前的 P 幀 → 不緩存
	if g.Len() != 0 {
		t.Fatalf("關鍵影格前不應緩存，得 %d", g.Len())
	}
	// 第一個 GOP：VPS/SPS/PPS/IDR（同 ts）+ P 幀
	g.Push(hevcPkt(32, 100)) // VPS → 開始緩存
	g.Push(hevcPkt(33, 100)) // SPS
	g.Push(hevcPkt(34, 100)) // PPS
	g.Push(hevcPkt(19, 100)) // IDR_W_RADL
	g.Push(hevcPkt(1, 200))  // P 幀
	if g.Len() != 5 {
		t.Fatalf("第一個 GOP 應有 5 個封包，得 %d", g.Len())
	}
	// 新關鍵影格（不同 ts）→ 清空重緩存
	g.Push(hevcPkt(32, 400))
	g.Push(hevcPkt(19, 400))
	if g.Len() != 2 {
		t.Fatalf("新 GOP 後應只剩 2 個封包，得 %d", g.Len())
	}
}

func TestGOPCacheRespectsMax(t *testing.T) {
	g := NewGOPCache(3, false)
	g.Push(nalPkt(5, 1)) // 關鍵影格
	for i := 0; i < 10; i++ {
		g.Push(nalPkt(1, uint32(2+i)))
	}
	if g.Len() != 3 {
		t.Fatalf("應受 max=3 限制，得 %d", g.Len())
	}
}
