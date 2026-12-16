package stream

import (
	"sync"

	"github.com/pion/rtp"
)

// GOPCache 緩存「最近一個關鍵影格（keyframe）起到目前」的 RTP 封包。
//
// 新觀看者連線完成時重播此快取，瀏覽器即可從關鍵影格立即解碼，
// 不必等攝影機送出下一個 I-frame（解決長 GOP 導致的數十秒延遲）。
//
// 以 RTP timestamp 辨識同一個存取單元（access unit）：同一關鍵影格的
// SPS/PPS/IDR 共用同一 timestamp，故見到「不同 timestamp 的關鍵影格 NAL」
// 即視為新 GOP 開始、清空重緩存。
type GOPCache struct {
	mu         sync.Mutex
	buf        []*rtp.Packet
	keyTS      uint32
	hasKey     bool
	maxPackets int
	// isKey 依編碼判斷 RTP payload 是否屬於關鍵影格（H.264 與 H.265 的 NAL
	// header 與型別編號不同，須分別解析，否則 H.265 永遠偵測不到關鍵影格、
	// 快取始終為空，導致新觀看者起播須乾等下一個自然 I-frame）。
	isKey func([]byte) bool
}

// NewGOPCache 建立上限為 maxPackets 的 GOP 快取（<=0 時退化為 1）。
// h265 為 true 時採 H.265 的關鍵影格偵測，否則採 H.264。
func NewGOPCache(maxPackets int, h265 bool) *GOPCache {
	if maxPackets <= 0 {
		maxPackets = 1
	}
	isKey := isKeyframeNAL
	if h265 {
		isKey = isKeyframeNAL265
	}
	return &GOPCache{maxPackets: maxPackets, isKey: isKey}
}

// Push 寫入一個封包；遇到新的關鍵影格存取單元時重置快取。
func (g *GOPCache) Push(pkt *rtp.Packet) {
	isKey := g.isKey(pkt.Payload)

	g.mu.Lock()
	defer g.mu.Unlock()

	if isKey && (!g.hasKey || pkt.Timestamp != g.keyTS) {
		g.buf = g.buf[:0] // 新關鍵影格 → 丟棄前一個 GOP
		g.keyTS = pkt.Timestamp
		g.hasKey = true
	}
	if !g.hasKey {
		return // 尚未見到任何關鍵影格，不緩存半截畫面
	}
	if len(g.buf) < g.maxPackets {
		g.buf = append(g.buf, pkt)
	}
}

// Snapshot 回傳目前快取的複本（自關鍵影格起、依序）。
func (g *GOPCache) Snapshot() []*rtp.Packet {
	g.mu.Lock()
	defer g.mu.Unlock()
	out := make([]*rtp.Packet, len(g.buf))
	copy(out, g.buf)
	return out
}

// Len 回傳目前快取的封包數。
func (g *GOPCache) Len() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return len(g.buf)
}

// isKeyframeNAL265 判斷 H.265 RTP payload 是否屬於關鍵影格：
// IRAP 影像（NAL 型別 16..23，含 BLA/IDR/CRA）或參數集 VPS=32/SPS=33/PPS=34。
func isKeyframeNAL265(payload []byte) bool {
	return isKey265(nalType265(payload))
}

func isKey265(t byte) bool {
	return (t >= 16 && t <= 23) || t == 32 || t == 33 || t == 34
}

// nalType265 解析 H.265 RTP payload 的有效 NAL 型別（RFC 7798）。
// H.265 NAL header 為 2 位元組，型別在第一位元組的 (b>>1)&0x3F；
// 處理 FU 分片（型別 49，原始型別在 payload[2] 低 6 位）與 AP 聚合（型別 48）。
func nalType265(payload []byte) byte {
	if len(payload) < 2 {
		return 0
	}
	t := (payload[0] >> 1) & 0x3F
	switch t {
	case 49: // FU 分片：原始型別在 FU header
		if len(payload) < 3 {
			return 0
		}
		return payload[2] & 0x3F
	case 48: // AP 聚合：逐一檢查內含的 NAL，若有關鍵影格即回該型別
		off := 2
		for off+2 <= len(payload) {
			size := int(payload[off])<<8 | int(payload[off+1])
			off += 2
			if off < len(payload) {
				it := (payload[off] >> 1) & 0x3F
				if isKey265(it) {
					return it
				}
			}
			off += size
		}
		return 0
	default:
		return t
	}
}

// isKeyframeNAL 判斷 H.264 RTP payload 是否屬於關鍵影格（IDR=5 或 SPS=7）。
func isKeyframeNAL(payload []byte) bool {
	t := nalType(payload)
	return t == 5 || t == 7
}

// nalType 解析 H.264 RTP payload 的有效 NAL 型別（處理 FU-A 分片與 STAP-A 聚合）。
func nalType(payload []byte) byte {
	if len(payload) == 0 {
		return 0
	}
	t := payload[0] & 0x1F
	switch t {
	case 28, 29: // FU-A / FU-B 分片：原始型別在 FU header
		if len(payload) < 2 {
			return 0
		}
		return payload[1] & 0x1F
	case 24: // STAP-A 聚合：逐一檢查內含的 NAL，若有 IDR/SPS 即視為關鍵
		off := 1
		for off+2 <= len(payload) {
			size := int(payload[off])<<8 | int(payload[off+1])
			off += 2
			if off < len(payload) {
				it := payload[off] & 0x1F
				if it == 5 || it == 7 {
					return it
				}
			}
			off += size
		}
		return 0
	default:
		return t
	}
}
