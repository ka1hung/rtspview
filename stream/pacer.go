package stream

import (
	"log"
	"sync"
	"time"

	"github.com/pion/rtp"
)

// pacer：回放「突發送出」特例的整流器。預設純直通（零延遲、零改變），
// 只有偵測到來源送得比片子本身快時才啟用，改為依 RTP timestamp 放行。
//
// 特例來源：部分 NVR 回放不是即時編碼，而是讀檔送出——實測（某廠 NVR，
// H.265）每個 GOP（約 1 秒畫面）在 ~60ms 內一口氣灌完，接著靜默 0.5~0.9 秒，
// 起播前 3 秒還會超前送 5 秒。直通照收照送時，瀏覽器 WebRTC 的 jitter buffer
// （為即時設計）會一秒畫面瞬間到、再空等一秒 → 快轉＋停格＝「回放嚴重卡頓」。
//
// 偵測（直通期間）：追蹤 lead＝片子經過時間−牆鐘經過時間，記最小值 minLead；
// lead−minLead > burstLead 即判定為突發來源。即時編碼的來源 lead 只會隨網路抖動
// 小幅漂移，不會觸發。timestamp 單次跳超過 maxAhead（換段/seek）與每 rebase 週期
// 會重設基準，避免跳號與 32 位元 timestamp 繞回誤判。判定後鎖定直到 stream 結束
// （重連的 NVR 一樣會突發，從新連線第一格就整流）。
//
// 整流規則（彈性時間軸，絕不比片子快）：
//   - 錨點（牆鐘 ↔ timestamp）；due = 錨 + Δts/clockRate。啟用瞬間錨在偵測基準，
//     讓已超前的部分自然等回正確節奏，不另外起跳。
//   - 遲到超過 lateTol（來源慢了/卡了）→ 以此封包重新定錨立即送出，不追趕突發。
//   - 超前超過 maxAhead（timestamp 跳號/換段）→ 重新定錨，不讓畫面停格等待。
//   - 佇列滿則 push 阻塞（反壓到 RTSP 讀取 → TCP → NVR 自然降速），不丟封包。
type pacer struct {
	name      string
	clockRate float64
	burstLead time.Duration
	rebase    time.Duration
	lateTol   time.Duration
	maxAhead  time.Duration
	maxQueue  int
	out       func(*rtp.Packet)

	mu     sync.Mutex
	cond   *sync.Cond
	q      []*rtp.Packet
	active bool // 已判定為突發來源（鎖定）
	closed bool

	// 整流錨點（mu 保護）
	anchored   bool
	anchorWall time.Time
	anchorTS   uint32

	// 直通期間的偵測狀態（mu 保護）
	detInit bool
	detWall time.Time
	detTS   uint32
	lastTS  uint32
	minLead time.Duration
}

func newPacer(name string, out func(*rtp.Packet)) *pacer {
	p := &pacer{
		name:      name,
		clockRate: 90000, // H.264 / H.265 視訊固定 90kHz
		burstLead: 300 * time.Millisecond,
		rebase:    time.Minute,
		lateTol:   80 * time.Millisecond,
		maxAhead:  2 * time.Second,
		maxQueue:  16384,
		out:       out,
	}
	p.cond = sync.NewCond(&p.mu)
	return p
}

// tsDur 把 timestamp 差（有號）換成時間長度。
func (p *pacer) tsDur(d uint32) time.Duration {
	return time.Duration(float64(int32(d)) / p.clockRate * float64(time.Second))
}

// isActive 回報是否已判定為突發來源而啟用整流（UI 顯示用）。
func (p *pacer) isActive() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.active
}

// push 由 producer 呼叫。未啟用時直接送出（同步、零延遲）並做偵測；
// 啟用後排入佇列交給 run 放行，佇列滿時阻塞直到有空間或 pacer 關閉。
func (p *pacer) push(pkt *rtp.Packet) {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return
	}
	if !p.active && !p.detect(pkt, time.Now()) {
		p.mu.Unlock()
		p.out(pkt) // 直通：佇列必為空，順序不會亂
		return
	}
	for len(p.q) >= p.maxQueue && !p.closed {
		p.cond.Wait()
	}
	if !p.closed {
		p.q = append(p.q, pkt)
		p.cond.Broadcast()
	}
	p.mu.Unlock()
}

// detect 更新偵測狀態，回傳此封包起是否啟用整流（呼叫時持有 mu）。
func (p *pacer) detect(pkt *rtp.Packet, now time.Time) bool {
	if !p.detInit || now.Sub(p.detWall) > p.rebase || absDur(p.tsDur(pkt.Timestamp-p.lastTS)) > p.maxAhead {
		p.detInit = true
		p.detWall, p.detTS, p.lastTS, p.minLead = now, pkt.Timestamp, pkt.Timestamp, 0
		return false
	}
	p.lastTS = pkt.Timestamp
	lead := p.tsDur(pkt.Timestamp-p.detTS) - now.Sub(p.detWall)
	if lead < p.minLead {
		p.minLead = lead
	}
	if lead-p.minLead <= p.burstLead {
		return false
	}
	p.active = true
	// 錨在偵測基準：due(ts) = detWall + Δts − minLead，超前的部分自然等回節奏。
	p.anchored = true
	p.anchorWall, p.anchorTS = p.detWall.Add(-p.minLead), p.detTS
	log.Printf("rtspview %s: 偵測到回放來源突發送出（超前片子 %.1f 秒），啟用回放整流", p.name, (lead - p.minLead).Seconds())
	return true
}

func absDur(d time.Duration) time.Duration {
	if d < 0 {
		return -d
	}
	return d
}

// reset 清空佇列並要求重新定錨（每次來源重連前呼叫：新連線 timestamp 基準不同）。
// 已判定的突發特例保留（同一台 NVR 重連後一樣會突發）。
func (p *pacer) reset() {
	p.mu.Lock()
	p.q = nil
	p.anchored = false
	p.detInit = false
	p.cond.Broadcast()
	p.mu.Unlock()
}

// close 停止 run 並喚醒所有阻塞中的 push。
func (p *pacer) close() {
	p.mu.Lock()
	p.closed = true
	p.q = nil
	p.cond.Broadcast()
	p.mu.Unlock()
}

// run 放行迴圈，直到 close。睡眠切成小段，使 reset/close 能及時生效。
func (p *pacer) run() {
	const slice = 20 * time.Millisecond
	for {
		p.mu.Lock()
		for len(p.q) == 0 && !p.closed {
			p.cond.Wait()
		}
		if p.closed {
			p.mu.Unlock()
			return
		}
		pkt := p.q[0]
		now := time.Now()
		if !p.anchored {
			p.anchored = true
			p.anchorWall, p.anchorTS = now, pkt.Timestamp
		}
		wait := p.anchorWall.Add(p.tsDur(pkt.Timestamp - p.anchorTS)).Sub(now)
		if wait < -p.lateTol || wait > p.maxAhead {
			p.anchorWall, p.anchorTS = now, pkt.Timestamp
			wait = 0
		}
		if wait > 0 {
			p.mu.Unlock()
			if wait > slice {
				wait = slice
			}
			time.Sleep(wait)
			continue // 醒來重新檢查（可能已 reset/close）
		}
		// 錨點隨送出前移（時間軸不變），避免長時間回放 32 位元 timestamp 差值繞回。
		p.anchorWall, p.anchorTS = p.anchorWall.Add(p.tsDur(pkt.Timestamp-p.anchorTS)), pkt.Timestamp
		p.q[0] = nil
		p.q = p.q[1:]
		p.cond.Broadcast() // 喚醒等空間的 push
		p.mu.Unlock()
		p.out(pkt)
	}
}
