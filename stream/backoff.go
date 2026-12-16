package stream

import "time"

// backoff 為指數退避（對應計畫書 5.5 來源端重連）：1s → 2s → 4s … 上限 30s。
type backoff struct {
	cur time.Duration
}

const (
	backoffInitial = 1 * time.Second
	backoffMax     = 30 * time.Second
)

func newBackoff() *backoff { return &backoff{} }

// next 回傳本次重連應等待的時間，並將下次間隔加倍（上限 backoffMax）。
func (b *backoff) next() time.Duration {
	if b.cur == 0 {
		b.cur = backoffInitial
		return b.cur
	}
	b.cur *= 2
	if b.cur > backoffMax {
		b.cur = backoffMax
	}
	return b.cur
}

// reset 在成功連線後將退避歸零（下次從 initial 起算）。
func (b *backoff) reset() { b.cur = 0 }

// timer 回傳對應時長的計時器 channel（包一層便於測試替換）。
func (b *backoff) timer(d time.Duration) <-chan time.Time {
	return time.After(d)
}
