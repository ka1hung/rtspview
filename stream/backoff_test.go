package stream

import (
	"testing"
	"time"
)

func TestBackoffSequence(t *testing.T) {
	b := newBackoff()
	want := []time.Duration{
		1 * time.Second,
		2 * time.Second,
		4 * time.Second,
		8 * time.Second,
		16 * time.Second,
		30 * time.Second, // 32 被夾到上限 30
		30 * time.Second, // 維持上限
	}
	for i, w := range want {
		if got := b.next(); got != w {
			t.Errorf("第 %d 次 next()=%s, 預期 %s", i+1, got, w)
		}
	}
}

func TestBackoffReset(t *testing.T) {
	b := newBackoff()
	b.next() // 1s
	b.next() // 2s
	b.reset()
	if got := b.next(); got != 1*time.Second {
		t.Errorf("reset 後 next()=%s, 預期 1s", got)
	}
}
