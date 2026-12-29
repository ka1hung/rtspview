package producer

import (
	"context"
	"errors"
	"strings"
	"testing"
)

// 網址解析失敗的錯誤會進日誌，不可帶出帳號密碼（net/url 的原始錯誤會附上網址原文）。
func TestInvalidURLErrorHidesCredentials(t *testing.T) {
	for _, raw := range []string{
		"rtsp://demouser:SECRET%zz@127.0.0.1:1/x",
		"rtsp://demouser:SECRET#tail@127.0.0.1:1/x",
		"rtsp://demouser:SECRET?tail@127.0.0.1:1/x",
		"rtsp://demouser:SECRET/tail@127.0.0.1:1/x",
		"rtsp://demouser:SECRET@127.0.0.1:port/x",
		"http://demouser:SECRET@127.0.0.1:1/x",
	} {
		_, _, probeErr := Probe(raw)
		for name, err := range map[string]error{
			"Run":   (&RTSP{URL: raw}).Run(context.Background()),
			"Probe": probeErr,
		} {
			if !errors.Is(err, ErrInvalidURL) {
				t.Errorf("%s(%q)：預期 ErrInvalidURL，實得 %v", name, raw, err)
				continue
			}
			for _, s := range []string{"demouser", "SECRET", "tail", "127.0.0.1"} {
				if strings.Contains(err.Error(), s) {
					t.Errorf("%s(%q)：錯誤訊息洩漏了 %q：%v", name, raw, s, err)
				}
			}
		}
	}
}
