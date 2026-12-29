package producer

import (
	"errors"

	"github.com/bluenviron/gortsplib/v5/pkg/base"
)

// ErrInvalidURL 表示 RTSP 網址無法解析。
//
// 刻意不附上原始錯誤：net/url 的錯誤訊息會帶出網址原文，其中含攝影機帳密，
// 而這個錯誤會被寫進日誌。
var ErrInvalidURL = errors.New("rtsp 網址格式不正確（帳號密碼含特殊符號時須先做 URL 編碼）")

// parseURL 解析 RTSP 網址；失敗時只回 ErrInvalidURL，不洩漏網址內容。
func parseURL(raw string) (*base.URL, error) {
	u, err := base.ParseURL(raw)
	if err != nil {
		return nil, ErrInvalidURL
	}
	return u, nil
}
