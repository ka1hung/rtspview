package rtspview

import (
	"embed"
	"io/fs"
	"net/http"
)

//go:embed web/player.html web/rtspview.js
var webFS embed.FS

// PlayerHTML 回傳內建的最小播放頁（player.html）原始位元組，方便呼叫端自行
// 以任意路由送出。頁面以查詢參數設定來源與模式，並載入同目錄的 rtspview.js：
//
//	src=cam1&mode=live
//	src=cam1&mode=playback&start=2026-06-24T10:00:00&preload=5
//	可選：ws=（訊號端點，預設 /rtspview/ws）、ice=（ICE 端點，預設 /rtspview/ice）、
//	     muted=0、controls=1、fit=cover、token=…
func PlayerHTML() []byte {
	b, _ := webFS.ReadFile("web/player.html")
	return b
}

// ClientJS 回傳內建瀏覽器用戶端函式庫（rtspview.js）原始位元組，方便嵌入自家頁面。
func ClientJS() []byte {
	b, _ := webFS.ReadFile("web/rtspview.js")
	return b
}

// AssetsHandler 回傳服務內建前端檔的 http.Handler（player.html 與 rtspview.js）。
// 掛在任一前綴皆可，例如 mux.Handle("/player/", http.StripPrefix("/player/", rv.AssetsHandler()))，
// 之後即可開啟 /player/player.html?src=cam1&mode=live 觀看。
func (s *Server) AssetsHandler() http.Handler {
	sub, _ := fs.Sub(webFS, "web")
	return http.FileServer(http.FS(sub))
}
