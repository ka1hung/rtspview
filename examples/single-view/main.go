// Command single-view 是 rtspview 套件的最小整合範例：把一支 RTSP 來源以
// WebRTC 直通到瀏覽器，支援即時（live）與回放（playback）單畫面。
//
// 執行：
//
//	go run ./examples/single-view -live "rtsp://user:pass@192.168.1.10:554/stream1"
//
// 然後開啟：
//
//	即時：  http://localhost:8080/player.html?src=cam&mode=live
//	回放：  http://localhost:8080/player.html?src=cam&mode=playback&start=2026-06-24T10:00:00&preload=5
//	        （需另以 -playback 指定含時間 token 的回放 URL 模板）
//
// 回放 URL 模板支援時間 token（以本地時間替換）：
//
//	%Y 年  %m 月  %d 日  %H 時  %M 分  %S 秒
//	例：rtsp://user:pass@host:554/playback?start=%Y%m%d%H%M%S
package main

import (
	"flag"
	"fmt"
	"log"
	"net/http"
	"strings"
	"time"

	"github.com/ka1hung/rtspview"

	"github.com/pion/webrtc/v4"
)

func main() {
	addr := flag.String("addr", ":8080", "HTTP 監聽位址")
	liveURL := flag.String("live", "", "即時 RTSP URL（必填）")
	playbackURL := flag.String("playback", "", "回放 RTSP URL 模板（含 %Y%m%d%H%M%S 時間 token，選填）")
	stun := flag.String("stun", "", "STUN 伺服器（如 stun:stun.l.google.com:19302；純內網可留空）")
	flag.Parse()

	if *liveURL == "" {
		log.Fatal("請以 -live 指定即時 RTSP URL")
	}

	// 建立 rtspview.Server。純內網不需 ICE；要穿透 NAT 時設 -stun。
	var iceServers []webrtc.ICEServer
	if *stun != "" {
		iceServers = []webrtc.ICEServer{{URLs: []string{*stun}}}
	}
	rv := rtspview.New(rtspview.Options{
		ICEServers: iceServers,
		Logf:       log.Printf,
	})

	mux := http.NewServeMux()

	// 1) WebRTC 訊號端點：解析查詢參數 → 組 Request → 交給 rtspview。
	mux.HandleFunc("GET /rtspview/ws", func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		src := q.Get("src")
		mode := q.Get("mode")
		if mode == "" {
			mode = "live"
		}

		switch mode {
		case "live":
			rv.Serve(w, r, rtspview.Request{
				Key:   "live/" + src,
				Tag:   src,
				Mode:  rtspview.ModeLive,
				Build: func(time.Time) (string, error) { return *liveURL, nil },
			})

		case "playback":
			if *playbackURL == "" {
				http.Error(w, "未設定回放來源（-playback）", http.StatusBadRequest)
				return
			}
			start, err := parseStart(q.Get("start"))
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			preload := 5
			if p := q.Get("preload"); p != "" {
				fmt.Sscanf(p, "%d", &preload)
			}
			seek := start.Add(-time.Duration(preload) * time.Second)
			rv.Serve(w, r, rtspview.Request{
				Key:   fmt.Sprintf("playback/%s/%d", src, start.UnixNano()),
				Tag:   src,
				Mode:  rtspview.ModePlayback,
				Seek:  seek,
				Build: func(t time.Time) (string, error) { return fillTime(*playbackURL, t), nil },
			})

		default:
			http.Error(w, "未知 mode", http.StatusBadRequest)
		}
	})

	// 2) ICE 設定端點（瀏覽器用戶端 fetch /rtspview/ice）。
	mux.HandleFunc("GET /rtspview/ice", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if *stun != "" {
			fmt.Fprintf(w, `{"iceServers":[{"urls":["%s"]}]}`, *stun)
		} else {
			fmt.Fprint(w, `{"iceServers":[]}`)
		}
	})

	// 3) 內建播放頁與用戶端 JS（player.html 載入同目錄 rtspview.js）。
	mux.Handle("/", rv.AssetsHandler())

	log.Printf("single-view 範例啟動，監聽 %s", *addr)
	log.Printf("  即時：http://localhost%s/player.html?src=cam&mode=live", *addr)
	if *playbackURL != "" {
		log.Printf("  回放：http://localhost%s/player.html?src=cam&mode=playback&start=2026-06-24T10:00:00", *addr)
	}
	if err := http.ListenAndServe(*addr, mux); err != nil {
		log.Fatal(err)
	}
}

// parseStart 解析回放起始時間：先試 RFC3339，再試本地牆鐘格式。
func parseStart(s string) (time.Time, error) {
	if s == "" {
		return time.Now(), nil
	}
	if t, err := time.Parse(time.RFC3339, s); err == nil {
		return t, nil
	}
	for _, layout := range []string{"2006-01-02T15:04:05", "2006-01-02T15:04", "2006-01-02 15:04:05"} {
		if t, err := time.ParseInLocation(layout, s, time.Local); err == nil {
			return t, nil
		}
	}
	return time.Time{}, fmt.Errorf("無法解析時間 %q", s)
}

// fillTime 把回放模板的時間 token 以 t（本地時間）替換。
func fillTime(tmpl string, t time.Time) string {
	return strings.NewReplacer(
		"%Y", fmt.Sprintf("%04d", t.Year()),
		"%m", fmt.Sprintf("%02d", int(t.Month())),
		"%d", fmt.Sprintf("%02d", t.Day()),
		"%H", fmt.Sprintf("%02d", t.Hour()),
		"%M", fmt.Sprintf("%02d", t.Minute()),
		"%S", fmt.Sprintf("%02d", t.Second()),
	).Replace(tmpl)
}
