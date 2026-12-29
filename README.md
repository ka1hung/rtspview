# rtspview

把「RTSP → WebRTC 單畫面直通」包裝成可重用的 Go 元件。給定一支 RTSP 來源
（即時固定 URL，或回放依時間組裝），即可透過 WebSocket 與瀏覽器完成 WebRTC
訊號交換，把視訊 RTP **零轉碼**直通給觀看者。

原本分別放在 camrtc 與 mbController 兩個專案內，現抽成獨立套件共用；已在實戰中處理過
H.265 相容、長 GOP 秒開、含壞軌攝影機、斷線回收、各家 NVR 違規打包等問題。

## 特性

- **零轉碼直通**：H.264 / H.265 皆原樣轉送 RTP，CPU 幾乎零負擔（H.265 需
  Chrome 136+ / Safari 18+）。
- **GOP 快取秒開**：新觀看者連上即從最近的關鍵影格重播，免等攝影機下一個
  I-frame（H.264/H.265 皆支援）。
- **Live 共用**：同一 `Key` 的多個觀看者共用一條 RTSP 拉流（fan-out），N 人看
  一支攝影機只佔一條上行。
- **Playback 獨立續播**：每個回放 session 各自一條，重連時自動往前續播不回跳。
- **韌性**：強制 RTSP over TCP、含壞軌 SDP 自動清理、指數退避重連、WS 心跳偵
  測死連線並回收資源（避免 RTSP 連線洩漏）。
- **固定 UDP 埠（選用）**：`Options.UDPPort` 讓所有 PeerConnection 的影音共用一個
  UDP 埠，防火牆只需放行單一埠（隨機臨時埠在 Windows 上極難放行）；
  共用 socket 包了一層錯誤吸收，單一觀看者離線引發的 ICMP 錯誤不會把全系統影像打死。
- **指定編碼（選用）**：`Request.Codec` 可固定 `h264` / `h265`。偏測失敗時的「猜」
  代價很高——猜錯會讓這台攝影機**永久播不出來**，現場已知編碼就直接指定。
- **設定變更即時生效**：`Server.DropCam(camid)` 拆掉該攝影機目前的串流並通知觀看者
  收線；不這麼做的話，只要還有一個人在看，舊的來源 URL / 帳密就會一直沿用下去。
- **H.264 profile 對齊**：依來源 SPS 推導 profile-level-id 宣告（Baseline / Main /
  High）。直通不轉碼，宣告錯 profile 會連得上卻解不出畫面。
- **來源分片修正**：來源未依 MTU 分片（部分 NVR 把參數集自成一幀）時自動重新打包，
  零轉碼只重新分片；這類來源過去會直接黑畫面。
- **違規打包修正**：Annex-B 位元流原樣塞進 RTP（F4）時改走位元流重組；起始/結束位元
  同設的單包 FU（F5）解碼前剝皮還原，避免關鍵影格被整顆丟掉。
- **回放整流**：部分 NVR 回放是讀檔後以 GOP 為單位突發灌流，偵測到時自動依 RTP
  timestamp 攤平節奏再送出，避免瀏覽器快轉加停格（`Snapshot.Paced` 可看是否啟用）。
- **不綁框架**：不涉及攝影機管理、帳密、權限、頁面路由——這些由你決定，
  透過一個 `Build` 回呼把「要播哪支 RTSP」交回你組裝。

## 安裝

```bash
go get github.com/ka1hung/rtspview@v0.1.1
```

```go
import "github.com/ka1hung/rtspview"
```

> 本地同時改套件與主程式時，可在主程式 go.mod 加
> `replace github.com/ka1hung/rtspview => ../rtspview`，改完再發版。

## 快速開始

最小可跑的伺服器：一支即時攝影機，純內網（不需 STUN/TURN）。

```go
package main

import (
	"log"
	"net/http"
	"time"

	"github.com/ka1hung/rtspview"
)

func main() {
	rv := rtspview.New(rtspview.Options{Logf: log.Printf})

	mux := http.NewServeMux()

	// WebRTC 訊號端點：把請求轉成 rtspview.Request 後交給 Serve。
	mux.HandleFunc("GET /rtspview/ws", func(w http.ResponseWriter, r *http.Request) {
		src := r.URL.Query().Get("src")
		rv.Serve(w, r, rtspview.Request{
			Key:   "live/" + src,
			Tag:   src,
			Mode:  rtspview.ModeLive,
			Build: func(time.Time) (string, error) {
				return "rtsp://user:pass@192.168.1.10:554/stream1", nil
			},
		})
	})

	// 內建播放頁 + 用戶端 JS。
	mux.Handle("/", rv.AssetsHandler())

	log.Fatal(http.ListenAndServe(":8080", mux))
}
```

開啟瀏覽器：

```
http://localhost:8080/player.html?src=cam&mode=live
```

## 核心觀念：Request

每次觀看請求都對應一個 `Request`。你負責把自家的查詢參數/權限轉成它：

```go
type Request struct {
	Key   string  // stream 識別鍵（決定是否共用拉流）
	Tag   string  // 分組識別（如攝影機 id），記入 Streams() 摘要；留空＝沿用 Key
	Mode  Mode    // ModeLive 或 ModePlayback
	Seek  time.Time // 回放起始時間（Live 忽略）
	Build func(seek time.Time) (string, error) // 回傳該時間對應的 RTSP URL
}
```

### Live（即時、多人共用）

- `Key` 用攝影機固定鍵（如 `"live/cam1"`），**同 Key 的觀看者共用同一條拉流**。
- `Build` 忽略 `seek`，回傳固定的即時 URL。

```go
rv.Serve(w, r, rtspview.Request{
	Key:   "live/cam1",
	Tag:   "cam1",
	Mode:  rtspview.ModeLive,
	Build: func(time.Time) (string, error) { return liveURL, nil },
})
```

### Playback（回放、各自獨立）

- `Key` 用**唯一鍵**（含 session id），各觀看者互不干擾。
- `Seek` 為起播時間；`Build` 依時間組裝回放 URL（替換 NVR 的時間參數）。
- 重連時套件會把 `seek` 自動往前推進已過的牆鐘時間 → 續播而非回跳。

```go
start, _ := time.Parse("2006-01-02T15:04:05", r.URL.Query().Get("start"))
seek := start.Add(-5 * time.Second) // preload：往前墊 5 秒
rv.Serve(w, r, rtspview.Request{
	Key:   fmt.Sprintf("playback/cam1/%d", start.UnixNano()),
	Tag:   "cam1",
	Mode:  rtspview.ModePlayback,
	Seek:  seek,
	Build: func(t time.Time) (string, error) {
		// 把 t 套進你的 NVR 回放 URL 模板（時間格式依 NVR 而定）
		return fmt.Sprintf("rtsp://user:pass@host:554/playback?start=%s",
			t.Format("20060102T150405")), nil
	},
})
```

## Options

| 欄位 | 說明 | 預設 |
|------|------|------|
| `Registry` | 共用的 stream 登錄表；傳入既有的可與其他元件共享狀態 | 自動建立 |
| `ICEServers` / `ICEServersFunc` | STUN/TURN（靜態 / 每次連線動態）；純內網留空 | 無（僅 host 候選） |
| `AllowOrigins` / `AllowOriginsFunc` | 允許的 WS 來源 host 樣式（同源永遠允許）；含 `"*"` 放行任意 | 僅同源 |
| `ICEGatherTimeout` | ICE 候選收集上限（內網秒開的關鍵） | 2s |
| `GOPPackets` | 每條 stream 的關鍵影格快取上限（封包數） | 8192 |
| `Logf` | 日誌輸出 | `log.Printf` |

## 瀏覽器播放端

套件內建兩個前端檔（embed），由 `AssetsHandler()` 服務：

- **`player.html`** — 最小播放頁，以查詢參數設定來源與模式。
- **`rtspview.js`** — 用戶端函式庫，自動重連、ICE 收集逾時上限。

### 內建播放頁參數

```
/player.html?src=cam1&mode=live
/player.html?src=cam1&mode=playback&start=2026-06-24T10:00:00&preload=5
```

可選參數：`ws=`（訊號端點，預設 `/rtspview/ws`）、`ice=`（ICE 端點，預設
`/rtspview/ice`）、`muted=0`、`controls=1`、`fit=cover`、`token=…`。

### 嵌入自家頁面

```html
<video id="v" autoplay muted playsinline></video>
<script src="/rtspview.js"></script>
<script>
  RtspView.connect({
    video: document.getElementById('v'),
    wsURL: `wss://${location.host}/rtspview/ws?src=cam1&mode=live`,
    iceURL: '/rtspview/ice',          // 或 iceServers: [{urls:'stun:...'}]
    onStatus: (t) => console.log(t),  // 空字串＝已開始播放
  });
</script>
```

也可用 `rtspview.PlayerHTML()` / `rtspview.ClientJS()` 取原始位元組，自行送出。

## 自訂用戶端（訊號協定）

若不用內建 JS，協定很簡單——瀏覽器送 offer、伺服器回 answer（非 trickle，
單一 WS 訊息來回）：

1. 瀏覽器連 `GET /rtspview/ws?src=…&mode=…`（升級為 WebSocket）。
2. 瀏覽器 `createOffer()` → `setLocalDescription` → 等 ICE 收集完成 → 送：
   `{"type":"offer","sdp":"..."}`
3. 伺服器回 `{"type":"answer","sdp":"..."}`（或 `{"type":"error","error":"..."}`）。
4. 瀏覽器 `setRemoteDescription(answer)`，連線建立後即收到視訊 track。

WS 連線中斷即代表 session 結束（伺服器會回收對應的 RTSP 拉流）。

## 執行範例

```bash
go run ./examples/single-view -live "rtsp://user:pass@192.168.1.10:554/stream1"
# 回放：另加 -playback "rtsp://user:pass@host:554/playback?start=%Y%m%d%H%M%S"
# NAT 穿透：另加 -stun "stun:stun.l.google.com:19302"
```

開啟 `http://localhost:8080/player.html?src=cam&mode=live`。

## 注意事項

- **帳密含特殊符號**：`%`、`#`、`/`、`?` 等字元須先做 URL 編碼；建議用 `url.UserPassword(帳號, 密碼)`
  組網址，會自動處理。網址解析失敗時回 `producer.ErrInvalidURL`，訊息不含網址內容。
- **H.265**：瀏覽器需 Chrome 136+ / Safari 18+；伺服器端零轉碼直通，不需 ffmpeg。
- **長 GOP**：快取會容納一個完整 GOP；建議在攝影機端把 I-frame 間隔設為 1～2s，
  兼顧記憶體與秒開。
- **僅視訊**：目前直通視訊軌（H.264/H.265）；音訊與 MJPEG 等不支援直通。
- **資源回收**：每個 WS 連線對應一次 `Serve`；連線結束（含分頁崩潰、休眠，由
  心跳偵測）即自動回收 PeerConnection 與（無人共看時）RTSP 拉流。

## 授權

[MIT](LICENSE)
