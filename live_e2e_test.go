package rtspview

// 現場連線端到端實測（拋棄式診斷用，平常自動跳過）：
//
//	RTSPDIAG_URL="rtsp://user:pass@ip:port/path" go test -run TestLiveE2E -v -timeout 90s ./rtspview/
//
// 起一個真的 rtspview.Server（含 signal WS / PeerConnection / GOP 快取 / repacker
// 全鏈），再以 pion 無頭客戶端模擬瀏覽器：WS 信令 → offer(H.265 recvonly) →
// ICE/DTLS/SRTP → OnTrack 收 RTP → 標準解碼器解回 AU。
// 若這裡收到的 AU 完整可解，伺服器端全鏈無罪，問題就在瀏覽器解碼器本身。

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/bluenviron/gortsplib/v5/pkg/format"
	"github.com/gorilla/websocket"
	"github.com/pion/webrtc/v4"
)

func TestLiveE2E(t *testing.T) {
	url := os.Getenv("RTSPDIAG_URL")
	if url == "" {
		t.Skip("未設 RTSPDIAG_URL，跳過現場實測")
	}

	srv := New(Options{
		Logf: func(f string, a ...any) { t.Logf("[server] "+f, a...) },
	})

	hs := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		srv.Serve(w, r, Request{
			Key:   "e2e-test",
			Mode:  ModeLive,
			Codec: "h265",
			Build: func(time.Time) (string, error) { return url, nil },
		})
	}))
	defer hs.Close()

	// ---- pion 無頭「瀏覽器」：註冊 H.265 receive 能力（模擬 Chrome 136+ 的 offer）----
	me := &webrtc.MediaEngine{}
	if err := me.RegisterCodec(webrtc.RTPCodecParameters{
		RTPCodecCapability: webrtc.RTPCodecCapability{
			MimeType: webrtc.MimeTypeH265, ClockRate: 90000,
		},
		PayloadType: 116,
	}, webrtc.RTPCodecTypeVideo); err != nil {
		t.Fatalf("RegisterCodec: %v", err)
	}
	api := webrtc.NewAPI(webrtc.WithMediaEngine(me))
	pc, err := api.NewPeerConnection(webrtc.Configuration{})
	if err != nil {
		t.Fatalf("NewPeerConnection: %v", err)
	}
	defer pc.Close()
	if _, err := pc.AddTransceiverFromKind(webrtc.RTPCodecTypeVideo,
		webrtc.RTPTransceiverInit{Direction: webrtc.RTPTransceiverDirectionRecvonly}); err != nil {
		t.Fatalf("AddTransceiver: %v", err)
	}

	type auInfo struct {
		ts    uint32
		types []byte
		sizes []int
	}
	aus := make(chan auInfo, 256)
	pkts := make(chan int, 4096)
	pc.OnTrack(func(track *webrtc.TrackRemote, _ *webrtc.RTPReceiver) {
		t.Logf("[client] OnTrack: %s pt=%d", track.Codec().MimeType, track.PayloadType())
		h265 := &format.H265{PayloadTyp: 96}
		dec, err := h265.CreateDecoder()
		if err != nil {
			t.Errorf("CreateDecoder: %v", err)
			return
		}
		for {
			pkt, _, err := track.ReadRTP()
			if err != nil {
				return
			}
			pkts <- len(pkt.Payload)
			au, err := dec.Decode(pkt)
			if err != nil {
				continue
			}
			info := auInfo{ts: pkt.Timestamp}
			for _, n := range au {
				info.types = append(info.types, (n[0]>>1)&0x3F)
				info.sizes = append(info.sizes, len(n))
			}
			select {
			case aus <- info:
			default:
			}
		}
	})
	connState := make(chan webrtc.PeerConnectionState, 8)
	pc.OnConnectionStateChange(func(s webrtc.PeerConnectionState) { connState <- s })

	// ---- WS 信令（模擬前端 CameraStream 的流程）----
	wsURL := "ws" + strings.TrimPrefix(hs.URL, "http")
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("ws dial: %v", err)
	}
	defer conn.Close()

	offer, err := pc.CreateOffer(nil)
	if err != nil {
		t.Fatalf("CreateOffer: %v", err)
	}
	gather := webrtc.GatheringCompletePromise(pc)
	if err := pc.SetLocalDescription(offer); err != nil {
		t.Fatalf("SetLocalDescription: %v", err)
	}
	<-gather
	if err := conn.WriteJSON(map[string]string{"type": "offer", "sdp": pc.LocalDescription().SDP}); err != nil {
		t.Fatalf("送 offer: %v", err)
	}

	var ans struct {
		Type  string `json:"type"`
		SDP   string `json:"sdp"`
		Error string `json:"error"`
	}
	_ = conn.SetReadDeadline(time.Now().Add(20 * time.Second))
	if _, data, err := conn.ReadMessage(); err != nil {
		t.Fatalf("等 answer: %v", err)
	} else if err := json.Unmarshal(data, &ans); err != nil {
		t.Fatalf("answer 解析: %v", err)
	}
	if ans.Type != "answer" {
		t.Fatalf("預期 answer，收到 %s（error=%s）", ans.Type, ans.Error)
	}
	t.Logf("[client] answer SDP:\n%s", ans.SDP)
	if err := pc.SetRemoteDescription(webrtc.SessionDescription{Type: webrtc.SDPTypeAnswer, SDP: ans.SDP}); err != nil {
		t.Fatalf("SetRemoteDescription: %v", err)
	}

	// WS 心跳由 gorilla 自動回 Pong（預設 handler），這裡只要別讓 read deadline 到期
	go func() {
		_ = conn.SetReadDeadline(time.Time{})
		for {
			if _, _, err := conn.ReadMessage(); err != nil {
				return
			}
		}
	}()

	// ---- 收流 10 秒統計 ----
	deadline := time.After(15 * time.Second)
	var pktCount, byteCount, auCount, kfCount int
	firstKF := false
	for {
		select {
		case s := <-connState:
			t.Logf("[client] pc %s", s)
			if s == webrtc.PeerConnectionStateFailed {
				t.Fatal("PeerConnection failed")
			}
		case n := <-pkts:
			pktCount++
			byteCount += n
		case info := <-aus:
			auCount++
			isKF := false
			for _, ty := range info.types {
				if ty >= 16 && ty <= 21 {
					isKF = true
				}
			}
			if isKF {
				kfCount++
				if !firstKF {
					firstKF = true
					t.Logf("[client] 首個關鍵幀 AU ts=%d types=%v sizes=%v", info.ts, info.types, info.sizes)
				}
			}
		case <-deadline:
			t.Logf("★ 15 秒收流結果：RTP %d 包 %.1f KB、AU %d 個、關鍵幀 %d 個",
				pktCount, float64(byteCount)/1024, auCount, kfCount)
			if pktCount == 0 {
				t.Fatal("WebRTC 通了但完全沒收到 RTP——問題在伺服器送流/StartConsumer 層")
			}
			if auCount == 0 {
				t.Fatal("收到 RTP 但解不回任何 AU——瀏覽器也會遇到同樣狀況")
			}
			if kfCount == 0 {
				t.Fatal("收到 AU 但沒有關鍵幀——瀏覽器永遠無法起始解碼（黑畫面）")
			}
			fmt.Println("結論：伺服器端到 WebRTC 收流全鏈正常，收到的流可解——問題在瀏覽器解碼層")
			return
		}
	}
}
