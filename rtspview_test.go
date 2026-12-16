package rtspview_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/ka1hung/rtspview"

	"github.com/gorilla/websocket"
	"github.com/pion/rtp"
	"github.com/pion/webrtc/v4"
)

// WS 用戶端與套件本身一致採 gorilla/websocket（deadline 制，無 context）。
//
// TestServeHandshake 以 pion 模擬瀏覽器，驗證 rtspview.Serve 的完整 offer/answer
// 交換、ICE/DTLS 連線可達 connected，且 producer→track 的 fan-out 媒體能送達。
// 不依賴實體 RTSP 來源（Build 回傳的死位址只用於編碼偵測退路 → 預設 H.264）。
func TestServeHandshake(t *testing.T) {
	rv := rtspview.New(rtspview.Options{})

	mux := http.NewServeMux()
	mux.HandleFunc("GET /ws", func(w http.ResponseWriter, r *http.Request) {
		rv.Serve(w, r, rtspview.Request{
			Key:   "live/cam1",
			Tag:   "cam1",
			Mode:  rtspview.ModeLive,
			Build: func(time.Time) (string, error) { return "rtsp://127.0.0.1:1/none", nil },
		})
	})
	ts := httptest.NewServer(mux)
	defer ts.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	wsURL := "ws" + strings.TrimPrefix(ts.URL, "http") + "/ws?src=cam1&mode=live"
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("ws dial: %v", err)
	}
	defer conn.Close()

	pc, err := webrtc.NewPeerConnection(webrtc.Configuration{})
	if err != nil {
		t.Fatalf("new pc: %v", err)
	}
	defer pc.Close()

	if _, err := pc.AddTransceiverFromKind(webrtc.RTPCodecTypeVideo,
		webrtc.RTPTransceiverInit{Direction: webrtc.RTPTransceiverDirectionRecvonly}); err != nil {
		t.Fatalf("add transceiver: %v", err)
	}

	gotTrack := make(chan struct{}, 1)
	pc.OnTrack(func(*webrtc.TrackRemote, *webrtc.RTPReceiver) {
		select {
		case gotTrack <- struct{}{}:
		default:
		}
	})
	connected := make(chan struct{}, 1)
	pc.OnConnectionStateChange(func(s webrtc.PeerConnectionState) {
		if s == webrtc.PeerConnectionStateConnected {
			select {
			case connected <- struct{}{}:
			default:
			}
		}
	})

	offer, err := pc.CreateOffer(nil)
	if err != nil {
		t.Fatalf("create offer: %v", err)
	}
	gather := webrtc.GatheringCompletePromise(pc)
	if err := pc.SetLocalDescription(offer); err != nil {
		t.Fatalf("set local: %v", err)
	}
	<-gather

	out, _ := json.Marshal(map[string]string{"type": "offer", "sdp": pc.LocalDescription().SDP})
	if err := conn.WriteMessage(websocket.TextMessage, out); err != nil {
		t.Fatalf("ws write offer: %v", err)
	}

	_ = conn.SetReadDeadline(time.Now().Add(15 * time.Second))
	_, data, err := conn.ReadMessage()
	if err != nil {
		t.Fatalf("ws read answer: %v", err)
	}
	var ans struct{ Type, SDP, Error string }
	if err := json.Unmarshal(data, &ans); err != nil {
		t.Fatalf("unmarshal answer: %v", err)
	}
	if ans.Type != "answer" {
		t.Fatalf("預期 answer，收到 type=%q error=%q", ans.Type, ans.Error)
	}

	if err := pc.SetRemoteDescription(webrtc.SessionDescription{
		Type: webrtc.SDPTypeAnswer, SDP: ans.SDP,
	}); err != nil {
		t.Fatalf("set remote: %v", err)
	}

	select {
	case <-connected:
	case <-ctx.Done():
		t.Fatalf("PeerConnection 未在時限內 connected（state=%s）", pc.ConnectionState())
	}

	// RTSP 來源在測試中是死的，改直接灌合成 RTP 到共用 track，驗證 fan-out 路徑通暢。
	strm, ok := rv.Registry().Get("live/cam1")
	if !ok {
		t.Fatal("registry 中找不到 live/cam1 stream")
	}
	go func() {
		ticker := time.NewTicker(20 * time.Millisecond)
		defer ticker.Stop()
		var seq uint16
		var ts32 uint32
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				seq++
				ts32 += 3000
				strm.Broadcast(&rtp.Packet{
					Header: rtp.Header{
						Version: 2, Marker: true, PayloadType: 102,
						SequenceNumber: seq, Timestamp: ts32, SSRC: 0x1234,
					},
					Payload: []byte{0x00, 0x00, 0x01, 0x65, 0x88}, // 假 NAL
				})
			}
		}
	}()

	select {
	case <-gotTrack:
	case <-time.After(5 * time.Second):
		t.Errorf("未收到 video track（fan-out 媒體未送達）")
	}
}
