package producer

import (
	"bytes"
	"io"
	"net"
	"strconv"
	"testing"
	"time"

	"github.com/bluenviron/gortsplib/v5/pkg/description"
	"github.com/bluenviron/gortsplib/v5/pkg/format"
	"github.com/bluenviron/gortsplib/v5/pkg/sdp"
)

// 取自真實攝影機（Vivotek H.265）：視訊軌在 m= 行多列一個未定義的幽靈 PT 96
// （只定義了 98=H265），且帶兩條 ONVIF/廠商 metadata application 軌。
// gortsplib 因幽靈 PT 96「clock rate not found」而整份拒收。
const sdpGoodAndBad = "v=0\r\n" +
	"o=RTSP 831620567 334415948 IN IP4 0.0.0.0\r\n" +
	"s=RTSP server\r\n" +
	"c=IN IP4 0.0.0.0\r\n" +
	"t=0 0\r\n" +
	"a=control:*\r\n" +
	"a=range:npt=0-\r\n" +
	"m=video 0 RTP/AVP 98 96\r\n" +
	"a=control:trackID=1\r\n" +
	"b=AS:0\r\n" +
	"a=rtpmap:98 H265/90000\r\n" +
	"a=fmtp:98 profile-id=1; sprop-vps=QAEMAf//AUAAAAMAAAMAAAMAAAMAlqwJ; sprop-sps=QgEBAUAAAAMAAAMAAAMAAAMAlqADwIAWhY2uSTJLubgICAggAAB9IAAOqcE=;sprop-pps=RAHAdrAzJA==\r\n" +
	"m=application 0 RTP/AVP 107\r\n" +
	"a=control:trackID=3\r\n" +
	"a=rtpmap:107 vnd.onvif.metadata/90000\r\n" +
	"m=application 0 RTP/AVP 108\r\n" +
	"a=control:trackID=4\r\n" +
	"a=rtpmap:108 vnd.vivotek.metj/90000\r\n"

// 僅一條合規 H.264 視訊軌（cleanSDP 不應更動）。
const sdpGoodOnly = "v=0\r\n" +
	"o=- 0 0 IN IP4 127.0.0.1\r\n" +
	"s=Session\r\n" +
	"c=IN IP4 0.0.0.0\r\n" +
	"t=0 0\r\n" +
	"m=video 0 RTP/AVP 96\r\n" +
	"a=rtpmap:96 H264/90000\r\n" +
	"a=control:trackID=0\r\n"

// rtspResponse 以指定 SDP body 組出一則 DESCRIBE 200 回應。
func rtspResponse(sdpBody string) []byte {
	return []byte("RTSP/1.0 200 OK\r\n" +
		"CSeq: 2\r\n" +
		"Content-Type: application/sdp\r\n" +
		"Content-Length: " + strconv.Itoa(len(sdpBody)) + "\r\n" +
		"\r\n" +
		sdpBody)
}

// gortsplib 對原始壞 SDP 應整份拒收（前提驗證：確認測試資料真的會觸發問題）。
func TestRejectsBadSDP_Baseline(t *testing.T) {
	var ssd sdp.SessionDescription
	if err := ssd.Unmarshal([]byte(sdpGoodAndBad)); err != nil {
		t.Fatalf("結構解析不應失敗: %v", err)
	}
	var desc description.Session
	if err := desc.Unmarshal(&ssd); err == nil {
		t.Fatal("預期壞 SDP 被 gortsplib 拒收，但卻通過了")
	}
}

func TestCleanSDP_FixesPhantomPayloadType(t *testing.T) {
	out := cleanSDP([]byte(sdpGoodAndBad))
	if len(out) == len(sdpGoodAndBad) {
		t.Fatal("cleanSDP 未變動 body（應剔除幽靈 PT）")
	}
	var ssd sdp.SessionDescription
	if err := ssd.Unmarshal(out); err != nil {
		t.Fatalf("清理後 SDP 結構解析失敗: %v", err)
	}
	var desc description.Session
	if err := desc.Unmarshal(&ssd); err != nil {
		t.Fatalf("清理後 SDP 仍被 gortsplib 拒收: %v", err)
	}
	var h265 *format.H265
	if desc.FindFormat(&h265) == nil {
		t.Fatal("清理後找不到 H.265 視訊軌（不應連同幽靈 PT 一起被丟）")
	}
	if len(h265.VPS) == 0 || len(h265.SPS) == 0 || len(h265.PPS) == 0 {
		t.Errorf("H.265 的 VPS/SPS/PPS 未保留: vps=%d sps=%d pps=%d",
			len(h265.VPS), len(h265.SPS), len(h265.PPS))
	}
}

func TestCleanSDP_LeavesValidUnchanged(t *testing.T) {
	out := cleanSDP([]byte(sdpGoodOnly))
	if !bytes.Equal(out, []byte(sdpGoodOnly)) {
		t.Fatalf("合規 SDP 不應被更動\n原:%q\n後:%q", sdpGoodOnly, out)
	}
}

// chunkConn 是測試用 net.Conn：以固定 chunk 大小吐出預設位元組，模擬分段抵達。
type chunkConn struct {
	r     *bytes.Reader
	chunk int
}

func (c *chunkConn) Read(p []byte) (int, error) {
	if c.chunk > 0 && len(p) > c.chunk {
		p = p[:c.chunk]
	}
	return c.r.Read(p)
}
func (c *chunkConn) Write(p []byte) (int, error)      { return len(p), nil }
func (c *chunkConn) Close() error                     { return nil }
func (c *chunkConn) LocalAddr() net.Addr              { return nil }
func (c *chunkConn) RemoteAddr() net.Addr             { return nil }
func (c *chunkConn) SetDeadline(time.Time) error      { return nil }
func (c *chunkConn) SetReadDeadline(time.Time) error  { return nil }
func (c *chunkConn) SetWriteDeadline(time.Time) error { return nil }

// readThrough 讓 sdpCleanConn 包住 raw，讀出處理後的完整位元組流。
func readThrough(t *testing.T, raw []byte, chunk int) []byte {
	t.Helper()
	c := &sdpCleanConn{Conn: &chunkConn{r: bytes.NewReader(raw), chunk: chunk}}
	out, err := io.ReadAll(c)
	if err != nil {
		t.Fatalf("讀取失敗: %v", err)
	}
	return out
}

// 包了壞 SDP 的 DESCRIBE 回應，過 sdpCleanConn 後應變成 gortsplib 可解析、
// Content-Length 與 body 一致、且含 H.265 的合規回應。各種分段大小都要成立。
func TestSDPCleanConn_RewritesDescribeResponse(t *testing.T) {
	raw := rtspResponse(sdpGoodAndBad)
	for _, chunk := range []int{0, 1, 7, 64, 4096} {
		out := readThrough(t, raw, chunk)

		i := bytes.Index(out, headerSep)
		if i < 0 {
			t.Fatalf("chunk=%d: 輸出找不到標頭結尾", chunk)
		}
		header, body := out[:i+len(headerSep)], out[i+len(headerSep):]

		if cl := contentLength(header); cl != len(body) {
			t.Fatalf("chunk=%d: Content-Length(%d) 與 body 長度(%d) 不符", chunk, cl, len(body))
		}
		var ssd sdp.SessionDescription
		if err := ssd.Unmarshal(body); err != nil {
			t.Fatalf("chunk=%d: 清理後 body 解析失敗: %v", chunk, err)
		}
		var desc description.Session
		if err := desc.Unmarshal(&ssd); err != nil {
			t.Fatalf("chunk=%d: 清理後 body 仍被拒收: %v", chunk, err)
		}
		var h265 *format.H265
		if desc.FindFormat(&h265) == nil {
			t.Fatalf("chunk=%d: 清理後缺 H.265 視訊軌", chunk)
		}
	}
}

// 非 SDP 回應（如 OPTIONS）應原樣放行、不更動。
func TestSDPCleanConn_PassesThroughNonSDP(t *testing.T) {
	raw := []byte("RTSP/1.0 200 OK\r\nCSeq: 1\r\nPublic: DESCRIBE, SETUP, PLAY\r\n\r\n")
	out := readThrough(t, raw, 3)
	if !bytes.Equal(out, raw) {
		t.Fatalf("非 SDP 回應不應更動\n原:%q\n後:%q", raw, out)
	}
}

// 合規 SDP 回應應原樣放行（含 body，長度不變）。
func TestSDPCleanConn_PassesThroughValidSDP(t *testing.T) {
	raw := rtspResponse(sdpGoodOnly)
	out := readThrough(t, raw, 5)
	if !bytes.Equal(out, raw) {
		t.Fatalf("合規 SDP 回應不應更動")
	}
}
