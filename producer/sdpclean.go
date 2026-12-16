package producer

import (
	"bytes"
	"context"
	"net"
	"strconv"
	"strings"

	"github.com/bluenviron/gortsplib/v5/pkg/description"
	"github.com/bluenviron/gortsplib/v5/pkg/sdp"
	psdp "github.com/pion/sdp/v3"
)

// 部分攝影機/NVR 的 SDP 會夾帶不合規的媒體軌（常見：ONVIF metadata 或第二條
// 視訊軌，使用動態 payload type 卻沒有 a=rtpmap，導致「clock rate not found」）。
// gortsplib 對此採嚴格驗證：只要任一條媒體軌不合規，就整份 DESCRIBE 拒收，
// 連正常的 H.264/H.265 視訊軌都拿不到。
//
// 這裡以自訂 DialContext 包一層連線，在 DESCRIBE 回應「過線時」把 gortsplib
// 無法解析的媒體軌剔除（僅保留它能解析者），並修正 Content-Length，使 gortsplib
// 自身的 Describe 能成功——後續 Setup/Play/depacketize 全部走原生流程，不需特例。
// 僅用於明文 rtsp（rtsps 的 TLS 在本層之上加密，無法也不需處理）。

// CleanDialContext 回傳一個 DialContext：撥接後以 sdpCleanConn 包裝連線，
// 攔截並清理 DESCRIBE 回應中的不合規 SDP。匯出供 health 探測器共用同一套
// SDP 清理，使含壞軌的攝影機在「拉流」與「在線探測」兩條路徑判斷一致。
func CleanDialContext(ctx context.Context, network, addr string) (net.Conn, error) {
	conn, err := (&net.Dialer{}).DialContext(ctx, network, addr)
	if err != nil {
		return nil, err
	}
	return &sdpCleanConn{Conn: conn}, nil
}

// maxSDPScan 為清理階段累積緩衝的上限：SDP 回應很小，超過此量仍解析不出完整
// 訊息（例如誤連到非預期協定）即放棄清理、改為純轉送，避免無上限累積。
const maxSDPScan = 256 * 1024

// sdpCleanConn 包裝 net.Conn，在連線初期（DESCRIBE 回應前）攔截 RTSP 訊息，
// 將含 application/sdp 的回應 body 清理後再交給上層；處理完即轉為純轉送。
type sdpCleanConn struct {
	net.Conn
	done bool   // 已處理過 SDP 回應（或放棄），之後純轉送
	buf  []byte // 已處理、待上層 Read 取走的位元組
	acc  []byte // 自底層讀入、尚未切出完整訊息的位元組
}

func (c *sdpCleanConn) Read(p []byte) (int, error) {
	if len(c.buf) > 0 {
		n := copy(p, c.buf)
		c.buf = c.buf[n:]
		return n, nil
	}
	if c.done {
		return c.Conn.Read(p)
	}
	if err := c.fill(); err != nil {
		return 0, err
	}
	n := copy(p, c.buf)
	c.buf = c.buf[n:]
	return n, nil
}

// fill 自底層讀取直到能切出一則完整 RTSP 訊息，處理後放入 buf。
// 非 SDP 回應原樣放行並維持清理階段；遇 SDP 回應清理後切換為純轉送；
// 遇底層錯誤、疑似非 RTSP 資料或超過上限則放棄清理、轉為純轉送。
func (c *sdpCleanConn) fill() error {
	for {
		// 清理階段不預期收到交錯（interleaved）RTP 資料（'$' 開頭），
		// 出現代表已進入串流階段或非預期內容，直接放行。
		if len(c.acc) > 0 && c.acc[0] == '$' {
			return c.passthrough(nil)
		}

		msg, rest, ok, isSDP := splitRTSPMessage(c.acc)
		if ok {
			if isSDP {
				msg = rewriteSDPMessage(msg)
				c.buf = append(c.buf, msg...)
				c.acc = rest
				return c.passthrough(nil) // SDP 處理完，餘下純轉送
			}
			c.buf = append(c.buf, msg...)
			c.acc = rest
			return nil
		}

		if len(c.acc) > maxSDPScan {
			return c.passthrough(nil)
		}

		tmp := make([]byte, 4096)
		n, err := c.Conn.Read(tmp)
		if n > 0 {
			c.acc = append(c.acc, tmp[:n]...)
		}
		if err != nil {
			return c.passthrough(err)
		}
	}
}

// passthrough 放棄/結束清理：把累積與已處理的位元組全數轉交，之後純轉送。
// readErr 為底層讀取錯誤；僅在沒有任何可交付位元組時才回報。
func (c *sdpCleanConn) passthrough(readErr error) error {
	c.done = true
	if len(c.acc) > 0 {
		c.buf = append(c.buf, c.acc...)
		c.acc = nil
	}
	if len(c.buf) == 0 && readErr != nil {
		return readErr
	}
	return nil
}

var headerSep = []byte("\r\n\r\n")

// splitRTSPMessage 嘗試自 acc 切出一則完整 RTSP 訊息（標頭 + 依 Content-Length 的 body）。
// ok 表是否切出完整訊息；isSDP 表該訊息 Content-Type 是否為 application/sdp。
func splitRTSPMessage(acc []byte) (msg, rest []byte, ok, isSDP bool) {
	i := bytes.Index(acc, headerSep)
	if i < 0 {
		return nil, nil, false, false
	}
	headerEnd := i + len(headerSep)
	header := acc[:headerEnd]

	bodyLen := contentLength(header)
	if bodyLen < 0 {
		bodyLen = 0
	}
	total := headerEnd + bodyLen
	if len(acc) < total {
		return nil, nil, false, false
	}
	return acc[:total], acc[total:], true, hasSDPContentType(header)
}

// contentLength 由標頭區塊取出 Content-Length 值；找不到回傳 -1。
func contentLength(header []byte) int {
	for _, line := range bytes.Split(header, []byte("\r\n")) {
		k, v, found := bytes.Cut(line, []byte(":"))
		if !found {
			continue
		}
		if bytes.EqualFold(bytes.TrimSpace(k), []byte("Content-Length")) {
			n, err := strconv.Atoi(string(bytes.TrimSpace(v)))
			if err != nil {
				return -1
			}
			return n
		}
	}
	return -1
}

// hasSDPContentType 判斷標頭是否宣告 application/sdp。
func hasSDPContentType(header []byte) bool {
	return bytes.Contains(bytes.ToLower(header), []byte("application/sdp"))
}

// rewriteSDPMessage 清理 RTSP 訊息的 SDP body 並修正 Content-Length；
// 無需變動時回傳原訊息。
func rewriteSDPMessage(msg []byte) []byte {
	i := bytes.Index(msg, headerSep)
	if i < 0 {
		return msg
	}
	headerEnd := i + len(headerSep)
	header := msg[:headerEnd]
	body := msg[headerEnd:]

	cleaned := cleanSDP(body)
	if len(cleaned) == len(body) {
		return msg // 未變動（已合規或無法清理）
	}

	out := make([]byte, 0, len(header)+len(cleaned))
	out = append(out, setContentLength(header, len(cleaned))...)
	out = append(out, cleaned...)
	return out
}

// setContentLength 以新值改寫標頭中的 Content-Length 行（保留其餘標頭與結尾空行）。
func setContentLength(header []byte, n int) []byte {
	lines := bytes.Split(header, []byte("\r\n"))
	for i, line := range lines {
		k, _, found := bytes.Cut(line, []byte(":"))
		if found && bytes.EqualFold(bytes.TrimSpace(k), []byte("Content-Length")) {
			lines[i] = []byte("Content-Length: " + strconv.Itoa(n))
		}
	}
	return bytes.Join(lines, []byte("\r\n"))
}

// cleanSDP 在 SDP 因不合規而被 gortsplib 整份拒收時，逐軌嘗試修復：
//   - 先剔除軌內「動態 payload type 卻無 a=rtpmap」的幽靈格式（常見：攝影機在
//     m= 行多列一個未定義的 PT，例如 "m=video 0 RTP/AVP 98 96" 只定義了 98），
//   - 仍無法解析的整條軌才剔除。
//
// 已合規、無法解析或修復後仍無效時，回傳原 body 不變（讓 gortsplib 報原始錯誤）。
func cleanSDP(body []byte) []byte {
	var ssd sdp.SessionDescription
	if err := ssd.Unmarshal(body); err != nil {
		return body // 連 SDP 結構都解不出，交回原樣
	}
	var probe description.Session
	if err := probe.Unmarshal(&ssd); err == nil {
		return body // 已合規，不動
	}

	kept := make([]*psdp.MediaDescription, 0, len(ssd.MediaDescriptions))
	for _, md := range ssd.MediaDescriptions {
		if fixed, ok := fixMedia(md); ok {
			kept = append(kept, fixed)
		}
	}
	if len(kept) == 0 {
		return body
	}

	ssd.MediaDescriptions = kept
	out, err := ssd.Marshal()
	if err != nil {
		return body
	}
	// 確認修復後 gortsplib 真能解析；否則交回原樣，不要送出更壞的結果。
	var verify sdp.SessionDescription
	if verify.Unmarshal(out) != nil {
		return body
	}
	var vdesc description.Session
	if vdesc.Unmarshal(&verify) != nil {
		return body
	}
	return out
}

// fixMedia 嘗試讓單一媒體軌可被 gortsplib 解析：先原樣試，失敗則剔除幽靈
// payload type（動態 PT 但無對應 rtpmap）再試。回傳可用的媒體軌與是否成功。
func fixMedia(md *psdp.MediaDescription) (*psdp.MediaDescription, bool) {
	var m description.Media
	if m.Unmarshal(md) == nil {
		return md, true // 原本就能解析
	}

	withRTPMap := payloadTypesWithRTPMap(md)
	keep := md.MediaName.Formats[:0:0]
	for _, pt := range md.MediaName.Formats {
		n, err := strconv.Atoi(pt)
		if err == nil && n < 96 { // 靜態 PT 有隱含 clock rate
			keep = append(keep, pt)
			continue
		}
		if withRTPMap[pt] { // 動態 PT 需有 rtpmap 才保留
			keep = append(keep, pt)
		}
	}
	if len(keep) == 0 || len(keep) == len(md.MediaName.Formats) {
		return nil, false // 無可保留，或沒剔除任何 PT（問題不在幽靈 PT）
	}

	md.MediaName.Formats = keep
	var m2 description.Media
	if m2.Unmarshal(md) == nil {
		return md, true
	}
	return nil, false
}

// payloadTypesWithRTPMap 收集軌內有 a=rtpmap 對應的 payload type 集合。
func payloadTypesWithRTPMap(md *psdp.MediaDescription) map[string]bool {
	out := map[string]bool{}
	for _, a := range md.Attributes {
		if a.Key != "rtpmap" {
			continue
		}
		// 值格式："<pt> <encoding>/<clock>[/<params>]"
		pt, _, found := strings.Cut(a.Value, " ")
		if found {
			out[pt] = true
		}
	}
	return out
}
