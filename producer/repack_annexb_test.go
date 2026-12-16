package producer

// F4（Annex-B 原樣塞包）回歸測試。測資形狀取自現場實測（rtspdiag 對某廠 H.265
// 半球攝影機、經 NVR 轉發）：每個關鍵幀 AU = start code 串起來的
// VPS+SPS+PPS+IDR 整段位元流，在任意位元組邊界切塊塞進多個 RTP（續傳包不以
// start code 開頭）；非關鍵幀 AU 為單包。封包皆小（不觸發 F1 門檻）。
// VLC 播得動、WebRTC 直通全黑，正是此打包所致。

import (
	"testing"

	"github.com/bluenviron/gortsplib/v5/pkg/format"
	"github.com/pion/rtp"
)

var startCode = []byte{0, 0, 0, 1}

// annexBlob 把多個裸 NAL 用 start code 串成一段 Annex-B 位元流。
func annexBlob(nalus ...[]byte) []byte {
	var out []byte
	for _, n := range nalus {
		out = append(out, startCode...)
		out = append(out, n...)
	}
	return out
}

func TestRepackerAnnexBRawH265(t *testing.T) {
	forma := &format.H265{PayloadTyp: 96}

	vps := fillNALU(32<<1, 8)     // type 32 VPS
	sps := fillNALU(33<<1, 12)    // type 33 SPS
	pps := fillNALU(34<<1, 6)     // type 34 PPS
	idr := fillNALU(19<<1, 2600)  // type 19 IDR_W_RADL
	trail := fillNALU(1<<1, 300)  // type 1  TRAIL_R
	trail2 := fillNALU(1<<1, 280) // 另一幀

	const ts1, ts2, ts3 = uint32(9000), uint32(15000), uint32(21000)

	// AU1（關鍵幀）：整段位元流在 1000 位元組處硬切成兩包，續傳包不以 start code 開頭
	blob := annexBlob(vps, sps, pps, idr)
	mkPkt := func(seq uint16, ts uint32, marker bool, payload []byte) *rtp.Packet {
		return &rtp.Packet{
			Header:  rtp.Header{Version: 2, PayloadType: 96, SequenceNumber: seq, Timestamp: ts, Marker: marker},
			Payload: payload,
		}
	}
	src := []*rtp.Packet{
		mkPkt(100, ts1, false, blob[:1000]),
		mkPkt(101, ts1, true, blob[1000:]),
		// AU2：單包非關鍵幀、不帶 Marker（驗證 timestamp 變更也能收斂 AU）
		mkPkt(102, ts2, false, annexBlob(trail)),
		// AU3：帶 Marker（其抵達會先促使 AU2 flush）
		mkPkt(103, ts3, true, annexBlob(trail2)),
	}

	var got []*rtp.Packet
	r := newRepacker("test", forma, func(p *rtp.Packet) { got = append(got, p) }, nil)
	for _, p := range src {
		r.handle(p)
	}

	if r.state != stRepack || !r.annexB {
		t.Fatalf("Annex-B 來源應切入位元流重組，state=%v annexB=%v", r.state, r.annexB)
	}
	if len(got) == 0 {
		t.Fatal("重組後沒有輸出")
	}

	// 輸出必須是合規 RTP：進得了 MTU、序號連續、payload 不以 start code 開頭
	for i, p := range got {
		if len(p.Payload) > repackMaxSize {
			t.Fatalf("第 %d 個輸出封包 %d bytes 超過上限 %d", i, len(p.Payload), repackMaxSize)
		}
		if isAnnexBPayload(p.Payload) {
			t.Fatalf("第 %d 個輸出封包仍以 start code 開頭（未重組）", i)
		}
		if i > 0 && p.SequenceNumber != got[i-1].SequenceNumber+1 {
			t.Fatalf("序號不連續：第 %d 個為 %d，前一個為 %d", i, p.SequenceNumber, got[i-1].SequenceNumber)
		}
	}

	// 內容無損：以標準解碼器解回，應得三個 AU 且逐位元組一致。
	dec, err := forma.CreateDecoder()
	if err != nil {
		t.Fatalf("建立驗證用解碼器失敗: %v", err)
	}
	var aus [][][]byte
	var auTS []uint32
	for _, p := range got {
		out, err := dec.Decode(p)
		if err != nil {
			continue // 分片未收齊
		}
		aus = append(aus, out)
		auTS = append(auTS, p.Timestamp)
	}
	want := [][][]byte{
		{vps, sps, pps, idr},
		{trail},
		{trail2},
	}
	wantTS := []uint32{ts1, ts2, ts3}
	if len(aus) != len(want) {
		t.Fatalf("解回 %d 個 AU，應為 %d", len(aus), len(want))
	}
	for i := range want {
		if auTS[i] != wantTS[i] {
			t.Fatalf("AU%d 時戳 %d，應沿用來源 %d", i+1, auTS[i], wantTS[i])
		}
		if len(aus[i]) != len(want[i]) {
			t.Fatalf("AU%d 有 %d 個 NAL，應為 %d", i+1, len(aus[i]), len(want[i]))
		}
		for j := range want[i] {
			if string(aus[i][j]) != string(want[i][j]) {
				t.Fatalf("AU%d 第 %d 個 NAL 內容與原始不符（重組不得改動內容）", i+1, j)
			}
		}
	}
}

// 中途加入（第一包是缺 AU 開頭的續傳片段）不得產出垃圾 NAL：該片段應被丟棄，
// 從下一個完整 AU 開始輸出。
func TestRepackerAnnexBMidJoinDropsPartial(t *testing.T) {
	forma := &format.H265{PayloadTyp: 96}
	idr := fillNALU(19<<1, 2000)
	trail := fillNALU(1<<1, 200)
	blob := annexBlob(idr)

	src := []*rtp.Packet{
		// 續傳片段先到（模擬從 AU 中間接上）——雖不以 start code 開頭，但接在
		// 觀察窗裡會被當一般封包；以一個帶 start code 的小包先觸發 sawAnnexB。
		{Header: rtp.Header{Version: 2, PayloadType: 96, SequenceNumber: 7, Timestamp: 100, Marker: true}, Payload: annexBlob(trail)},
		// 下一個 AU 從中間開始（缺開頭）
		{Header: rtp.Header{Version: 2, PayloadType: 96, SequenceNumber: 8, Timestamp: 200, Marker: true}, Payload: blob[1200:]},
		// 完整 AU
		{Header: rtp.Header{Version: 2, PayloadType: 96, SequenceNumber: 9, Timestamp: 300, Marker: true}, Payload: annexBlob(trail)},
	}

	var got []*rtp.Packet
	r := newRepacker("test", forma, func(p *rtp.Packet) { got = append(got, p) }, nil)
	for _, p := range src {
		r.handle(p)
	}
	if r.state != stRepack || !r.annexB {
		t.Fatalf("應切入位元流重組，state=%v annexB=%v", r.state, r.annexB)
	}

	dec, err := forma.CreateDecoder()
	if err != nil {
		t.Fatalf("建立驗證用解碼器失敗: %v", err)
	}
	var nals [][]byte
	for _, p := range got {
		out, err := dec.Decode(p)
		if err != nil {
			continue
		}
		nals = append(nals, out...)
	}
	// 缺開頭的片段必須整段丟棄：輸出只該有兩個完整 trail NAL
	if len(nals) != 2 {
		t.Fatalf("解回 %d 個 NAL，應為 2（缺開頭片段須丟棄）", len(nals))
	}
	for i, n := range nals {
		if string(n) != string(trail) {
			t.Fatalf("第 %d 個 NAL 內容不符", i)
		}
	}
}
