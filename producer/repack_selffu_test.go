package producer

// F5（自成一包的違規 FU）回歸測試。測資形狀取自現場實測（某廠 H.265 半球
// 攝影機）：關鍵影格是「S、E 位元同設的單包 FU」（RFC 7798 禁止，
// gortsplib 解碼器整包拒收），前面帶一個 VPS+SPS+PPS 以 start code 黏成的
// 單一 NAL（F2 黏包），其餘是幾十 bytes 的合規小 P 幀。未修前：每個關鍵影格
// 都被丟棄，瀏覽器只收到 P 幀永遠黑畫面；VLC 容忍違規所以播得動。
// 封包都不大，也驗證 F5 自身就能觸發重新打包（不靠 F1 的大小門檻）。

import (
	"testing"

	"github.com/bluenviron/gortsplib/v5/pkg/format"
	"github.com/pion/rtp"
)

func TestRepackerSelfContainedFUH265(t *testing.T) {
	forma := &format.H265{PayloadTyp: 96}

	vps := fillNALU(32<<1, 8)
	sps := fillNALU(33<<1, 12)
	pps := fillNALU(34<<1, 6)
	idr := fillNALU(19<<1, 900) // 剝皮後應還原出的完整 IDR
	trail := fillNALU(1<<1, 36)

	// F2 黏包：VPS + start code + SPS + start code + PPS（以合法 VPS 表頭開頭）
	blob := append(append(append(append(append([]byte{}, vps...),
		0, 0, 1), sps...), 0, 0, 1), pps...)

	// F5：把 IDR 包成 S+E 同設的單包 FU。
	// PayloadHdr = type49、layer/tid 沿用原 NAL 第二位元組；FU header = 0x80|0x40|19。
	fu := append([]byte{49 << 1, idr[1], 0x80 | 0x40 | 19}, idr[2:]...)

	mk := func(seq uint16, ts uint32, marker bool, payload []byte) *rtp.Packet {
		return &rtp.Packet{
			Header:  rtp.Header{Version: 2, PayloadType: 96, SequenceNumber: seq, Timestamp: ts, Marker: marker},
			Payload: payload,
		}
	}
	src := []*rtp.Packet{
		mk(50, 0, false, blob),
		mk(51, 0, true, fu),
		mk(52, 3000, true, append([]byte{}, trail...)),
		mk(53, 6000, true, append([]byte{}, trail...)),
	}

	var got []*rtp.Packet
	r := newRepacker("test", forma, func(p *rtp.Packet) { got = append(got, p) }, nil)
	for _, p := range src {
		r.handle(p)
	}

	if r.state != stRepack {
		t.Fatalf("違規 FU 來源應啟用重新打包，state=%v", r.state)
	}

	dec, err := forma.CreateDecoder()
	if err != nil {
		t.Fatalf("建立驗證解碼器: %v", err)
	}
	var aus [][][]byte
	for _, p := range got {
		if selfContainedFU(p.Payload, true) {
			t.Fatal("輸出不得再含違規 FU")
		}
		au, err := dec.Decode(p)
		if err != nil {
			continue
		}
		aus = append(aus, au)
	}
	if len(aus) != 3 {
		t.Fatalf("解回 %d 個 AU，應為 3（關鍵影格不得被丟棄）", len(aus))
	}
	kf := aus[0]
	want := [][]byte{vps, sps, pps, idr}
	if len(kf) != len(want) {
		t.Fatalf("關鍵影格 AU 有 %d 個 NAL，應為 4（VPS/SPS/PPS/IDR）", len(kf))
	}
	for i := range want {
		if string(kf[i]) != string(want[i]) {
			t.Fatalf("關鍵影格第 %d 個 NAL 內容與原始不符（剝皮不得改動內容）", i)
		}
	}
	for i, au := range aus[1:] {
		if len(au) != 1 || string(au[0]) != string(trail) {
			t.Fatalf("P 幀 AU%d 內容不符", i+2)
		}
	}
}

// H.264 版剝皮：FU-A 的 S+E 同設同樣要還原成單一 NAL。
func TestSelfContainedFUUnwrapH264(t *testing.T) {
	idr := fillNALU(0x65, 300) // nri=11(0x60) type=5
	fu := append([]byte{0x7C, 0x80 | 0x40 | 0x05}, idr[1:]...)
	if !selfContainedFU(fu, false) {
		t.Fatal("應判定為自成一包 FU")
	}
	if got := unwrapSelfContainedFU(fu, false); string(got) != string(idr) {
		t.Fatalf("剝皮結果與原始 NAL 不符")
	}
	// 合規 FU（僅 S）不得誤判
	if selfContainedFU([]byte{0x7C, 0x80 | 0x05, 0xaa}, false) {
		t.Fatal("僅 S 位元的合規 FU 不得誤判")
	}
}
