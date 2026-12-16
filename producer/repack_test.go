package producer

import (
	"testing"

	"github.com/bluenviron/gortsplib/v5/pkg/format"
	"github.com/bluenviron/gortsplib/v5/pkg/format/rtph264"
	"github.com/pion/rtp"
)

// fillNALU 產生一段不含 0x00 的 NAL 內容，避免測資意外湊出 Annex-B start code。
func fillNALU(header byte, size int) []byte {
	b := make([]byte, size)
	b[0] = header
	for i := 1; i < size; i++ {
		b[i] = byte(i%251) + 1
	}
	return b
}

// encodeSource 以指定的分片大小把存取單元編成 RTP，模擬來源攝影機。
// payloadMax 給大值即可重現「未依 MTU 分片」的壞攝影機。
func encodeSource(t *testing.T, forma *format.H264, au [][]byte, payloadMax int, ts uint32) []*rtp.Packet {
	t.Helper()
	enc := &rtph264.Encoder{
		PayloadType:       forma.PayloadTyp,
		PacketizationMode: 1,
		PayloadMaxSize:    payloadMax,
	}
	if err := enc.Init(); err != nil {
		t.Fatalf("來源編碼器 Init 失敗: %v", err)
	}
	pkts, err := enc.Encode(au)
	if err != nil {
		t.Fatalf("來源編碼失敗: %v", err)
	}
	for _, p := range pkts {
		p.Timestamp = ts
	}
	return pkts
}

// 合規來源（分片已在 MTU 以下）必須完全不被碰到：輸出要是同一批封包指標、
// 同順序。這是「修好壞攝影機不會害到其他廠牌」的保證。
func TestRepackerPassthroughUntouched(t *testing.T) {
	forma := &format.H264{PayloadTyp: 96, PacketizationMode: 1}
	au := [][]byte{fillNALU(0x65, 5000)}
	src := encodeSource(t, forma, au, 1200, 90000)

	if len(src) < 2 {
		t.Fatalf("測資應被切成多個封包，實得 %d", len(src))
	}

	var got []*rtp.Packet
	r := newRepacker("test", forma, func(p *rtp.Packet) { got = append(got, p) }, nil)
	for _, p := range src {
		r.handle(p)
	}

	if r.state != stPass {
		t.Fatalf("合規來源不應啟用重新打包，state=%v", r.state)
	}
	if len(got) != len(src) {
		t.Fatalf("封包數不符：送入 %d、送出 %d（觀察窗不得吞封包）", len(src), len(got))
	}
	for i := range src {
		if got[i] != src[i] {
			t.Fatalf("第 %d 個封包被更動：直通模式必須原樣轉送同一個封包", i)
		}
	}
}

// 超大封包來源要被重新分片，且內容必須無損：把輸出解回存取單元應與原始一致。
func TestRepackerSplitsOversizedLosslessly(t *testing.T) {
	forma := &format.H264{PayloadTyp: 96, PacketizationMode: 1}
	au := [][]byte{fillNALU(0x65, 20000)}
	const ts = uint32(123456)
	src := encodeSource(t, forma, au, 6000, ts)

	oversized := 0
	for _, p := range src {
		if len(p.Payload) > repackTrigger {
			oversized++
		}
	}
	if oversized == 0 {
		t.Fatal("測資未包含超大封包，無法驗證觸發")
	}

	var got []*rtp.Packet
	r := newRepacker("test", forma, func(p *rtp.Packet) { got = append(got, p) }, nil)
	for _, p := range src {
		r.handle(p)
	}

	if r.state != stRepack {
		t.Fatalf("超大封包來源應啟用重新打包，state=%v", r.state)
	}
	if len(got) == 0 {
		t.Fatal("重新打包後沒有輸出")
	}

	// 每個封包都要進得了 MTU、時戳沿用來源、序號連續。
	for i, p := range got {
		if len(p.Payload) > repackMaxSize {
			t.Fatalf("第 %d 個輸出封包 %d bytes 超過上限 %d", i, len(p.Payload), repackMaxSize)
		}
		if p.Timestamp != ts {
			t.Fatalf("第 %d 個輸出封包時戳為 %d，應沿用來源 %d", i, p.Timestamp, ts)
		}
		if i > 0 && p.SequenceNumber != got[i-1].SequenceNumber+1 {
			t.Fatalf("序號不連續：第 %d 個為 %d，前一個為 %d", i, p.SequenceNumber, got[i-1].SequenceNumber)
		}
	}

	// 內容無損：解回來要跟原始存取單元一模一樣。
	dec, err := forma.CreateDecoder()
	if err != nil {
		t.Fatalf("建立驗證用解碼器失敗: %v", err)
	}
	var decoded [][]byte
	for _, p := range got {
		out, err := dec.Decode(p)
		if err != nil {
			continue // 分片未收齊
		}
		decoded = append(decoded, out...)
	}
	if len(decoded) != len(au) {
		t.Fatalf("解回的 NAL 數為 %d，應為 %d", len(decoded), len(au))
	}
	for i := range au {
		if string(decoded[i]) != string(au[i]) {
			t.Fatalf("第 %d 個 NAL 內容與原始不符（重新打包不得改動內容）", i)
		}
	}
}

// 事後才切換重新打包（先直通、後遇超大封包）時，重新打包輸出的序號必須從最後
// 一個直通封包接續，中間不得斷裂——否則瀏覽器（libwebrtc）會把序號跳躍當成舊
// 封包丟棄，連得上卻永遠黑畫面（本次修的實際故障）。
func TestRepackerAfterTheFactTransitionKeepsSequence(t *testing.T) {
	forma := &format.H264{PayloadTyp: 96, PacketizationMode: 1}

	// 首個存取單元夠小 → 觀察窗決定直通；含 Marker 讓觀察窗即刻收斂。
	small := encodeSource(t, forma, [][]byte{fillNALU(0x41, 300)}, 1200, 90000)
	if len(small) != 1 || small[0].Payload == nil {
		t.Fatalf("小 AU 應為單一封包，實得 %d", len(small))
	}

	var got []*rtp.Packet
	r := newRepacker("test", forma, func(p *rtp.Packet) { got = append(got, p) }, nil)
	for _, p := range small {
		r.handle(p)
	}
	if r.state != stPass {
		t.Fatalf("小 AU 應先進入直通，state=%v", r.state)
	}
	lastPass := got[len(got)-1].SequenceNumber
	passCount := len(got)

	// 事後才來的超大關鍵影格封包 → 觸發切換重新打包。其自身序號刻意與直通序號
	// 無關（模擬編碼器隨機起始），驗證修正後仍能接續。
	big := encodeSource(t, forma, [][]byte{fillNALU(0x65, 8000)}, 20000, 180000)
	if len(big) != 1 {
		t.Fatalf("超大封包應為單一未分片封包，實得 %d", len(big))
	}
	big[0].SequenceNumber = 40000 // 與 lastPass 相距甚遠，未修正前即為此跳躍
	r.handle(big[0])

	if r.state != stRepack {
		t.Fatalf("超大封包應切換重新打包，state=%v", r.state)
	}
	if len(got) <= passCount {
		t.Fatal("切換後未產生重新打包輸出")
	}
	if first := got[passCount].SequenceNumber; first != lastPass+1 {
		t.Fatalf("重新打包首封包序號為 %d，應接續直通序號 %d（=%d）", first, lastPass, lastPass+1)
	}
	// 切換點之後序號必須連續。
	for i := passCount + 1; i < len(got); i++ {
		if got[i].SequenceNumber != got[i-1].SequenceNumber+1 {
			t.Fatalf("切換後序號不連續：第 %d 個為 %d，前一個為 %d", i, got[i].SequenceNumber, got[i-1].SequenceNumber)
		}
	}
}

// 真實攝影機（現場實測）的封包型態（F3）：SPS/PPS 以 STAP-A 打包
// 且自帶 Marker（自成假 AU），關鍵影格 IDR 用一個約 8KB 的 FU-A 分片以同一個
// timestamp 跟在後面。驗證：(1) 觀察窗押後到含影像的 Marker 才決策，超大 IDR 落在
// 窗內、從頭啟用重新打包；(2) 純參數集 AU 不單獨送出，而是併入 IDR 成單一標準 AU
// （SPS+PPS+IDR、僅結尾一個 Marker——libwebrtc 才能組出可解的關鍵影格）；
// (3) 序號連續；(4) 內容逐位元組無損。
func TestRepackerRealCameraStapaThenOversizedFua(t *testing.T) {
	forma := &format.H264{PayloadTyp: 96, PacketizationMode: 1}
	const ts = uint32(5940)

	sps := fillNALU(0x67, 20) // SPS
	pps := fillNALU(0x68, 6)  // PPS
	idr := fillNALU(0x65, 9000)

	// STAP-A：header(0x78) + [len|SPS] + [len|PPS]，帶 Marker（模擬本相機）。
	stapa := []byte{0x78}
	for _, n := range [][]byte{sps, pps} {
		stapa = append(stapa, byte(len(n)>>8), byte(len(n)))
		stapa = append(stapa, n...)
	}
	stapaPkt := &rtp.Packet{
		Header:  rtp.Header{Version: 2, PayloadType: 96, SequenceNumber: 25777, Timestamp: ts, Marker: true},
		Payload: stapa,
	}

	// IDR 以來源編碼器切成 FU-A，分片大小刻意給大（8000）以重現超大分片。
	fua := encodeSource(t, forma, [][]byte{idr}, 8000, ts)
	if len(fua) < 2 {
		t.Fatalf("IDR 應被切成多個 FU-A，實得 %d", len(fua))
	}
	oversized := false
	for _, p := range fua {
		if len(p.Payload) > repackTrigger {
			oversized = true
		}
	}
	if !oversized {
		t.Fatal("測資未含超大 FU-A 分片")
	}

	var got []*rtp.Packet
	r := newRepacker("test", forma, func(p *rtp.Packet) { got = append(got, p) }, nil)

	// STAP-A 雖帶 Marker，但不含影像 → 觀察窗不決策、繼續緩衝。
	r.handle(stapaPkt)
	if r.state != stObserve {
		t.Fatalf("純參數集 Marker 不應觸發決策，state=%v", r.state)
	}
	if len(got) != 0 {
		t.Fatal("觀察窗期間不應有輸出")
	}

	// IDR 的 Marker 才觸發決策：超大分片在窗內 → 從頭啟用重新打包。
	for _, p := range fua {
		r.handle(p)
	}
	if r.state != stRepack {
		t.Fatalf("超大 FU-A 應啟用重新打包，state=%v", r.state)
	}
	if len(got) == 0 {
		t.Fatal("重新打包後沒有輸出")
	}

	// 唯一的 Marker 必須在最後一個封包（單一 AU、單一 frame）。
	for i, p := range got {
		if p.Marker != (i == len(got)-1) {
			t.Fatalf("第 %d/%d 個封包 Marker=%v：參數集不得自成 frame，Marker 只能在 AU 結尾", i, len(got)-1, p.Marker)
		}
		if len(p.Payload) > repackMaxSize {
			t.Fatalf("第 %d 個封包 %d bytes 超過 %d", i, len(p.Payload), repackMaxSize)
		}
		if p.Timestamp != ts {
			t.Fatalf("第 %d 個封包時戳 %d，應沿用來源 %d", i, p.Timestamp, ts)
		}
		if i > 0 && p.SequenceNumber != got[i-1].SequenceNumber+1 {
			t.Fatalf("序號不連續：第 %d 個 %d，前一個 %d", i, p.SequenceNumber, got[i-1].SequenceNumber)
		}
	}

	// 解回後必須是一個完整 AU：SPS、PPS、IDR 依序、逐位元組一致。
	dec, err := forma.CreateDecoder()
	if err != nil {
		t.Fatalf("建立解碼器失敗: %v", err)
	}
	var decoded [][]byte
	for _, p := range got {
		out, err := dec.Decode(p)
		if err != nil {
			continue
		}
		decoded = append(decoded, out...)
	}
	want := [][]byte{sps, pps, idr}
	if len(decoded) != len(want) {
		t.Fatalf("解回 %d 個 NAL，應為 %d（SPS+PPS+IDR 併成單一 AU）", len(decoded), len(want))
	}
	for i := range want {
		if string(decoded[i]) != string(want[i]) {
			t.Fatalf("第 %d 個 NAL 內容與原始不符", i)
		}
	}
}

// 事後切換（先直通後遇超大）時，SDP sprop 的參數集要預填進第一個重新打包的
// 關鍵影格 AU，使其立即可解（參數集 AU 已在切換前以直通流走、追不回來）。
func TestRepackerAfterTheFactPrimesSpropParameterSets(t *testing.T) {
	sps := fillNALU(0x67, 20)
	pps := fillNALU(0x68, 6)
	forma := &format.H264{PayloadTyp: 96, PacketizationMode: 1, SPS: sps, PPS: pps}

	// 首個 AU 為小 P-frame（VCL）→ 觀察窗即收斂為直通。
	small := encodeSource(t, forma, [][]byte{fillNALU(0x41, 300)}, 1200, 90000)

	var got []*rtp.Packet
	r := newRepacker("test", forma, func(p *rtp.Packet) { got = append(got, p) }, nil)
	for _, p := range small {
		r.handle(p)
	}
	if r.state != stPass {
		t.Fatalf("小 P-frame 後應為直通，state=%v", r.state)
	}
	passCount := len(got)

	// 事後出現單一超大 IDR 封包 → 切換重新打包，SDP 參數集應被併入。
	idr := fillNALU(0x65, 8000)
	big := encodeSource(t, forma, [][]byte{idr}, 20000, 180000)
	if len(big) != 1 {
		t.Fatalf("超大 IDR 應為單一封包，實得 %d", len(big))
	}
	r.handle(big[0])
	if r.state != stRepack {
		t.Fatalf("應切換重新打包，state=%v", r.state)
	}

	dec, err := forma.CreateDecoder()
	if err != nil {
		t.Fatalf("建立解碼器失敗: %v", err)
	}
	var decoded [][]byte
	for _, p := range got[passCount:] {
		out, err := dec.Decode(p)
		if err != nil {
			continue
		}
		decoded = append(decoded, out...)
	}
	want := [][]byte{sps, pps, idr}
	if len(decoded) != len(want) {
		t.Fatalf("解回 %d 個 NAL，應為 %d（SDP SPS/PPS 預填 + IDR）", len(decoded), len(want))
	}
	for i := range want {
		if string(decoded[i]) != string(want[i]) {
			t.Fatalf("第 %d 個 NAL 內容不符", i)
		}
	}
}

// 穩態重新打包模式下，之後每個 GOP 的參數集 AU 也要持續併入其影像 AU（in-band
// 參數集需汰換 SDP 預填版），且一般 P-frame AU 不受 stash 影響原樣重新打包。
func TestRepackerSteadyStateMergesParameterSets(t *testing.T) {
	forma := &format.H264{PayloadTyp: 96, PacketizationMode: 1}
	sps := fillNALU(0x67, 20)
	pps := fillNALU(0x68, 6)
	idr1 := fillNALU(0x65, 9000)
	pfrm := fillNALU(0x41, 200)
	idr2 := fillNALU(0x65, 8500)

	// 來源封包序列：[SPS+PPS 假 AU][IDR1][P][SPS+PPS 假 AU][IDR2]
	var src []*rtp.Packet
	mkStapa := func(ts uint32) *rtp.Packet {
		pl := []byte{0x78}
		for _, n := range [][]byte{sps, pps} {
			pl = append(pl, byte(len(n)>>8), byte(len(n)))
			pl = append(pl, n...)
		}
		return &rtp.Packet{Header: rtp.Header{Version: 2, PayloadType: 96, Timestamp: ts, Marker: true}, Payload: pl}
	}
	src = append(src, mkStapa(1000))
	src = append(src, encodeSource(t, forma, [][]byte{idr1}, 8000, 1000)...)
	src = append(src, encodeSource(t, forma, [][]byte{pfrm}, 8000, 7000)...)
	src = append(src, mkStapa(13000))
	src = append(src, encodeSource(t, forma, [][]byte{idr2}, 8000, 13000)...)

	var got []*rtp.Packet
	r := newRepacker("test", forma, func(p *rtp.Packet) { got = append(got, p) }, nil)
	for _, p := range src {
		r.handle(p)
	}
	if r.state != stRepack {
		t.Fatalf("應為重新打包模式，state=%v", r.state)
	}

	// 依 timestamp 分組解回，應得三個 AU：[SPS,PPS,IDR1]、[P]、[SPS,PPS,IDR2]。
	dec, err := forma.CreateDecoder()
	if err != nil {
		t.Fatalf("建立解碼器失敗: %v", err)
	}
	var aus [][][]byte
	for _, p := range got {
		out, err := dec.Decode(p)
		if err != nil {
			continue
		}
		aus = append(aus, out)
	}
	want := [][][]byte{{sps, pps, idr1}, {pfrm}, {sps, pps, idr2}}
	if len(aus) != len(want) {
		t.Fatalf("解回 %d 個 AU，應為 %d", len(aus), len(want))
	}
	for i := range want {
		if len(aus[i]) != len(want[i]) {
			t.Fatalf("AU#%d 有 %d 個 NAL，應為 %d", i, len(aus[i]), len(want[i]))
		}
		for j := range want[i] {
			if string(aus[i][j]) != string(want[i][j]) {
				t.Fatalf("AU#%d NAL#%d 內容不符", i, j)
			}
		}
	}
}

// mkSingleNAL 造一個「單一 NAL、自帶 Marker」的封包——即把該 NAL 當成一個
// 完整存取單元送出。VAST2 就是這樣送 SPS 與 PPS 的。
func mkSingleNAL(nal []byte, ts uint32, seq uint16) *rtp.Packet {
	return &rtp.Packet{
		Header:  rtp.Header{Version: 2, PayloadType: 96, Timestamp: ts, SequenceNumber: seq, Marker: true},
		Payload: nal,
	}
}

// 來源把參數集「單獨成幀」時必須啟用重新打包——即使所有封包大小都合規。
//
// 實測擷取自 VIVOTEK VAST2 轉發（rtsp://.../Media/Live/Normal?...&streamindex=2）：
//
//	nal=7 (SPS) marker=true  ts=27042480   ← 自帶 Marker ＝ 自成一個 frame
//	nal=8 (PPS) marker=true  ts=27042480   ← 又一個 frame
//	nal=5 (IDR) marker=false ts=27042480   ← 16 個 FU-A 分片，各 1400 bytes
//	...
//	nal=5 (IDR) marker=true  ts=27042480
//
// 三者同 timestamp，但參數集各自帶 Marker，於是 libwebrtc 切出三個同 ts 的 frame，
// 只留其一，解碼器拿到的「關鍵影格」不含 SPS/PPS → framesDecoded 恆為 0、
// pliCount 狂飆也永遠拿不到可解的關鍵影格（連得上卻黑畫面、且不會自行恢復）。
//
// 封包大小全部合規（1400 ≤ repackTrigger），故舊有的「封包過大」門檻抓不到，
// 修正邏輯（stash）永遠不會被套用——這正是本測試要守住的回歸。
func TestRepackerTriggersOnSeparatelyMarkedParameterSets(t *testing.T) {
	sps := fillNALU(0x67, 15)
	pps := fillNALU(0x68, 4)
	idr := fillNALU(0x65, 20000)
	forma := &format.H264{PayloadTyp: 96, PacketizationMode: 1}

	const ts = 27042480
	src := []*rtp.Packet{mkSingleNAL(sps, ts, 5173), mkSingleNAL(pps, ts, 5174)}
	src = append(src, encodeSource(t, forma, [][]byte{idr}, repackTrigger, ts)...)

	for _, p := range src {
		if len(p.Payload) > repackTrigger {
			t.Fatalf("測資前提不成立：本測試的封包必須全部合規（≤%d），實得 %d",
				repackTrigger, len(p.Payload))
		}
	}

	var got []*rtp.Packet
	r := newRepacker("test", forma, func(p *rtp.Packet) { got = append(got, p) }, nil)
	for _, p := range src {
		r.handle(p)
	}

	if r.state != stRepack {
		t.Fatalf("參數集單獨成幀時應啟用重新打包，state=%v", r.state)
	}

	// 輸出必須只有一個 Marker：參數集不得再自成一個 frame。
	markers := 0
	for _, p := range got {
		if p.Marker {
			markers++
		}
	}
	if markers != 1 {
		t.Fatalf("輸出有 %d 個 Marker，應為 1（參數集不得自成 frame）", markers)
	}

	// 解回應得單一 AU＝[SPS, PPS, IDR]，亦即參數集與關鍵影格同在一個 frame。
	dec, err := forma.CreateDecoder()
	if err != nil {
		t.Fatalf("建立解碼器失敗: %v", err)
	}
	var aus [][][]byte
	for _, p := range got {
		out, err := dec.Decode(p)
		if err != nil {
			continue
		}
		aus = append(aus, out)
	}
	if len(aus) != 1 {
		t.Fatalf("解回 %d 個 AU，應為 1（SPS/PPS 須併入 IDR 的 AU）", len(aus))
	}
	want := [][]byte{sps, pps, idr}
	if len(aus[0]) != len(want) {
		t.Fatalf("AU 有 %d 個 NAL，應為 %d", len(aus[0]), len(want))
	}
	for i := range want {
		if string(aus[0][i]) != string(want[i]) {
			t.Fatalf("NAL#%d 內容不符（重新打包必須無損）", i)
		}
	}
}

// 中途加入串流時參數集要到下一個關鍵影格才現身，因此必須支援「事後切換」。
//
// 這條路徑幾乎一定會走到：觀察窗在首個含影像 AU 的 Marker 就結束，而實測
// I-frame 間隔達 7～10 秒，觀看者多半是在兩個關鍵影格之間接上的。若只在觀察窗
// 偵測，就只有「剛好從關鍵影格接上」的少數情況修得到。
func TestRepackerSwitchesLateOnSeparatelyMarkedParameterSets(t *testing.T) {
	sps := fillNALU(0x67, 15)
	pps := fillNALU(0x68, 4)
	forma := &format.H264{PayloadTyp: 96, PacketizationMode: 1}

	// 先送一個合規小 P-frame：觀察窗即收斂為直通（此時還看不到參數集）。
	var got []*rtp.Packet
	r := newRepacker("test", forma, func(p *rtp.Packet) { got = append(got, p) }, nil)
	for _, p := range encodeSource(t, forma, [][]byte{fillNALU(0x41, 300)}, repackTrigger, 90000) {
		r.handle(p)
	}
	if r.state != stPass {
		t.Fatalf("合規 P-frame 後應為直通，state=%v", r.state)
	}
	passCount := len(got)

	// 下一個關鍵影格才露出病徵 → 應在此時補切換。
	const ts = 180000
	idr := fillNALU(0x65, 20000)
	src := []*rtp.Packet{mkSingleNAL(sps, ts, 100), mkSingleNAL(pps, ts, 101)}
	src = append(src, encodeSource(t, forma, [][]byte{idr}, repackTrigger, ts)...)
	for _, p := range src {
		r.handle(p)
	}
	if r.state != stRepack {
		t.Fatalf("事後遇到參數集單獨成幀時應切換重新打包，state=%v", r.state)
	}

	dec, err := forma.CreateDecoder()
	if err != nil {
		t.Fatalf("建立解碼器失敗: %v", err)
	}
	var aus [][][]byte
	for _, p := range got[passCount:] {
		out, err := dec.Decode(p)
		if err != nil {
			continue
		}
		aus = append(aus, out)
	}
	if len(aus) != 1 {
		t.Fatalf("切換後解回 %d 個 AU，應為 1（SPS/PPS 須併入 IDR）", len(aus))
	}
	want := [][]byte{sps, pps, idr}
	if len(aus[0]) != len(want) {
		t.Fatalf("AU 有 %d 個 NAL，應為 %d", len(aus[0]), len(want))
	}
	for i := range want {
		if string(aus[0][i]) != string(want[i]) {
			t.Fatalf("NAL#%d 內容不符", i)
		}
	}
}

// 攝影機把 VPS/SPS/PPS 用 Annex-B start code 黏成一包（實際擷取自 QCV8001）
// 必須被拆回三個獨立 NAL，否則瀏覽器拿不到 SPS/PPS 無法起始解碼。
// 各 NAL 結尾取非零位元組：真實 NAL 的 rbsp_trailing_bits 保證最後一個位元組
// 必含停止位元，尾端的零屬 Annex-B 填充（trailing_zero_8bits），本就該被去掉。
func TestSplitAnnexBSeparatesParameterSets(t *testing.T) {
	vps := []byte{0x40, 0x01, 0x0c, 0x01, 0x96, 0xac, 0x09}
	sps := []byte{0x42, 0x01, 0x01, 0x01, 0x60, 0x4b, 0xb2}
	pps := []byte{0x44, 0x01, 0xc1, 0x72, 0xb4, 0x62}

	blob := append([]byte{}, vps...)
	blob = append(blob, 0x00, 0x00, 0x00, 0x01)
	blob = append(blob, sps...)
	blob = append(blob, 0x00, 0x00, 0x00, 0x01)
	blob = append(blob, pps...)

	out := splitAnnexB([][]byte{blob})
	if len(out) != 3 {
		t.Fatalf("應拆成 3 個 NAL，實得 %d 個", len(out))
	}
	for i, want := range [][]byte{vps, sps, pps} {
		if string(out[i]) != string(want) {
			t.Fatalf("第 %d 個 NAL 為 % x，應為 % x", i, out[i], want)
		}
	}

	// H.265 NAL type 應分別是 32(VPS) / 33(SPS) / 34(PPS)。
	for i, want := range []byte{32, 33, 34} {
		if got := (out[i][0] >> 1) & 0x3f; got != want {
			t.Fatalf("第 %d 個 NAL type 為 %d，應為 %d", i, got, want)
		}
	}
}

// 3 位元組 start code 與尾端填充零都要正確處理。
func TestSplitAnnexBHandlesPaddingAndShortStartCode(t *testing.T) {
	a := []byte{0x40, 0x01, 0x0c, 0x09}
	b := []byte{0x42, 0x01, 0x01, 0xb2}

	blob := append([]byte{}, a...)
	blob = append(blob, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01) // 多餘填充零 + start code
	blob = append(blob, b...)
	blob = append(blob, 0x00, 0x00) // 尾端填充

	out := splitAnnexB([][]byte{blob})
	if len(out) != 2 {
		t.Fatalf("應拆成 2 個 NAL，實得 %d 個: % x", len(out), out)
	}
	if string(out[0]) != string(a) {
		t.Fatalf("第 1 個 NAL 為 % x，應為 % x", out[0], a)
	}
	if string(out[1]) != string(b) {
		t.Fatalf("第 2 個 NAL 為 % x，應為 % x", out[1], b)
	}
}

// 合規的存取單元不含 start code，splitAnnexB 必須原樣返回同一個 slice。
func TestSplitAnnexBLeavesCompliantAUAlone(t *testing.T) {
	au := [][]byte{fillNALU(0x67, 40), fillNALU(0x68, 12), fillNALU(0x65, 900)}
	out := splitAnnexB(au)
	if len(out) != len(au) {
		t.Fatalf("合規存取單元不應被改動，NAL 數 %d -> %d", len(au), len(out))
	}
	for i := range au {
		if &out[i][0] != &au[i][0] {
			t.Fatalf("第 %d 個 NAL 被複製或改動，合規來源應原樣返回", i)
		}
	}
}
