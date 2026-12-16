package producer

// 重新打包（re-packetize）：把不合規的來源 RTP 修成 WebRTC 能吃的形狀。
//
// 背景：本專案採零轉碼直通，來源 RTP 原樣轉給瀏覽器。這對正常來源最快也最安全
// （不解讀任何位元組，相容性問題全由瀏覽器吸收），但有些攝影機送出的 RTP 在
// RTSP over TCP 下合法、在 WebRTC over UDP 下卻無法存活：
//
//	F1 封包過大：RTSP interleaved frame 可達 64KB，故部分攝影機（如 QCV8001）
//	   直接用約 6000 bytes 的分片大小。這種封包經 SRTP 從 UDP 送出會超過 MTU，
//	   IP 層分片後接收端（libwebrtc 接收緩衝依 1500 MTU 配置）收不完整而丟棄。
//	F2 參數集黏包：把 VPS/SPS/PPS 用 Annex-B start code 串成一包塞進單一 RTP
//	   封包（不符 RFC 6184/7798）。標準解封裝器會把整包當成單一 NAL，瀏覽器
//	   因而拿不到 SPS/PPS 無法起始解碼。
//	F3 參數集獨立 AU：把 SPS/PPS 打成自帶 Marker 的獨立「存取單元」，再以同一個
//	   timestamp 送 IDR（同 ts 出現兩次 Marker，違反 RFC 6184 §5.1「Marker 標在
//	   存取單元最後一個封包」）。瀏覽器（libwebrtc）以 Marker/timestamp 切 frame，
//	   會把參數集切成假 frame、關鍵影格因而組不完整，解碼器一張都解不出
//	   （framesDecoded=0 + PLI 風暴；現場實測）。
//	F4 Annex-B 原樣塞包：完全不做 RTP 打包，把整段 Annex-B 位元流（含 start code
//	   的 VPS/SPS/PPS/影像）直接切塊塞進 RTP payload，大 AU 在任意位元組邊界跨包
//	   續傳（後續包不以 start code 開頭、也沒有 FU 表頭）。標準解封裝器把每包當
//	   單一 NAL，型別讀到的是 start code 的 0x00，整條流一個合法 NAL 都拆不出來。
//	   封包又小（F1 門檻攔不到），payload 首位元組 0x00 還會被 VCL 判定誤讀為
//	   影像型別（F3 偵測也失效）。需以「位元流重組」處理：依 timestamp/Marker
//	   跨包串回位元流，再依 start code 切成 NAL 重新打包。
//	F5 自成一包的 FU：把完整 NAL 包成「單一 FU 分片、起始與結束位元同時設」
//	   （RFC 7798 §4.4.3 / RFC 6184 §5.8 明文禁止 S、E 同包）。gortsplib 解碼器
//	   嚴格拒收（invalid fragmentation unit），而這型攝影機**只有關鍵影格**用這種
//	   打包——於是 repacker 把每個關鍵影格整顆丟掉，瀏覽器只收到 P 幀永遠解不出
//	   畫面；VLC 容忍違規所以播得動。修法：S+E 同設＝FU 皮裡是完整 NAL，解碼前
//	   剝皮還原成單一 NAL 即可（實測某廠 H.265 半球攝影機某一通道，
//	   關鍵影格為 S+E 同設的 ~5KB FU；同韌體家族的 ch10 為合規多片 FU 故正常）。
//
// 皆不是「編碼」問題，H.264 / H.265 皆會發生；VLC 與 NVR 看得到是因為它們
// 走 TCP 且逐 NAL 解析、不看 RTP 框架。
//
// 本層的修法是重新分片而非轉碼：把 RTP 拆回 NAL、再依 MTU 重新打包，內容位元
// 不變（純 memcpy），畫質零損失、CPU 幾乎為零。
//
// 安全設計（避免修好一台卻害到其他廠牌）：
//   - 只有偵測到 F1 才啟用；未觸發者走的是與本層不存在時位元組完全相同的路徑。
//   - 觸發判定在觀察窗內完成、期間先緩衝不輸出，故切換不會造成序號斷裂。
//   - 偵測條件對合規來源近乎不可能誤中：合規來源必須切到 MTU 以下才能在 UDP
//     存活；而合規 NAL 內容因 emulation prevention（插 0x03）不可能出現 start code。
//   - 重新打包若持續失敗會自動退回直通，而不是讓畫面消失。

import (
	"errors"
	"fmt"

	"github.com/bluenviron/gortsplib/v5/pkg/format"
	"github.com/bluenviron/gortsplib/v5/pkg/format/rtph264"
	"github.com/bluenviron/gortsplib/v5/pkg/format/rtph265"
	"github.com/pion/rtp"
)

const (
	// repackTrigger 為啟用重新打包的門檻：RTP payload 超過此值即判定來源未依
	// MTU 分片。合規來源必為 1400 以下，故正常不會觸發。
	repackTrigger = 1400

	// repackMaxSize 為重新打包後的 payload 上限。取 libwebrtc 自身慣用的 1200，
	// 為 IP/UDP/SRTP 標頭與可能的 VPN / TURN 封裝留餘裕。
	repackMaxSize = 1200

	// observeMax 為觀察窗的封包數上限：正常在第一個 Marker（首個存取單元結束）
	// 就會決定，此上限只為了防範不送 Marker 的來源。
	observeMax = 128

	// repackFailLimit 為連續解碼失敗的容忍上限，超過即放棄重新打包退回直通。
	repackFailLimit = 100

	// abBufMax 為 Annex-B 位元流重組緩衝上限（F4）。正常 AU 遠小於此；超過代表
	// 來源不送 Marker 且 timestamp 不動，整段丟棄重新開始，防記憶體暴走。
	abBufMax = 1 << 20
)

// nalDecoder / nalEncoder 抽掉 H.264 與 H.265 的型別差異（兩者的 rtph26x
// Decoder / Encoder 皆滿足此介面）。
type nalDecoder interface {
	Decode(pkt *rtp.Packet) ([][]byte, error)
}

type nalEncoder interface {
	Encode(au [][]byte) ([]*rtp.Packet, error)
}

// repackState 為狀態機的狀態。
type repackState int

const (
	stObserve repackState = iota // 緩衝觀察中，尚未決定
	stPass                       // 純直通
	stRepack                     // 重新打包
	stOff                        // 重新打包失敗，永久退回直通
)

// stashMax 為參數集暫存的 NAL 數上限（防範病態來源持續送純參數集 AU 而不送
// 影像；超過即只留最新的，保住最近一組參數集）。
const stashMax = 32

// repacker 為單一 stream 的重新打包器。gortsplib 以單一讀取 goroutine 序列
// 呼叫 OnPacketRTP，故內部狀態無需額外同步。
type repacker struct {
	name  string
	forma format.Format
	out   func(*rtp.Packet)
	logf  func(format string, args ...any)

	state   repackState
	pending []*rtp.Packet
	maxSeen int
	// sawVCL 為觀察窗內是否已見到影像（VCL）NAL。決策押後到「含影像的 AU」的
	// Marker 才做：F3 型來源的第一個 Marker 屬純參數集假 AU（尺寸小），若在此
	// 即決策會誤判直通，超大的 IDR 隨後才現身而錯過觀察窗。
	sawVCL bool
	// sawParamSetAU 為是否見到「自帶 Marker 的純參數集 AU」——F3 型來源的病徵。
	//
	// Marker 的語意是「本存取單元結束」，故參數集帶 Marker 即自成一個 frame，
	// 而其後同 timestamp 的 IDR 便成了「不含參數集的關鍵影格」：libwebrtc 依
	// timestamp 歸檔 frame，同 ts 多個 frame 只會留下其一，解碼器拿到沒有
	// SPS/PPS 的 IDR 無法建立解碼器 → framesDecoded 恆為 0、狂發 PLI 也永遠
	// 拿不到可解的關鍵影格（連得上卻黑畫面，且不會自行恢復）。
	//
	// 這正是 stash 機制要解決的問題，但啟用條件原本只看「封包過大」，
	// 而這類來源的封包大小完全正常，於是修正永遠不會被套用。
	sawParamSetAU bool
	// isVCLPayload 判斷 RTP payload 是否含影像（VCL）NAL（依編碼解析 FU/聚合包）。
	isVCLPayload func([]byte) bool
	// isVCLNAL 判斷還原後的裸 NAL 是否為影像（VCL）NAL。
	isVCLNAL func([]byte) bool

	// lastSeq 為最近一個以直通送出的封包序號；事後才切換重新打包時，讓重新
	// 打包器的序號從此接續，避免瀏覽器（libwebrtc）把序號斷裂當成「舊封包」
	// 而永久丟棄重新打包後的關鍵影格（連得上卻黑畫面）。
	lastSeq  uint16
	haveLast bool

	// stash 為待併入下一個影像 AU 的非影像 NAL（F3 修正）：純參數集 AU 不單獨
	// 送出（不產生自己的 Marker/假 frame），改與其後的影像 AU 合併成單一標準
	// AU。stashFromSDP 標記內容取自 SDP sprop（enable 時預填），一旦收到 in-band
	// 參數集即整組汰換，避免與相機自送的參數集重複堆疊。
	stash        [][]byte
	stashFromSDP bool

	// sawAnnexB 為觀察窗內是否見到「以 start code 開頭的 payload」（F4 病徵）。
	// 合規打包不可能以 00 00 01 開頭（H.264/H.265 的 NAL 表頭首位元組不得為 0），
	// 故命中即可斷定。annexB 為已切入位元流重組模式（sticky，來源不會變回來）。
	sawAnnexB bool
	annexB    bool
	// h265 標記此 stream 的編碼（FU 表頭格式兩代不同，F5 剝皮要分開解析）。
	h265 bool
	// sawBadFU 為觀察窗內是否見到「S、E 位元同設的自成一包 FU」（F5 病徵）。
	sawBadFU bool
	// abBuf 依 timestamp 累積的 Annex-B 位元流；Marker 或 timestamp 變更時切齊
	// 成 AU、依 start code 拆 NAL 重新打包。abHasTS 標記 abBuf 是否已開始累積。
	abBuf      []byte
	abTS       uint32
	abHasTS    bool
	abOverflow bool // 溢位已記過日誌（防洗版）

	dec    nalDecoder
	enc    nalEncoder
	benign []error
	fails  int
}

func newRepacker(name string, forma format.Format, out func(*rtp.Packet), logf func(string, ...any)) *repacker {
	if logf == nil {
		logf = func(string, ...any) {}
	}
	r := &repacker{name: name, forma: forma, out: out, logf: logf, state: stObserve}
	if _, ok := forma.(*format.H265); ok {
		r.h265 = true
		r.isVCLPayload = payloadHasVCL265
		r.isVCLNAL = isVCLNAL265
	} else {
		r.isVCLPayload = payloadHasVCL264
		r.isVCLNAL = isVCLNAL264
	}
	return r
}

// isParamSetAU 判斷封包是否為「自帶 Marker 的純參數集（非影像）AU」。
//
// 這是 F3 型來源的病徵（見 sawParamSetAU）。判定條件刻意涵蓋所有非影像 NAL
// （參數集、SEI、AUD）而不只 SPS/PPS：stash 機制本就一律把非影像 AU 併入下一個
// 影像 AU，任一種單獨帶 Marker 都會造成同樣的假 frame。
func (r *repacker) isParamSetAU(pkt *rtp.Packet) bool {
	return pkt.Marker && len(pkt.Payload) > 0 && !r.isVCLPayload(pkt.Payload)
}

// handle 為 OnPacketRTP 的回呼。
func (r *repacker) handle(pkt *rtp.Packet) {
	switch r.state {
	case stObserve:
		r.observe(pkt)

	case stRepack:
		r.repack(pkt)

	case stPass:
		// 觀察窗沒抓到、事後才出現的超大封包：仍然補切換。重新打包器的序號會
		// 從最後一個直通封包接續（見 enable），故切換無縫、無序號斷裂。
		if len(pkt.Payload) > repackTrigger && r.enable() {
			r.logf("rtspview %s: 事後偵測到超大 RTP 封包（%d bytes），改用重新打包",
				r.name, len(pkt.Payload))
			r.repack(pkt)
			return
		}
		// 參數集單獨成幀同樣要補切換，而且這條路徑幾乎一定會走到：觀察窗在
		// 「首個含影像 AU 的 Marker」就結束，而中途加入的串流多半落在兩個關鍵
		// 影格之間（本案場實測 I-frame 間隔 7～10 秒），參數集要等到下一個關鍵
		// 影格才現身。若只在觀察窗偵測，就只有「剛好從關鍵影格接上」才修得到。
		if r.isParamSetAU(pkt) && r.enable() {
			r.logf("rtspview %s: 事後偵測到來源把參數集單獨成幀，改用重新打包", r.name)
			r.repack(pkt)
			return
		}
		// 自成一包的違規 FU（F5）也要補切換：不修的話這一包會被下游解碼器拒收，
		// 而這型來源只有關鍵影格用這種打包——丟掉的全是關鍵影格。
		if selfContainedFU(pkt.Payload, r.h265) && r.enable() {
			r.logf("rtspview %s: 事後偵測到自成一包的違規 FU（S/E 位元同設），改用重新打包", r.name)
			r.repack(pkt)
			return
		}
		// Annex-B 原樣塞包（F4）也要補切換：合規打包不可能以 start code 開頭。
		if isAnnexBPayload(pkt.Payload) && r.enable() {
			r.annexB = true
			r.logf("rtspview %s: 事後偵測到 Annex-B 原樣塞包（payload 以 start code 開頭），改用位元流重組", r.name)
			r.repack(pkt)
			return
		}
		r.passOut(pkt)

	default: // stOff
		r.out(pkt)
	}
}

// passOut 以直通送出封包並記錄其序號，供事後切換重新打包時接續序號（見 enable）。
func (r *repacker) passOut(pkt *rtp.Packet) {
	r.lastSeq = pkt.SequenceNumber
	r.haveLast = true
	r.out(pkt)
}

// observe 緩衝封包並記錄最大 payload，於「含影像（VCL）的 AU 的 Marker」或達
// 上限時決定模式。押後到含影像的 Marker 才決策，是因為 F3 型來源開頭是自帶
// Marker 的純參數集假 AU（尺寸小）：若在該 Marker 即決策會誤判直通，超大的
// IDR 隨後才出現而錯過觀察窗。合規來源的首個 AU 即含影像，決策時點不變。
func (r *repacker) observe(pkt *rtp.Packet) {
	r.pending = append(r.pending, pkt)
	if n := len(pkt.Payload); n > r.maxSeen {
		r.maxSeen = n
	}
	if !r.sawVCL && r.isVCLPayload(pkt.Payload) {
		r.sawVCL = true
	}
	if r.isParamSetAU(pkt) {
		r.sawParamSetAU = true
	}
	if isAnnexBPayload(pkt.Payload) {
		r.sawAnnexB = true
	}
	if selfContainedFU(pkt.Payload, r.h265) {
		r.sawBadFU = true
	}
	if !(pkt.Marker && r.sawVCL) && len(r.pending) < observeMax {
		return
	}
	r.decide()
}

// decide 依觀察結果選定模式，並把緩衝的封包依該模式補送出去（不丟封包）。
func (r *repacker) decide() {
	pending := r.pending
	r.pending = nil

	// 四種都必須重新打包，但成因不同：F1 是來源未依 MTU 分片、F3 是參數集單獨
	// 成幀、F4 是 Annex-B 原樣塞包、F5 是自成一包的違規 FU。F3/F4/F5 的封包大小
	// 可以完全正常，不可能由大小門檻攔到——這正是這些來源長年落在直通模式的原因。
	if r.maxSeen > repackTrigger || r.sawParamSetAU || r.sawAnnexB || r.sawBadFU {
		why := fmt.Sprintf("來源 RTP 封包過大（最大 %d bytes > %d）", r.maxSeen, repackTrigger)
		if r.sawParamSetAU {
			why = "來源把參數集單獨成幀（帶 Marker 的純參數集 AU）"
		}
		if r.sawBadFU {
			why = "來源送出自成一包的違規 FU（起始/結束位元同設）"
		}
		if r.sawAnnexB {
			why = "來源把 Annex-B 位元流原樣塞進 RTP（payload 以 start code 開頭），改用位元流重組"
		}
		if r.enable() {
			r.annexB = r.sawAnnexB
			r.logf("rtspview %s: %s，啟用重新打包（零轉碼，僅重新分片為 %d）",
				r.name, why, repackMaxSize)
			for _, p := range pending {
				r.repack(p)
			}
			return
		}
		r.logf("rtspview %s: %s 但無法建立重新打包器，維持直通", r.name, why)
	}

	r.state = stPass
	for _, p := range pending {
		r.passOut(p)
	}
}

// enable 建立解／編碼器並切入重新打包模式；失敗則永久退回直通。
//
// 若先前已有直通送出的封包（事後切換），把編碼器的起始序號設為接續其後，
// 使 pass→repack 的轉換對瀏覽器完全無縫；否則（觀察窗即決定）沿用隨機起始序號。
//
// 並以 SDP sprop 的參數集（VPS/SPS/PPS）預填 stash：事後切換時參數集 AU 多半已
// 以直通流走，預填使切換後的第一個關鍵影格 AU 即自帶參數集、立即可解。
func (r *repacker) enable() bool {
	var initSeq *uint16
	if r.haveLast {
		s := r.lastSeq + 1
		initSeq = &s
	}
	dec, enc, benign, err := buildRepackCodec(r.forma, initSeq)
	if err != nil {
		r.logf("rtspview %s: 建立重新打包器失敗，維持直通: %v", r.name, err)
		r.state = stOff
		return false
	}
	r.dec, r.enc, r.benign = dec, enc, benign
	if ps := spropParameterSets(r.forma); len(ps) > 0 {
		r.stash, r.stashFromSDP = ps, true
	}
	r.state = stRepack
	return true
}

// spropParameterSets 取出 SDP sprop 帶的參數集（無則回 nil）。
func spropParameterSets(forma format.Format) [][]byte {
	var ps [][]byte
	add := func(b []byte) {
		if len(b) > 0 {
			ps = append(ps, b)
		}
	}
	switch f := forma.(type) {
	case *format.H264:
		add(f.SPS)
		add(f.PPS)
	case *format.H265:
		add(f.VPS)
		add(f.SPS)
		add(f.PPS)
	}
	return ps
}

// repack 把來源封包拆回存取單元，重新依 MTU 打包後送出。
//
// F3 修正：純參數集 AU（不含影像 NAL）不單獨送出——若照送，其 Marker 會讓瀏覽器
// 切出一個假 frame，且與其後同 timestamp 的 IDR 形成「同 ts 兩個 frame」，導致
// libwebrtc 組不出可解的關鍵影格。改為暫存（stash），併入下一個影像 AU 一起送，
// 成為標準的「參數集+影像、單一 Marker」存取單元。
func (r *repacker) repack(pkt *rtp.Packet) {
	// F4：Annex-B 原樣塞包走位元流重組，不經 RTP 解封裝器（payload 根本不是
	// 合法打包，解了只會得到以 start code 假冒的垃圾 NAL）。已在重組模式後
	// 全部封包都走這條——大 AU 的續傳包不以 start code 開頭，無從逐包判別。
	if r.annexB || isAnnexBPayload(pkt.Payload) {
		if !r.annexB {
			r.annexB = true
			r.logf("rtspview %s: 重新打包中偵測到 Annex-B 原樣塞包，改用位元流重組", r.name)
		}
		r.repackAnnexB(pkt)
		return
	}

	// F5：S、E 位元同設的 FU 其實是「包在 FU 皮裡的完整 NAL」，標準解碼器會
	// 整包拒收（invalid fragmentation unit）。解碼前剝皮還原成單一 NAL 封包。
	if selfContainedFU(pkt.Payload, r.h265) {
		fixed := *pkt
		fixed.Payload = unwrapSelfContainedFU(pkt.Payload, r.h265)
		pkt = &fixed
	}

	au, err := r.dec.Decode(pkt)
	if err != nil {
		// 分片未收齊 / 中途加入導致缺開頭，都是正常狀況，不算失敗。
		if r.isBenign(err) {
			return
		}
		r.fails++
		if r.fails == 1 || r.fails%50 == 0 {
			r.logf("rtspview %s: 重新打包解碼失敗（連續第 %d 次）: %v", r.name, r.fails, err)
		}
		if r.fails >= repackFailLimit {
			r.logf("rtspview %s: 重新打包連續失敗 %d 次，退回直通", r.name, r.fails)
			r.state = stOff
		}
		return
	}
	r.fails = 0

	r.emitAU(splitAnnexB(au), pkt.Timestamp)
}

// repackAnnexB 為 F4 的位元流重組：依 timestamp 把跨包切斷的 Annex-B 位元流
// 串回來，Marker 或 timestamp 變更即視為 AU 結束，切 NAL 重新打包送出。
func (r *repacker) repackAnnexB(pkt *rtp.Packet) {
	// 尚未開始累積且這包不以 start code 開頭：中途加入、缺了 AU 開頭的續傳片段，
	// 湊不回完整 NAL，丟棄等下一個 AU 開頭。
	if !r.abHasTS && !isAnnexBPayload(pkt.Payload) {
		return
	}
	// timestamp 變了 = 上一個 AU 結束（來源不送 Marker 時的保險）
	if r.abHasTS && pkt.Timestamp != r.abTS {
		r.flushAnnexB()
	}
	if !r.abHasTS {
		r.abTS = pkt.Timestamp
		r.abHasTS = true
	}
	r.abBuf = append(r.abBuf, pkt.Payload...)
	if len(r.abBuf) > abBufMax {
		if !r.abOverflow {
			r.abOverflow = true
			r.logf("rtspview %s: Annex-B 重組緩衝超過 %d bytes（來源不送 Marker 且 timestamp 不動？），丟棄重來", r.name, abBufMax)
		}
		r.abBuf, r.abHasTS = nil, false
		return
	}
	if pkt.Marker {
		r.flushAnnexB()
	}
}

// flushAnnexB 把累積的位元流依 start code 切成 NAL 並送出。
func (r *repacker) flushAnnexB() {
	buf, ts := r.abBuf, r.abTS
	r.abBuf, r.abHasTS = nil, false
	if len(buf) == 0 {
		return
	}
	r.emitAU(splitStartCodes(buf), ts)
}

// emitAU 為重新打包的共同出口：套 F3 的參數集併入規則後編碼送出。
func (r *repacker) emitAU(au [][]byte, ts uint32) {
	if !r.auHasVCL(au) {
		// 純參數集/非影像 AU：暫存待併，不單獨送出。in-band 參數集一到即整組
		// 汰換 SDP 預填的版本（以相機當下實際送的為準）。
		if r.stashFromSDP {
			r.stash, r.stashFromSDP = nil, false
		}
		r.stash = append(r.stash, au...)
		if len(r.stash) > stashMax {
			r.stash = r.stash[len(r.stash)-stashMax:]
		}
		return
	}
	if len(r.stash) > 0 {
		au = append(r.stash, au...)
		r.stash, r.stashFromSDP = nil, false
	}

	pkts, err := r.enc.Encode(au)
	if err != nil {
		r.logf("rtspview %s: 重新打包編碼失敗: %v", r.name, err)
		return
	}
	for _, o := range pkts {
		// Encoder 只產生 SSRC / 序號 / Marker，時戳需沿用來源以維持播放時序。
		o.Timestamp = ts
		r.out(o)
	}
}

// auHasVCL 判斷存取單元內是否含影像（VCL）NAL。
func (r *repacker) auHasVCL(au [][]byte) bool {
	for _, nalu := range au {
		if r.isVCLNAL(nalu) {
			return true
		}
	}
	return false
}

func (r *repacker) isBenign(err error) bool {
	for _, b := range r.benign {
		if errors.Is(err, b) {
			return true
		}
	}
	return false
}

// buildRepackCodec 依視訊格式建立對應的解／編碼器，並回傳該編碼器視為正常的
// （非失敗的）解碼錯誤。編碼器一律以 packetization-mode 1（非交錯）輸出，這是
// WebRTC 唯一通用的模式。
func buildRepackCodec(forma format.Format, initSeq *uint16) (nalDecoder, nalEncoder, []error, error) {
	switch f := forma.(type) {
	case *format.H264:
		dec, err := f.CreateDecoder()
		if err != nil {
			return nil, nil, nil, err
		}
		enc := &rtph264.Encoder{
			PayloadType:           f.PayloadTyp,
			PacketizationMode:     1,
			PayloadMaxSize:        repackMaxSize,
			InitialSequenceNumber: initSeq,
		}
		if err := enc.Init(); err != nil {
			return nil, nil, nil, err
		}
		return dec, enc, []error{
			rtph264.ErrMorePacketsNeeded,
			rtph264.ErrNonStartingPacketAndNoPrevious,
		}, nil

	case *format.H265:
		dec, err := f.CreateDecoder()
		if err != nil {
			return nil, nil, nil, err
		}
		enc := &rtph265.Encoder{
			PayloadType:           f.PayloadTyp,
			MaxDONDiff:            f.MaxDONDiff,
			PayloadMaxSize:        repackMaxSize,
			InitialSequenceNumber: initSeq,
		}
		if err := enc.Init(); err != nil {
			return nil, nil, nil, err
		}
		return dec, enc, []error{
			rtph265.ErrMorePacketsNeeded,
			rtph265.ErrNonStartingPacketAndNoPrevious,
		}, nil
	}
	return nil, nil, nil, fmt.Errorf("不支援重新打包的格式 %T", forma)
}

// splitAnnexB 把夾帶 Annex-B start code 的 NAL 拆成獨立 NAL（上述 F2）。
//
// rtph264 的解碼器已內建同樣的容錯，rtph265 則沒有，故統一在此再做一次；合規
// 來源掃不到 start code，會原樣返回不受影響。
func splitAnnexB(au [][]byte) [][]byte {
	need := false
	for _, nalu := range au {
		if hasStartCode(nalu) {
			need = true
			break
		}
	}
	if !need {
		return au
	}

	out := make([][]byte, 0, len(au)+2)
	for _, nalu := range au {
		if !hasStartCode(nalu) {
			out = append(out, nalu)
			continue
		}
		out = append(out, splitStartCodes(nalu)...)
	}
	return out
}

// isAnnexBPayload 判斷 RTP payload 是否以 Annex-B start code 開頭（F4 病徵）。
// 合規打包的首位元組不可能是 0x00：H.264 NAL 表頭 forbidden_zero+nal_ref_idc+type
// 全零屬未定義型別、H.265 表頭首位元組為 0 時第二位元組也必非 0（tid+1 ≥ 1），
// 皆湊不出 00 00 01 的前綴，故命中即可斷定。
func isAnnexBPayload(p []byte) bool {
	return len(p) >= 4 && p[0] == 0 && p[1] == 0 && (p[2] == 1 || (p[2] == 0 && p[3] == 1))
}

// selfContainedFU 判斷 payload 是否為「起始與結束位元同設的單包 FU」（F5 病徵，
// RFC 7798 §4.4.3 / RFC 6184 §5.8 明文禁止）。
func selfContainedFU(pl []byte, h265 bool) bool {
	if h265 {
		return len(pl) >= 3 && (pl[0]>>1)&0x3F == 49 && pl[2]&0xC0 == 0xC0
	}
	return len(pl) >= 2 && pl[0]&0x1F == 28 && pl[1]&0xC0 == 0xC0
}

// unwrapSelfContainedFU 把自成一包的 FU 還原成單一 NAL payload：
// 以 FU 表頭裡的原始型別重建 NAL 表頭，其餘欄位（forbidden/layer/tid 或 nri）
// 沿用 FU indicator/PayloadHdr，內容位元組原樣搬移（零轉碼）。
func unwrapSelfContainedFU(pl []byte, h265 bool) []byte {
	if h265 {
		// H.265：PayloadHdr(2B, type=49) + FU header(1B) → NAL header(2B) + 內容
		out := make([]byte, 0, len(pl)-1)
		out = append(out, (pl[0]&0x81)|((pl[2]&0x3F)<<1), pl[1])
		return append(out, pl[3:]...)
	}
	// H.264：FU indicator(1B, type=28) + FU header(1B) → NAL header(1B) + 內容
	out := make([]byte, 0, len(pl)-1)
	out = append(out, (pl[0]&0xE0)|(pl[1]&0x1F))
	return append(out, pl[2:]...)
}

// hasStartCode 掃描是否含 3 位元組 start code（4 位元組型式的後三碼相同，一併命中）。
func hasStartCode(b []byte) bool {
	for i := 0; i+2 < len(b); i++ {
		if b[i] == 0 && b[i+1] == 0 && b[i+2] == 1 {
			return true
		}
	}
	return false
}

// splitStartCodes 依 start code 切開一段 Annex-B 位元流。
func splitStartCodes(b []byte) [][]byte {
	var out [][]byte
	start := 0
	for i := 0; i+2 < len(b); {
		if b[i] != 0 || b[i+1] != 0 || b[i+2] != 1 {
			i++
			continue
		}
		end := i
		if end > start && b[end-1] == 0 { // 4 位元組型式的前導 0
			end--
		}
		if seg := trimTrailingZeros(b[start:end]); len(seg) > 0 {
			out = append(out, seg)
		}
		i += 3
		start = i
	}
	if seg := trimTrailingZeros(b[start:]); len(seg) > 0 {
		out = append(out, seg)
	}
	return out
}

// trimTrailingZeros 去掉 Annex-B 段尾的填充零（trailing_zero_8bits）。
func trimTrailingZeros(b []byte) []byte {
	for len(b) > 0 && b[len(b)-1] == 0 {
		b = b[:len(b)-1]
	}
	return b
}

// --- VCL（影像切片）NAL 判斷：裸 NAL 與 RTP payload 兩種層次，H.264 / H.265 各一組 ---

// isVCLNAL264 判斷裸 H.264 NAL 是否為影像切片（型別 1..5）。
func isVCLNAL264(nalu []byte) bool {
	if len(nalu) == 0 {
		return false
	}
	t := nalu[0] & 0x1F
	return t >= 1 && t <= 5
}

// isVCLNAL265 判斷裸 H.265 NAL 是否為影像切片（型別 0..31）。
func isVCLNAL265(nalu []byte) bool {
	if len(nalu) < 2 {
		return false
	}
	return (nalu[0]>>1)&0x3F < 32
}

// payloadHasVCL264 判斷 H.264 RTP payload 是否含影像切片（處理 FU-A/B 與 STAP-A）。
func payloadHasVCL264(p []byte) bool {
	if len(p) == 0 {
		return false
	}
	switch t := p[0] & 0x1F; t {
	case 28, 29: // FU-A / FU-B：原始型別在 FU header
		return len(p) > 1 && isVCLNAL264(p[1:])
	case 24: // STAP-A：逐一檢查內含 NAL
		off := 1
		for off+2 <= len(p) {
			size := int(p[off])<<8 | int(p[off+1])
			off += 2
			if off < len(p) && isVCLNAL264(p[off:]) {
				return true
			}
			off += size
		}
		return false
	default:
		return t >= 1 && t <= 5
	}
}

// payloadHasVCL265 判斷 H.265 RTP payload 是否含影像切片（處理 FU 與 AP 聚合）。
func payloadHasVCL265(p []byte) bool {
	if len(p) < 2 {
		return false
	}
	switch t := (p[0] >> 1) & 0x3F; t {
	case 49: // FU：原始型別在 FU header 低 6 位
		return len(p) > 2 && (p[2]&0x3F) < 32
	case 48: // AP：逐一檢查內含 NAL
		off := 2
		for off+2 <= len(p) {
			size := int(p[off])<<8 | int(p[off+1])
			off += 2
			if off < len(p) && isVCLNAL265(p[off:]) {
				return true
			}
			off += size
		}
		return false
	default:
		return t < 32
	}
}
