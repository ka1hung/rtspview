package rtspview

import (
	"errors"
	"io"
	"net"
	"os"
	"sync/atomic"
	"time"
)

// 本檔處理「WebRTC 影音共用 UDP socket」的存活問題。
//
// 結構性風險：UDPPort 模式下，全程序所有 PeerConnection 的影音共用同一個 UDP
// socket（ICE UDP Mux），而 pion 只用「一個 goroutine」讀它。那個讀取迴圈遇到
// 任何非 timeout 的錯誤就直接 return，並在 defer 裡把整個 mux 關掉（pion/ice
// udp_mux.go connWorker）。mux 一關：現有連線全斷、新連線也拿不到 host 候選，
// 全系統影像同時停擺——而且程式裡沒有任何重建路徑，只能重啟服務。
//
// 也就是說「一個封包層級的錯誤」＝「全系統影像陣亡」。這個放大倍率才是問題，
// 至於錯誤從哪來則有很多可能：
//
//   - WSAEMSGSIZE：收到超過接收緩衝區的 UDP 封包（網路上任何東西都能送）。
//   - 網卡上下線、介面重設之際的暫時性錯誤。
//   - 非 Windows 平台上 ICMP 引發的 ECONNREFUSED。
//
// 註：Windows 最惡名昭彰的那條路（送封包給已消失的對端 → 對方回 ICMP Port
// Unreachable → 自己下次 recvfrom 收到 WSAECONNRESET）已由 Go 標準庫堵住：
// net/fd_windows.go 的 netFD.init() 對每個 UDP socket 下 SIO_UDP_CONNRESET=0
// 與 SIO_UDP_NETRESET=0（go.dev/issue/5834、/68614）。本機實測確認無法重現，
// 故不需另外自己下 ioctl。
//
// safePacketConn 的作用是把上面整類問題一次收斂：封包層級的錯誤就停在封包層級，
// 不准升級成「共用 socket 死亡」。這正是 UDP 本來的語意（不保證送達），也是
// 一個服務多個對端的 UDP socket 唯一安全的做法。
const (
	// udpErrBurst 為連續錯誤幾次後開始插入短暫休息，避免極端情況下空轉吃 CPU。
	udpErrBurst = 32
	// udpErrPause 為上述休息長度（仍遠小於任何人眼可察的中斷）。
	udpErrPause = 5 * time.Millisecond
)

// listenUDPMux 開啟共用的影音 UDP socket 並包上 safePacketConn。
// 回傳的 conn 可直接交給 webrtc.NewICEUDPMux。
func listenUDPMux(port int, logf func(string, ...any)) (*safePacketConn, error) {
	conn, err := net.ListenUDP("udp", &net.UDPAddr{Port: port})
	if err != nil {
		return nil, err
	}
	return &safePacketConn{PacketConn: conn, logf: logf}, nil
}

// safePacketConn 讓「單一封包／單一對端造成的錯誤」不會終結整個共用 socket。
//
// 只有 socket 真的被關閉、或呼叫端自己設的 deadline 到期，才往上回報錯誤；
// 其餘一律當作「這個封包沒收到／沒送出」繼續運作。
type safePacketConn struct {
	net.PacketConn
	logf func(string, ...any)

	swallowed atomic.Uint64 // 累計吸收的錯誤數（診斷用）
}

// ReadFrom 讀取下一個封包；遇到可吸收的錯誤時自動略過並繼續讀，
// 使呼叫端（pion 的 connWorker）不會因為單一封包而結束迴圈、拖垮整個 mux。
func (c *safePacketConn) ReadFrom(p []byte) (int, net.Addr, error) {
	streak := 0
	for {
		n, addr, err := c.PacketConn.ReadFrom(p)
		if err == nil {
			return n, addr, nil
		}
		if udpPropagate(err) {
			return n, addr, err
		}
		c.note("讀取", err)
		if streak++; streak%udpErrBurst == 0 {
			time.Sleep(udpErrPause)
		}
	}
}

// WriteTo 送出封包；可吸收的錯誤一律吞掉並回報為已送出。
//
// 這類錯誤未必屬於當下這個目的地（作業系統可能把先前某個對端造成的錯誤，
// 記在 socket 上而在下一次操作才浮現），往上報只會讓 pion 誤判無辜的連線壞掉。
func (c *safePacketConn) WriteTo(p []byte, addr net.Addr) (int, error) {
	n, err := c.PacketConn.WriteTo(p, addr)
	if err == nil || udpPropagate(err) {
		return n, err
	}
	c.note("寫入", err)
	return len(p), nil
}

// Swallowed 回傳累計吸收的錯誤次數（供診斷；正常內網長時間為 0）。
func (c *safePacketConn) Swallowed() uint64 { return c.swallowed.Load() }

// note 記錄被吸收的錯誤：頭幾次照實記，之後以 2 的冪次遞減頻率，避免洗版。
func (c *safePacketConn) note(op string, err error) {
	n := c.swallowed.Add(1)
	if c.logf == nil {
		return
	}
	if n <= 3 || n&(n-1) == 0 {
		c.logf("rtspview: 影音 UDP %s錯誤已吸收（累計 %d 次，不影響其他觀看者）: %v", op, n, err)
	}
}

// udpPropagate 判斷錯誤是否該原樣往上報：
//
//   - socket 已關閉（net.ErrClosed / io.EOF）：這是關機流程，必須讓 pion 收工。
//   - 逾時：呼叫端自己設的 deadline，語意屬於呼叫端，吞掉會讓 ReadFrom 永不返回。
//
// 其餘皆屬於「單一封包／單一對端」的問題，一律吸收。
func udpPropagate(err error) bool {
	if err == nil {
		return false
	}
	return os.IsTimeout(err) || errors.Is(err, net.ErrClosed) || errors.Is(err, io.EOF)
}
