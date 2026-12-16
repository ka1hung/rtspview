package rtspview

import (
	"io"
	"net"
	"syscall"
	"testing"
	"time"
)

// scriptedConn 是可編劇本的假 socket：依序回吐指定的結果，模擬「讀到錯誤」。
type scriptedConn struct {
	net.PacketConn // 未實作的方法用不到；呼叫到會 panic（測試中即為錯誤）
	steps          []step
	i              int
}

type step struct {
	payload string
	err     error
}

func (c *scriptedConn) ReadFrom(p []byte) (int, net.Addr, error) {
	if c.i >= len(c.steps) {
		return 0, nil, io.EOF // 劇本演完＝socket 收工
	}
	s := c.steps[c.i]
	c.i++
	if s.err != nil {
		return 0, nil, s.err
	}
	n := copy(p, s.payload)
	return n, &net.UDPAddr{IP: net.IPv4(10, 0, 0, 1), Port: 5000}, nil
}

func (c *scriptedConn) WriteTo(p []byte, _ net.Addr) (int, error) {
	if c.i >= len(c.steps) {
		return len(p), nil
	}
	s := c.steps[c.i]
	c.i++
	return 0, s.err
}

// timeoutErr 為滿足 net.Error 且 Timeout()==true 的錯誤（模擬 read deadline 到期）。
type timeoutErr struct{}

func (timeoutErr) Error() string { return "i/o timeout" }
func (timeoutErr) Timeout() bool { return true }

// TestSafePacketConnSwallowsPeerErrors 驗證核心保護：單一封包層級的錯誤被吸收，
// 讀取繼續往下走拿到真正的封包——而不是把錯誤往上丟（pion 收到就會關掉整個 mux）。
func TestSafePacketConnSwallowsPeerErrors(t *testing.T) {
	// 這三種都是「某個對端 / 某個封包」的問題，不該波及共用 socket。
	peerErrs := []error{
		&net.OpError{Op: "read", Err: syscall.ECONNRESET},
		&net.OpError{Op: "read", Err: syscall.ECONNREFUSED},
		&net.OpError{Op: "read", Err: syscall.EMSGSIZE},
	}
	for _, bad := range peerErrs {
		fake := &scriptedConn{steps: []step{{err: bad}, {payload: "real-packet"}}}
		c := &safePacketConn{PacketConn: fake}

		buf := make([]byte, 64)
		n, addr, err := c.ReadFrom(buf)
		if err != nil {
			t.Fatalf("%v: 錯誤被往上報了（pion 收到就會關掉整個 mux）: %v", bad, err)
		}
		if got := string(buf[:n]); got != "real-packet" {
			t.Fatalf("%v: 應讀到後續的真封包，實得 %q", bad, got)
		}
		if addr == nil {
			t.Fatalf("%v: 位址不該為 nil（pion 會據此 return 並關掉 mux）", bad)
		}
		if c.Swallowed() != 1 {
			t.Fatalf("%v: 吸收計數應為 1，實得 %d", bad, c.Swallowed())
		}
	}
}

// TestSafePacketConnSwallowsBurst 驗證連續多次錯誤仍能撐到真封包（不是只擋一次）。
func TestSafePacketConnSwallowsBurst(t *testing.T) {
	steps := make([]step, 0, 101)
	for i := 0; i < 100; i++ {
		steps = append(steps, step{err: &net.OpError{Op: "read", Err: syscall.ECONNRESET}})
	}
	steps = append(steps, step{payload: "ok"})

	c := &safePacketConn{PacketConn: &scriptedConn{steps: steps}}
	buf := make([]byte, 16)
	n, _, err := c.ReadFrom(buf)
	if err != nil || string(buf[:n]) != "ok" {
		t.Fatalf("連續錯誤後應仍讀到封包，實得 %q err=%v", string(buf[:n]), err)
	}
	if c.Swallowed() != 100 {
		t.Fatalf("吸收計數應為 100，實得 %d", c.Swallowed())
	}
}

// TestSafePacketConnPropagatesFatal 驗證該讓上層知道的錯誤仍會往上報：
// socket 關閉必須讓 pion 正常收工，逾時必須交還給設 deadline 的呼叫端
// （吞掉逾時會讓 ReadFrom 永不返回）。
func TestSafePacketConnPropagatesFatal(t *testing.T) {
	cases := []struct {
		name string
		err  error
	}{
		{"socket 已關閉", net.ErrClosed},
		{"EOF", io.EOF},
		{"讀取逾時", timeoutErr{}},
	}
	for _, tc := range cases {
		c := &safePacketConn{PacketConn: &scriptedConn{steps: []step{{err: tc.err}, {payload: "unreachable"}}}}
		done := make(chan error, 1)
		go func() {
			_, _, err := c.ReadFrom(make([]byte, 16))
			done <- err
		}()
		select {
		case err := <-done:
			if err == nil {
				t.Fatalf("%s: 應往上報錯誤，卻被吸收了", tc.name)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("%s: ReadFrom 沒有返回（被吸收進無限迴圈）", tc.name)
		}
	}
}

// TestSafePacketConnWriteSwallows 驗證寫入端同樣不讓單一目的地的錯誤往上冒
// （作業系統可能把別的對端造成的錯誤，記在 socket 上而在此刻才浮現）。
func TestSafePacketConnWriteSwallows(t *testing.T) {
	fake := &scriptedConn{steps: []step{{err: &net.OpError{Op: "write", Err: syscall.ECONNRESET}}}}
	c := &safePacketConn{PacketConn: fake}

	payload := []byte("rtp-packet")
	n, err := c.WriteTo(payload, &net.UDPAddr{IP: net.IPv4(10, 0, 0, 2), Port: 6000})
	if err != nil {
		t.Fatalf("寫入錯誤不該往上報: %v", err)
	}
	if n != len(payload) {
		t.Fatalf("應回報整包已送出，實得 %d/%d", n, len(payload))
	}
	if c.Swallowed() != 1 {
		t.Fatalf("吸收計數應為 1，實得 %d", c.Swallowed())
	}
}

// TestListenUDPMuxRealSocket 驗證包裝後的 socket 仍是可正常收送的真 UDP socket
// （LocalAddr 型別正確——pion 建 mux 時會對它做 *net.UDPAddr 斷言）。
func TestListenUDPMuxRealSocket(t *testing.T) {
	c, err := listenUDPMux(0, nil)
	if err != nil {
		t.Fatalf("開 socket 失敗: %v", err)
	}
	defer c.Close()

	addr, ok := c.LocalAddr().(*net.UDPAddr)
	if !ok {
		t.Fatalf("LocalAddr 型別為 %T，pion 的 *net.UDPAddr 斷言會失敗", c.LocalAddr())
	}

	sender, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatalf("開送端失敗: %v", err)
	}
	defer sender.Close()

	target := &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: addr.Port}
	if _, err := sender.WriteTo([]byte("hello"), target); err != nil {
		t.Fatalf("送出失敗: %v", err)
	}

	_ = c.SetReadDeadline(time.Now().Add(3 * time.Second))
	buf := make([]byte, 64)
	n, _, err := c.ReadFrom(buf)
	if err != nil {
		t.Fatalf("收取失敗: %v", err)
	}
	if string(buf[:n]) != "hello" {
		t.Fatalf("收到 %q，預期 \"hello\"", string(buf[:n]))
	}
	if c.Swallowed() != 0 {
		t.Fatalf("正常路徑不該吸收任何錯誤，實得 %d", c.Swallowed())
	}
}

// TestUDPPropagateClassification 釘住分類規則本身，避免日後誤把致命錯誤歸為可吸收。
func TestUDPPropagateClassification(t *testing.T) {
	if !udpPropagate(net.ErrClosed) || !udpPropagate(io.EOF) || !udpPropagate(timeoutErr{}) {
		t.Fatal("關閉 / EOF / 逾時必須往上報")
	}
	if udpPropagate(nil) {
		t.Fatal("nil 不是錯誤")
	}
	for _, e := range []error{syscall.ECONNRESET, syscall.ECONNREFUSED, syscall.EMSGSIZE, syscall.EHOSTUNREACH} {
		if udpPropagate(&net.OpError{Op: "read", Err: e}) {
			t.Fatalf("%v 屬於單一對端問題，應被吸收", e)
		}
	}
}
