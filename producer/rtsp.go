// Package producer 從 RTSP 來源拉流，將視訊 RTP 封包經 sink 直通（passthrough）送出。
package producer

import (
	"context"
	"errors"
	"fmt"

	"github.com/bluenviron/gortsplib/v5"
	"github.com/bluenviron/gortsplib/v5/pkg/base"
	"github.com/bluenviron/gortsplib/v5/pkg/description"
	"github.com/bluenviron/gortsplib/v5/pkg/format"
	"github.com/pion/rtp"
)

// ErrUnsupportedCodec 表示來源沒有可直通的 H.264 / H.265 視訊軌。
//
// 2026 起主流瀏覽器（Chrome 136+ / Safari 18+）WebRTC 原生支援 H.265，故 H.264 與
// H.265 皆採零轉碼直通；其餘編碼（如 MJPEG）無法直通，回此錯誤。
var ErrUnsupportedCodec = errors.New("來源無可直通的 H.264 / H.265 視訊軌")

// RTSP 為單一 RTSP 來源的 passthrough producer，將指定編碼的視訊 RTP 經 Out 送出。
//
// Codec 由上層先以 Probe 偵測後帶入，使對應的 WebRTC track 能宣告相符的編碼
// （見 api 層 codec→capability 對應）；本 producer 不做轉碼，原樣轉送 RTP。
type RTSP struct {
	URL   string
	Codec Codec
	Out   func(*rtp.Packet) // fan-out sink（由 Stream.Broadcast 提供）

	// Name 為日誌識別（通常帶 stream key）。URL 含帳密，不可入日誌。
	Name string
	// Logf 為日誌輸出（可為 nil＝靜音）。
	Logf func(format string, args ...any)
}

// Run 連線、取流並把視訊 RTP 經 Out 直通送出，直到 ctx 取消或發生錯誤。
// 回傳的錯誤交由上層（Stream 生命週期）決定是否重連。
func (p *RTSP) Run(ctx context.Context) error {
	u, err := base.ParseURL(p.URL)
	if err != nil {
		return fmt.Errorf("parse rtsp url: %w", err)
	}

	// 強制 RTSP over TCP（interleaved）：避免 UDP 在區域網路/無線下掉封包，
	// 否則 NAL 不完整會導致瀏覽器解不出畫面、卡在「連線中」。
	tcp := gortsplib.ProtocolTCP
	c := &gortsplib.Client{Scheme: u.Scheme, Host: u.Host, Protocol: &tcp}
	// 明文 rtsp：清理不合規 SDP（剔除 gortsplib 無法解析的媒體軌），使含壞軌的
	// 攝影機仍能完成 DESCRIBE/SETUP/PLAY（見 sdpclean.go）。
	if u.Scheme == "rtsp" {
		c.DialContext = CleanDialContext
	}
	if err := c.Start(); err != nil {
		return fmt.Errorf("rtsp start: %w", err)
	}
	defer c.Close()

	desc, _, err := c.Describe(u)
	if err != nil {
		return fmt.Errorf("rtsp describe: %w", err)
	}

	// 依先前偵測到的編碼取對應視訊軌；取不到代表來源與偵測不符（如中途換流）。
	medi, forma := findVideo(desc, p.Codec)
	if medi == nil {
		return ErrUnsupportedCodec
	}

	if err := c.SetupAll(desc.BaseURL, []*description.Media{medi}); err != nil {
		return fmt.Errorf("rtsp setup: %w", err)
	}

	// 將每個 RTP 封包經 Out 送出；Stream 負責 fan-out 給各觀看者。
	// 中間的 repacker 預設純直通，只有偵測到來源未依 MTU 分片時才重新打包
	// （零轉碼，僅重新分片；見 repack.go）。
	rp := newRepacker(p.Name, forma, p.Out, p.Logf)
	c.OnPacketRTP(medi, forma, rp.handle)

	if _, err := c.Play(nil); err != nil {
		return fmt.Errorf("rtsp play: %w", err)
	}

	// 等待 ctx 取消或來源錯誤（讀取逾時、斷線等），兩者擇一返回。
	errCh := make(chan error, 1)
	go func() { errCh <- c.Wait() }()

	select {
	case <-ctx.Done():
		return ctx.Err()
	case err := <-errCh:
		if err == nil {
			return errors.New("rtsp stream ended")
		}
		return fmt.Errorf("rtsp stream: %w", err)
	}
}

// findVideo 依 codec 取出對應的視訊媒體與格式（供 SetupAll / OnPacketRTP 使用）。
func findVideo(desc *description.Session, codec Codec) (*description.Media, format.Format) {
	switch codec {
	case CodecH264:
		var f *format.H264
		if medi := desc.FindFormat(&f); medi != nil {
			return medi, f
		}
	case CodecH265:
		var f *format.H265
		if medi := desc.FindFormat(&f); medi != nil {
			return medi, f
		}
	}
	return nil, nil
}
