package producer

import (
	"encoding/hex"
	"fmt"
	"strings"
	"time"

	"github.com/bluenviron/gortsplib/v5"
	"github.com/bluenviron/gortsplib/v5/pkg/base"
	"github.com/bluenviron/gortsplib/v5/pkg/format"
)

// Codec 為偵測到的視訊編碼類別。
type Codec string

const (
	CodecH264  Codec = "h264"
	CodecH265  Codec = "h265"
	CodecOther Codec = "other"
)

// probeTimeout 為偵測連線/讀取的逾時上限：避免不可達的來源（封包被防火牆丟棄、
// 無路由）讓 TCP connect 卡到 OS 預設逾時，進而拖住 WebRTC 起播流程。
//
// 刻意與「實際拉流」用的逾時一致（rtsp.go 的 producer 未設 ReadTimeout，走
// gortsplib 預設 10s）：偵測若比實際拉流更沒耐心，就會產生「明明拉得到、偵測卻
// 失敗」的假陰性，進而落入猜編碼的路徑而猜錯。偵測不該比它要保護的事情更嚴格。
const probeTimeout = 10 * time.Second

// Probe 以 RTSP DESCRIBE 偵測來源的視訊編碼，供上層決定 WebRTC track 宣告的 codec。
//
// 純 gortsplib（純 Go、無外部相依），與實際拉流的 passthrough producer 使用同一套
// SDP 解析：能偵測到的編碼，producer 必能據此 setup/play；反之 gortsplib 無法解析的
// 來源，producer 本就無法直通，故無須另尋偵測退路（H.265 轉碼移除後 ffprobe 退路一併淘汰）。
//
// 對 H.264 另回傳來源 SPS 推導出的 profile-level-id（6 hex，如 "64001E"）：直通不轉碼，
// 瀏覽器須以「與來源相符的 profile」建解碼器，否則 High profile 影像會協商成 Baseline
// 解碼器而解不出畫面（連得上卻黑畫面）。非 H.264 或無 SPS 時回空字串。
func Probe(url string) (codec Codec, h264ProfileLevelID string, err error) {
	u, err := base.ParseURL(url)
	if err != nil {
		return CodecOther, "", fmt.Errorf("parse rtsp url: %w", err)
	}
	c := &gortsplib.Client{
		Scheme:       u.Scheme,
		Host:         u.Host,
		ReadTimeout:  probeTimeout,
		WriteTimeout: probeTimeout,
	}
	// 明文 rtsp：清理不合規 SDP（剔除 gortsplib 無法解析的媒體軌），使含壞軌的
	// 攝影機仍能偵測到 H.264/H.265 視訊軌（見 sdpclean.go）。
	if u.Scheme == "rtsp" {
		c.DialContext = CleanDialContext
	}
	if err := c.Start(); err != nil {
		return CodecOther, "", fmt.Errorf("rtsp start: %w", err)
	}
	defer c.Close()

	desc, _, err := c.Describe(u)
	if err != nil {
		return CodecOther, "", fmt.Errorf("rtsp describe: %w", err)
	}

	var h264 *format.H264
	if desc.FindFormat(&h264) != nil {
		var plid string
		if len(h264.SPS) >= 4 {
			// profile-level-id = SPS 的 profile_idc / constraint / level 三個位元組。
			plid = strings.ToUpper(hex.EncodeToString(h264.SPS[1:4]))
		}
		return CodecH264, plid, nil
	}
	var h265 *format.H265
	if desc.FindFormat(&h265) != nil {
		return CodecH265, "", nil
	}
	return CodecOther, "", nil
}
