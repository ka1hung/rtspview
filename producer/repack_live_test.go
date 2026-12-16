package producer

// 現場連線實測（拋棄式診斷用，平常自動跳過）：
//
//	RTSPDIAG_URL="rtsp://user:pass@ip:port/path" go test -run TestLiveRepack -v ./rtspview/producer/
//
// 以真正的系統管線（gortsplib 拉流 → repacker）收流數秒，把 repacker 的輸出
// 用標準解碼器解回，驗證「重新打包後的 RTP 是否為瀏覽器可解的合規流」，並
// 從流內挖出 SPS 解出解析度/層級（SDP 不帶 sprop 時 rtspdiag 看不到這些）。
// 用來切分「repacker 還有問題」vs「WebRTC/瀏覽器層問題」。

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/bluenviron/gortsplib/v5/pkg/format"
	mch265 "github.com/bluenviron/mediacommon/v2/pkg/codecs/h265"
	"github.com/pion/rtp"
)

func TestLiveRepack(t *testing.T) {
	url := os.Getenv("RTSPDIAG_URL")
	if url == "" {
		t.Skip("未設 RTSPDIAG_URL，跳過現場實測")
	}

	var out []*rtp.Packet
	var h265 *format.H265
	// 與 camsvc 相同的接線：producer 直通 → repacker → out
	p := &RTSP{
		URL: url, Codec: CodecH265, Name: "live-test",
		Logf: func(f string, a ...any) { t.Logf(f, a...) },
	}
	// RTSP.Run 內部自建 repacker，這裡收它的輸出
	p.Out = func(pkt *rtp.Packet) { out = append(out, pkt) }

	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
	defer cancel()
	err := p.Run(ctx)
	if err != nil && ctx.Err() == nil {
		t.Fatalf("拉流失敗: %v", err)
	}
	t.Logf("收到 repacker 輸出 %d 個封包", len(out))
	if len(out) == 0 {
		t.Fatal("repacker 無輸出")
	}

	// 合規性：MTU、序號連續、不得以 start code 開頭
	for i, pk := range out {
		if len(pk.Payload) > 1400 {
			t.Errorf("第 %d 個輸出封包 %d bytes 超過 MTU", i, len(pk.Payload))
			break
		}
		if isAnnexBPayload(pk.Payload) {
			t.Errorf("第 %d 個輸出封包以 start code 開頭（未重組）", i)
			break
		}
		if i > 0 && pk.SequenceNumber != out[i-1].SequenceNumber+1 {
			t.Errorf("序號不連續：第 %d 個 %d，前一個 %d", i, pk.SequenceNumber, out[i-1].SequenceNumber)
			break
		}
	}

	// 用標準解碼器解回 AU，逐一報告內容
	h265 = &format.H265{PayloadTyp: 96}
	dec, err := h265.CreateDecoder()
	if err != nil {
		t.Fatalf("建立驗證解碼器: %v", err)
	}
	auCount, kfCount := 0, 0
	var spsBytes []byte
	for _, pk := range out {
		au, err := dec.Decode(pk)
		if err != nil {
			continue
		}
		auCount++
		desc := ""
		hasIRAP, hasVPS, hasSPS, hasPPS := false, false, false, false
		for _, nalu := range au {
			ty := (nalu[0] >> 1) & 0x3F
			desc += fmt.Sprintf("%d(%dB) ", ty, len(nalu))
			switch {
			case ty >= 16 && ty <= 21:
				hasIRAP = true
			case ty == 32:
				hasVPS = true
			case ty == 33:
				hasSPS = true
				spsBytes = nalu
			case ty == 34:
				hasPPS = true
			}
		}
		if hasIRAP {
			kfCount++
			t.Logf("關鍵幀 AU（ts=%d）: %s  VPS=%v SPS=%v PPS=%v", pk.Timestamp, desc, hasVPS, hasSPS, hasPPS)
			if !hasVPS || !hasSPS || !hasPPS {
				t.Errorf("關鍵幀 AU 缺參數集（VPS=%v SPS=%v PPS=%v）——瀏覽器解不了", hasVPS, hasSPS, hasPPS)
			}
		} else if auCount <= 5 {
			t.Logf("一般 AU（ts=%d）: %s", pk.Timestamp, desc)
		}
	}
	t.Logf("共解回 %d 個 AU，其中關鍵幀 %d 個", auCount, kfCount)
	if auCount == 0 || kfCount == 0 {
		t.Fatal("解不回任何 AU / 關鍵幀——repacker 輸出仍不合規")
	}

	// 挖 SPS：解析度 / profile / level（瀏覽器硬解相容性的關鍵）
	if spsBytes != nil {
		var sps mch265.SPS
		if err := sps.Unmarshal(spsBytes); err != nil {
			t.Logf("SPS 解析失敗（%v），原始 hex: %x", err, spsBytes)
		} else {
			t.Logf("★ 解析度: %dx%d  profile=%d tier=%d level=%d  fps≈%.1f",
				sps.Width(), sps.Height(),
				sps.ProfileTierLevel.GeneralProfileIdc,
				sps.ProfileTierLevel.GeneralTierFlag,
				sps.ProfileTierLevel.GeneralLevelIdc,
				sps.FPS())
		}
	} else {
		t.Log("流內沒挖到 SPS")
	}
}
