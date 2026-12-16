package rtspview

import (
	"testing"

	"github.com/ka1hung/rtspview/producer"

	"github.com/pion/webrtc/v4"
)

// H.264 profile-level-id 必須正規化成 pion 預設 MediaEngine 有註冊的值，否則無法與
// 瀏覽器協商；且 High/Main 來源要宣告成相符 profile，Baseline 維持原宣告不變。
func TestH264ProfileLevelIDNormalization(t *testing.T) {
	cases := []struct {
		name   string
		source string
		want   string
	}{
		{"High(相機實測 64001e)", "64001E", "64001f"},
		{"High 已是 64001f", "64001F", "64001f"},
		{"Main", "4D0029", "4d001f"},
		{"Baseline 沿用原宣告", "42E01F", "42e01f"},
		{"Constrained Baseline", "42C01E", "42e01f"},
		{"偵測不到退回 Baseline", "", "42e01f"},
		{"過短退回 Baseline", "6", "42e01f"},
	}
	for _, c := range cases {
		if got := h264ProfileLevelID(c.source); got != c.want {
			t.Errorf("%s: h264ProfileLevelID(%q)=%q，應為 %q", c.name, c.source, got, c.want)
		}
	}
}

// High profile 來源的 track 能力必須宣告 High（64001f），這樣瀏覽器才會建 High 解碼器
// 而非 Baseline，直通的 High 位元流才解得出畫面。
func TestCodecCapabilityH264HighProfile(t *testing.T) {
	cap := codecCapability(producer.CodecH264, "64001E")
	if cap.MimeType != webrtc.MimeTypeH264 {
		t.Fatalf("MimeType=%s，應為 H264", cap.MimeType)
	}
	want := "level-asymmetry-allowed=1;packetization-mode=1;profile-level-id=64001f"
	if cap.SDPFmtpLine != want {
		t.Fatalf("SDPFmtpLine=%q，應為 %q", cap.SDPFmtpLine, want)
	}
}
