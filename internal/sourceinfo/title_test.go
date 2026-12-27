package sourceinfo

import (
	"testing"
	"time"
)

func TestRecordingTitlePriorityAndPrivacy(t *testing.T) {
	at := time.Date(2026, 12, 27, 21, 49, 0, 0, time.Local)
	for _, tc := range []struct{ explicit, broadcast, channel, platform, want string }{
		{" My name ", "Live", "Channel", "hls", "My name"},
		{"  ", " Live ", "Channel", "hls", "Live"},
		{"", "  ", " Channel ", "hls", "Channel"},
		{"", "https://example.test/?token=x", "/private/path", "hls", "HLS · 2026-12-27 21:49"},
		{"", "NID_AUT=redacted", "Streamer", "chzzk", "Streamer"},
		{"", "token=secret", `C:\\private\\file`, "https://private.test", "Recording · 2026-12-27 21:49"},
	} {
		if got := RecordingTitle(tc.explicit, tc.broadcast, tc.channel, tc.platform, at); got != tc.want {
			t.Errorf("got %q, want %q", got, tc.want)
		}
	}
}
