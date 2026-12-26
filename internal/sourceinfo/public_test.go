package sourceinfo

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestPublicProjectionIsOptInAndScoped(t *testing.T) {
	for _, raw := range []string{`{}`, `{"channel_id":"old","title":"private"}`, `{"integrated_recorder_public_v1":{"channel_id":"https://example.invalid"}}`, `{"integrated_recorder_public_v1":{"channel_id":"../name"}}`, `{"integrated_recorder_public_v1":{"channel_id":"A","started_at":"invalid"}}`, `{"integrated_recorder_public_v1":`} {
		if _, ok := Read(json.RawMessage(raw)); ok {
			t.Fatal("accepted untrusted channel identity")
		}
	}
	info, ok := Read(json.RawMessage(`{"session_ref":"private","title":"private","integrated_recorder_public_v1":{"channel_id":"a-4","channel_name":" 채널 ","title":"콘서트","access":"age_restricted","category":"game","started_at":"2025-05-01T00:00:00Z","foo":"private"}}`))
	if !ok || info.ChannelName != "채널" || info.Title != "콘서트" || info.Access != "age_restricted" || info.StartedAt == nil {
		t.Fatalf("public fields lost %+v", info)
	}
	first := info.Source("one", "opaque")
	info.ChannelName = "new"
	next := info.Source("one", "another")
	same := info.Source("one", "opaque")
	other := info.Source("two", "opaque")
	if !first.Valid("one") || first.Valid("two") || first.ChannelKey != next.ChannelKey || first.BroadcastKey == next.BroadcastKey || first.BroadcastKey != same.BroadcastKey || first.ChannelKey == other.ChannelKey || first.BroadcastKey == other.BroadcastKey || info.Source("one", "").BroadcastKey != "" {
		t.Fatal("unstable channel or session scope")
	}
	encoded, _ := json.Marshal(first)
	if strings.Contains(string(encoded), "private") || strings.Contains(string(encoded), "opaque") {
		t.Fatal("private data leaked")
	}
	if Text("https://example.invalid/?x", 128) != "" || Text("a\nb", 128) != "" || Text("x\u202ey", 128) != "" {
		t.Fatal("unsafe labels")
	}
}
