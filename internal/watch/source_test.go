package watch

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/integrated-recorder/core/internal/adapterproto"
	"github.com/integrated-recorder/core/internal/sourceinfo"
)

func TestWatchSourceProjectionFailureDoesNotRetrySuccessfulRecording(t *testing.T) {
	adapter := &fakeAdapterRuntime{check: func(int) (adapterproto.WatchCheckResult, error) {
		media := testMedia()
		media.Metadata = json.RawMessage(`{"integrated_recorder_public_v1":{"channel_id":"live-123","title":"at start"}}`)
		return adapterproto.WatchCheckResult{State: "live", SessionRef: "session", Media: &media}, nil
	}}
	manager := newFakeRecordingManager()
	observed := 0
	service, view := newTestService(t, adapter, manager, Options{RecordSource: func(id, adapterID string, src sourceinfo.Source) error {
		observed++
		if id == "" || src.ChannelID != "live-123" || !src.Valid(adapterID) {
			t.Fatal("wrong watch projection")
		}
		return errors.New("synthetic unavailable")
	}})
	if err := service.runCheck(context.Background(), view.ID); err != nil {
		t.Fatal(err)
	}
	runtime := getRuntime(t, service, view.ID)
	recording, err := manager.Get(runtime.ActiveRecordingID)
	if err != nil || recording == nil || recording.Title != "at start" || observed != 1 || runtime.State != StateRecording {
		t.Fatal("start or title failed", err)
	}
	if got := service.OriginID(recording.ID); got != view.ID || service.OriginID("unknown") != "" {
		t.Fatalf("unexpected origin %q", got)
	}
	if err := service.Delete(view.ID); err != nil || service.OriginID(recording.ID) != "" {
		t.Fatalf("deleted watch link remained: %v", err)
	}
}
