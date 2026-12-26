package management

import (
	"os"
	"strings"
	"testing"
	"time"

	"github.com/integrated-recorder/core/internal/sourceinfo"
)

func TestChannelProjectionLifecycle(t *testing.T) {
	root := t.TempDir()
	open := func() *Store {
		t.Helper()
		s, err := Open(root)
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	s := open()
	id := strings.Repeat("6", 32)
	if got, err := s.RecordingSource(id, "fixture"); err != nil || got != nil {
		t.Fatal("legacy record must remain unclassified")
	}
	now := time.Now().UTC()
	src := sourceinfo.Public{ChannelID: "stable-id", Title: strings.Repeat("<", 4096), StartedAt: &now}.Source("fixture", "session")
	if err := s.RecordSource(id, "fixture", src); err != nil {
		t.Fatal(err)
	}
	if err := s.RecordSource(id, "fixture", src); err != nil {
		t.Fatal("not idempotent", err)
	}
	if err := s.RecordSource(id, "fixture", sourceinfo.Public{ChannelID: "different"}.Source("fixture", "session")); err == nil {
		t.Fatal("reclassified an existing recording")
	}
	s = open()
	got, err := s.RecordingSource(id, "fixture")
	if err != nil || got == nil || got.Title != src.Title || got.BroadcastKey != src.BroadcastKey || !now.Equal(*got.StartedAt) {
		t.Fatal("lost on restart", err)
	}
	*got.StartedAt = time.Time{}
	if again, _ := s.RecordingSource(id, "fixture"); again.StartedAt.IsZero() {
		t.Fatal("returned mutable internal time")
	}
	if _, err := s.RecordingSource(id, "other"); err == nil {
		t.Fatal("accepted the wrong adapter")
	}
	if err := os.WriteFile(s.sourcePath(id), []byte("{"), 0600); err != nil {
		t.Fatal(err)
	}
	s = open()
	if _, err := s.RecordingSource(id, "fixture"); err == nil {
		t.Fatal("silently treated corruption as unclassified")
	}
	if err := s.ForgetRecording(id); err != nil {
		t.Fatal(err)
	}
	if got, err := open().RecordingSource(id, "fixture"); err != nil || got != nil {
		t.Fatal("deleted projection resurrected")
	}
	if err := s.RecordSource("../invalid", "fixture", src); err == nil {
		t.Fatal("unsafe ID accepted")
	}
}
