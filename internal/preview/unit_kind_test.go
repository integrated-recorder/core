package preview

import (
	"context"
	"errors"
	"testing"

	"github.com/integrated-recorder/core/internal/domain"
)

func TestArchiveOnlyUnitsNeverProducePreviews(t *testing.T) {
	for _, kind := range []domain.UnitKind{domain.UnitBytes, domain.UnitPackets} {
		t.Run(string(kind), func(t *testing.T) {
			fixture := newPreviewFixture(t, 2, false, "normal")
			fixture.recording.UnitKind = kind
			service := fixture.open(t)
			defer service.Close(context.Background())
			id := fixture.recording.ID

			if _, err := service.SetMode(id, ModeSegment); !errors.Is(err, ErrUnavailable) {
				t.Fatalf("enable preview: got %v, want unavailable", err)
			}
			// A policy and index left on disk must not resurrect preview work
			// or expose an old thumbnail when the service resumes.
			service.mu.Lock()
			service.policies[id] = Policy{Version: 1, Mode: ModeSegment}
			idx := service.indexLocked(id)
			idx.Items = []Frame{{ArchiveOrdinal: 1}}
			service.mu.Unlock()
			if err := service.Reconcile(); err != nil {
				t.Fatal(err)
			}
			summary := service.Summary(fixture.recording)
			if summary.Available || summary.FrameCount != 0 || summary.ImageArchiveOrdinal != nil || summary.State != StateUnavailable {
				t.Fatalf("archive-only summary: %+v", summary)
			}
			if _, err := service.Items(fixture.recording, SamplingUniform, 10, 0); !errors.Is(err, ErrUnavailable) {
				t.Fatalf("list previews: got %v", err)
			}
			if file, _, err := service.OpenFrame(id, 1); !errors.Is(err, ErrNotFound) {
				if file != nil {
					_ = file.Close()
				}
				t.Fatalf("open stale frame: got %v", err)
			}
			if _, err, _ := service.extractAtStart(context.Background(), fixture.recording, 1, 0); err != "unsupported" {
				t.Fatalf("direct extraction: got %q", err)
			}
			if got := fixture.invocations(); got != 0 {
				t.Fatalf("FFmpeg invoked %d times", got)
			}
		})
	}
}

func TestPlayableUnitKindsAllowPreview(t *testing.T) {
	for _, kind := range []domain.UnitKind{domain.UnitSegment, domain.UnitMPEGTS} {
		if !supportsRecording(&domain.Recording{UnitKind: kind}) {
			t.Fatalf("playable kind %q rejected", kind)
		}
	}
}
