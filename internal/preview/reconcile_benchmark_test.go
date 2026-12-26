package preview

import (
	"context"
	"strings"
	"testing"

	"github.com/integrated-recorder/core/internal/domain"
)

// Model a warm, ordered, immutable projection. The bounded cursor window is
// already queued, and all later previews exist. No decoder or storage latency
// is included. Rewind the same window each time for an identical pass.
func warmReconcileFixture(t testing.TB, count int) func() {
	t.Helper()
	id := strings.Repeat("a", 32)
	segments := make([]domain.Segment, count)
	frames := make([]Frame, 0, count)
	queued := map[taskKey]*pendingProjection{}
	for i := range segments {
		n := uint64(i + 1)
		segments[i] = domain.Segment{ArchiveOrdinal: n, TimelineOrdinal: n, Duration: 2, SHA256: "test", PayloadSize: 128}
		if i < maxSegmentsPerRecordingPass {
			queued[taskKey{recordingID: id, ordinal: n}] = &pendingProjection{position: i}
		} else {
			frames = append(frames, Frame{ArchiveOrdinal: n, SegmentSHA256: "test", TrackID: "main", SegmentDurationSeconds: 2, FrameTimeSeconds: float64(i * 2), SegmentStartSeconds: float64(i * 2)})
		}
	}
	rec := &domain.Recording{ID: id, State: domain.StateCompleted, TimelineRevision: 1, Tracks: map[string]*domain.Track{"main": {ID: "main", Segments: segments}}}
	service := &Service{
		ctx: context.Background(), ffmpegPath: "unused", get: func(string) (*domain.Recording, error) { return rec, nil },
		policies: map[string]Policy{id: {Mode: ModeSegment}}, queued: queued,
		indexes:   map[string]*Index{id: {Version: ProfileVersion, Profile: defaultProfile(), Items: frames}},
		timelines: map[string]timelineCache{}, timelineAccess: map[string]uint64{}, indexAccess: map[string]uint64{},
		indexChecked: map[string]bool{id: true}, scanCursor: map[string]int{}, dirtyIndexes: map[string]int{},
	}
	run := func() {
		service.scanCursor[id] = 0
		if err := service.Reconcile(); err != nil {
			t.Fatal(err)
		}
		if service.scanCursor[id] != maxSegmentsPerRecordingPass || len(service.timelines[id].starts) != count {
			t.Fatal("cursor did not scan requested projection")
		}
	}
	run()
	return run
}

func TestWarmReconcileDoesNotAllocatePerSegment(t *testing.T) {
	run := warmReconcileFixture(t, 4096)
	if allocs := testing.AllocsPerRun(5, run); allocs > 32 {
		t.Fatalf("warm projection allocated %.0f times", allocs)
	}
}

func BenchmarkReconcileWarmProjection100k(b *testing.B) {
	run := warmReconcileFixture(b, 100_000)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		run()
	}
}
