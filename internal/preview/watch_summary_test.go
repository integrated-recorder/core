package preview

import (
	"context"
	"fmt"
	"testing"

	"github.com/integrated-recorder/core/internal/domain"
	"github.com/integrated-recorder/core/internal/storage"
)

func TestWatchPreviewSkipsDisabledBeforeLoadingAndBudgeting(t *testing.T) {
	f := newPreviewFixture(t, 0, false, "normal")
	s := f.open(t)
	defer s.Close(context.Background())
	for i := 0; i < reconcileRecordingsPerPass; i++ {
		s.policies[fmt.Sprintf("%032x", i+1)] = Policy{Mode: ModeDisabled, Version: 1}
	}
	enabled := fmt.Sprintf("%032x", reconcileRecordingsPerPass+1)
	s.policies[enabled] = Policy{Mode: ModeSegment, Version: 1}
	var reads []string
	s.get = func(id string) (*domain.Recording, error) {
		reads = append(reads, id)
		return &domain.Recording{ID: id}, nil
	}
	if err := s.Reconcile(); err != nil {
		t.Fatal(err)
	}
	if len(reads) != 1 || reads[0] != enabled {
		t.Fatalf("reads %d, enabled reached %t", len(reads), len(reads) > 0 && reads[len(reads)-1] == enabled)
	}
	delete(s.policies, enabled)
	s.get = nil
	s.list = func() []*domain.Recording { t.Fatal("disabled policies opened the history"); return nil }
	if err := s.Reconcile(); err != nil {
		t.Fatal(err)
	}
}

func TestWatchPreviewHeaderUsesPrimaryTrackCounts(t *testing.T) {
	f := newPreviewFixture(t, 0, false, "normal")
	s := f.open(t)
	defer s.Close(context.Background())
	id := previewTestID(1)
	s.policies[id] = Policy{Version: 1, Mode: ModeSegment}
	idx := s.indexLocked(id)
	if idx == nil {
		t.Fatal("missing fixture index")
	}
	idx.Items = []Frame{{ArchiveOrdinal: 1, TrackID: "main", FrameTimeSeconds: 1}, {ArchiveOrdinal: 2, TrackID: "main", FrameTimeSeconds: 3}}
	main := &domain.Track{ID: "main", MediaCount: 2, DurationSeconds: 4}
	r := &domain.Recording{ID: id, State: domain.StateRecording, FormatVersion: storage.ShardedArchiveFormatVersion, ShardedArchive: &domain.ShardedArchiveSummary{MediaCount: 6}, Tracks: map[string]*domain.Track{"main": main, "audio": {ID: "audio", MediaCount: 4}}}
	got := s.Summary(r)
	if got.State != StateReady || got.FrameCount != 2 || got.ImageArchiveOrdinal == nil || *got.ImageArchiveOrdinal != 2 || playbackDuration(r) != 4 {
		t.Fatalf("header summary %+v, duration %v", got, playbackDuration(r))
	}
	main.MediaCount++
	if s.Summary(r).State != StatePartial {
		t.Fatal("partial preview reported as ready")
	}
}
