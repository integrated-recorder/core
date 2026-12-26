package preview

import (
	"fmt"
	"testing"

	"github.com/integrated-recorder/core/internal/domain"
)

func TestTimelineRevisionCacheReusesAndInvalidatesByProjectionIdentity(t *testing.T) {
	service := &Service{timelines: map[string]timelineCache{}, timelineAccess: map[string]uint64{}}
	id := previewTestID(41)
	trackID := "main"
	initial := []domain.Segment{
		{ID: "one", ArchiveOrdinal: 1, TimelineOrdinal: 1, Duration: 2, SHA256: "one"},
		{ID: "two", ArchiveOrdinal: 2, TimelineOrdinal: 2, Duration: 3, SHA256: "two"},
	}
	starts, changed := service.timelineStartsAtRevisionLocked(id, 7, trackID, initial)
	if changed || fmt.Sprint(starts) != "[0 2]" {
		t.Fatalf("initial starts=%v changed=%t", starts, changed)
	}
	cacheStarts := service.timelines[id].starts
	starts, changed = service.timelineStartsAtRevisionLocked(id, 7, trackID, initial)
	if changed || fmt.Sprint(starts) != "[0 2]" || &starts[0] != &cacheStarts[0] {
		t.Fatalf("same revision did not reuse starts: starts=%v changed=%t", starts, changed)
	}

	// Appending media changes the projection revision and extends exact starts.
	appended := append(append([]domain.Segment(nil), initial...), domain.Segment{ID: "three", ArchiveOrdinal: 3, TimelineOrdinal: 3, Duration: 4, SHA256: "three"})
	starts, changed = service.timelineStartsAtRevisionLocked(id, 8, trackID, appended)
	if changed || fmt.Sprint(starts) != "[0 2 5]" {
		t.Fatalf("append starts=%v changed=%t", starts, changed)
	}

	// A repaired middle segment changes ordering and the starts of later frames.
	repaired := []domain.Segment{
		{ID: "one", ArchiveOrdinal: 1, TimelineOrdinal: 1, Duration: 2, SHA256: "one"},
		{ID: "repair", ArchiveOrdinal: 4, TimelineOrdinal: 2, Duration: 1, SHA256: "repair"},
		{ID: "two", ArchiveOrdinal: 2, TimelineOrdinal: 3, Duration: 3, SHA256: "two"},
		{ID: "three", ArchiveOrdinal: 3, TimelineOrdinal: 4, Duration: 4, SHA256: "three"},
	}
	starts, changed = service.timelineStartsAtRevisionLocked(id, 9, trackID, repaired)
	if !changed || fmt.Sprint(starts) != "[0 2 3 6]" {
		t.Fatalf("repair starts=%v changed=%t", starts, changed)
	}

	// Track identity remains a cache key even when a nonzero revision is
	// unchanged. The frame metadata must follow the newly selected track.
	starts, changed = service.timelineStartsAtRevisionLocked(id, 9, "fallback", repaired)
	if !changed || fmt.Sprint(starts) != "[0 2 3 6]" {
		t.Fatalf("same-revision track switch starts=%v changed=%t", starts, changed)
	}
	service.indexes = map[string]*Index{id: {Version: ProfileVersion, Profile: defaultProfile(), Items: []Frame{
		{ArchiveOrdinal: 1, TrackID: "main", SegmentStartSeconds: 0, FrameTimeSeconds: 0, SegmentDurationSeconds: 2, SegmentSHA256: "one"},
		{ArchiveOrdinal: 4, TrackID: "fallback", SegmentStartSeconds: 2, FrameTimeSeconds: 2, SegmentDurationSeconds: 1, SegmentSHA256: "repair"},
	}}}
	service.indexAccess = map[string]uint64{}
	service.dirtyIndexes = map[string]int{}
	if !service.refreshFrameTimingsLocked(id, "fallback", repaired, starts) || service.indexes[id].Items[0].TrackID != "fallback" {
		t.Fatalf("track switch left cached frame on old track: %+v", service.indexes[id].Items)
	}

	// Legacy roots without a revision still use content fingerprints and detect
	// same-count duration changes.
	starts, changed = service.timelineStartsAtRevisionLocked(id, 0, "fallback", repaired)
	if changed || fmt.Sprint(starts) != "[0 2 3 6]" {
		t.Fatalf("legacy fallback starts=%v changed=%t", starts, changed)
	}
	modifiedLegacy := append([]domain.Segment(nil), repaired...)
	modifiedLegacy[1].Duration = 5
	starts, changed = service.timelineStartsAtRevisionLocked(id, 0, "fallback", modifiedLegacy)
	if !changed || fmt.Sprint(starts) != "[0 2 7 10]" || !service.refreshFrameTimingsLocked(id, "fallback", modifiedLegacy, starts) {
		t.Fatalf("legacy repair starts=%v changed=%t", starts, changed)
	}
}

func TestLatePreviewUsesCurrentProjectionAndRefusesReplacedPayload(t *testing.T) {
	id := previewTestID(72)
	service := &Service{timelines: map[string]timelineCache{}, timelineAccess: map[string]uint64{}}
	initial := []domain.Segment{{ArchiveOrdinal: 1, TimelineOrdinal: 1, Duration: 2, SHA256: "old"}}
	service.timelineStartsAtRevisionLocked(id, 1, "main", initial)
	frame := Frame{ArchiveOrdinal: 1, SegmentSHA256: "old", TrackID: "main", FrameTimeSeconds: 0.75, SegmentDurationSeconds: 2}
	updated := []domain.Segment{{ArchiveOrdinal: 2, TimelineOrdinal: 1, Duration: 3}, {ArchiveOrdinal: 1, TimelineOrdinal: 2, Duration: 2, SHA256: "old", Sequence: 12}}
	service.timelineStartsAtRevisionLocked(id, 2, "main", updated)
	if !service.currentFrameLocked(id, 0, &frame) || frame.SegmentStartSeconds != 3 || frame.FrameTimeSeconds != 3.75 || frame.Sequence != 12 {
		t.Fatal("decoder published stale playback coordinates")
	}
	updated[1].SHA256 = "different"
	service.timelineStartsAtRevisionLocked(id, 3, "main", updated)
	if service.currentFrameLocked(id, 1, &frame) {
		t.Fatal("accepted frame for replaced bytes")
	}
	// Guard against incomplete snapshots sharing a revision.
	starts, _ := service.timelineStartsAtRevisionLocked(id, 3, "main", updated[:1])
	if len(starts) != 1 {
		t.Fatal("reused a differently sized projection")
	}
}

func TestOrderedSegmentsSharesOnlyAlreadyOrderedInput(t *testing.T) {
	segments := []domain.Segment{{ArchiveOrdinal: 2, TimelineOrdinal: 1}, {ArchiveOrdinal: 1, TimelineOrdinal: 2}}
	if got := orderedSegments(segments); &got[0] != &segments[0] {
		t.Fatal("sorted input copied")
	}
	segments[0], segments[1] = segments[1], segments[0]
	got := orderedSegments(segments)
	if got[0].ArchiveOrdinal != 2 || segments[0].ArchiveOrdinal != 1 || &got[0] == &segments[0] {
		t.Fatal("ordered view modified source")
	}
}

func TestPreviewEvictedProjectionCannotPublishSupersededFrame(t *testing.T) {
	id := previewTestID(79)
	service := &Service{timelines: map[string]timelineCache{}, timelineAccess: map[string]uint64{}}
	segments := []domain.Segment{{ArchiveOrdinal: 1, TimelineOrdinal: 1, Duration: 2, SHA256: "initial"}}
	service.timelineStartsAtRevisionLocked(id, 1, "main", segments)
	frame := Frame{ArchiveOrdinal: 1, SegmentSHA256: "initial", TrackID: "main", FrameTimeSeconds: 0.75, SegmentDurationSeconds: 2}
	segments[0].SHA256 = "repaired"
	service.timelineStartsAtRevisionLocked(id, 2, "alternate", segments)
	service.evictTimelineLocked()
	if service.currentFrameLocked(id, 0, &frame) {
		t.Fatal("eviction accepted stale decoder output")
	}
}

func TestEvictionPinsOnlyCurrentPendingFrameCoordinates(t *testing.T) {
	id := previewTestID(80)
	key := taskKey{recordingID: id, ordinal: 1}
	pinned := &pendingProjection{position: 0}
	s := &Service{
		timelines: map[string]timelineCache{}, timelineAccess: map[string]uint64{},
		queued: map[taskKey]*pendingProjection{key: pinned}, active: map[taskKey]activeTask{},
	}
	segments := []domain.Segment{{ArchiveOrdinal: 2, Duration: 3}, {ArchiveOrdinal: 1, Duration: 2, SHA256: "same"}}
	s.timelineStartsAtRevisionLocked(id, 2, "repaired", segments)
	s.evictTimelineLocked()
	delete(s.queued, key)
	s.active[key] = activeTask{projection: pinned}
	frame := Frame{ArchiveOrdinal: 1, SegmentSHA256: "same", TrackID: "original", FrameTimeSeconds: 0.75, SegmentDurationSeconds: 2}
	if !s.currentFrameLocked(id, 0, &frame) || frame.SegmentStartSeconds != 3 || frame.FrameTimeSeconds != 3.75 || frame.TrackID != "repaired" {
		t.Fatal("an evicted timeline lost the pending frame coordinates")
	}
	segments[1].SHA256 = "replaced"
	s.timelineStartsAtRevisionLocked(id, 3, "repaired", segments)
	s.evictTimelineLocked()
	if s.currentFrameLocked(id, 0, &frame) {
		t.Fatal("a second eviction revived a stale segment projection")
	}
	s.timelineStartsAtRevisionLocked(id, 4, "other", segments[:1])
	s.evictTimelineLocked()
	if s.currentFrameLocked(id, 0, &frame) {
		t.Fatal("a segment was no longer in the current track")
	}
}
