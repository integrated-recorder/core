package acquire

import (
	"testing"
	"time"

	"github.com/integrated-recorder/core/internal/hls"
)

func TestHistoricalManifestRunsPreserveObservedCoordinates(t *testing.T) {
	stamp := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	sources := []hls.MediaSegment{
		{Sequence: 10, DiscontinuitySequence: 1, Duration: 2, ProgramTime: &stamp},
		{Sequence: 11, DiscontinuitySequence: 1, Duration: 3},
		{Sequence: 12, DiscontinuitySequence: 1},
		{Sequence: 13, DiscontinuitySequence: 1},
		{Sequence: 14, DiscontinuitySequence: 2},
		{Sequence: 17, DiscontinuitySequence: 2},
	}
	windows := historicalManifestRuns(sources, []bool{true, true, false, true, true, true}, []uint64{4, 4, 4, 4, 4, 4})
	if len(windows) != 4 {
		t.Fatalf("got %d windows, want 4", len(windows))
	}
	first := windows["historical:4:1:10"]
	if first == nil || first.firstSequence != 10 || first.lastSequence != 11 || len(first.coordinates) != 2 {
		t.Fatalf("invalid first window: %#v", first)
	}
	if first.coordinates[0].duration != 2*time.Second || first.coordinates[0].programDateTime == &stamp || !first.coordinates[0].programDateTime.Equal(stamp) {
		t.Fatal("coordinate metadata was not copied")
	}
	if windows["historical:4:1:13"] == nil || windows["historical:4:2:14"] == nil || windows["historical:4:2:17"] == nil {
		t.Fatal("selection, discontinuity or sequence hole was not preserved")
	}
}

func TestDVRWindowRetainsTrueEdgesWithBoundedMetadata(t *testing.T) {
	const size = 10000
	sources := make([]hls.MediaSegment, size)
	selected := make([]bool, size)
	for i := range sources {
		sources[i].Sequence = uint64(i + 1)
		selected[i] = true
	}
	runs := historicalManifestRuns(sources, selected, make([]uint64, size))
	run := runs["historical:0:0:1"]
	if run == nil || len(run.coordinates) != MaxAcquisitionFlowLimit {
		t.Fatal("unbounded DVR metadata or missing window")
	}
	var view AcquisitionFlowSnapshot
	projectFlowWindows(&view, nil, nil, runs, nil)
	if len(view.Windows) != 1 || view.Windows[0].FirstSequence != 1 || view.Windows[0].LastSequence != size || view.Windows[0].SegmentCount != size {
		t.Fatal(view.Windows)
	}
}

func TestDVRWindowRetainsOlderRunsAfterCoordinateBudget(t *testing.T) {
	size := MaxAcquisitionFlowLimit + 2
	sources := make([]hls.MediaSegment, size)
	selected := make([]bool, size)
	for i := range sources {
		sources[i].Sequence = uint64(i + 1)
		if i >= 2 {
			sources[i].DiscontinuitySequence = 1
		}
		selected[i] = true
	}
	runs := historicalManifestRuns(sources, selected, make([]uint64, size))
	var view AcquisitionFlowSnapshot
	projectFlowWindows(&view, nil, nil, runs, nil)
	if len(view.Windows) != 2 {
		t.Fatalf("got %d windows, want 2", len(view.Windows))
	}
	for _, window := range view.Windows {
		if window.DiscontinuitySequence == 0 && (window.FirstSequence != 1 || window.LastSequence != 2 || window.SegmentCount != 2) {
			t.Fatalf("older window lost its bounds: %+v", window)
		}
	}
}
