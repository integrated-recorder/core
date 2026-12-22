package acquire

import "testing"

func TestProjectFlowWindowsMapsOnlyObservedOrdinals(t *testing.T) {
	key := func(seq uint64) segmentTaskKey {
		return segmentTaskKey{epoch: 2, discontinuitySequence: 3, sequence: seq}
	}
	window := &liveManifestWindow{trackID: "main"}
	for seq := uint64(100); seq <= 104; seq++ {
		window.coordinates = append(window.coordinates, liveManifestCoordinate{key: key(seq)})
	}
	var view AcquisitionFlowSnapshot
	projectFlowWindows(&view, nil, nil, map[string]*liveManifestWindow{"dvr": window}, map[segmentTaskKey]uint64{key(103): 7, key(104): 8})
	if len(view.Windows) != 1 {
		t.Fatalf("windows: %#v", view.Windows)
	}
	w := view.Windows[0]
	if w.FirstSequence != 100 || w.LastSequence != 104 || w.FirstOrdinal != 7 || w.LastOrdinal != 8 || w.SegmentCount != 5 || w.Kind != "historical" {
		t.Fatalf("incorrect observed bounds: %#v", w)
	}
	projectFlowWindows(&view, nil, nil, map[string]*liveManifestWindow{"dvr": window}, map[segmentTaskKey]uint64{key(101): 5, key(104): 6})
	if view.Windows[0].FirstOrdinal != 0 || view.Windows[0].LastOrdinal != 0 {
		t.Fatal("nonlinear mapping must not produce a bracket")
	}
}

func TestProjectFlowWindowsStableAcrossSlides(t *testing.T) {
	var view AcquisitionFlowSnapshot
	window := &liveManifestWindow{trackID: "main", coordinates: []liveManifestCoordinate{{key: segmentTaskKey{epoch: 2, discontinuitySequence: 3, sequence: 100}}}}
	projectFlowWindows(&view, nil, window, map[string]*liveManifestWindow{"dvr": window}, nil)
	liveID, dvrID := view.Windows[0].ID, view.Windows[1].ID
	window.coordinates[0].key.sequence++
	projectFlowWindows(&view, nil, window, map[string]*liveManifestWindow{"dvr": window}, nil)
	if view.Windows[0].ID != liveID || view.Windows[1].ID != dvrID {
		t.Fatal("window identity changed on slide")
	}
}
