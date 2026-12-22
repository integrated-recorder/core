package acquire

import (
	"fmt"
	"sort"

	"github.com/integrated-recorder/core/internal/domain"
)

// projectFlowWindows exposes only observed manifest coordinates. Ordinal bounds
// cover the mapped subrange only when its known coordinates agree. A source sequence alone cannot establish a presentation range.
func projectFlowWindows(view *AcquisitionFlowSnapshot, track *domain.Track, live *liveManifestWindow, historical map[string]*liveManifestWindow, ordinals map[segmentTaskKey]uint64) {
	if view == nil {
		return
	}
	view.Windows = []AcquisitionFlowWindow{}
	index := make(map[segmentTaskKey]uint64, len(ordinals))
	for key, ordinal := range ordinals {
		index[key] = ordinal
	}
	if track != nil {
		for _, p := range track.PendingSegments {
			if p.LivePresentationOrdinal != 0 {
				index[segmentTaskKey{epoch: p.SourceEpoch, discontinuitySequence: p.DiscontinuitySequence, sequence: p.Sequence}] = p.LivePresentationOrdinal
			}
		}
		for _, s := range track.Segments {
			if s.LivePresentationOrdinal != 0 {
				index[segmentTaskKey{epoch: s.SourceEpoch, discontinuitySequence: s.DiscontinuitySequence, sequence: s.Sequence}] = s.LivePresentationOrdinal
			}
		}
	}
	usedIDs := make(map[string]int)
	appendRuns := func(kind, prefix string, window *liveManifestWindow) {
		if window == nil {
			return
		}
		var current *AcquisitionFlowWindow
		var mappedSequence, mappedOrdinal uint64
		complete := false
		finish := func() {
			if current == nil {
				return
			}
			if !complete {
				current.FirstOrdinal, current.LastOrdinal = 0, 0
			}
			view.Windows = append(view.Windows, *current)
		}
		for _, coordinate := range window.coordinates {
			key := coordinate.key
			ordinal := coordinate.presentationOrdinal
			if ordinal == 0 {
				ordinal = index[key]
			}
			if current == nil || current.SourceEpoch != key.epoch || current.DiscontinuitySequence != key.discontinuitySequence || current.LastSequence == ^uint64(0) || current.LastSequence+1 != key.sequence {
				finish()
				id := fmt.Sprintf("%s:%d:%d", prefix, key.epoch, key.discontinuitySequence)
				if usedIDs[id] > 0 {
					id = fmt.Sprintf("%s:%d", id, key.sequence)
				}
				usedIDs[fmt.Sprintf("%s:%d:%d", prefix, key.epoch, key.discontinuitySequence)]++
				label := "Live"
				if kind == "historical" {
					label = "DVR"
				}
				current = &AcquisitionFlowWindow{ID: id, Kind: kind, Label: label, TrackID: window.trackID, SourceEpoch: key.epoch, DiscontinuitySequence: key.discontinuitySequence, FirstSequence: key.sequence, ObservedAt: window.observedAt}
				complete = false
				mappedSequence, mappedOrdinal = 0, 0
			}
			if ordinal != 0 {
				if mappedOrdinal == 0 {
					current.FirstOrdinal = ordinal
					complete = true
				} else if key.sequence < mappedSequence || ordinal < mappedOrdinal || key.sequence-mappedSequence != ordinal-mappedOrdinal {
					complete = false
				}
				current.LastOrdinal = ordinal
				mappedSequence, mappedOrdinal = key.sequence, ordinal
			}
			current.LastSequence = key.sequence
			current.SegmentCount++
		}
		finish()
	}
	appendRuns("live", "live", live)
	keys := make([]string, 0, len(historical))
	for key := range historical {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		run := historical[key]
		if run == nil {
			continue
		}
		before := len(view.Windows)
		if len(run.coordinates) == 0 {
			// The coordinate budget can be exhausted by newer runs. Preserve
			// the observed bounds of older runs without inventing ordinals.
			edge := *run
			edge.coordinates = []liveManifestCoordinate{{key: segmentTaskKey{
				epoch: run.epoch, discontinuitySequence: run.discontinuitySequence, sequence: run.lastSequence,
			}}}
			appendRuns("historical", "dvr", &edge)
		} else {
			appendRuns("historical", "dvr", run)
		}
		if len(view.Windows) == before+1 && run.lastSequence == view.Windows[before].LastSequence && run.firstSequence < view.Windows[before].FirstSequence {
			view.Windows[before].FirstSequence = run.firstSequence
			view.Windows[before].SegmentCount = int(run.lastSequence-run.firstSequence) + 1
		}
	}
}
