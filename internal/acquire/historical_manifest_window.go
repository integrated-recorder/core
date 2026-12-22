package acquire

import (
	"fmt"
	"slices"
	"time"

	"github.com/integrated-recorder/core/internal/hls"
)

// historicalManifestRuns retains only selected, actually observed coordinates.
// Split at discontinuities, epoch changes and holes in the selection.
func historicalManifestRuns(sources []hls.MediaSegment, selected []bool, epochs []uint64) map[string]*liveManifestWindow {
	windows := make(map[string]*liveManifestWindow)
	// Retain at most one presentation page of metadata, even when the DVR
	// playlist spans hours. Walk the last retained run back to its true edge
	// so a clipped range never acquires a synthetic left end cap.
	now := time.Now().UTC()
	budget := MaxAcquisitionFlowLimit
	for i := min(len(sources), len(selected), len(epochs)) - 1; i >= 0 && len(windows) < MaxAcquisitionFlowLimit; {
		if !selected[i] {
			i--
			continue
		}
		end := sources[i]
		epoch := epochs[i]
		run := &liveManifestWindow{trackID: "main", epoch: epoch, discontinuitySequence: end.DiscontinuitySequence, lastSequence: end.Sequence, observedAt: now}
		for {
			source := sources[i]
			run.firstSequence = source.Sequence
			if budget > 0 {
				run.coordinates = append(run.coordinates, liveManifestCoordinate{
					key:      segmentTaskKey{epoch: epoch, discontinuitySequence: source.DiscontinuitySequence, sequence: source.Sequence},
					duration: time.Duration(source.Duration * float64(time.Second)), programDateTime: cloneLiveTime(source.ProgramTime),
				})
				budget--
			}
			i--
			if i < 0 || !selected[i] || epochs[i] != epoch || sources[i].DiscontinuitySequence != end.DiscontinuitySequence || source.Sequence == 0 || sources[i].Sequence != source.Sequence-1 {
				break
			}
		}
		slices.Reverse(run.coordinates)
		windows[fmt.Sprintf("historical:%d:%d:%d", epoch, end.DiscontinuitySequence, run.firstSequence)] = run
	}
	return windows
}

func (m *Manager) publishHistoricalManifestWindows(e *entry, id string, sources []hls.MediaSegment, selected []bool, epochs []uint64) {
	windows := historicalManifestRuns(sources, selected, epochs)
	e.mu.Lock()
	scheduler := e.scheduler
	e.mu.Unlock()
	if scheduler == nil {
		return
	}
	scheduler.mu.Lock()
	if scheduler.closed || scheduler.handoverCutoff {
		scheduler.mu.Unlock()
		return
	}
	scheduler.historicalManifestWindows = windows
	scheduler.mu.Unlock()
	notifyAcquisitionFlow(id)
}
