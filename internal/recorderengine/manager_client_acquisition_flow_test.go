package recorderengine

import (
	"fmt"
	"testing"

	"github.com/integrated-recorder/core/internal/acquire"
)

func TestValidateAcquisitionFlowBoundsAndValidatesRecentWorkers(t *testing.T) {
	worker := acquire.AcquisitionFlowRecentWorker{
		ActorID: "actor-1", NodeID: "local", NodeLabel: "Local", WorkerID: "W1", AcquisitionClass: "live",
		TrackID: "main", SourceEpoch: 0, DiscontinuitySequence: 0, Sequence: 11, PresentationOrdinal: 47,
	}
	base := acquire.AcquisitionFlowSnapshot{RecordingID: "recording", StartOrdinal: 1, TotalOrdinals: 47, RecentWorkers: []acquire.AcquisitionFlowRecentWorker{worker}}
	if err := validateAcquisitionFlowSnapshot(base, "recording"); err != nil {
		t.Fatalf("valid recent worker rejected: %v", err)
	}

	oversized := base
	oversized.RecentWorkers = make([]acquire.AcquisitionFlowRecentWorker, acquire.MaxRecentAcquisitionFlowWorkers+1)
	for index := range oversized.RecentWorkers {
		candidate := worker
		candidate.ActorID = fmt.Sprintf("actor-%d", index)
		candidate.Sequence = uint64(index + 1)
		candidate.PresentationOrdinal = uint64(index + 1)
		oversized.RecentWorkers[index] = candidate
	}
	if err := validateAcquisitionFlowSnapshot(oversized, "recording"); err == nil {
		t.Fatal("oversized recent worker list was accepted")
	}

	missingCoordinate := base
	missingCoordinate.RecentWorkers = []acquire.AcquisitionFlowRecentWorker{worker}
	missingCoordinate.RecentWorkers[0].PresentationOrdinal = 0
	if err := validateAcquisitionFlowSnapshot(missingCoordinate, "recording"); err == nil {
		t.Fatal("recent worker without a presentation ordinal was accepted")
	}

	duplicate := base
	duplicate.RecentWorkers = []acquire.AcquisitionFlowRecentWorker{worker, worker}
	if err := validateAcquisitionFlowSnapshot(duplicate, "recording"); err == nil {
		t.Fatal("duplicate recent worker identity was accepted")
	}
}
