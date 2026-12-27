package generation

import (
	"errors"
	"path/filepath"
	"reflect"
	"testing"
	"time"
)

func TestArchiveHandoffRejectsLeaseAdmittedDuringStartup(t *testing.T) {
	path := filepath.Join(t.TempDir(), "generations.json")
	r, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	stageReady(t, r, generationOne)
	if err := r.Activate(generationOne); err != nil {
		t.Fatal(err)
	}
	if err := r.FinalizeActivation(generationOne); err != nil {
		t.Fatal(err)
	}
	stageReady(t, r, generationTwo)
	lease := Lease{RecordingID: recordingOne, EngineGeneration: generationOne, WorkerInstance: workerOne, StartedAt: time.Now().UTC()}
	if err := r.PinRecording(lease); err != nil {
		t.Fatal(err)
	}
	before := r.Snapshot()
	if err := r.ActivateQuiescent(generationTwo, generationOne); !errors.Is(err, ErrLeaseExists) {
		t.Fatalf("late lease ignored: %v", err)
	}
	if after := r.Snapshot(); !reflect.DeepEqual(before, after) {
		t.Fatal("lease or generation changed")
	}
	reopened, err := Open(path)
	if err != nil || !reflect.DeepEqual(reopened.Snapshot(), before) {
		t.Fatal("failed handoff was persisted")
	}
	if err := r.ReleaseRecording(recordingOne, generationOne); err != nil {
		t.Fatal(err)
	}
	for _, stale := range []string{"", generationTwo} {
		if err := r.ActivateQuiescent(generationTwo, stale); err == nil {
			t.Fatal("stale active authority accepted")
		}
	}
	if err := r.ActivateQuiescent(generationTwo, generationOne); err != nil {
		t.Fatal(err)
	}
	if err := r.PinRecording(lease); err == nil {
		t.Fatal("old writer admitted after handoff")
	}
	r, err = Open(path)
	if err != nil || !r.Snapshot().ActivationPending() {
		t.Fatal("first handoff lost its rollback path on restart")
	}
	if err := r.Rollback(); err == nil {
		t.Fatal("ordinary rollback accepted during handoff")
	}
	if err := r.AbortActivation(generationTwo, generationOne); err != nil {
		t.Fatal(err)
	}
	if got := r.Snapshot(); got.ActiveGenerationID != generationOne || got.Generations[generationTwo].State != StateFailed {
		t.Fatal("failed activation lost the prior generation")
	}
}
