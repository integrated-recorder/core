package bootstrap

import (
	"bytes"
	"context"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/integrated-recorder/core/internal/domain"
	"github.com/integrated-recorder/core/internal/runtimehost/httpapi"
	"github.com/integrated-recorder/core/internal/runtimehost/recordingowner"
)

// TestProductionAutomaticNativeStreamUpdateE2E keeps a single upstream HTTP
// response open across an automatic signed application update.
func TestProductionAutomaticNativeStreamUpdateE2E(t *testing.T) {
	if testing.Short() || runtime.GOOS == "windows" {
		t.Skip("requires production Host/Control/Engine processes and Unix process controls")
	}
	const versionA, versionB = "0.2.6", "0.2.7"
	fixture := newRuntimeUpdateFixture(t)
	artifacts := buildRuntimeUpdateArtifacts(t, fixture.server.URL, runtimeUpdateBuildOptions{
		versionA: versionA, versionB: versionB, channel: "stable",
	})
	// Distinct bytes make duplicate or missing portions observable at any offset.
	payload := make([]byte, (3<<20)+(512<<10))
	var random uint32 = 0x13579bdf
	for i := range payload {
		random = random*1664525 + 1013904223
		payload[i] = byte(random >> 24)
	}
	firstGate, lastGate := make(chan struct{}), make(chan struct{})
	var firstOnce, lastOnce sync.Once
	openFirst := func() { firstOnce.Do(func() { close(firstGate) }) }
	openLast := func() { lastOnce.Do(func() { close(lastGate) }) }
	defer openFirst()
	defer openLast()
	var requests atomic.Int32
	var upstreamFailed atomic.Bool
	fixture.server.Config.Handler.(*http.ServeMux).HandleFunc("GET /e2e/automatic-stream", func(w http.ResponseWriter, r *http.Request) {
		if requests.Add(1) != 1 {
			http.Error(w, "duplicate upstream session", http.StatusConflict)
			return
		}
		w.Header().Set("Content-Type", "application/octet-stream")
		flush := w.(http.Flusher)
		if _, err := w.Write(payload[:2<<20]); err != nil {
			upstreamFailed.Store(true)
			return
		}
		flush.Flush()
		select {
		case <-firstGate:
		case <-r.Context().Done():
			upstreamFailed.Store(true)
			return
		}
		if _, err := w.Write(payload[2<<20 : 3<<20]); err != nil {
			upstreamFailed.Store(true)
			return
		}
		flush.Flush()
		select {
		case <-lastGate:
		case <-r.Context().Done():
			upstreamFailed.Store(true)
			return
		}
		if _, err := w.Write(payload[3<<20:]); err != nil {
			upstreamFailed.Store(true)
		}
	})
	dataRoot := newRuntimeE2ETempDir(t)
	dataDir := filepath.Join(dataRoot, "data")
	if err := os.Mkdir(dataDir, 0700); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { makeRuntimeE2ETreeWritable(dataDir) })
	published := filepath.Join(artifacts.root, "published-stable")
	listenAddr := reserveRuntimeAddress(t)
	command := exec.Command(artifacts.hostA)
	command.Env = minimalRuntimeE2EEnv([]string{
		"DATA_DIR=" + dataDir,
		"ADDR=" + listenAddr,
		"AUTH_DISABLED=1",
		"IR_STORAGE_LOCAL_PLUGIN=" + artifacts.storageLocalBinary,
		"IR_RELEASE_BUNDLE_DIR=" + published,
		"IR_RELEASE_TRUSTED_KEYS_JSON=" + artifacts.publicKeys,
		"IR_APPLICATION_AUTO_UPDATE=1",
		"IR_APPLICATION_AUTO_UPDATE_INTERVAL_SECONDS=2",
	})
	process := &runtimeHostProcess{command: command, done: make(chan struct{})}
	command.Stdout, command.Stderr = &process.output, &process.output
	if err := command.Start(); err != nil {
		t.Fatal(err)
	}
	go func() { process.err = command.Wait(); close(process.done) }()
	t.Cleanup(func() {
		stopRuntimeHostProcess(process)
		if t.Failed() {
			t.Logf("Runtime Host output: %s", process.output.String())
		}
	})
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	baseURL := "http://" + listenAddr
	client := &http.Client{Timeout: 30 * time.Second}
	initial := waitRuntimeStatus(t, ctx, client, baseURL, func(s httpapi.Status) bool {
		return s.Host.Version == versionA && s.Application.Version == versionA && s.DefaultEngine != nil
	}, process)
	recording := createRuntimeRecordingWithAdapter(t, client, baseURL, "hls", "Automatic native stream", map[string]string{
		"manifest_url": fixture.server.URL + "/e2e/automatic-stream", "format": "stream",
	})
	leaseA := waitRecordingLease(t, dataDir, recording.ID, 30*time.Second)
	if leaseA.EngineGeneration != initial.DefaultEngine.ID {
		t.Fatalf("recording did not start on A: lease=%+v initial=%+v", leaseA, initial.DefaultEngine)
	}
	if err := waitShardedHeaderMediaCount(t, dataDir, recording.ID, 1, 30*time.Second); err != nil {
		t.Fatalf("initial stream did not commit: %v", err)
	}
	owners, err := recordingowner.Open(dataDir)
	if err != nil {
		t.Fatal(err)
	}
	ownerA, err := owners.Current(recording.ID)
	if err != nil || ownerA.EngineGeneration != leaseA.EngineGeneration {
		t.Fatalf("initial owner=%+v lease=%+v err=%v", ownerA, leaseA, err)
	}
	if err := os.Rename(artifacts.packageB, published); err != nil {
		t.Fatalf("publish signed B: %v", err)
	}
	active := waitRuntimeStatus(t, ctx, client, baseURL, func(s httpapi.Status) bool {
		return s.Application.Version == versionB && s.DefaultEngine != nil && s.DefaultEngine.Version == versionB
	}, process)
	if active.Host.Version != versionA || active.DefaultEngine.ID == leaseA.EngineGeneration {
		t.Fatalf("expected B on same Host: %+v", active)
	}
	// Wait until the Host has requested the cutoff before making more bytes
	// available. The original response must remain open through this point.
	if err := waitHostHandoverLogEvent(process, "recording handover_source_drain_started", recording.ID, 1, 40*time.Second); err != nil {
		t.Fatalf("native source cutoff was not requested: %v", err)
	}
	if count := requests.Load(); count != 1 || upstreamFailed.Load() {
		t.Fatalf("upstream sessions before cutoff=%d, want one", count)
	}
	openFirst()
	leaseB := waitRecordingLeaseGeneration(t, dataDir, recording.ID, active.DefaultEngine.ID, 40*time.Second, process.output.String)
	if err := waitHostHandoverLogEvent(process, "recording handover_committed", recording.ID, 1, 40*time.Second); err != nil {
		t.Fatalf("native stream handover did not commit: %v", err)
	}
	ownerB, err := owners.Current(recording.ID)
	if err != nil || ownerB.EngineGeneration != leaseB.EngineGeneration || ownerB.Epoch <= ownerA.Epoch {
		t.Fatalf("native target owner not durable: A=%+v B=%+v lease=%+v err=%v", ownerA, ownerB, leaseB, err)
	}
	// Finish the same response after the durable transfer.
	openLast()
	waitRuntimeRecordingState(t, client, baseURL, recording.ID, domain.StateCompleted, 40*time.Second)
	stored := getRecording(t, dataDir, client, baseURL, recording.ID)
	if stored.ID != recording.ID || stored.UnitKind != domain.UnitBytes || len(stored.Gaps) != 0 ||
		stored.Tracks["main"] == nil || stored.Tracks["main"].PayloadBytes != uint64(len(payload)) {
		t.Fatalf("native archive changed: %+v", stored)
	}
	got, status := getRuntimeBody(t, client, baseURL, "/api/recordings/"+recording.ID+"/original")
	if status != http.StatusOK || !bytes.Equal(got, payload) {
		t.Fatalf("native original differs: status=%d bytes=%d want=%d", status, len(got), len(payload))
	}
	if count := requests.Load(); count != 1 || upstreamFailed.Load() {
		t.Fatalf("upstream sessions=%d failed=%t, want one uninterrupted session", count, upstreamFailed.Load())
	}
	waitRuntimeStatus(t, ctx, client, baseURL, func(s httpapi.Status) bool {
		return s.Host.Version == versionA && s.Application.Version == versionB
	}, process)
}
