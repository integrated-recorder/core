package bootstrap

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/integrated-recorder/core/internal/domain"
	"github.com/integrated-recorder/core/internal/runtimehost/adaptercatalog"
	"github.com/integrated-recorder/core/internal/runtimehost/httpapi"
	"github.com/integrated-recorder/core/internal/runtimehost/recordingowner"
	"github.com/integrated-recorder/core/internal/runtimehost/storagecatalog"
)

// TestProductionAutomaticApplicationUpdateE2E observes a signed stable release
// appearing while a real HLS recording is running. No update endpoint is called.
func TestProductionAutomaticApplicationUpdateE2E(t *testing.T) {
	if testing.Short() || runtime.GOOS == "windows" {
		t.Skip("requires production Host/Control/Engine processes and Unix process controls")
	}
	const versionA, versionB = "0.2.6", "0.2.7"
	const installID = "25ec7019d8d02947bde5a2d5a4992114"
	browser := os.Getenv("IR_UPDATE_E2E_BROWSER")
	fixture := newRuntimeUpdateFixture(t)
	artifacts := buildRuntimeUpdateArtifacts(t, fixture.server.URL, runtimeUpdateBuildOptions{
		versionA: versionA, versionB: versionB, channel: "stable", browser: browser != "",
	})
	dataRoot := newRuntimeE2ETempDir(t)
	dataDir := filepath.Join(dataRoot, "data")
	if err := os.Mkdir(dataDir, 0700); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { makeRuntimeE2ETreeWritable(dataDir) })

	// The candidate directory is absent until after capture begins.
	published := filepath.Join(artifacts.root, "published-stable")
	listenAddr := reserveRuntimeAddress(t)
	start := func() *runtimeHostProcess {
		command := exec.Command(artifacts.hostA)
		command.Env = minimalRuntimeE2EEnv([]string{
			"DATA_DIR=" + dataDir,
			"ADDR=" + listenAddr,
			"IR_STORAGE_LOCAL_PLUGIN=" + artifacts.storageLocalBinary,
			"IR_RELEASE_BUNDLE_DIR=" + published,
			"IR_RELEASE_TRUSTED_KEYS_JSON=" + artifacts.publicKeys,
			"IR_APPLICATION_AUTO_UPDATE=1",
			"IR_APPLICATION_AUTO_UPDATE_INTERVAL_SECONDS=2",
			"IR_UPGRADE_BUNDLED_LOCAL=1",
			"IR_IMAGE_BUNDLE_UPGRADE_FROM_VERSION=0.2.5",
			"IR_IMAGE_BUNDLE_UPGRADE_FROM_COMMIT=" + strings.Repeat("f", 40),
			"IR_INSTALL_COMMIT_ID=" + installID,
		})
		process := &runtimeHostProcess{command: command, done: make(chan struct{})}
		if browser != "" {
			ffmpeg, err := exec.LookPath("ffmpeg")
			if err != nil {
				t.Fatal(err)
			}
			command.Env = append(command.Env, "FFMPEG_PATH="+ffmpeg)
		}
		command.Stdout, command.Stderr = &process.output, &process.output
		if err := command.Start(); err != nil {
			t.Fatal(err)
		}
		go func() {
			process.err = command.Wait()
			close(process.done)
		}()
		t.Cleanup(func() {
			stopRuntimeHostProcess(process)
			if t.Failed() {
				t.Logf("Runtime Host output: %s", process.output.String())
			}
		})
		return process
	}
	process := start()
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	baseURL := "http://" + listenAddr
	client, password := setupRuntimeAcceptanceOwner(t, baseURL, process)
	initial := waitRuntimeStatus(t, ctx, client, baseURL, func(s httpapi.Status) bool {
		return s.Host.Version == versionA && s.Application.Version == versionA
	}, process)
	if initial.Application.Version != versionA || initial.DefaultEngine == nil {
		t.Fatalf("initial application is not A: %+v", initial)
	}
	waitRuntimeStatus(t, ctx, client, baseURL, func(s httpapi.Status) bool {
		return s.AutomaticUpdate != nil && s.AutomaticUpdate.Enabled && s.AutomaticUpdate.State == "deferred" && s.AutomaticUpdate.LastCheckedAt == nil
	}, process)
	catalog, err := adaptercatalog.Open(filepath.Join(dataDir, "runtime", "adapters"), nil)
	if err != nil {
		t.Fatal(err)
	}
	hlsPin := func(generation, version string) string {
		t.Helper()
		id := readRuntimeGenerationSnapshot(t, dataDir).Generations[generation].AdapterSetID
		pin, err := catalog.Load(id)
		if err != nil {
			t.Fatal(err)
		}
		for _, item := range pin.Entries {
			if item.AdapterID == "hls" && item.Version == version {
				return item.ArtifactSHA256
			}
		}
		t.Fatalf("generation %s did not pin HLS %s", generation, version)
		return ""
	}
	beforePin := hlsPin(initial.DefaultEngine.ID, versionA)
	storage, err := storagecatalog.Open(filepath.Join(dataDir, "runtime", "storage-providers"))
	if err != nil {
		t.Fatal(err)
	}
	storagePin := func(id, version string) storagecatalog.Set {
		t.Helper()
		g := readRuntimeGenerationSnapshot(t, dataDir).Generations[id]
		pin, err := storage.LoadSet(g.StorageProviderSetID)
		if err != nil || pin.Artifact.ID != "local" || pin.Artifact.Version != version {
			t.Fatalf("expected local storage %s, got %s (%v)", version, pin.Artifact.Version, err)
		}
		instance, err := storage.LoadStorageInstance(g.StorageInstanceID)
		if err != nil || instance.DesiredSetID != pin.ID {
			t.Fatalf("generation %s and desired storage differ (%v)", id, err)
		}
		return pin
	}
	localA := storagePin(initial.DefaultEngine.ID, versionA)
	const stream = "automatic-application"
	fixture.reset(stream, "Automatic update", "Live HLS", "automatic-application-session")
	fixture.advance(stream, 4)
	manifest := fixture.server.URL + "/hls/stream.m3u8?stream=" + urlQueryEscape(stream) + "&token=token-0"
	recording := createRuntimeRecordingWithAdapter(t, client, baseURL, "hls", "Automatic update", map[string]string{"manifest_url": manifest})
	leaseA := waitRecordingLease(t, dataDir, recording.ID, 30*time.Second)
	if leaseA.EngineGeneration != initial.DefaultEngine.ID {
		t.Fatalf("recording did not start on A: lease=%+v initial=%+v", leaseA, initial.DefaultEngine)
	}
	waitRecordingSequenceCount(t, client, baseURL, recording.ID, 4, 30*time.Second)
	before := getRecording(t, dataDir, client, baseURL, recording.ID)
	if len(before.Gaps) != 0 || !equalSequenceRange(recordingSequences(before), 1, 4) {
		t.Fatalf("initial recording is not contiguous: sequences=%v gaps=%+v", recordingSequences(before), before.Gaps)
	}
	verifyRuntimeRecordingSegments(t, dataDir, before, stream, 1, 4)
	var checkTab func(uint64)
	if browser != "" {
		checkTab = watchUpdateTab(t, ctx, browser, baseURL, recording.ID, password)
	}
	owners, err := recordingowner.Open(dataDir)
	if err != nil {
		t.Fatal(err)
	}
	ownerA, err := owners.Current(recording.ID)
	if err != nil || ownerA.EngineGeneration != leaseA.EngineGeneration {
		t.Fatalf("initial owner=%+v lease=%+v err=%v", ownerA, leaseA, err)
	}
	// Keep the real browser feed open during the switch. Concurrent ordinary
	// reads must see an application, never a passive generation.
	url := baseURL + "/api/recordings/" + recording.ID
	openFeed := func() io.ReadCloser {
		t.Helper()
		resp, err := client.Get(url + "/acquisition-flow?limit=96&stream=1")
		if err != nil {
			t.Fatal(err)
		}
		if resp.StatusCode != 200 || resp.Header.Get("Content-Type") != "text/event-stream" {
			resp.Body.Close()
			t.Fatalf("acquisition feed status %d", resp.StatusCode)
		}
		scanner := bufio.NewScanner(resp.Body)
		for scanner.Scan() {
			if line := scanner.Text(); strings.HasPrefix(line, "data: ") {
				if !strings.Contains(line, recording.ID) || !strings.Contains(line, `"segments"`) {
					resp.Body.Close()
					t.Fatal("event stream did not begin with a complete snapshot")
				}
				return resp.Body
			}
		}
		resp.Body.Close()
		t.Fatalf("no initial flow event: %v", scanner.Err())
		return nil
	}
	oldFeed := openFeed()
	defer oldFeed.Close()
	feedEnded := make(chan error, 1)
	go func() {
		_, err := io.Copy(io.Discard, oldFeed)
		feedEnded <- err
	}()
	probing, stop := context.WithCancel(ctx)
	defer stop()
	probeDone := make(chan error, 1)
	go func() {
		tick := time.NewTicker(100 * time.Millisecond)
		defer tick.Stop()
		for {
			select {
			case <-probing.Done():
				probeDone <- nil
				return
			case <-tick.C:
				resp, err := client.Get(url + "/lifecycle")
				if err != nil {
					probeDone <- err
					return
				}
				_, err = io.Copy(io.Discard, resp.Body)
				resp.Body.Close()
				if resp.StatusCode != 200 || err != nil {
					probeDone <- fmt.Errorf("lifecycle request returned %d, read error %v", resp.StatusCode, err)
					return
				}
			}
		}
	}()
	if err := os.Rename(artifacts.packageB, published); err != nil {
		t.Fatalf("publish signed B: %v", err)
	}
	// This is the installer's post-commit receipt. No automatic application
	// or plugin activity should run during candidate verification. The same
	// container environment must not replay the migration on cold restart.
	if err := writeAtomicPrivate(filepath.Join(dataDir, "runtime", "state", "install-commit"), []byte(installID)); err != nil {
		t.Fatal(err)
	}
	// A live source keeps advancing while the scheduler discovers and activates B.
	stopAdvance := make(chan struct{})
	advanced := make(chan struct{})
	go func() {
		defer close(advanced)
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		for i := 0; i < 30; i++ {
			select {
			case <-stopAdvance:
				return
			case <-ticker.C:
				fixture.advance(stream, 1)
			}
		}
	}()
	defer func() { close(stopAdvance); <-advanced }()

	active := waitRuntimeStatus(t, ctx, client, baseURL, func(s httpapi.Status) bool {
		return s.Application.Version == versionB && s.DefaultEngine != nil && s.DefaultEngine.Version == versionB
	}, process)
	if active.Host.Version != versionA || active.DefaultEngine.ID == leaseA.EngineGeneration {
		t.Fatalf("expected B application on same Host: %+v", active)
	}
	leaseB := waitRecordingLeaseGeneration(t, dataDir, recording.ID, active.DefaultEngine.ID, 40*time.Second, process.output.String)
	if err := waitHostHandoverLogEvent(process, "recording handover_committed", recording.ID, 1, 40*time.Second); err != nil {
		t.Fatalf("automatic handover did not commit: %v", err)
	}
	ownerB, err := owners.Current(recording.ID)
	if err != nil || ownerB.EngineGeneration != leaseB.EngineGeneration || ownerB.Epoch <= ownerA.Epoch {
		t.Fatalf("target ownership not durable: A=%+v B=%+v lease=%+v err=%v", ownerA, ownerB, leaseB, err)
	}
	pinB := hlsPin(leaseB.EngineGeneration, versionB)
	if pinB == "" || pinB == beforePin {
		t.Fatal("automatic update did not replace the bundled HLS executable")
	}
	localB := storagePin(leaseB.EngineGeneration, versionB)
	if !liveStorageSetsCompatible(localA, localB) || localB.Artifact.Digest != pinB || localA.ID == localB.ID {
		t.Fatal("bundled storage did not switch to signed bytes with the same root")
	}
	select {
	case err := <-feedEnded:
		if err != nil {
			t.Fatalf("stream rotation failed: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("old SSE feed still open after switching Control")
	}
	openFeed().Close()
	latest := fixture.advance(stream, 4)
	waitRecordingSequenceCount(t, client, baseURL, recording.ID, int(latest), 40*time.Second)
	final := getRecording(t, dataDir, client, baseURL, recording.ID)
	sequences := recordingSequences(final)
	if final.ID != recording.ID || final.State != domain.StateRecording || len(final.Gaps) != 0 ||
		!equalSequenceRange(sequences, 1, uint64(len(sequences))) || uint64(len(sequences)) < latest {
		t.Fatalf("recording not continuous after automatic update: id=%s state=%s sequences=%v gaps=%+v", final.ID, final.State, sequences, final.Gaps)
	}
	verifyRuntimeRecordingSegments(t, dataDir, final, stream, 1, uint64(len(sequences)))
	if checkTab != nil {
		checkTab(latest)
	}
	stop()
	if err := <-probeDone; err != nil {
		t.Fatal(err)
	}
	t.Logf("signed auto-update preserved %d contiguous segments and rotated the live progress feed", len(sequences))
	for _, segment := range final.Tracks["main"].Segments {
		if segment.ArchiveOrdinal != segment.Sequence {
			t.Fatalf("canonical ordinal changed across handover: sequence=%d ordinal=%d", segment.Sequence, segment.ArchiveOrdinal)
		}
	}
	select {
	case <-process.done:
		t.Fatalf("Host restarted or exited during update: %v", process.err)
	default:
	}
	stopRecording(t, client, baseURL, recording.ID)
	waitRuntimeRecordingState(t, client, baseURL, recording.ID, domain.StateStopped, 20*time.Second)
	stopRuntimeHostProcess(process)
	client.CloseIdleConnections()
	restarted := start()
	after := waitRuntimeStatus(t, ctx, client, baseURL, func(s httpapi.Status) bool {
		return s.DefaultEngine != nil && s.Application.Version == versionB
	}, restarted)
	if hlsPin(after.DefaultEngine.ID, versionB) != pinB || storagePin(after.DefaultEngine.ID, versionB).ID != localB.ID {
		t.Fatal("Host restart did not preserve signed bundled plugin pins")
	}
	archived := getRecording(t, dataDir, client, baseURL, recording.ID)
	verifyRuntimeRecordingSegments(t, dataDir, archived, stream, 1, uint64(len(sequences)))
}

// Synchronize publication with a real, already-rendered recording tab. The
// throwaway password is passed only through stdin, never via argv or logs.
func watchUpdateTab(t *testing.T, parent context.Context, browser, baseURL, id, password string) func(uint64) {
	t.Helper()
	ctx, cancel := context.WithTimeout(parent, 2*time.Minute)
	command := exec.CommandContext(ctx, "node", "scripts/test-runtime-update.mjs", browser, baseURL, id)
	command.Dir = filepath.Join(findRuntimeE2EModuleRoot(t), "web")
	command.Env = minimalRuntimeE2EEnv(nil)
	if dir := os.Getenv("PLAYWRIGHT_BROWSERS_PATH"); dir != "" {
		command.Env = append(command.Env, "PLAYWRIGHT_BROWSERS_PATH="+dir)
	}
	command.Stderr = os.Stderr
	in, err := command.StdinPipe()
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	out, err := command.StdoutPipe()
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	if err := command.Start(); err != nil {
		cancel()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = in.Close()
		cancel()
		if command.ProcessState == nil {
			_ = command.Wait()
		}
	})
	if _, err := fmt.Fprintln(in, password); err != nil {
		t.Fatal(err)
	}
	scanner := bufio.NewScanner(out)
	if !scanner.Scan() || scanner.Text() != "ready" {
		t.Fatalf("%s did not display the recording before publication", browser)
	}
	return func(sequence uint64) {
		t.Helper()
		if _, err := fmt.Fprintln(in, sequence); err != nil {
			t.Fatal(err)
		}
		_ = in.Close()
		for scanner.Scan() {
			t.Log(scanner.Text())
		}
		if err := command.Wait(); err != nil {
			t.Fatalf("%s lost the recording during the switch: %v", browser, err)
		}
	}
}
