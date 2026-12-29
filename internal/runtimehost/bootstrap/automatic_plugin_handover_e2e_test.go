package bootstrap

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/integrated-recorder/core/internal/domain"
	"github.com/integrated-recorder/core/internal/runtimehost/httpapi"
)

// Run the Host here so its Registry HTTP client can use a hermetic catalog.
// Control, Engines and both versions of each plugin are real processes.
// Only v1 is installed by HTTP. There is no manual refresh or update after
// recording starts, nor any direct call to the scheduler or handover code.
func TestProductionAutomaticPluginHandoverE2E(t *testing.T) {
	if testing.Short() || runtime.GOOS == "windows" {
		t.Skip("builds real Unix Engine and adapter processes")
	}
	root := newRuntimeE2ETempDir(t)
	module := findRuntimeE2EModuleRoot(t)
	fixture := newRuntimeUpdateFixture(t)
	transport := buildHandoverCatalog(t, root, "1.0.0", "2.0.0")
	// Protocol fixture with the NFS provider identity and a private directory.
	// This exercises process replacement, not a physical NFS server.
	transport.providerVersion = "1.0.0"
	transport.providers = make(map[string][]byte)
	for _, version := range []string{"1.0.0", "2.0.0"} {
		transport.providers[version] = readStorageProcessE2EBinary(t, buildLiveNFSFixture(t, version))
	}
	archiveRoot := filepath.Join(root, "archive")
	cfg := DefaultConfig()
	cfg.DataDir, cfg.BundleDir = filepath.Join(root, "data"), filepath.Join(root, "bundle")
	cfg.StorageLocalBinary = filepath.Join(root, "storage.local")
	cfg.BundledHLSBinary = filepath.Join(root, "integrated-recorder-adapter-hls")
	cfg.AdapterDirs = filepath.Join(root, "adapters")
	cfg.ListenAddr = reserveRuntimeAddress(t)
	cfg.AuthDisabled = true
	cfg.ApplicationAutoUpdate = false
	cfg.PluginRegistryHTTPClient = &http.Client{Transport: transport}
	cfg.PluginAutoUpdateInterval = time.Second
	for _, dir := range []string{cfg.DataDir, cfg.AdapterDirs, cfg.BundleDir, archiveRoot} {
		if err := os.Mkdir(dir, 0700); err != nil {
			t.Fatal(err)
		}
	}
	build := func(path, pkg string, flags ...string) {
		t.Helper()
		args := append([]string{"build", "-o", path}, flags...)
		runBuildCommand(t, module, 4*time.Minute, append(args, pkg)...)
		if err := os.Chmod(path, 0555); err != nil {
			t.Fatal(err)
		}
	}
	build(cfg.StorageLocalBinary, "./cmd/storage-local")
	build(cfg.BundledHLSBinary, "./cmd/adapters/hls")
	build(filepath.Join(cfg.BundleDir, "control-plane"), "./cmd/control-plane")
	build(filepath.Join(cfg.BundleDir, "recorder-engine"), "./cmd/recorder-engine",
		"-tags", "runtime_e2e", "-ldflags", "-X main.runtimeE2EFixtureOrigin="+fixture.server.URL)
	if err := os.Chmod(cfg.BundleDir, 0555); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	done := make(chan error, 1)
	go func() {
		done <- Run(ctx, cfg)
		cancel()
	}()
	defer func() {
		cancel()
		select {
		case err := <-done:
			if err != nil && !errors.Is(err, context.Canceled) {
				t.Errorf("Host failed: %v", err)
			}
		case <-time.After(30 * time.Second):
			t.Error("Host did not stop")
		}
	}()
	client := &http.Client{Timeout: 30 * time.Second}
	baseURL := "http://" + cfg.ListenAddr
	ready := func(status httpapi.Status) bool { return status.DefaultEngine != nil }
	waitRuntimeStatus(t, ctx, client, baseURL, ready)
	const id = "runtime-update-fixture"
	const stream = "auto-registry"
	fixture.reset(stream, "Automatic source upgrade", "Live", "session-"+stream)
	// A live source can revalidate the broadcast before its URL expires.
	// Keep the token checks and all expiry-only fixtures unchanged.
	fixture.mu.Lock()
	fixture.streams[stream].allowEarlyRefresh = true
	fixture.mu.Unlock()
	for _, path := range []string{"/refresh", "/" + id + "/install", "/nfs/install"} {
		_, code := getRuntimeJSON[httpapi.PluginStatus](t, client, baseURL, http.MethodPost, httpapi.PluginsEndpoint+path, map[string]any{})
		if code != http.StatusOK {
			t.Fatalf("initial Registry operation %s: %d", path, code)
		}
	}
	instance, code := getRuntimeJSON[httpapi.StorageInstanceSummary](t, client, baseURL, http.MethodPost,
		httpapi.StorageInstancesEndpoint, httpapi.StorageInstanceCreateRequest{
			DisplayName: "Test archive", ProviderID: "nfs",
			Values: map[string]json.RawMessage{"root": mustStorageJSON(t, archiveRoot)}, Secrets: map[string]string{},
		})
	if code != http.StatusOK || instance.ID == "" {
		t.Fatalf("create test storage instance: %d", code)
	}
	storageStatus, code := getRuntimeJSON[httpapi.StorageProviderStatus](t, client, baseURL, http.MethodPost,
		httpapi.StorageInstancesPrefix+instance.ID+"/activate", map[string]any{})
	if code != http.StatusOK || storageStatus.Primary.InstanceID != instance.ID || storageStatus.Primary.Version != "1.0.0" {
		t.Fatalf("activate test storage: %d %+v", code, storageStatus.Primary)
	}
	r := createRuntimeRecordingWithAdapter(t, client, baseURL, id, "Automatic source", map[string]string{"source_url": fixture.server.URL + "/source/" + stream})
	initial := waitRecordingLease(t, cfg.DataDir, r.ID, 15*time.Second)
	fixture.advance(stream, 3)
	waitRecordingSequenceCount(t, client, baseURL, r.ID, 3, 15*time.Second)
	transport.mu.Lock()
	transport.version = "2.0.0"
	transport.mu.Unlock()
	fixture.advance(stream, 3)
	next := waitRuntimeStatus(t, ctx, client, baseURL, func(status httpapi.Status) bool {
		return ready(status) && status.DefaultEngine.ID != initial.EngineGeneration
	})
	// Publish the next media only after the target adapter has refreshed.
	// This also checks the common case of cutting over at the live edge.
	if err := waitRuntimeConditionError(15*time.Second, func() bool {
		calls := fixture.refreshesFor(stream)
		return len(calls) > 0 && calls[0].Succeeded
	}, "new adapter must revalidate the current session"); err != nil {
		t.Fatal(err)
	}
	fixture.advance(stream, 1)
	waitRecordingLeaseGeneration(t, cfg.DataDir, r.ID, next.DefaultEngine.ID, 20*time.Second, func() string { return fixture.describe(stream) })
	if !adapterListHas(t, client, baseURL, id, "2.0.0") {
		t.Fatal("target must use and refresh the new source version")
	}
	fixture.advance(stream, 2)
	waitRecordingSequenceCount(t, client, baseURL, r.ID, 9, 20*time.Second)
	transport.mu.Lock()
	transport.providerVersion = "2.0.0"
	transport.mu.Unlock()
	final := waitRuntimeStatus(t, ctx, client, baseURL, func(status httpapi.Status) bool {
		return ready(status) && status.DefaultEngine.ID != next.DefaultEngine.ID
	})
	fixture.advance(stream, 1)
	waitRecordingLeaseGeneration(t, cfg.DataDir, r.ID, final.DefaultEngine.ID, 25*time.Second, func() string { return fixture.describe(stream) })
	primary := runtimeStorageStatus(t, client, baseURL).Primary
	if primary.InstanceID != instance.ID || primary.ProviderID != "nfs" || primary.Version != "2.0.0" {
		t.Fatalf("storage update lost the selected instance: %+v", primary)
	}
	fixture.advance(stream, 2)
	waitRecordingSequenceCount(t, client, baseURL, r.ID, 12, 20*time.Second)
	stopRecording(t, client, baseURL, r.ID)
	waitRuntimeRecordingState(t, client, baseURL, r.ID, domain.StateStopped, 20*time.Second)
	archive := getRecording(t, archiveRoot, client, baseURL, r.ID)
	verifyStorageProcessE2EObjects(t, archiveRoot, stream, archive, 1, 12)
	assertNoLocalRecordingEntries(t, cfg.DataDir, r.ID)
	if archive.SegmentCount() != 12 || len(archive.Gaps) != 0 {
		t.Fatal("handover introduced a duplicate or gap")
	}
	assertRuntimeStorageRange(t, client, baseURL, archive, stream)
	assertRuntimeStorageIntegrity(t, client, baseURL, r.ID)
}
