package bootstrap

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/integrated-recorder/core/internal/acquire"
	"github.com/integrated-recorder/core/internal/adapterhost"
	"github.com/integrated-recorder/core/internal/domain"
	"github.com/integrated-recorder/core/internal/plugintrust"
	"github.com/integrated-recorder/core/internal/runtimehost/adaptercatalog"
	"github.com/integrated-recorder/core/internal/runtimehost/generation"
	"github.com/integrated-recorder/core/internal/runtimehost/pluginregistry"
	"github.com/integrated-recorder/core/internal/runtimehost/recordingowner"
	"github.com/integrated-recorder/core/internal/storage"
)

// The official catalog URL is served entirely in memory. The production
// registry verifier still assigns authority from its exact configured URL;
// no external requests or production trust overrides are used.
type handoverCatalogTransport struct {
	mu              sync.Mutex
	version         string
	binaries        map[string][]byte
	providerVersion string
	providers       map[string][]byte
}

func handoverCatalogEntry(id, kind, role, version string, binary []byte) map[string]any {
	digest := sha256.Sum256(binary)
	return map[string]any{
		"id": id, "type": kind, "name": "Handover " + role,
		"publisher": map[string]string{"kind": "first_party"}, "repository": "https://github.com/example/fixture-" + role,
		"channels": map[string]string{"stable": version}, "releases": []any{map[string]any{
			"version": version, "source_commit": strings.Repeat("a", 40),
			"protocol": map[string]any{"name": kind, "version": 1},
			"artifacts": []any{map[string]any{"os": runtime.GOOS, "arch": runtime.GOARCH,
				"url": "https://127.0.0.1:443/" + role + "/" + version, "filename": "integrated-recorder-" + role + "-" + id,
				"size": len(binary), "sha256": hex.EncodeToString(digest[:])}},
		}},
	}
}

func (f *handoverCatalogTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var body []byte
	switch {
	case r.URL.String() == pluginregistry.OfficialCatalogV3URL:
		plugins := []any{}
		if f.version != "" {
			plugins = append(plugins, handoverCatalogEntry("runtime-update-fixture", "source", "adapter", f.version, f.binaries[f.version]))
		}
		if f.providers != nil {
			plugins = append(plugins, handoverCatalogEntry("nfs", "storage", "storage", f.providerVersion, f.providers[f.providerVersion]))
		}
		body, _ = json.Marshal(map[string]any{"schema_version": 3, "plugins": plugins})
	case r.URL.Scheme != "https" || r.URL.Host != "127.0.0.1:443":
		return nil, fmt.Errorf("unexpected fixture URL")
	case strings.HasPrefix(r.URL.Path, "/adapter/"):
		body = f.binaries[strings.TrimPrefix(r.URL.Path, "/adapter/")]
	case strings.HasPrefix(r.URL.Path, "/storage/"):
		body = f.providers[strings.TrimPrefix(r.URL.Path, "/storage/")]
	}
	if body == nil {
		return nil, fmt.Errorf("unknown fixture version")
	}
	return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: io.NopCloser(bytes.NewReader(body)), ContentLength: int64(len(body)), Request: r}, nil
}

func buildHandoverCatalog(t *testing.T, root string, versions ...string) *handoverCatalogTransport {
	t.Helper()
	moduleRoot := findRuntimeE2EModuleRoot(t)
	transport := &handoverCatalogTransport{version: "1.0.0", binaries: map[string][]byte{}}
	for _, version := range versions {
		binary := filepath.Join(root, "adapter-"+version)
		runBuildCommand(t, moduleRoot, 4*time.Minute, "build", "-o", binary, "-ldflags",
			"-X main.version="+version, "./internal/runtimehost/bootstrap/testdata/handover_adapter")
		binaryBytes, err := os.ReadFile(binary)
		if err != nil {
			t.Fatal(err)
		}
		transport.binaries[version] = binaryBytes
	}
	return transport
}

func TestChangedOfficialAdapterRecordingHandoverIntegration(t *testing.T) {
	if testing.Short() {
		t.Skip("builds real adapter executables")
	}
	fixture := newRuntimeUpdateFixture(t)
	root := t.TempDir()
	t.Cleanup(func() { makeRuntimeE2ETreeWritable(root) })
	moduleRoot := findRuntimeE2EModuleRoot(t)
	transport := buildHandoverCatalog(t, root, "1.0.0", "2.0.0", "3.0.0")
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	registry, err := pluginregistry.Open(pluginregistry.Config{Root: filepath.Join(root, "registry"),
		RegistryURL: pluginregistry.OfficialCatalogV3URL, GOOS: runtime.GOOS, GOARCH: runtime.GOARCH,
		HTTPClient: &http.Client{Transport: transport}})
	if err != nil {
		t.Fatal(err)
	}
	catalog, err := adaptercatalog.Open(filepath.Join(root, "catalog"), nil)
	if err != nil {
		t.Fatal(err)
	}
	var setIDs []string
	for _, version := range []string{"1.0.0", "2.0.0", "3.0.0"} {
		transport.mu.Lock()
		transport.version = version
		transport.mu.Unlock()
		if err = registry.Refresh(ctx); err != nil {
			t.Fatal(err)
		}
		plan, planErr := registry.PrepareInstall(ctx, "runtime-update-fixture", version != "1.0.0")
		if planErr != nil {
			t.Fatal(planErr)
		}
		if err = plan.Commit(); err != nil {
			plan.Close()
			t.Fatal(err)
		}
		plan.Close()
		sources, sourceErr := registry.DesiredSources()
		if sourceErr != nil || len(sources) != 1 || sources[0].Attestation != plugintrust.NewOfficialRegistry(plugintrust.FirstParty) {
			t.Fatalf("official first-party admission: sources=%+v err=%v", sources, sourceErr)
		}
		set, setErr := catalog.ReconcileClassified(ctx, "", sources)
		if setErr != nil || len(set.Entries) != 1 || set.Entries[0].Version != version {
			t.Fatalf("catalog set: %+v %v", set, setErr)
		}
		setIDs = append(setIDs, set.ID)
	}
	var hosts []*adapterhost.Host
	controller := &updateController{config: Config{DataDir: root}, adapterCatalog: catalog}
	t.Run("rollback survives a different bundled adapter set", func(t *testing.T) {
		if err := os.MkdirAll(filepath.Join(root, "runtime", "state"), 0700); err != nil {
			t.Fatal(err)
		}
		if err := controller.holdRolledBackRelease(generation.Generation{AdapterSetID: setIDs[1]}, generation.Generation{AdapterSetID: setIDs[0]}); err != nil {
			t.Fatal(err)
		}
		intent, err := readAutomaticIntent(root)
		if err != nil {
			t.Fatal(err)
		}
		// The new set contains an unrelated HLS executable and the desired
		// (but manually rolled-back) 2.0.0 release. Keep 1.0.0 while adding HLS.
		binary := filepath.Join(root, "integrated-recorder-adapter-hls")
		runBuildCommand(t, moduleRoot, 4*time.Minute, "build", "-o", binary, "./cmd/adapters/hls")
		v2, err := catalog.Load(setIDs[1])
		if err != nil {
			t.Fatal(err)
		}
		entry := v2.Entries[0]
		mixed, err := catalog.ReconcileClassified(ctx, setIDs[0], []adaptercatalog.Source{
			{Path: binary, Attestation: plugintrust.NewBundled(), AllowedIDs: []string{"hls"}},
			{Path: filepath.Join(v2.Directory, entry.BinaryName), Attestation: entry.EffectiveAttestation(), AllowedIDs: []string{entry.AdapterID}},
		})
		if err != nil || len(mixed.Entries) != 2 {
			t.Fatalf("mixed set failed: %v", err)
		}
		for _, operation := range []string{"", "hls", entry.AdapterID} {
			actual, err := intent.applySourceHolds(ctx, catalog, setIDs[0], mixed, operation)
			if err != nil {
				t.Fatal(err)
			}
			want := "1.0.0"
			if operation == entry.AdapterID {
				want = "2.0.0"
			}
			if len(actual.Entries) != 2 || entriesByID(actual)[entry.AdapterID].Version != want || entriesByID(actual)["hls"].ArtifactSHA256 == "" {
				t.Fatalf("operation %q did not preserve expected individual pins", operation)
			}
		}
		v3, err := catalog.Load(setIDs[2])
		if err != nil {
			t.Fatal(err)
		}
		if selected, err := intent.applySourceHolds(ctx, catalog, setIDs[0], v3, ""); err != nil || selected.ID != v3.ID {
			t.Fatalf("a different successor was blocked: %v", err)
		}
	})
	for _, pair := range [][2]int{{0, 1}, {0, 2}} {
		plan, eligible := controller.liveAdapterPlan(setIDs[pair[0]], setIDs[pair[1]])
		if !eligible || !plan["runtime-update-fixture"] {
			t.Fatalf("official first-party forward plan rejected: plan=%v eligible=%t", plan, eligible)
		}
	}
	if _, eligible := controller.liveAdapterPlan(setIDs[1], setIDs[0]); eligible {
		t.Fatal("downgrade was eligible for live handover")
	}
	for _, id := range setIDs {
		set, loadErr := catalog.Load(id)
		if loadErr != nil {
			t.Fatal(loadErr)
		}
		host, hostErr := adapterhost.Discover(ctx, set.Directory, nil)
		if hostErr != nil {
			t.Fatal(hostErr)
		}
		hosts = append(hosts, host)
		t.Cleanup(host.Close)
	}
	store, err := storage.New(filepath.Join(root, "data"))
	if err != nil {
		t.Fatal(err)
	}
	owners, err := recordingowner.Open(filepath.Join(root, "data"))
	if err != nil {
		t.Fatal(err)
	}
	var managers []*acquire.Manager
	for _, host := range hosts {
		manager, managerErr := acquire.NewManagerWithMode(store, fixture.server.Client(), host,
			func(context.Context, string) error { return nil }, acquire.FreshGeneration)
		if managerErr != nil {
			t.Fatal(managerErr)
		}
		if err = manager.ConfigureCanonicalCommitFence(owners); err != nil {
			t.Fatal(err)
		}
		managers = append(managers, manager)
		t.Cleanup(func() {
			closeCtx, stop := context.WithTimeout(context.Background(), 5*time.Second)
			defer stop()
			_ = manager.Close(closeCtx)
		})
	}
	const recordingID = "99999999999999999999999999999999"
	const sourceGen = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	const sourceWorker = "11111111111111111111111111111111"
	const targetGen = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	const targetWorker = "22222222222222222222222222222222"
	stream := "changed-plugin"
	fixture.reset(stream, "Title", "Description", "session-"+stream)
	input, _ := json.Marshal(map[string]string{"source_url": fixture.server.URL + "/source/" + stream})
	media, err := hosts[0].Resolve(ctx, "runtime-update-fixture", input, nil)
	if err != nil {
		t.Fatal(err)
	}
	owner, err := owners.Claim(recordingID, sourceGen, sourceWorker)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = managers[0].StartResolvedWithIDOwned(ctx, owner, recordingID, "runtime-update-fixture", media, nil, "fixture", nil); err != nil {
		t.Fatal(err)
	}
	fixture.advance(stream, 3)
	if err = waitRuntimeConditionError(20*time.Second, func() bool { r, e := managers[0].Get(recordingID); return e == nil && r.SegmentCount() >= 3 }, "source segments"); err != nil {
		t.Fatal(err)
	}
	snapshot, err := managers[0].PauseForHandover(ctx, recordingID, owner)
	if err != nil {
		t.Fatal(err)
	}
	// A failing target refresh must not transfer ownership. Resume the original
	// snapshot, then cut over to v2 with a genuinely expired signed locator.
	identity := acquire.HandoverTargetIdentity{EngineGeneration: targetGen, WorkerInstance: targetWorker}
	changed := snapshot
	changed.AdapterChanged = true
	if err = managers[2].PrepareHandoverTargetAfterSourceDrain(ctx, changed, identity); err == nil {
		t.Fatal("incompatible v3 accepted")
	}
	if current, e := owners.Current(recordingID); e != nil || current != owner {
		t.Fatalf("owner changed after rejection: %+v %v", current, e)
	}
	if err = managers[0].ResumeHandover(recordingID, owner, snapshot); err != nil {
		t.Fatal(err)
	}
	fixture.advance(stream, 1)
	if err = waitRuntimeConditionError(20*time.Second, func() bool {
		r, e := managers[0].Get(recordingID)
		return e == nil && r.SegmentCount() >= 4
	}, "original adapter continued after rejection"); err != nil {
		t.Fatal(err)
	}
	// Pause again before expiring the old locator, so only the target refreshes.
	snapshot, err = managers[0].PauseForHandover(ctx, recordingID, owner)
	if err != nil {
		t.Fatal(err)
	}
	_, release := fixture.expireAndBlockRefresh(stream)
	release()
	fixture.advance(stream, 1)
	changed = snapshot
	changed.AdapterChanged = true
	if err = managers[1].PrepareHandoverTargetAfterSourceDrain(ctx, changed, identity); err != nil {
		t.Fatalf("v2 prepare: %v", err)
	}
	if len(fixture.refreshesFor(stream)) == 0 {
		t.Fatal("target did not refresh source")
	}
	if metadata, _, supported, e := hosts[1].PrepareMetadata(ctx, "runtime-update-fixture", nil, media); e != nil || !supported || metadata.Metadata.Title == nil || *metadata.Metadata.Title != "Title" {
		t.Fatalf("target metadata: %v", e)
	}
	newOwner, err := owners.Transfer(owner, targetGen, targetWorker)
	if err != nil {
		t.Fatal(err)
	}
	if err = managers[1].ActivatePreparedHandover(newOwner); err != nil {
		t.Fatal(err)
	}
	if err = managers[0].CompleteHandover(recordingID, owner); err != nil {
		t.Fatal(err)
	}
	if err = waitRuntimeConditionError(20*time.Second, func() bool { r, e := managers[1].Get(recordingID); return e == nil && r.SegmentCount() >= 5 }, "target next segment"); err != nil {
		t.Fatal(err)
	}
	if r, e := managers[1].Get(recordingID); e != nil || r.State != domain.StateRecording || len(r.Gaps) != 0 || !equalSequenceRange(recordingSequences(r), 1, uint64(r.SegmentCount())) {
		t.Fatalf("non-contiguous recording: %+v %v", r, e)
	}
	if _, err = managers[1].Stop(recordingID); err != nil {
		t.Fatal(err)
	}
}
