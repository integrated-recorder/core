package recorderengine_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/integrated-recorder/core/internal/acquire"
	"github.com/integrated-recorder/core/internal/adapterhost"
	"github.com/integrated-recorder/core/internal/adapterproto"
	"github.com/integrated-recorder/core/internal/domain"
	"github.com/integrated-recorder/core/internal/recorderengine"
	"github.com/integrated-recorder/core/internal/runtimeipc"
	"github.com/integrated-recorder/core/internal/storage"
)

type operationCounter struct {
	engine                     *recorderengine.Engine
	mu                         sync.Mutex
	counts                     map[string]int
	shadow                     bool
	beforeInventory            func(context.Context) error
	reportInventory            func(*recorderengine.InventoryResult)
	afterStart                 func(context.Context)
	failLifecycle              bool
	unsupportedManagementCache bool
}

type unsupportedRuntimeOperationError struct{}

func (unsupportedRuntimeOperationError) Error() string { return "unsupported operation" }
func (unsupportedRuntimeOperationError) PublicIPCError() (string, string) {
	return "unsupported_operation", "runtime operation is not supported"
}

type invalidationCountStorageBackend struct {
	storage.StorageBackend
	mu            sync.Mutex
	invalidations int
}

func (b *invalidationCountStorageBackend) InvalidateManagementRootCache() {
	b.mu.Lock()
	b.invalidations++
	b.mu.Unlock()
}

func (b *invalidationCountStorageBackend) invalidationCount() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.invalidations
}

func (c *operationCounter) RuntimeInstanceID() string { return c.engine.RuntimeInstanceID() }
func (c *operationCounter) GenerationID() string      { return c.engine.GenerationID() }
func (c *operationCounter) Handle(ctx context.Context, operation string, payload json.RawMessage) (any, error) {
	c.mu.Lock()
	c.counts[operation]++
	beforeInventory := c.beforeInventory
	reportInventory := c.reportInventory
	afterStart := c.afterStart
	failLifecycle := c.failLifecycle
	unsupportedManagementCache := c.unsupportedManagementCache
	c.mu.Unlock()
	if operation == recorderengine.OperationLifecycleSnapshot && failLifecycle {
		return nil, errors.New("lifecycle unavailable")
	}
	if operation == recorderengine.OperationInvalidateManagementRootCache && unsupportedManagementCache {
		return nil, unsupportedRuntimeOperationError{}
	}
	if operation == recorderengine.OperationInventory && beforeInventory != nil {
		if err := beforeInventory(ctx); err != nil {
			return nil, err
		}
	}
	result, err := c.engine.Handle(ctx, operation, payload)
	if err == nil && operation == recorderengine.OperationInventory && reportInventory != nil {
		view := result.(recorderengine.InventoryResult)
		reportInventory(&view)
		return view, nil
	}
	if err == nil && operation == recorderengine.OperationStartResolved && afterStart != nil {
		afterStart(ctx)
	}
	if err == nil && c.shadow && operation == recorderengine.OperationGet {
		if recording, ok := result.(*domain.Recording); ok {
			copy := *recording
			copy.Title = "read-only snapshot from generation b"
			return &copy, nil
		}
	}
	return result, err
}

func (c *operationCounter) count(operation string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.counts[operation]
}

type runningTestEngine struct {
	engine *recorderengine.Engine
	count  *operationCounter
	client *recorderengine.ManagerClient
	cancel context.CancelFunc
	done   chan error
}

func startTestEngine(t *testing.T, root, generation string, store *storage.Store, shadow bool) runningTestEngine {
	t.Helper()
	manager, err := acquire.NewManagerWithMode(store, &http.Client{Transport: fixtureTransport{}, Timeout: time.Second}, nil, func(context.Context, string) error { return nil }, acquire.FreshGeneration)
	if err != nil {
		t.Fatal(err)
	}
	engine, err := recorderengine.New(manager, &adapterhost.Host{}, generation, generation+"-instance")
	if err != nil {
		t.Fatal(err)
	}
	counter := &operationCounter{engine: engine, counts: make(map[string]int), shadow: shadow}
	var token [32]byte
	for i := range token {
		token[i] = byte(i + 1)
	}
	socket := filepath.Join(root, generation, "engine.sock")
	server, err := runtimeipc.NewServer(socket, generation, token[:], counter)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- server.Serve(ctx) }()
	client, err := runtimeipc.NewClient(socket, generation, token[:], 5*time.Second)
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	managerClient, err := recorderengine.NewManagerClient(client)
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	deadline := time.Now().Add(3 * time.Second)
	for {
		var ready recorderengine.ReadyResult
		if err := client.Call(context.Background(), recorderengine.OperationReady, nil, &ready); err == nil && ready.Ready {
			break
		}
		if time.Now().After(deadline) {
			cancel()
			t.Fatal("test Engine did not become ready")
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("IPC server shutdown: %v", err)
		}
		closeCtx, closeCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer closeCancel()
		if err := engine.Close(closeCtx); err != nil {
			t.Errorf("Engine shutdown: %v", err)
		}
	})
	return runningTestEngine{engine: engine, count: counter, client: managerClient, cancel: cancel, done: done}
}

func TestWatchStartInterruptedAfterEngineCommit(t *testing.T) {
	root := shortTempRoot(t)
	store, err := storage.New(filepath.Join(root, "data"))
	if err != nil {
		t.Fatal(err)
	}
	running := startTestEngine(t, filepath.Join(root, "ipc"), "active", store, false)
	const id = "4523456789abcdef0123456789abcdef"
	media := adapterproto.MediaSource{Type: "hls", ManifestURL: "https://fixture.example/live.m3u8"}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	running.count.mu.Lock()
	running.count.afterStart = func(serverCtx context.Context) {
		cancel()
		<-serverCtx.Done()
	}
	running.count.mu.Unlock()
	if _, err := running.client.StartResolvedWithID(ctx, id, "fixture", media, nil, "", nil); !errors.Is(err, acquire.ErrStartUnconfirmed) {
		t.Fatalf("lost start response was treated as a rejection: %v", err)
	}
	if header, err := running.client.GetManagementHeader(context.Background(), id); err != nil || header.ID != id {
		t.Fatalf("engine did not retain the exact recording: %v", err)
	}
	if _, err := running.client.StartResolvedWithID(ctx, id, "fixture", media, nil, "", nil); err == nil || errors.Is(err, acquire.ErrStartUnconfirmed) {
		t.Fatalf("cancellation before dispatch was treated as a possible commit: %v", err)
	}
}

func TestReadDuringSourceRetirement(t *testing.T) {
	root := shortTempRoot(t)
	store, err := storage.New(filepath.Join(root, "data"))
	if err != nil {
		t.Fatal(err)
	}
	const id = "3523456789abcdef0123456789abcdef"
	if err := store.CreateShardedRecording(&domain.Recording{
		ID: id, FormatVersion: storage.ShardedArchiveFormatVersion, State: domain.StateRecording,
		Tracks: map[string]*domain.Track{"main": {ID: "main"}}, ShardedArchive: &domain.ShardedArchiveSummary{},
	}); err != nil {
		t.Fatal(err)
	}
	source := startTestEngine(t, filepath.Join(root, "ipc"), "old", store, false)
	target := startTestEngine(t, filepath.Join(root, "ipc"), "new", store, false)
	router, err := recorderengine.NewManagerRouter("new", map[string]*recorderengine.ManagerClient{
		"old": source.client, "new": target.client,
	}, store)
	if err != nil {
		t.Fatal(err)
	}
	report := func(view *recorderengine.InventoryResult) {
		view.Active = []recorderengine.ActiveRecording{{RecordingID: id, State: domain.StateRecording}}
	}
	target.count.mu.Lock()
	target.count.reportInventory = report
	target.count.mu.Unlock()
	// The old Engine reports its parked entry during the first sample.
	// Only after source retirement can the router name a single owner.
	source.count.mu.Lock()
	source.count.reportInventory = func(view *recorderengine.InventoryResult) {
		report(view)
		source.count.mu.Lock()
		source.count.reportInventory = nil
		source.count.mu.Unlock()
	}
	source.count.mu.Unlock()
	snapshot, err := router.LifecycleSnapshot(context.Background(), id)
	if err != nil || snapshot.RecordingID != id || snapshot.CaptureState != domain.StateRecording {
		t.Fatalf("read across retirement: %+v %v", snapshot, err)
	}
	if source.count.count(recorderengine.OperationLifecycleSnapshot) != 0 ||
		target.count.count(recorderengine.OperationLifecycleSnapshot) != 1 {
		t.Fatal("read before confirming one owner")
	}
	source.count.mu.Lock()
	source.count.reportInventory = report
	source.count.mu.Unlock()
	checks := source.count.count(recorderengine.OperationInventory)
	if _, err := router.StopContext(context.Background(), id); !errors.Is(err, recorderengine.ErrMultipleRecordingOwners) ||
		source.count.count(recorderengine.OperationInventory) != checks+1 {
		t.Fatalf("ambiguous mutation must fail immediately: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if _, err := router.LifecycleSnapshot(ctx, id); !errors.Is(err, recorderengine.ErrMultipleRecordingOwners) || ctx.Err() != nil {
		t.Fatalf("persistent owner conflict must fail within a bounded read: %v", err)
	}
	if target.count.count(recorderengine.OperationLifecycleSnapshot) != 1 || source.count.count(recorderengine.OperationLifecycleSnapshot) != 0 {
		t.Fatal("persistent conflict was routed")
	}
	// A transport error is not evidence that the source has retired.
	source.count.mu.Lock()
	source.count.beforeInventory = func(context.Context) error { return errors.New("inventory unavailable") }
	source.count.mu.Unlock()
	checks = source.count.count(recorderengine.OperationInventory)
	if _, err := router.GetContext(ctx, id); err == nil || source.count.count(recorderengine.OperationInventory) != checks+1 {
		t.Fatalf("an incomplete inventory was accepted or retried: %v", err)
	}
}

func TestWatchHeaderDuringGenerationHandoff(t *testing.T) {
	root := shortTempRoot(t)
	oldStore, err := storage.New(filepath.Join(root, "old"))
	if err != nil {
		t.Fatal(err)
	}
	activeStore, err := storage.New(filepath.Join(root, "active"))
	if err != nil {
		t.Fatal(err)
	}
	id := "3523456789abcdef0123456789abcdef"
	if err := oldStore.CreateShardedRecording(&domain.Recording{
		ID: id, FormatVersion: storage.ShardedArchiveFormatVersion, State: domain.StateStopped,
		Tracks:         map[string]*domain.Track{"main": {ID: "main", MediaCount: 100_000, MediaHighWater: 100_000}},
		ShardedArchive: &domain.ShardedArchiveSummary{MediaCount: 100_000},
	}); err != nil {
		t.Fatal(err)
	}
	old := startTestEngine(t, filepath.Join(root, "ipc"), "old", oldStore, false)
	active := startTestEngine(t, filepath.Join(root, "ipc"), "active", activeStore, false)
	router, err := recorderengine.NewManagerRouter("active", map[string]*recorderengine.ManagerClient{
		"old": old.client, "active": active.client,
	}, activeStore)
	if err != nil {
		t.Fatal(err)
	}
	got, err := router.GetManagementHeader(context.Background(), id)
	if err != nil || got.State != domain.StateStopped || got.SegmentCount() != 100_000 || old.count.count(recorderengine.OperationGet) != 0 {
		t.Errorf("terminal recording found only in draining generation: %+v %v", got, err)
	}
	active.count.mu.Lock()
	active.count.failLifecycle = true
	active.count.mu.Unlock()
	if _, err := router.LifecycleSnapshot(context.Background(), id); err == nil || errors.Is(err, storage.ErrNotFound) {
		t.Errorf("incomplete lifecycle read accepted: %v", err)
	}
}

func TestManagerRouterGenerationRoutingAndDetachAfterInventoryDrains(t *testing.T) {
	root := shortTempRoot(t)
	data := filepath.Join(root, "data")
	storeA, err := storage.New(data)
	if err != nil {
		t.Fatal(err)
	}
	storeB, err := storage.New(data)
	if err != nil {
		t.Fatal(err)
	}
	engineA := startTestEngine(t, filepath.Join(root, "ipc"), "engine-a", storeA, false)
	engineB := startTestEngine(t, filepath.Join(root, "ipc"), "engine-b", storeB, true)
	router, err := recorderengine.NewManagerRouter("engine-a", map[string]*recorderengine.ManagerClient{
		"engine-a": engineA.client,
		"engine-b": engineB.client,
	}, storeA)
	if err != nil {
		t.Fatal(err)
	}
	if err := router.DetachGenerationContext(context.Background(), "engine-missing"); !errors.Is(err, recorderengine.ErrGenerationNotAttached) {
		t.Fatalf("missing generation detach error=%v", err)
	}
	if err := router.DetachGenerationContext(context.Background(), "engine-a"); !errors.Is(err, recorderengine.ErrCannotDetachActiveGeneration) {
		t.Fatalf("active generation detach error=%v", err)
	}
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	if err := router.DetachGenerationContext(canceled, "engine-b"); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled detach error=%v", err)
	}
	inventoryStarted := make(chan struct{})
	var inventoryStartOnce sync.Once
	engineB.count.mu.Lock()
	engineB.count.beforeInventory = func(ctx context.Context) error {
		inventoryStartOnce.Do(func() { close(inventoryStarted) })
		<-ctx.Done()
		return ctx.Err()
	}
	engineB.count.mu.Unlock()
	requestCtx, cancelRequest := context.WithTimeout(context.Background(), 50*time.Millisecond)
	detachDone := make(chan error, 1)
	go func() { detachDone <- router.DetachGenerationContext(requestCtx, "engine-b") }()
	select {
	case <-inventoryStarted:
	case <-time.After(time.Second):
		cancelRequest()
		t.Fatal("detach did not request Engine inventory")
	}
	select {
	case err := <-detachDone:
		if err == nil {
			t.Fatal("inventory cancellation unexpectedly detached Engine")
		}
	case <-time.After(time.Second):
		t.Fatal("detach did not honor inventory cancellation")
	}
	cancelRequest()
	engineB.count.mu.Lock()
	engineB.count.beforeInventory = nil
	engineB.count.mu.Unlock()
	media := adapterproto.MediaSource{Type: "hls", ManifestURL: "https://fixture.example/live.m3u8"}
	const recordingAID = "1123456789abcdef0123456789abcdef"
	recordingA, err := router.StartResolvedWithID(context.Background(), recordingAID, "fixture", media, nil, "owned by generation a", nil)
	if err != nil || recordingA.ID != recordingAID {
		t.Fatalf("start on initial generation: recording=%#v err=%v", recordingA, err)
	}
	waitForSegment(t, router, recordingAID)
	liveView := waitForLivePlaybackSegment(t, router, recordingAID)
	if len(liveView.Segments) != 1 || liveView.Segments[0].SourceURI != "" {
		t.Fatalf("live playback snapshot=%#v", liveView)
	}
	if engineA.count.count(recorderengine.OperationLivePlaybackSnapshot) == 0 || engineB.count.count(recorderengine.OperationLivePlaybackSnapshot) != 0 {
		t.Fatalf("live snapshot did not route to the owning generation: A=%d B=%d", engineA.count.count(recorderengine.OperationLivePlaybackSnapshot), engineB.count.count(recorderengine.OperationLivePlaybackSnapshot))
	}
	flow, err := router.AcquisitionFlowSnapshot(context.Background(), recordingAID, 0, 96)
	if err != nil || flow.RecordingID != recordingAID || len(flow.Actors) > 16 || flow.Window == nil {
		t.Fatalf("owner-routed acquisition flow=%#v err=%v", flow, err)
	}
	if engineA.count.count(recorderengine.OperationAcquisitionFlowSnapshot) != 1 || engineB.count.count(recorderengine.OperationAcquisitionFlowSnapshot) != 0 {
		t.Fatalf("acquisition flow did not route to the owner: A=%d B=%d", engineA.count.count(recorderengine.OperationAcquisitionFlowSnapshot), engineB.count.count(recorderengine.OperationAcquisitionFlowSnapshot))
	}
	if rev, err := router.WaitAcquisitionFlow(context.Background(), recordingAID, 0); err != nil || rev == 0 || engineA.count.count(recorderengine.OperationWaitAcquisitionFlow) != 1 || engineB.count.count(recorderengine.OperationWaitAcquisitionFlow) != 0 {
		t.Fatalf("wait did not route to owner: revision=%d err=%v", rev, err)
	}
	if err := router.SetActive("engine-b"); err != nil {
		t.Fatal(err)
	}
	const recordingBID = "2123456789abcdef0123456789abcdef"
	recordingB, err := router.StartResolvedWithID(context.Background(), recordingBID, "fixture", media, nil, "owned by generation b", nil)
	if err != nil || recordingB.ID != recordingBID {
		t.Fatalf("start on switched generation: recording=%#v err=%v", recordingB, err)
	}
	if engineA.count.count(recorderengine.OperationStartResolved) != 1 || engineB.count.count(recorderengine.OperationStartResolved) != 1 {
		t.Fatalf("resolved starts were duplicated or misrouted: A=%d B=%d", engineA.count.count(recorderengine.OperationStartResolved), engineB.count.count(recorderengine.OperationStartResolved))
	}

	gotA, err := router.Get(recordingAID)
	if err != nil {
		t.Fatal(err)
	}
	if gotA.Title != "owned by generation a" {
		t.Fatalf("Get did not prefer live owner over read-only snapshot: title=%q", gotA.Title)
	}
	engineA.count.mu.Lock()
	engineA.count.failLifecycle = true
	engineA.count.mu.Unlock()
	if _, err := router.LifecycleSnapshot(context.Background(), recordingAID); err == nil || errors.Is(err, storage.ErrNotFound) {
		t.Errorf("a non-owner was accepted while the owner's lifecycle read failed: %v", err)
	}
	engineA.count.mu.Lock()
	engineA.count.failLifecycle = false
	engineA.count.mu.Unlock()
	headersA := engineA.count.count(recorderengine.OperationGetManagementHeader)
	headersB := engineB.count.count(recorderengine.OperationGetManagementHeader)
	fullA := engineA.count.count(recorderengine.OperationGet)
	fullB := engineB.count.count(recorderengine.OperationGet)
	inventoryA := engineA.count.count(recorderengine.OperationInventory)
	inventoryB := engineB.count.count(recorderengine.OperationInventory)
	header, err := router.GetManagementHeader(context.Background(), recordingAID)
	if err != nil || header.Title != "owned by generation a" {
		t.Fatalf("bounded owner header=%#v err=%v", header, err)
	}
	if engineA.count.count(recorderengine.OperationGetManagementHeader) != headersA+1 ||
		engineB.count.count(recorderengine.OperationGetManagementHeader) != headersB ||
		engineA.count.count(recorderengine.OperationGet) != fullA || engineB.count.count(recorderengine.OperationGet) != fullB ||
		engineA.count.count(recorderengine.OperationInventory) != inventoryA+1 || engineB.count.count(recorderengine.OperationInventory) != inventoryB+1 {
		t.Fatal("bounded header did not route exactly once to the owner without full reads")
	}
	if _, err := router.GetManagementHeader(canceled, recordingAID); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled header read error=%v", err)
	}
	if err := router.DetachGenerationContext(context.Background(), "engine-a"); !errors.Is(err, recorderengine.ErrGenerationHasActiveRecords) {
		t.Fatalf("active Engine detach error=%v", err)
	}
	if _, err := router.Stop(recordingAID); err != nil {
		t.Fatal(err)
	}
	if engineA.count.count(recorderengine.OperationStop) != 1 || engineB.count.count(recorderengine.OperationStop) != 0 {
		t.Fatalf("Stop did not route once to live owner: A=%d B=%d", engineA.count.count(recorderengine.OperationStop), engineB.count.count(recorderengine.OperationStop))
	}
	if err := router.Delete(recordingAID); err != nil {
		t.Fatal(err)
	}
	if engineA.count.count(recorderengine.OperationDelete) != 1 || engineB.count.count(recorderengine.OperationDelete) != 0 {
		t.Fatalf("Delete was duplicated or misrouted: A=%d B=%d", engineA.count.count(recorderengine.OperationDelete), engineB.count.count(recorderengine.OperationDelete))
	}
	if err := router.DetachGenerationContext(context.Background(), "engine-a"); err != nil {
		t.Fatalf("detach after empty inventory: %v", err)
	}
	if err := router.SetActive("engine-a"); !errors.Is(err, recorderengine.ErrGenerationNotAttached) {
		t.Fatalf("detached generation became active: %v", err)
	}
	inventory, err := router.Inventory(context.Background())
	if err != nil || len(inventory) != 1 || inventory[0].GenerationID != "engine-b" || len(inventory[0].Active) != 1 || inventory[0].Active[0].RecordingID != recordingBID {
		t.Fatalf("post-detach inventory=%#v err=%v", inventory, err)
	}
	if _, err := router.Stop(recordingBID); err != nil {
		t.Fatal(err)
	}
	if engineB.count.count(recorderengine.OperationStop) != 1 {
		t.Fatalf("generation b Stop invocation count=%d", engineB.count.count(recorderengine.OperationStop))
	}
}

func waitForLivePlaybackSegment(t *testing.T, manager interface {
	LivePlaybackSnapshot(context.Context, string) (acquire.LivePlaybackView, error)
}, id string) acquire.LivePlaybackView {
	t.Helper()
	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		view, err := manager.LivePlaybackSnapshot(context.Background(), id)
		if err == nil && len(view.Segments) == 1 {
			return view
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("recording %s did not publish its live playback projection", id)
	return acquire.LivePlaybackView{}
}

func TestManagerRouterInvalidatesManagementRootsOnGenerationReactivation(t *testing.T) {
	root := shortTempRoot(t)
	storeA, err := storage.New(filepath.Join(root, "data-a"))
	if err != nil {
		t.Fatal(err)
	}
	storeB, err := storage.New(filepath.Join(root, "data-b"))
	if err != nil {
		t.Fatal(err)
	}
	backendA := &invalidationCountStorageBackend{StorageBackend: storeA.StorageBackend}
	backendB := &invalidationCountStorageBackend{StorageBackend: storeB.StorageBackend}
	storeA.StorageBackend = backendA
	storeB.StorageBackend = backendB
	engineA := startTestEngine(t, filepath.Join(root, "ipc"), "engine-a", storeA, false)
	engineB := startTestEngine(t, filepath.Join(root, "ipc"), "engine-b", storeB, false)
	router, err := recorderengine.NewManagerRouter("engine-a", map[string]*recorderengine.ManagerClient{
		"engine-a": engineA.client,
		"engine-b": engineB.client,
	}, storeA)
	if err != nil {
		t.Fatal(err)
	}

	list := func() {
		t.Helper()
		if _, err := router.ListForManagement(context.Background(), 10); err != nil {
			t.Fatalf("ListForManagement: %v", err)
		}
	}
	list() // New router invalidates active Engine once before first snapshot.
	list() // Repeated poll reuses active Engine cache.
	if backendA.invalidationCount() != 1 {
		t.Fatalf("initial active Engine invalidations=%d, want 1", backendA.invalidationCount())
	}

	if err := router.SetActive("engine-b"); err != nil {
		t.Fatal(err)
	}
	list()
	list()
	if backendB.invalidationCount() != 1 {
		t.Fatalf("engine B activation invalidations=%d, want 1", backendB.invalidationCount())
	}

	if err := router.SetActive("engine-a"); err != nil {
		t.Fatal(err)
	}
	list()
	if backendA.invalidationCount() != 2 {
		t.Fatalf("engine A reactivation invalidations=%d, want 2", backendA.invalidationCount())
	}
	if engineA.count.count(recorderengine.OperationInvalidateManagementRootCache) != 2 || engineB.count.count(recorderengine.OperationInvalidateManagementRootCache) != 1 {
		t.Fatalf("invalidation IPC counts A=%d B=%d, want A=2 B=1", engineA.count.count(recorderengine.OperationInvalidateManagementRootCache), engineB.count.count(recorderengine.OperationInvalidateManagementRootCache))
	}
}

func TestManagerRouterAllowsOlderEngineWithoutManagementCacheOperation(t *testing.T) {
	root := shortTempRoot(t)
	store, err := storage.New(filepath.Join(root, "data"))
	if err != nil {
		t.Fatal(err)
	}
	engine := startTestEngine(t, filepath.Join(root, "ipc"), "engine-old", store, false)
	engine.count.mu.Lock()
	engine.count.unsupportedManagementCache = true
	engine.count.mu.Unlock()
	router, err := recorderengine.NewManagerRouter("engine-old", map[string]*recorderengine.ManagerClient{
		"engine-old": engine.client,
	}, store)
	if err != nil {
		t.Fatal(err)
	}
	rows, err := router.ListForManagement(context.Background(), 10)
	if err != nil {
		t.Fatalf("list through older Engine: %v", err)
	}
	if len(rows) != 0 {
		t.Fatalf("older Engine returned %d rows, want empty", len(rows))
	}
	if engine.count.count(recorderengine.OperationInvalidateManagementRootCache) != 1 || engine.count.count(recorderengine.OperationList) != 1 {
		t.Fatalf("older Engine calls: invalidate=%d list=%d, want 1/1", engine.count.count(recorderengine.OperationInvalidateManagementRootCache), engine.count.count(recorderengine.OperationList))
	}
}

func TestEngineLifecycleOperationsKeepTransitionsSeparate(t *testing.T) {
	store, err := storage.New(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	const id = "3123456789abcdef0123456789abcdef"
	if err := store.CreateRecording(&domain.Recording{
		FormatVersion: 1, ID: id, State: domain.StateStopped, CreatedAt: now, StartedAt: now,
		StoppedAt: &now, Tracks: map[string]*domain.Track{"main": {ID: "main", Segments: []domain.Segment{}}},
	}); err != nil {
		t.Fatal(err)
	}
	manager, err := acquire.NewManager(store, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	engine, err := recorderengine.New(manager, &adapterhost.Host{}, "engine-lifecycle", "engine-lifecycle-instance")
	if err != nil {
		t.Fatal(err)
	}
	defer engine.Close(context.Background())
	request, err := json.Marshal(recorderengine.RecordingIDRequest{RecordingID: id})
	if err != nil {
		t.Fatal(err)
	}
	completedValue, err := engine.Handle(context.Background(), recorderengine.OperationComplete, request)
	completed, _ := completedValue.(*domain.Recording)
	if err != nil || completed.State != domain.StateCompleted || completed.ArchiveSealed {
		t.Fatalf("complete recording=%#v err=%v", completed, err)
	}
	snapshotValue, err := engine.Handle(context.Background(), recorderengine.OperationLifecycleSnapshot, request)
	snapshot, _ := snapshotValue.(acquire.LifecycleSnapshot)
	if err != nil || snapshot.CaptureState != domain.StateCompleted || snapshot.ArchiveSealed || !snapshot.Repairable || snapshot.EngineOwns {
		t.Fatalf("lifecycle snapshot=%#v err=%v", snapshot, err)
	}
	if _, err := engine.Handle(context.Background(), recorderengine.OperationSealArchive, request); err != nil {
		t.Fatal(err)
	}
	sealed, err := manager.Get(id)
	if err != nil || sealed.State != domain.StateCompleted || !sealed.ArchiveSealed {
		t.Fatalf("seal changed capture state: recording=%#v err=%v", sealed, err)
	}
}

func TestManagerRouterTerminalDeleteFallbackRefusesActiveArchive(t *testing.T) {
	root := shortTempRoot(t)
	store, err := storage.New(filepath.Join(root, "data"))
	if err != nil {
		t.Fatal(err)
	}
	engine := startTestEngine(t, filepath.Join(root, "ipc"), "engine-b", store, false)
	router, err := recorderengine.NewManagerRouter("engine-b", map[string]*recorderengine.ManagerClient{"engine-b": engine.client}, store)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	const stoppedID = "3123456789abcdef0123456789abcdef"
	if err := store.CreateRecording(&domain.Recording{FormatVersion: 1, ID: stoppedID, State: domain.StateStopped, CreatedAt: now, StartedAt: now, StoppedAt: &now, Tracks: map[string]*domain.Track{"main": {ID: "main"}}}); err != nil {
		t.Fatal(err)
	}
	if err := router.Delete(stoppedID); err != nil {
		t.Fatalf("terminal archive fallback delete: %v", err)
	}
	if _, err := store.LoadRecordingReadOnly(stoppedID); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("terminal archive still exists after delete: %v", err)
	}

	const uncertainID = "4123456789abcdef0123456789abcdef"
	if err := store.CreateRecording(&domain.Recording{FormatVersion: 1, ID: uncertainID, State: domain.StateRecording, CreatedAt: now, StartedAt: now, Tracks: map[string]*domain.Track{"main": {ID: "main"}}}); err != nil {
		t.Fatal(err)
	}
	if err := router.Delete(uncertainID); !errors.Is(err, recorderengine.ErrRecordingMayBeActive) {
		t.Fatalf("unowned recording-state archive delete error=%v", err)
	}
	if _, err := store.LoadRecordingReadOnly(uncertainID); err != nil {
		t.Fatalf("ambiguous active archive was deleted: %v", err)
	}
}

func shortTempRoot(t *testing.T) string {
	t.Helper()
	root, err := os.MkdirTemp("/tmp", "ir-router-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(root) })
	return root
}

func waitForSegment(t *testing.T, manager interface {
	Get(string) (*domain.Recording, error)
}, id string) {
	t.Helper()
	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		recording, err := manager.Get(id)
		if err == nil && recording.Tracks["main"] != nil && len(recording.Tracks["main"].Segments) != 0 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal(fmt.Sprintf("recording %s did not commit the deterministic fixture segment", id))
}
