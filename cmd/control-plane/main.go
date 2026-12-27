// Command control-plane runs one generation of the management/control plane.
// Recorder Engines own all canonical acquisition and lifecycle writes.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
	"unicode/utf8"

	"github.com/integrated-recorder/core/internal/adapterhost"
	"github.com/integrated-recorder/core/internal/adapterproto"
	"github.com/integrated-recorder/core/internal/archivecatalog"
	"github.com/integrated-recorder/core/internal/authn"
	"github.com/integrated-recorder/core/internal/authority"
	"github.com/integrated-recorder/core/internal/buildinfo"
	"github.com/integrated-recorder/core/internal/controlplane"
	"github.com/integrated-recorder/core/internal/derivative"
	"github.com/integrated-recorder/core/internal/discovery"
	"github.com/integrated-recorder/core/internal/globalidentity"
	"github.com/integrated-recorder/core/internal/identitywitness"
	"github.com/integrated-recorder/core/internal/integrity"
	"github.com/integrated-recorder/core/internal/lease"
	"github.com/integrated-recorder/core/internal/management"
	"github.com/integrated-recorder/core/internal/nodeidentity"
	"github.com/integrated-recorder/core/internal/peerapi"
	"github.com/integrated-recorder/core/internal/peercoordinator"
	"github.com/integrated-recorder/core/internal/pluginconfig"
	"github.com/integrated-recorder/core/internal/plugintrust"
	"github.com/integrated-recorder/core/internal/preview"
	"github.com/integrated-recorder/core/internal/recorderengine"
	"github.com/integrated-recorder/core/internal/replicacoordinator"
	"github.com/integrated-recorder/core/internal/replication"
	"github.com/integrated-recorder/core/internal/runtimehost/installation"
	"github.com/integrated-recorder/core/internal/runtimehost/resources"
	"github.com/integrated-recorder/core/internal/runtimeipc"
	"github.com/integrated-recorder/core/internal/server"
	"github.com/integrated-recorder/core/internal/storage"
	"github.com/integrated-recorder/core/internal/storagediagnostic"
	"github.com/integrated-recorder/core/internal/storageprocess"
	"github.com/integrated-recorder/core/internal/systemsettings"
	"github.com/integrated-recorder/core/internal/watch"
)

func main() {
	// Installer preflight runs as the service UID before starting or opening
	// any management state. Never print configuration, paths or credentials.
	if len(os.Args) == 2 && os.Args[1] == "--check-peer-turn" {
		if err := checkPeerTURN(); err != nil {
			os.Exit(1)
		}
		fmt.Println("peer-turn-ok")
		return
	}
	if err := run(); err != nil {
		log.Printf("control-plane: %v", err)
		os.Exit(1)
	}
}

func run() error {
	config, err := loadProcessConfig()
	if err != nil {
		return err
	}
	controlToken, err := controlplane.LoadPrivateIPCSecret(config.controlTokenFile)
	if err != nil {
		return fmt.Errorf("load private control IPC credential: %w", err)
	}
	if config.authDisabled && !isLoopbackAddress(config.controlAddr) {
		return errors.New("AUTH_DISABLED is allowed only with loopback binding")
	}

	mutationGate := controlplane.NewMutationGate()
	apiSlot := newHandlerSlot(passiveHealthHandler(config.generationID))
	processCtx, processCancel := context.WithCancel(context.Background())
	defer processCancel()
	appLifecycle := newControlApplicationLifecycle(
		mutationGate,
		apiSlot,
		passiveHealthHandler(config.generationID),
		processCtx,
		func(ctx context.Context) (controlApplicationRuntime, error) {
			return openControlApplication(config, mutationGate, ctx, processCtx)
		},
	)
	lifecycle, err := controlplane.NewLifecycleWithHooks(config.generationID, true, controlplane.LifecycleHooks{
		PrepareActivation:    appLifecycle.prepareActivation,
		Start:                appLifecycle.start,
		Prepare:              appLifecycle.prepareHandoff,
		Resume:               appLifecycle.resume,
		Drain:                appLifecycle.drain,
		DetachEngine:         appLifecycle.detachEngine,
		ValidateInstallation: appLifecycle.validateInstallation,
		InstallationReady:    appLifecycle.installationReady,
		AppendAudit:          appLifecycle.appendAudit,
	})
	if err != nil {
		return err
	}
	ipcServer, err := runtimeipc.NewServer(config.controlIPCSocket, config.generationID, controlToken, lifecycle)
	if err != nil {
		return fmt.Errorf("initialize control IPC listener: %w", err)
	}
	listener, err := net.Listen("tcp", config.controlAddr)
	if err != nil {
		return errors.New("private control HTTP listener could not be opened")
	}

	signalCtx, stopSignals := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stopSignals()
	ipcCtx, stopIPC := context.WithCancel(context.Background())
	defer stopIPC()
	serveErr := make(chan error, 1)
	httpServer := &http.Server{Handler: apiSlot, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 15 * time.Second, WriteTimeout: 30 * time.Second, IdleTimeout: 60 * time.Second}
	go func() { serveErr <- httpServer.Serve(listener) }()
	ipcErr := make(chan error, 1)
	go func() { ipcErr <- ipcServer.Serve(ipcCtx) }()
	log.Printf("control generation %s is ready in passive mode", config.generationID)
	var runErr error
	select {
	case err := <-serveErr:
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			runErr = errors.New("control HTTP listener failed")
		}
	case err := <-ipcErr:
		if err != nil {
			runErr = errors.New("control lifecycle listener failed")
		}
	case <-signalCtx.Done():
	}
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer shutdownCancel()
	if _, err := lifecycle.Handle(shutdownCtx, controlplane.OperationControlDeactivate, nil); err != nil {
		runErr = errors.Join(runErr, err)
	}
	if err := httpServer.Shutdown(shutdownCtx); err != nil {
		runErr = errors.Join(runErr, errors.New("HTTP shutdown failed"))
		_ = listener.Close()
	}
	stopIPC()
	if runErr != nil {
		return runErr
	}
	return nil
}

type processConfig struct {
	dataDir             string
	controlAddr         string
	generationID        string
	controlIPCSocket    string
	controlTokenFile    string
	engineCatalog       string
	activeEngine        string
	resourceSocket      string
	resourceTokenFile   string
	resourceOwner       string
	storageCatalogRoot  string
	storageProviderSet  string
	adapterDirs         []string
	authDisabled        bool
	forceSecureCookies  bool
	installationManaged bool
	adapterTrust        map[string]plugintrust.Attestation
}

const maxAdapterTrustProjectionBytes = 64 << 10

func loadProcessConfig() (processConfig, error) {
	c := processConfig{
		dataDir: strings.TrimSpace(os.Getenv("DATA_DIR")), controlAddr: strings.TrimSpace(os.Getenv("CONTROL_ADDR")),
		generationID: strings.TrimSpace(os.Getenv("CONTROL_GENERATION_ID")), controlIPCSocket: strings.TrimSpace(os.Getenv("CONTROL_IPC_SOCKET_PATH")),
		controlTokenFile: strings.TrimSpace(os.Getenv("CONTROL_IPC_TOKEN_FILE")), engineCatalog: strings.TrimSpace(os.Getenv("ENGINE_CATALOG_FILE")),
		activeEngine: strings.TrimSpace(os.Getenv("ACTIVE_ENGINE_GENERATION")), authDisabled: os.Getenv("AUTH_DISABLED") == "1", forceSecureCookies: os.Getenv("COOKIE_SECURE") == "1", installationManaged: os.Getenv("RUNTIME_INSTALLATION_MANAGED") == "1",
		resourceSocket: strings.TrimSpace(os.Getenv("RUNTIME_RESOURCE_SOCKET_PATH")), resourceTokenFile: strings.TrimSpace(os.Getenv("RUNTIME_RESOURCE_TOKEN_FILE")), resourceOwner: strings.TrimSpace(os.Getenv("RUNTIME_RESOURCE_OWNER")),
		storageCatalogRoot: strings.TrimSpace(os.Getenv("STORAGE_PROVIDER_CATALOG_ROOT")), storageProviderSet: strings.TrimSpace(os.Getenv("STORAGE_PROVIDER_SET_ID")),
	}
	var err error
	if value := os.Getenv("CONTROL_ADAPTER_TRUST_JSON"); value != "" {
		c.adapterTrust, err = parseAdapterTrustProjection(value)
		if err != nil {
			return processConfig{}, errors.New("Control adapter trust projection is invalid")
		}
	}
	if c.dataDir == "" || c.controlAddr == "" || c.generationID == "" || c.controlIPCSocket == "" || c.controlTokenFile == "" || c.engineCatalog == "" || c.activeEngine == "" {
		return processConfig{}, errors.New("required Control Plane runtime configuration is missing")
	}
	if !isLoopbackAddress(c.controlAddr) {
		return processConfig{}, errors.New("CONTROL_ADDR must bind to a loopback address")
	}
	resourceFields := []string{c.resourceSocket, c.resourceTokenFile, c.resourceOwner}
	resourcePresent := 0
	for _, value := range resourceFields {
		if value != "" {
			resourcePresent++
		}
	}
	if resourcePresent != 0 && resourcePresent != len(resourceFields) {
		return processConfig{}, errors.New("Runtime Host resource coordinator settings must be provided together")
	}
	if (c.storageCatalogRoot == "") != (c.storageProviderSet == "") {
		return processConfig{}, errors.New("storage provider generation settings must be provided together")
	}
	if c.storageCatalogRoot != "" && (!filepath.IsAbs(c.storageCatalogRoot) || filepath.Clean(c.storageCatalogRoot) != c.storageCatalogRoot || c.storageCatalogRoot != filepath.Join(c.dataDir, "runtime", "storage-providers")) {
		return processConfig{}, errors.New("storage provider catalog identity is invalid")
	}
	adapterDirsValue := strings.TrimSpace(os.Getenv("ADAPTER_DIR"))
	if adapterDirsValue == "" {
		adapterDirsValue = "./adapters"
	}
	c.adapterDirs = filepath.SplitList(adapterDirsValue)
	return c, nil
}

func parseAdapterTrustProjection(value string) (map[string]plugintrust.Attestation, error) {
	if len(value) == 0 || len(value) > maxAdapterTrustProjectionBytes {
		return nil, errors.New("adapter trust projection size is invalid")
	}
	data := []byte(value)
	if !utf8.Valid(data) || rejectDuplicateTrustJSONKeys(data) != nil {
		return nil, errors.New("adapter trust projection JSON is invalid")
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	var projection map[string]plugintrust.Attestation
	if err := decoder.Decode(&projection); err != nil || projection == nil {
		return nil, errors.New("adapter trust projection is invalid")
	}
	var trailing any
	if err := decoder.Decode(&trailing); !errors.Is(err, io.EOF) {
		return nil, errors.New("adapter trust projection has trailing data")
	}
	if len(projection) > 256 {
		return nil, errors.New("adapter trust projection count is invalid")
	}
	for id, attestation := range projection {
		if !adapterproto.IsValidIdentifier(id) || (attestation != plugintrust.Legacy() && attestation.Validate() != nil) {
			return nil, errors.New("adapter trust projection identity is invalid")
		}
	}
	return projection, nil
}

func rejectDuplicateTrustJSONKeys(data []byte) error {
	decoder := json.NewDecoder(bytes.NewReader(data))
	if err := scanTrustJSONValue(decoder); err != nil {
		return err
	}
	if _, err := decoder.Token(); !errors.Is(err, io.EOF) {
		return errors.New("trailing JSON")
	}
	return nil
}

func scanTrustJSONValue(decoder *json.Decoder) error {
	token, err := decoder.Token()
	if err != nil {
		return err
	}
	delimiter, ok := token.(json.Delim)
	if !ok {
		return nil
	}
	switch delimiter {
	case '{':
		seen := map[string]bool{}
		for decoder.More() {
			keyToken, err := decoder.Token()
			if err != nil {
				return err
			}
			key, ok := keyToken.(string)
			if !ok || seen[key] {
				return errors.New("duplicate or invalid JSON object key")
			}
			seen[key] = true
			if err := scanTrustJSONValue(decoder); err != nil {
				return err
			}
		}
		end, err := decoder.Token()
		if err != nil || end != json.Delim('}') {
			return errors.New("invalid JSON object")
		}
	case '[':
		for decoder.More() {
			if err := scanTrustJSONValue(decoder); err != nil {
				return err
			}
		}
		end, err := decoder.Token()
		if err != nil || end != json.Delim(']') {
			return errors.New("invalid JSON array")
		}
	default:
		return errors.New("invalid JSON delimiter")
	}
	return nil
}

type controlApplicationRuntime interface {
	handler() http.Handler
	startBackground(context.Context) error
	pauseForHandoff(context.Context) error
	resumeAfterHandoff() error
	detachEngine(context.Context, string) error
	close(context.Context) error
}

type controlApplicationFactory func(context.Context) (controlApplicationRuntime, error)

// controlApplicationLifecycle keeps constructed services private to the
// Control process until the Host has fenced the previous generation. Passive
// process readiness does not open shared application state.
type controlApplicationLifecycle struct {
	mu       sync.Mutex
	gate     *controlplane.MutationGate
	slot     *handlerSlot
	passive  http.Handler
	lifetime context.Context
	open     controlApplicationFactory
	app      controlApplicationRuntime
	active   bool
}

type installationLifecycleApplication interface {
	validateInstallation(context.Context) error
	installationReady(context.Context) error
}

type runtimeAuditLifecycleApplication interface {
	appendAudit(context.Context, controlplane.AuditAppendRequest) error
}

func newControlApplicationLifecycle(gate *controlplane.MutationGate, slot *handlerSlot, passive http.Handler, lifetime context.Context, open controlApplicationFactory) *controlApplicationLifecycle {
	return &controlApplicationLifecycle{gate: gate, slot: slot, passive: passive, lifetime: lifetime, open: open}
}

func (l *controlApplicationLifecycle) prepareActivation(ctx context.Context) error {
	if l == nil || l.gate == nil || l.slot == nil || l.open == nil {
		return errors.New("Control application preparation is unavailable")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.app != nil {
		return nil
	}
	created, err := l.open(ctx)
	if err != nil {
		return err
	}
	if created == nil {
		return errors.New("Control application preparation returned no services")
	}
	if err := ctx.Err(); err != nil {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		_ = created.close(cleanupCtx)
		return err
	}
	l.app = created
	l.slot.Set(created.handler())
	return nil
}

func (l *controlApplicationLifecycle) start(context.Context) error {
	if l == nil {
		return errors.New("Control application lifecycle is unavailable")
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.app == nil {
		return errors.New("Control application was not prepared")
	}
	parent := l.lifetime
	if parent == nil {
		parent = context.Background()
	}
	if err := l.app.startBackground(parent); err != nil {
		l.gate.Fence()
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		closeErr := l.app.close(cleanupCtx)
		l.app = nil
		l.slot.Set(l.passive)
		return errors.Join(err, closeErr)
	}
	l.gate.Activate()
	l.active = true
	return nil
}

func (l *controlApplicationLifecycle) prepareHandoff(ctx context.Context) error {
	if l == nil || l.gate == nil {
		return errors.New("Control mutation gate is unavailable")
	}
	l.gate.Fence()
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.app == nil {
		if err := l.gate.WaitForDrain(ctx); err != nil {
			l.gate.Activate()
			return err
		}
		return nil
	}
	if err := l.app.pauseForHandoff(ctx); err != nil {
		resumeErr := l.app.resumeAfterHandoff()
		if resumeErr == nil {
			l.gate.Activate()
		}
		return errors.Join(err, resumeErr)
	}
	l.active = false
	return nil
}

func (l *controlApplicationLifecycle) detachEngine(ctx context.Context, generationID string) error {
	if l == nil {
		return errors.New("Control application lifecycle is unavailable")
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.app == nil || !l.active {
		return errors.New("active Control application is unavailable")
	}
	return l.app.detachEngine(ctx, generationID)
}

func (l *controlApplicationLifecycle) validateInstallation(ctx context.Context) error {
	if l == nil {
		return errors.New("Control application lifecycle is unavailable")
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.app == nil || !l.active {
		return errors.New("active Control application is unavailable")
	}
	app, ok := l.app.(installationLifecycleApplication)
	if !ok {
		return errors.New("Control installation validation is unavailable")
	}
	return app.validateInstallation(ctx)
}

func (l *controlApplicationLifecycle) installationReady(ctx context.Context) error {
	if l == nil {
		return errors.New("Control application lifecycle is unavailable")
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.app == nil || !l.active {
		return errors.New("active Control application is unavailable")
	}
	app, ok := l.app.(installationLifecycleApplication)
	if !ok {
		return errors.New("Control installation activation is unavailable")
	}
	return app.installationReady(ctx)
}

func (l *controlApplicationLifecycle) appendAudit(ctx context.Context, request controlplane.AuditAppendRequest) error {
	if l == nil || ctx == nil || request.Validate() != nil {
		return errors.New("Control audit append is unavailable")
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.app == nil || !l.active {
		return errors.New("active Control application is unavailable")
	}
	app, ok := l.app.(runtimeAuditLifecycleApplication)
	if !ok {
		return errors.New("Control audit store is unavailable")
	}
	return app.appendAudit(ctx, request)
}

func (l *controlApplicationLifecycle) resume(context.Context) error {
	if l == nil || l.gate == nil {
		return errors.New("Control mutation gate is unavailable")
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.app != nil {
		if err := l.app.resumeAfterHandoff(); err != nil {
			return err
		}
		l.gate.Activate()
		l.active = true
		return nil
	}
	l.gate.Activate()
	l.active = true
	return nil
}

func (l *controlApplicationLifecycle) drain(ctx context.Context) error {
	if l == nil || l.gate == nil {
		return nil
	}
	l.gate.Fence()
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.app == nil {
		return nil
	}
	if err := l.app.close(ctx); err != nil {
		return err
	}
	l.app = nil
	l.active = false
	if l.slot != nil && l.passive != nil {
		l.slot.Set(l.passive)
	}
	return nil
}

func openControlApplication(config processConfig, gate *controlplane.MutationGate, setupCtx, processCtx context.Context) (*controlApplication, error) {
	if setupCtx == nil {
		setupCtx = context.Background()
	}
	store, storageRuntime, err := storageprocess.OpenStore(setupCtx, config.dataDir, config.storageCatalogRoot, config.storageProviderSet)
	if err != nil {
		return nil, errors.New("initialize generation-pinned archive read facade")
	}
	cleanupStorageRuntime := true
	defer func() {
		if cleanupStorageRuntime && storageRuntime != nil {
			_ = storageRuntime.Close()
		}
	}()
	settings, err := systemsettings.Open(config.dataDir)
	if err != nil {
		return nil, fmt.Errorf("initialize system settings: %w", err)
	}
	startupSettings := settings.Current()
	if err := store.ConfigureIngestOptions(startupSettings.Storage.IngestOptions()); err != nil {
		return nil, fmt.Errorf("configure Control storage observability: %w", err)
	}
	if err := configureRuntimeResources(store, config); err != nil {
		return nil, fmt.Errorf("configure Runtime Host resource coordinator: %w", err)
	}
	catalog, err := controlplane.LoadEngineCatalog(config.engineCatalog)
	if err != nil {
		return nil, fmt.Errorf("load recorder engine catalog: %w", err)
	}
	if catalog.ActiveGenerationID != config.activeEngine {
		return nil, errors.New("engine catalog active generation does not match process configuration")
	}
	manager, err := catalog.NewManagerRouter(store)
	if err != nil {
		return nil, fmt.Errorf("connect recorder engines: %w", err)
	}
	// Load settings only after the Host has prepared the active Control. A
	// candidate only opens shared application state after the previous owner
	// has fenced its background work. This prepared app is retained through the
	// route switch, so no stale settings/projections can overwrite old state.
	configStore, secretStore, stateStore, err := pluginconfig.NewTypedFileStoresAndState(config.dataDir)
	if err != nil {
		return nil, fmt.Errorf("initialize adapter configuration: %w", err)
	}
	configs, err := pluginconfig.NewService(configStore, secretStore)
	if err != nil {
		return nil, fmt.Errorf("initialize adapter configuration: %w", err)
	}
	adapters, err := adapterhost.DiscoverDirs(setupCtx, config.adapterDirs, configs, stateStore)
	if err != nil {
		return nil, fmt.Errorf("discover adapters: %w", err)
	}
	cleanupAdapters := true
	defer func() {
		if cleanupAdapters {
			adapters.Close()
		}
	}()
	products, err := management.Open(config.dataDir)
	if err != nil {
		return nil, fmt.Errorf("initialize management projections: %w", err)
	}
	storageDiagnostics, diagnosticErr := storagediagnostic.Open(config.dataDir)
	if diagnosticErr != nil {
		// Diagnostic storage is best effort; it must not change archive behavior.
		storageDiagnostics = nil
	}
	for _, id := range products.DisabledAdapters() {
		if discovered, getErr := adapters.Get(id); getErr == nil && discovered.Descriptor != nil {
			if setErr := adapters.SetEnabled(id, false); setErr != nil {
				return nil, fmt.Errorf("apply adapter preference: %w", setErr)
			}
		}
	}
	integrityService, err := integrity.Open(config.dataDir, store, settings.IntegrityConcurrency())
	if err != nil {
		return nil, fmt.Errorf("initialize integrity service: %w", err)
	}
	cleanupIntegrity := true
	defer func() {
		if cleanupIntegrity {
			_ = integrityService.Close(context.Background())
		}
	}()
	exportService, err := derivative.Open(config.dataDir, store, os.Getenv("FFMPEG_PATH"), 2)
	if err != nil {
		return nil, fmt.Errorf("initialize export service: %w", err)
	}
	cleanupExport := true
	defer func() {
		if cleanupExport {
			_ = exportService.Close(context.Background())
		}
	}()
	previewService, err := preview.OpenWithGet(config.dataDir, store, manager.List, manager.Get, os.Getenv("FFMPEG_PATH"))
	if err != nil {
		return nil, fmt.Errorf("initialize preview service: %w", err)
	}
	cleanupPreview := true
	defer func() {
		if cleanupPreview {
			_ = previewService.Close(context.Background())
		}
	}()
	watchService, err := watch.New(config.dataDir, adapters, manager, watch.Options{
		RecordSource: products.RecordSource,
		Preview: func(recordingID, mode string) error {
			_, setErr := previewService.SetMode(recordingID, preview.Mode(mode))
			return setErr
		},
		CurrentPreview: func(ctx context.Context, recordingID string) *watch.PreviewSummary {
			if previewService.Policy(recordingID).Mode != preview.ModeSegment {
				return &watch.PreviewSummary{Mode: string(preview.ModeDisabled), State: string(preview.StateDisabled)}
			}
			recording, getErr := manager.GetManagementHeader(ctx, recordingID)
			if getErr != nil {
				return nil
			}
			summary := previewService.Summary(recording)
			return &watch.PreviewSummary{
				Mode: string(summary.Mode), State: string(summary.State), Available: summary.Available,
				FrameCount: summary.FrameCount, ImageArchiveOrdinal: summary.ImageArchiveOrdinal,
				LatestArchiveOrdinal: summary.LatestArchiveOrdinal, UpdatedAt: summary.UpdatedAt,
			}
		},
	})
	if err != nil {
		return nil, fmt.Errorf("initialize Watch service: %w", err)
	}
	cleanupWatch := true
	defer func() {
		if cleanupWatch {
			_ = watchService.Close(context.Background())
		}
	}()
	var authService *authn.Service
	if !config.authDisabled {
		if config.installationManaged && installation.ReadOnly(config.dataDir).State == installation.StateRecoveryRequired {
			authService, err = authn.OpenWithoutBootstrap(config.dataDir)
		} else {
			authService, err = authn.Open(config.dataDir)
		}
		if err != nil {
			return nil, fmt.Errorf("initialize administrator authentication: %w", err)
		}
	}
	globalIdentityStore, globalIdentityErr := globalidentity.Open(config.dataDir)
	if globalIdentityErr != nil {
		// Global identity is an optional distributed feature. A damaged identity
		// state fails closed for identity operations, while remaining local
		// recording and archive access stay available.
		log.Printf("global identity unavailable: state validation failed")
		globalIdentityStore = nil
	}
	var globalIdentityRegistry *globalidentity.HistoryRegistry
	if globalIdentityStore != nil {
		globalIdentityRegistry, err = globalidentity.OpenHistoryRegistry(config.dataDir)
		if err != nil {
			// The remote public-history registry is an optional distributed
			// authorization input. Corrupt state disables remote authority
			// resolution without affecting local recording or local identity.
			log.Printf("global identity registry unavailable: state validation failed")
			globalIdentityRegistry = nil
		}
	}
	var ownerAuthorityStore *authority.Store
	if globalIdentityStore != nil {
		ownerAuthorityStore, err = authority.Open(config.dataDir)
		if err != nil {
			// Distributed authority state is optional for local recording. Any
			// malformed persisted state disables authority APIs; it is never
			// reset or repaired during startup.
			log.Printf("owner authority unavailable: state validation failed")
			ownerAuthorityStore = nil
		}
	}
	var archiveCatalogStore *archivecatalog.Store
	archiveCatalogStore, err = archivecatalog.Open(filepath.Join(config.dataDir, "archive-catalog"))
	if err != nil {
		// Catalog state is separate from canonical recording data. A damaged
		// catalog disables snapshot-aware distributed operations without
		// affecting local recording or archive playback.
		log.Printf("archive snapshot catalog unavailable: state validation failed")
		archiveCatalogStore = nil
	}
	nodeIdentityStore, nodeIdentityErr := nodeidentity.Open(config.dataDir)
	if nodeIdentityErr != nil {
		// Node identity is optional for local recording. Invalid persisted key
		// state fails closed and is never silently replaced.
		log.Printf("node identity unavailable: state validation failed")
		nodeIdentityStore = nil
	}
	var identityFederation *discovery.FederationClient
	if providerConfig := strings.TrimSpace(os.Getenv("IR_DISCOVERY_PROVIDERS")); providerConfig != "" {
		providerURLs := strings.Split(providerConfig, ",")
		for i := range providerURLs {
			providerURLs[i] = strings.TrimSpace(providerURLs[i])
		}
		identityFederation, err = discovery.NewFederationClient(providerURLs, nil)
		if err != nil {
			// Invalid optional Discovery configuration must not disrupt local
			// recording. Remote authority stays unavailable and fails closed.
			log.Printf("identity history federation unavailable: configuration invalid")
			identityFederation = nil
		}
	}
	var identityWitnessClient *identitywitness.Client
	if os.Getenv("IR_IDENTITY_WITNESS_CONFIG_INVALID") == "1" {
		// Runtime Host bounds optional witness configuration before launching
		// this process. Keep malformed configuration fail-closed without
		// disrupting local recording or logging operator-supplied trust data.
		log.Printf("identity witness unavailable: configuration invalid")
	} else if witnessConfig := strings.TrimSpace(os.Getenv("IR_IDENTITY_WITNESS_CONFIG")); witnessConfig != "" {
		identityWitnessClient, err = identitywitness.NewClientFromJSON(witnessConfig, nil)
		if err != nil {
			// Public key configuration is a local trust decision. Invalid witness
			// config disables distributed authority without affecting recording.
			log.Printf("identity witness unavailable: configuration invalid")
			identityWitnessClient = nil
		}
	}
	var replicaCiphertexts *replication.Store
	var replicaLeaseStore *lease.Store
	if globalIdentityStore != nil && ownerAuthorityStore != nil {
		replicaLeaseStore, err = openReplicaLeaseStore(config.dataDir, globalIdentityStore, globalIdentityRegistry, identityFederation, identityWitnessClient, ownerAuthorityStore, settings.Current().Replication.ProviderCapacityBytes, nodeIdentityStore, func(ctx context.Context, o lease.Offer) (func(), error) {
			if archiveCatalogStore == nil || replicaCiphertexts == nil {
				return nil, lease.ErrDenied
			}
			snap, err := archiveCatalogStore.Snapshot(ctx, o.ArchiveID, o.SnapshotID)
			if err != nil {
				return nil, err
			}
			return replicaCiphertexts.LockSourceEpoch(ctx, snap, o.KeyEpoch)
		})
		if err != nil {
			// Invalid replica-retention state disables only the distributed
			// lease surface; local acquisition and archive access remain usable.
			log.Printf("replica lease state unavailable: state validation failed")
			replicaLeaseStore = nil
		}
	}
	var restoreCopies *replication.RestoreCopyStore
	if replicaLeaseStore != nil {
		replicaCiphertexts, err = replication.Open(filepath.Join(config.dataDir, "replication", "ciphertext"))
		if err != nil {
			// Replication remains unavailable when its private encrypted-object
			// catalog is invalid; local recording and the rest of the API continue.
			log.Printf("replica ciphertext storage unavailable: validation failed")
			replicaCiphertexts = nil
		}
	}
	copyRoot := filepath.Join(config.dataDir, "recordings", ".ir-restored-copies")
	if replicaCiphertexts != nil {
		// Restored plaintext media belongs on the dedicated recordings mount,
		// never in the application configuration volume. It is isolated from
		// canonical recording directories and exposed only through read-only VOD.
		restoreCopies, err = replication.OpenRestoreCopyStore(copyRoot)
	} else {
		// Local read access uses recording RBAC. Creating a new plaintext
		// copy still requires a replica store, current authority and HTTPS.
		restoreCopies, err = replication.NewRestoreCopyReader(copyRoot)
	}
	if err != nil {
		log.Printf("restored archive storage unavailable: private archive directory could not be validated")
		restoreCopies = nil
	}
	peerTURNAuth, peerTURNErr := loadPeerTURNAuthConfig()
	if peerTURNErr != nil {
		// Peer networking is optional. Invalid TURN credentials/configuration
		// disable remote sessions without affecting local recording or VOD.
		log.Printf("peer ICE configuration unavailable: settings invalid")
		peerTURNAuth = nil
	}
	peerSessions := newPeerSessionSlot(config.dataDir, globalIdentityStore, globalIdentityRegistry, identityFederation, identityWitnessClient, ownerAuthorityStore, archiveCatalogStore, nodeIdentityStore, replicaLeaseStore, replicaCiphertexts, peerTURNAuth)
	var peerConnectionPass func(context.Context) error
	if peerSessions != nil && globalIdentityStore != nil && globalIdentityRegistry != nil &&
		identityFederation != nil && identityWitnessClient != nil && ownerAuthorityStore != nil && archiveCatalogStore != nil &&
		nodeIdentityStore != nil && replicaLeaseStore != nil && replicaCiphertexts != nil {
		cursorStore, cursorErr := peercoordinator.OpenCursorStore(filepath.Join(config.dataDir, "peer-connection"))
		if cursorErr != nil {
			// Invalid or unavailable scheduler state disables automatic peer
			// dialing only. Existing peer commands retain their normal authority
			// checks, and local recording remains independent of peer networking.
			log.Printf("peer connection scheduler unavailable: durable state invalid")
		}
		identityResolver := authority.IdentityStateResolverFromFederated(
			globalIdentityStore,
			authority.NewFederatedIdentityResolver(globalIdentityRegistry, identityFederation, identityWitnessClient),
		)
		peerReconciler := &peercoordinator.Reconciler{
			Identity: globalIdentityStore, Node: nodeIdentityStore, Peers: peerSessions,
			Resolve: identityResolver, Owners: ownerAuthorityStore, CursorStore: cursorStore, DisableDial: cursorErr != nil,
		}
		peerConnectionPass = peerReconciler.Reconcile
	}
	replicaImportGate := replication.NewImportGate()
	var replicaTransferPass func(context.Context, time.Time) error
	var replicaIntegrityPass func(context.Context, time.Time) error
	var replicaOfferPass func(context.Context, time.Time) error
	var replicaRenewalPass func(context.Context, time.Time) error
	if replicaLeaseStore != nil && replicaCiphertexts != nil && globalIdentityStore != nil &&
		globalIdentityRegistry != nil && ownerAuthorityStore != nil && nodeIdentityStore != nil && peerSessions != nil && identityFederation != nil && identityWitnessClient != nil {
		identityResolver := authority.IdentityStateResolverFromFederated(
			globalIdentityStore,
			authority.NewFederatedIdentityResolver(globalIdentityRegistry, identityFederation, identityWitnessClient),
		)
		transferReconciler := &replicaTransferReconciler{
			leases: replicaLeaseStore, identity: globalIdentityStore, resolve: identityResolver,
			ownerSnapshot: func(subjectID string, now time.Time) (authority.AuthoritySnapshot, error) {
				return ownerAuthorityStore.Snapshot(subjectID, identityResolver, now)
			},
			authorize: func(subjectID string, chain []authority.SignedGrant, now time.Time, audience authority.Principal, archiveID, snapshotID, action string) error {
				return ownerAuthorityStore.AuthorizeChain(subjectID, chain, identityResolver, now, audience, archiveID, snapshotID, action)
			},
			node: nodeIdentityStore, signer: nodeIdentityStore, peers: peerSessions, importGate: replicaImportGate,
			importReplica: func(ctx context.Context, sourceNodeID string, scope peerapi.RequestScope, archiveID, snapshotID, leaseID string) (lease.Lease, error) {
				result, err := peerSessions.ImportReplicaFromPeer(ctx, sourceNodeID, scope,
					replicaLeaseStore, replicaCiphertexts, nodeIdentityStore, nodeIdentityStore, archiveID, snapshotID, leaseID)
				return result.Lease, err
			},
		}
		replicaTransferPass = transferReconciler.Reconcile
		integrityReconciler := &replicaIntegrityReconciler{
			leases: replicaLeaseStore, identity: globalIdentityStore, resolve: identityResolver,
			owners: ownerAuthorityStore, node: nodeIdentityStore, peers: peerSessions,
		}
		replicaIntegrityPass = integrityReconciler.Reconcile
		offerReconciler := &replicaOfferReconciler{
			leases: replicaLeaseStore, identity: globalIdentityStore, resolve: identityResolver,
			authority: ownerAuthorityStore, node: nodeIdentityStore, peers: peerSessions,
			catalog: archiveCatalogStore, ciphertext: replicaCiphertexts, manager: manager,
		}
		replicaOfferPass = offerReconciler.Reconcile
		replicaRenewalPass = replicacoordinator.NewRenewalPass(replicacoordinator.RenewalConfig{
			Leases: replicaLeaseStore, Identity: globalIdentityStore, Resolve: identityResolver, Owners: ownerAuthorityStore,
			Node: nodeIdentityStore, Peers: peerSessions, Catalog: archiveCatalogStore, Ciphertexts: replicaCiphertexts,
		})
	}
	api := server.NewWithOptions(manager, adapters, configs, server.Options{
		Storage: store, Management: products, Integrity: integrityService, Derivatives: exportService,
		StorageDiagnostics: storageDiagnostics,
		Previews:           previewService, Watches: watchService, Auth: authService, GlobalIdentity: globalIdentityStore, GlobalIdentityRegistry: globalIdentityRegistry, IdentityFederation: identityFederation, IdentityWitness: identityWitnessClient, OwnerAuthority: ownerAuthorityStore, ArchiveCatalog: archiveCatalogStore, NodeIdentity: nodeIdentityStore, PeerSessions: peerSessions, ReplicaLeases: replicaLeaseStore, ReplicaCiphertexts: replicaCiphertexts, RestoreCopies: restoreCopies, Settings: settings,
		InitialIntegrityConcurrency: settings.IntegrityConcurrency(), InitialStorageSettings: &startupSettings.Storage,
		ReplicaImportGate:  replicaImportGate,
		ForceSecureCookies: config.forceSecureCookies, StartedAt: time.Now().UTC(), BuildInfo: buildinfo.Current(),
		MutationGate: gate, BackgroundMutationGate: gate,
		InstallationManaged: config.installationManaged,
		AdapterTrust:        config.adapterTrust,
	})
	cleanupAdapters, cleanupIntegrity, cleanupExport, cleanupPreview, cleanupWatch = false, false, false, false, false
	cleanupStorageRuntime = false
	tombstoneDelivery := &replicaTombstoneDeliveryReconciler{
		leases: replicaLeaseStore, identity: globalIdentityStore, registry: globalIdentityRegistry,
		federated: identityFederation, witness: identityWitnessClient, authority: ownerAuthorityStore, node: nodeIdentityStore, peers: peerSessions,
	}
	// A full readback or transfer can span many expiry ticks. Keep renewals
	// independently scheduled and joined to the same generation lifetime.
	replicaMaintenancePass := replicaMaintenanceStages(time.Now, tombstoneDelivery.Reconcile,
		replicaTransferPass, replicaOfferPass, replicaIntegrityPass)
	return &controlApplication{adapters: adapters, manager: manager, store: store, storageRuntime: storageRuntime, peerSessions: peerSessions, peerConnectionPass: peerConnectionPass, replicaLeases: replicaLeaseStore, replicaMaintenancePass: replicaMaintenancePass, replicaRenewalPass: replicaMaintenanceStages(time.Now, replicaRenewalPass), integrity: integrityService, exports: exportService, previews: previewService, watches: watchService, api: api, gate: gate, lifetime: processCtx, dataDir: config.dataDir, installationManaged: config.installationManaged}, nil
}

func configureRuntimeResources(store *storage.Store, config processConfig) error {
	if store == nil {
		return errors.New("Control storage is unavailable")
	}
	if config.resourceSocket == "" && config.resourceTokenFile == "" && config.resourceOwner == "" {
		// Direct local development can still run without a Runtime Host. Docker
		// and managed Control generations always receive all three values.
		return nil
	}
	if config.resourceSocket == "" || config.resourceTokenFile == "" || config.resourceOwner == "" {
		return errors.New("Runtime Host resource coordinator settings are incomplete")
	}
	token, err := controlplane.LoadPrivateIPCSecret(config.resourceTokenFile)
	if err != nil {
		return errors.New("Runtime Host resource credential is unavailable")
	}
	client, err := resources.NewRuntimeClient(config.resourceSocket, token, config.resourceOwner)
	if err != nil {
		return errors.New("Runtime Host resource coordinator is unavailable")
	}
	if err := store.ConfigureRuntimeIngestCoordinator(client); err != nil {
		return err
	}
	return store.ConfigureRuntimeStorageTelemetry(controlRuntimeStorageTelemetryBridge{client: client})
}

type controlRuntimeStorageTelemetryBridge struct{ client *resources.RuntimeClient }

func (b controlRuntimeStorageTelemetryBridge) ReportStorageIOTotals(readBytes, writeBytes, errorsTotal uint64, ingest storage.IngestSnapshot) error {
	if b.client == nil {
		return errors.New("Runtime Host storage telemetry is unavailable")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	return b.client.ReportProcessTelemetry(ctx, readBytes, writeBytes, errorsTotal, ingest.QueueBytes, ingest.OldestPersistAgeSeconds)
}

func (b controlRuntimeStorageTelemetryBridge) StorageTelemetrySnapshot() (storage.RuntimeStorageTelemetrySnapshot, error) {
	if b.client == nil {
		return storage.RuntimeStorageTelemetrySnapshot{}, errors.New("Runtime Host storage telemetry is unavailable")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	resourcesSnapshot, err := b.client.Snapshot(ctx)
	if err != nil {
		return storage.RuntimeStorageTelemetrySnapshot{}, err
	}
	telemetrySnapshot, err := b.client.TelemetrySnapshot(ctx)
	if err != nil {
		return storage.RuntimeStorageTelemetrySnapshot{}, err
	}
	result := storage.RuntimeStorageTelemetrySnapshot{
		Throughput: storage.PoolThroughput{
			ReadBytesPerSecond: telemetrySnapshot.Throughput.ReadBytesPerSecond, WriteBytesPerSecond: telemetrySnapshot.Throughput.WriteBytesPerSecond,
			ReadBytesTotal: telemetrySnapshot.Throughput.ReadBytesTotal, WriteBytesTotal: telemetrySnapshot.Throughput.WriteBytesTotal,
		},
		EstimatedCeiling: storage.EstimatedCeiling{
			ReadBytesPerSecond: telemetrySnapshot.EstimatedCeiling.ReadBytesPerSecond, WriteBytesPerSecond: telemetrySnapshot.EstimatedCeiling.WriteBytesPerSecond,
			Source: telemetrySnapshot.EstimatedCeiling.Source,
		},
		ErrorsTotal: telemetrySnapshot.ErrorsTotal,
		Samples:     make([]storage.PoolSample, 0, len(telemetrySnapshot.Samples)),
		Ingest: storage.IngestSnapshot{
			BufferCapacityBytes: resourcesSnapshot.Limits.GlobalBufferBytes, PerRecordingCapacityBytes: resourcesSnapshot.Limits.PerRecordingBufferBytes,
			BufferUsedBytes: resourcesSnapshot.UsedBytes, ReservedBytes: resourcesSnapshot.UsedBytes,
			QueueObjects: resourcesSnapshot.QueueObjects, QueueBytes: resourcesSnapshot.QueueBytes,
			OldestPersistAgeSeconds: resourcesSnapshot.OldestAgeSeconds,
			ActiveWriters:           resourcesSnapshot.ActiveWriters, WriterConcurrency: resourcesSnapshot.Limits.WriterConcurrency,
			StorageErrorsTotal: telemetrySnapshot.ErrorsTotal,
		},
	}
	for _, sample := range telemetrySnapshot.Samples {
		result.Samples = append(result.Samples, storage.PoolSample{
			At: sample.At, ReadBytesPerSecond: sample.ReadBytesPerSecond,
			WriteBytesPerSecond: sample.WriteBytesPerSecond, BufferUsedBytes: sample.BufferUsedBytes,
			PersistQueueBytes: sample.PersistQueueBytes,
		})
	}
	return result, nil
}

type controlApplication struct {
	adapters            *adapterhost.Host
	manager             *recorderengine.ManagerRouter
	store               *storage.Store
	storageRuntime      *storageprocess.Runtime
	peerSessions        *peerapi.SessionManagerSlot
	replicaLeases       replicaLeaseExpirer
	integrity           *integrity.Service
	exports             *derivative.Service
	previews            *preview.Service
	watches             *watch.Service
	api                 *server.Server
	gate                *controlplane.MutationGate
	lifetime            context.Context
	dataDir             string
	installationManaged bool

	mu                     sync.Mutex
	backgroundCancel       context.CancelFunc
	backgroundDone         chan struct{}
	previewCancel          context.CancelFunc
	previewDone            chan struct{}
	previewRestart         bool
	previewStopping        bool
	retentionCancel        context.CancelFunc
	retentionDone          chan struct{}
	retentionRestart       bool
	retentionStopping      bool
	storageMetricsCancel   context.CancelFunc
	storageMetricsDone     chan struct{}
	storageMetricsRestart  bool
	storageMetricsStopping bool
	leaseExpiryCancel      context.CancelFunc
	leaseExpiryDone        chan struct{}
	leaseExpiryRestart     bool
	leaseExpiryStopping    bool
	replicaMaintenancePass func(context.Context, time.Time) error
	replicaRenewalPass     lease.MaintenancePass
	peerConnectionPass     func(context.Context) error
	peerConnectionCancel   context.CancelFunc
	peerConnectionDone     chan struct{}
}

type replicaLeaseExpirer interface {
	Expire(context.Context, time.Time) ([]string, error)
}

func replicaMaintenanceStages(clock func() time.Time, stages ...lease.MaintenancePass) lease.MaintenancePass {
	return func(ctx context.Context, now time.Time) error {
		var passErrors []error
		for _, stage := range stages {
			if stage == nil {
				continue
			}
			// A transfer or several failed peer calls may exceed a signed
			// checkpoint's entire lifetime. Never reuse the tick's timestamp
			// to authorize the next stage or backdate after a clock rollback.
			if err := ctx.Err(); err != nil {
				return errors.Join(append(passErrors, err)...)
			}
			current := clock().UTC()
			if current.IsZero() || current.Before(now) {
				return errors.Join(append(passErrors, errors.New("replica maintenance clock moved backwards"))...)
			}
			now = current
			if err := stage(ctx, now); err != nil {
				passErrors = append(passErrors, err)
			}
		}
		return errors.Join(passErrors...)
	}
}

const replicaLeaseExpiryInterval = time.Minute

func (a *controlApplication) handler() http.Handler { return a.api }

func (a *controlApplication) appendAudit(ctx context.Context, request controlplane.AuditAppendRequest) error {
	if a == nil || a.api == nil || ctx == nil {
		return errors.New("Control audit store is unavailable")
	}
	return a.api.AppendRuntimeAudit(ctx, request)
}

func (a *controlApplication) installationIsReady() bool {
	return a == nil || !a.installationManaged || installation.ReadOnly(a.dataDir).State == installation.StateReady
}

func (a *controlApplication) validateInstallation(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if a == nil || a.store == nil || a.manager == nil || a.adapters == nil || ctx.Err() != nil {
		return errors.New("Control installation dependencies are unavailable")
	}
	probe := a.store.RunSetupProbe()
	if !probe.WritePassed || !probe.DurabilityPassed {
		return errors.New("primary storage self-test failed")
	}
	return nil
}

func (a *controlApplication) installationReady(ctx context.Context) error {
	if a == nil {
		return errors.New("Control application is unavailable")
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	parent := a.lifetime
	if parent == nil {
		parent = context.Background()
	}
	return a.startBackground(parent)
}

func (a *controlApplication) detachEngine(ctx context.Context, generationID string) error {
	if a == nil || a.manager == nil {
		return errors.New("recorder Engine manager is unavailable")
	}
	err := a.manager.DetachGenerationContext(ctx, generationID)
	return normalizeEngineDetachResult(err)
}

func normalizeEngineDetachResult(err error) error {
	if errors.Is(err, recorderengine.ErrGenerationNotAttached) {
		// A candidate Control only attaches Engine processes that were ready
		// when its immutable catalog was created. A dormant rollback Engine can
		// therefore already be absent when Host later asks to retire it. Treat
		// that state as an idempotent detach; all other IPC/inventory failures
		// still prevent Host retirement.
		return nil
	}
	return err
}

func (a *controlApplication) startBackground(parent context.Context) error {
	if !a.installationIsReady() {
		return nil
	}
	a.mu.Lock()
	if a.backgroundCancel != nil {
		a.mu.Unlock()
		return nil
	}
	ctx, cancel := context.WithCancel(parent)
	a.backgroundCancel = cancel
	a.backgroundDone = make(chan struct{})
	a.lifetime = ctx
	done := a.backgroundDone
	a.mu.Unlock()
	go func() {
		defer close(done)
		var workers sync.WaitGroup
		workers.Add(1)
		go func() {
			defer workers.Done()
			if err := a.watches.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
				log.Printf("Control Watch background loop stopped")
			}
		}()
		workers.Wait()
	}()
	if err := a.startPreviewReconciler(ctx); err != nil {
		return err
	}
	if err := a.startRetentionLoop(ctx); err != nil {
		_ = a.stopPreviewReconciler(context.Background())
		return err
	}
	if err := a.startStorageMetricsLoop(ctx); err != nil {
		_ = a.stopRetentionLoop(context.Background())
		_ = a.stopPreviewReconciler(context.Background())
		return err
	}
	if a.peerSessions != nil {
		if err := a.peerSessions.Start(ctx); err != nil {
			log.Printf("Control peer sessions unavailable")
		}
	}
	if err := a.startReplicaLeaseExpiryLoop(ctx); err != nil {
		_ = a.stopStorageMetricsLoop(context.Background())
		_ = a.stopRetentionLoop(context.Background())
		_ = a.stopPreviewReconciler(context.Background())
		return err
	}
	if err := a.startPeerConnectionLoop(ctx); err != nil {
		_ = a.stopReplicaLeaseExpiryLoop(context.Background())
		_ = a.stopStorageMetricsLoop(context.Background())
		_ = a.stopRetentionLoop(context.Background())
		_ = a.stopPreviewReconciler(context.Background())
		return err
	}
	return nil
}

func (a *controlApplication) startPeerConnectionLoop(parent context.Context) error {
	if a == nil || a.peerConnectionPass == nil {
		return nil
	}
	if parent == nil {
		return errors.New("peer connection reconciliation context is unavailable")
	}
	a.mu.Lock()
	if a.peerConnectionCancel != nil {
		a.mu.Unlock()
		return nil
	}
	ctx, cancel := context.WithCancel(parent)
	done := make(chan struct{})
	a.peerConnectionCancel, a.peerConnectionDone = cancel, done
	a.mu.Unlock()
	go func() {
		defer func() {
			a.mu.Lock()
			if a.peerConnectionDone == done {
				a.peerConnectionCancel, a.peerConnectionDone = nil, nil
			}
			close(done)
			a.mu.Unlock()
		}()
		lastFailed := false
		run := func() {
			if err := a.peerConnectionPass(ctx); err != nil && ctx.Err() == nil {
				// Transport errors can contain addresses; retain only a bounded,
				// non-sensitive operational signal in process logs.
				if !lastFailed {
					log.Printf("Control delegated peer connection pass failed")
				}
				lastFailed = true
				return
			}
			lastFailed = false
		}
		run()
		ticker := time.NewTicker(peercoordinator.ReconcileInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				run()
			}
		}
	}()
	return nil
}

func (a *controlApplication) stopPeerConnectionLoop(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	a.mu.Lock()
	cancel, done := a.peerConnectionCancel, a.peerConnectionDone
	a.mu.Unlock()
	if cancel == nil || done == nil {
		return nil
	}
	cancel()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (a *controlApplication) startStorageMetricsLoop(parent context.Context) error {
	if a == nil || a.store == nil {
		return errors.New("Control storage metrics are unavailable")
	}
	interval := a.store.MetricsSamplingInterval()
	if interval <= 0 || interval > time.Hour {
		return errors.New("Control storage metrics interval is invalid")
	}
	a.mu.Lock()
	if a.storageMetricsCancel != nil {
		a.mu.Unlock()
		return nil
	}
	ctx, cancel := context.WithCancel(parent)
	done := make(chan struct{})
	a.storageMetricsCancel, a.storageMetricsDone = cancel, done
	a.mu.Unlock()
	go func() {
		defer func() {
			a.mu.Lock()
			restart := a.storageMetricsDone == done && a.storageMetricsRestart
			if a.storageMetricsDone == done {
				a.storageMetricsCancel, a.storageMetricsDone, a.storageMetricsRestart, a.storageMetricsStopping = nil, nil, false, false
			}
			close(done)
			a.mu.Unlock()
			if restart && parent.Err() == nil {
				_ = a.startStorageMetricsLoop(parent)
			}
		}()
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		_ = a.store.PoolMetrics()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				_ = a.store.PoolMetrics()
			}
		}
	}()
	return nil
}

func (a *controlApplication) stopStorageMetricsLoop(ctx context.Context) error {
	if a == nil {
		return nil
	}
	a.mu.Lock()
	cancel, done := a.storageMetricsCancel, a.storageMetricsDone
	if cancel != nil && done != nil && a.storageMetricsDone == done {
		a.storageMetricsStopping = true
	}
	a.mu.Unlock()
	if cancel == nil || done == nil {
		return nil
	}
	cancel()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// startPreviewReconciler starts only the reconciliation producer. Preview
// workers and durable service state stay alive across a reversible handoff.
func (a *controlApplication) startPreviewReconciler(parent context.Context) error {
	a.mu.Lock()
	if a.previewCancel != nil {
		a.mu.Unlock()
		return nil
	}
	ctx, cancel := context.WithCancel(parent)
	done := make(chan struct{})
	a.previewCancel, a.previewDone = cancel, done
	a.mu.Unlock()
	go func() {
		defer func() {
			a.mu.Lock()
			restart := a.previewDone == done && a.previewRestart
			if a.previewDone == done {
				a.previewCancel, a.previewDone, a.previewRestart, a.previewStopping = nil, nil, false, false
			}
			close(done)
			a.mu.Unlock()
			if restart && parent.Err() == nil {
				_ = a.startPreviewReconciler(parent)
			}
		}()
		if err := a.previews.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
			log.Printf("Control preview background loop stopped")
		}
	}()
	return nil
}

func (a *controlApplication) stopPreviewReconciler(ctx context.Context) error {
	a.mu.Lock()
	cancel, done := a.previewCancel, a.previewDone
	a.mu.Unlock()
	if cancel == nil || done == nil {
		return nil
	}
	a.mu.Lock()
	if a.previewDone == done {
		a.previewStopping = true
	}
	a.mu.Unlock()
	cancel()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (a *controlApplication) startRetentionLoop(parent context.Context) error {
	a.mu.Lock()
	if a.retentionCancel != nil {
		a.mu.Unlock()
		return nil
	}
	ctx, cancel := context.WithCancel(parent)
	done := make(chan struct{})
	a.retentionCancel, a.retentionDone = cancel, done
	a.mu.Unlock()
	go func() {
		defer func() {
			a.mu.Lock()
			restart := a.retentionDone == done && a.retentionRestart
			if a.retentionDone == done {
				a.retentionCancel, a.retentionDone, a.retentionRestart, a.retentionStopping = nil, nil, false, false
			}
			close(done)
			a.mu.Unlock()
			if restart && parent.Err() == nil {
				_ = a.startRetentionLoop(parent)
			}
		}()
		a.api.RunRetention(ctx)
	}()
	return nil
}

func (a *controlApplication) stopRetentionLoop(ctx context.Context) error {
	a.mu.Lock()
	cancel, done := a.retentionCancel, a.retentionDone
	a.mu.Unlock()
	if cancel == nil || done == nil {
		return nil
	}
	a.mu.Lock()
	if a.retentionDone == done {
		a.retentionStopping = true
	}
	a.mu.Unlock()
	cancel()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (a *controlApplication) startReplicaLeaseExpiryLoop(parent context.Context) error {
	if a == nil || a.replicaLeases == nil {
		return nil
	}
	if parent == nil || replicaLeaseExpiryInterval <= 0 {
		return errors.New("replica lease expiry loop configuration is invalid")
	}
	a.mu.Lock()
	if a.leaseExpiryCancel != nil {
		if a.leaseExpiryStopping {
			a.leaseExpiryRestart = true
		}
		a.mu.Unlock()
		return nil
	}
	ctx, cancel := context.WithCancel(parent)
	done := make(chan struct{})
	a.leaseExpiryCancel, a.leaseExpiryDone = cancel, done
	a.mu.Unlock()
	go func() {
		defer func() {
			a.mu.Lock()
			restart := a.leaseExpiryDone == done && a.leaseExpiryRestart
			nextParent := a.lifetime
			if a.leaseExpiryDone == done {
				a.leaseExpiryCancel, a.leaseExpiryDone = nil, nil
				a.leaseExpiryRestart, a.leaseExpiryStopping = false, false
			}
			close(done)
			a.mu.Unlock()
			if restart && nextParent != nil && nextParent.Err() == nil {
				_ = a.startReplicaLeaseExpiryLoop(nextParent)
			}
		}()
		lease.RunMaintenanceLoop(ctx, a.replicaLeases, replicaLeaseExpiryInterval, a.replicaMaintenancePass, func(err error) {
			// Lease state and filesystem diagnostics stay private. The status API
			// exposes only the sanitized durable projection. Offer failures may
			// expose only a bounded stage label, never the underlying error.
			var diagnostic interface{ DiagnosticStage() string }
			if errors.As(err, &diagnostic) {
				log.Printf("Control replica maintenance pass failed: stage=%s", diagnostic.DiagnosticStage())
				return
			}
			log.Printf("Control replica maintenance pass failed")
		}, a.replicaRenewalPass)
	}()
	return nil
}

func (a *controlApplication) stopReplicaLeaseExpiryLoop(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	a.mu.Lock()
	cancel, done := a.leaseExpiryCancel, a.leaseExpiryDone
	if cancel != nil && done != nil && a.leaseExpiryDone == done {
		a.leaseExpiryStopping = true
	}
	a.mu.Unlock()
	if cancel == nil || done == nil {
		return nil
	}
	cancel()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (a *controlApplication) pauseForHandoff(ctx context.Context) error {
	// Join peer and replica maintenance before stopping the peer manager: either
	// may establish a session and must not resurrect it during generation handoff.
	if err := a.stopPeerConnectionLoop(ctx); err != nil {
		return err
	}
	if err := a.stopReplicaLeaseExpiryLoop(ctx); err != nil {
		return err
	}
	if a.peerSessions != nil {
		if err := a.peerSessions.Stop(); err != nil {
			return errors.New("peer sessions could not be drained for generation handoff")
		}
	}
	if err := a.watches.Pause(ctx); err != nil {
		return err
	}
	if err := a.stopPreviewReconciler(ctx); err != nil {
		return err
	}
	if err := a.gate.WaitForDrain(ctx); err != nil {
		return err
	}
	// No new retention pass can enter after the fence and the shared drain
	// proves the current pass has completed. Stop and join its ticker before a
	// candidate opens the same durable management projections.
	if err := a.stopRetentionLoop(ctx); err != nil {
		return err
	}
	// HTTP mutations and scheduled retention are fenced above. Watch checks
	// have been joined, and the preview producer has stopped, so these waits now
	// cover only accepted work from the old generation.
	type waiter struct {
		name string
		wait func(context.Context) error
	}
	waiters := []waiter{
		{name: "integrity", wait: a.integrity.WaitForIdle},
		{name: "exports", wait: a.exports.WaitForIdle},
		{name: "previews", wait: a.previews.WaitForIdle},
	}
	var workers sync.WaitGroup
	var errMu sync.Mutex
	var joined error
	for _, item := range waiters {
		item := item
		workers.Add(1)
		go func() {
			defer workers.Done()
			if err := item.wait(ctx); err != nil {
				errMu.Lock()
				joined = errors.Join(joined, fmt.Errorf("wait for %s jobs: %w", item.name, err))
				errMu.Unlock()
			}
		}()
	}
	workers.Wait()
	return errors.Join(joined, a.stopStorageMetricsLoop(ctx))
}

func (a *controlApplication) resumeAfterHandoff() error {
	if !a.installationIsReady() {
		return nil
	}
	if err := a.watches.Resume(); err != nil {
		return err
	}
	if a.peerSessions != nil {
		if err := a.peerSessions.Start(a.lifetime); err != nil {
			return errors.New("peer sessions could not be restarted after generation handoff")
		}
	}
	if err := a.startPeerConnectionLoop(a.lifetime); err != nil {
		return err
	}
	a.mu.Lock()
	previewRunning := a.previewCancel != nil
	if previewRunning && a.previewStopping {
		// Prepare may have timed out while a filesystem reconcile was still
		// unwinding. Restart as soon as that producer exits rather than start a
		// second concurrent Run loop.
		a.previewRestart = true
	}
	a.mu.Unlock()
	if !previewRunning {
		if err := a.startPreviewReconciler(a.lifetime); err != nil {
			return err
		}
	}
	a.mu.Lock()
	retentionRunning := a.retentionCancel != nil
	if retentionRunning && a.retentionStopping {
		a.retentionRestart = true
	}
	a.mu.Unlock()
	if !retentionRunning {
		if err := a.startRetentionLoop(a.lifetime); err != nil {
			return err
		}
	}
	if err := a.startReplicaLeaseExpiryLoop(a.lifetime); err != nil {
		return err
	}
	return a.startStorageMetricsLoop(a.lifetime)
}

func (a *controlApplication) close(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	a.mu.Lock()
	cancel, done := a.backgroundCancel, a.backgroundDone
	a.previewRestart = false
	a.retentionRestart = false
	a.leaseExpiryRestart = false
	a.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	peerConnectionErr := a.stopPeerConnectionLoop(ctx)
	previewErr := a.stopPreviewReconciler(ctx)
	retentionErr := a.stopRetentionLoop(ctx)
	leaseExpiryErr := a.stopReplicaLeaseExpiryLoop(ctx)
	storageMetricsErr := a.stopStorageMetricsLoop(ctx)
	var joined error
	if done != nil {
		select {
		case <-done:
		case <-ctx.Done():
			joined = ctx.Err()
		}
	}
	var peerErr error
	if a.peerSessions != nil {
		peerErr = a.peerSessions.Close()
	}
	joined = errors.Join(peerConnectionErr, previewErr, retentionErr, leaseExpiryErr, storageMetricsErr, peerErr, joined, a.watches.Close(ctx), a.previews.Close(ctx), a.exports.Close(ctx), a.integrity.Close(ctx))
	a.adapters.Close()
	if a.storageRuntime != nil {
		joined = errors.Join(joined, a.storageRuntime.Close())
		a.storageRuntime = nil
	}
	return joined
}

type handlerBox struct{ handler http.Handler }

type handlerSlot struct{ current atomic.Pointer[handlerBox] }

func newHandlerSlot(handler http.Handler) *handlerSlot {
	s := &handlerSlot{}
	s.Set(handler)
	return s
}

func (s *handlerSlot) Set(handler http.Handler) {
	if handler != nil {
		s.current.Store(&handlerBox{handler: handler})
	}
}

func (s *handlerSlot) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	box := s.current.Load()
	if box == nil || box.handler == nil {
		http.Error(w, "control generation is unavailable", http.StatusServiceUnavailable)
		return
	}
	box.handler.ServeHTTP(w, r)
}

func passiveHealthHandler(generation string) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		_ = json.NewEncoder(w).Encode(map[string]string{"status": "ok", "generation_id": generation, "state": "passive"})
	})
	return mux
}

func isLoopbackAddress(address string) bool {
	host, _, err := net.SplitHostPort(address)
	if err != nil || host == "" {
		return false
	}
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}
