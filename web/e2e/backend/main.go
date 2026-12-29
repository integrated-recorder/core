package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/integrated-recorder/core/internal/acquire"
	"github.com/integrated-recorder/core/internal/adapterhost"
	"github.com/integrated-recorder/core/internal/archivecatalog"
	"github.com/integrated-recorder/core/internal/authn"
	"github.com/integrated-recorder/core/internal/authority"
	"github.com/integrated-recorder/core/internal/derivative"
	"github.com/integrated-recorder/core/internal/discovery"
	"github.com/integrated-recorder/core/internal/globalidentity"
	"github.com/integrated-recorder/core/internal/identitywitness"
	"github.com/integrated-recorder/core/internal/integrity"
	"github.com/integrated-recorder/core/internal/lease"
	"github.com/integrated-recorder/core/internal/management"
	"github.com/integrated-recorder/core/internal/nodeidentity"
	"github.com/integrated-recorder/core/internal/peercoordinator"
	"github.com/integrated-recorder/core/internal/pluginconfig"
	"github.com/integrated-recorder/core/internal/preview"
	"github.com/integrated-recorder/core/internal/recorderengine"
	"github.com/integrated-recorder/core/internal/replicacoordinator"
	"github.com/integrated-recorder/core/internal/replication"
	"github.com/integrated-recorder/core/internal/runtimehost/httpapi"
	"github.com/integrated-recorder/core/internal/runtimehost/tlsserver"
	"github.com/integrated-recorder/core/internal/server"
	"github.com/integrated-recorder/core/internal/storage"
	"github.com/integrated-recorder/core/internal/storageproto"
	"github.com/integrated-recorder/core/internal/systemsettings"
	"github.com/integrated-recorder/core/internal/watch"
)

const segmentPayload = "integrated-recorder-browser-e2e-source-segment"

// A finite binary stream lets the browser verify the original download byte
// for byte without requiring an external source or a media decoder.
var streamFixturePayload = bytes.Repeat([]byte{0x00, 0x7f, 0x80, 0xff, 0x49, 0x52, 0x0a, 0x0d}, 8192)

type sourceFixture struct {
	continuousTS      []byte
	mu                sync.RWMutex
	playlist          []byte
	segments          map[string][]byte
	streamTitle       string
	streamDescription string
	online            bool
	endlist           bool
}

func main() {
	if len(os.Args) == 2 && os.Args[1] == "--identity-peer" {
		if err := runIdentityPeerProcess(); err != nil {
			log.Printf("browser e2e identity peer: %v", err)
			os.Exit(1)
		}
		return
	}
	if err := run(); err != nil {
		log.Printf("browser e2e backend: %v", err)
		os.Exit(1)
	}
}

func run() error {
	root := repositoryRoot()
	dataDir := strings.TrimSpace(os.Getenv("DATA_DIR"))
	if dataDir == "" {
		return errors.New("DATA_DIR is required")
	}
	if err := os.MkdirAll(dataDir, 0o700); err != nil {
		return err
	}
	adapterDir := filepath.Join(dataDir, "adapters")
	if err := os.MkdirAll(adapterDir, 0o700); err != nil {
		return err
	}
	for _, build := range []struct {
		name string
		pkg  string
	}{
		{name: "integrated-recorder-adapter-hls", pkg: "./cmd/adapters/hls"},
		{name: "integrated-recorder-adapter-workflow-fixture", pkg: "./web/e2e/fixture_adapter"},
		{name: "integrated-recorder-adapter-metadata-fixture", pkg: "./web/e2e/metadata_fixture_adapter"},
		{name: "integrated-recorder-adapter-timed-event-fixture", pkg: "./web/e2e/timed_event_fixture_adapter"},
	} {
		command := exec.Command("go", "build", "-trimpath", "-o", filepath.Join(adapterDir, build.name), build.pkg)
		command.Dir = root
		if output, err := command.CombinedOutput(); err != nil {
			return fmt.Errorf("build %s: %w\n%s", build.name, err, output)
		}
	}

	fixture, ffmpegPath := buildSourceFixture(dataDir)
	if path := os.Getenv("IR_E2E_MPEGTS_FIXTURE"); path != "" {
		// Optional, locally generated media for testing independent muxers.
		// Never accept a filesystem path from a browser request.
		info, err := os.Stat(path)
		if err != nil || !info.Mode().IsRegular() || info.Size() <= 0 || info.Size() > 16<<20 {
			return fmt.Errorf("invalid external MPEG-TS fixture")
		}
		fixture.continuousTS, err = os.ReadFile(path)
		if err != nil {
			return err
		}
	}
	if err := os.WriteFile(filepath.Join(dataDir, "e2e-source-stream"), streamFixturePayload, 0o600); err != nil {
		return err
	}
	source := http.Server{Handler: http.HandlerFunc(fixture.serveHTTP)}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return err
	}
	go func() { _ = source.Serve(listener) }()
	defer source.Close()
	sourceURL := "http://" + listener.Addr().String()
	if err = os.WriteFile(filepath.Join(dataDir, "e2e-source-url"), []byte(sourceURL), 0o600); err != nil {
		return err
	}
	if err = os.WriteFile(filepath.Join(dataDir, "e2e-preview-available"), []byte(fmt.Sprint(ffmpegPath != "")), 0o600); err != nil {
		return err
	}
	store, err := storage.New(dataDir)
	if err != nil {
		return err
	}
	settings, err := systemsettings.Open(dataDir)
	if err != nil {
		return err
	}
	startupSettings := settings.Current()
	if err = store.ConfigureIngestOptions(startupSettings.Storage.IngestOptions()); err != nil {
		return err
	}
	configStore, secretStore, stateStore, err := pluginconfig.NewTypedFileStoresAndState(dataDir)
	if err != nil {
		return err
	}
	configs, err := pluginconfig.NewService(configStore, secretStore)
	if err != nil {
		return err
	}
	adapters, err := adapterhost.DiscoverDirs(context.Background(), []string{adapterDir}, configs, stateStore)
	if err != nil {
		return err
	}
	validateFixtureOrigin := func(_ context.Context, raw string) error {
		u, parseErr := url.Parse(raw)
		if parseErr != nil || u.User != nil || u.Scheme != "http" || u.Host != listener.Addr().String() {
			return errors.New("fixture source origin is not allowed")
		}
		return nil
	}
	manager, err := acquire.NewManager(store, &http.Client{Timeout: 25 * time.Second}, adapters, validateFixtureOrigin)
	if err != nil {
		adapters.Close()
		return err
	}
	products, err := management.Open(dataDir)
	if err != nil {
		_ = manager.Close(context.Background())
		adapters.Close()
		return err
	}
	integrityService, err := integrity.Open(dataDir, store, settings.IntegrityConcurrency())
	if err != nil {
		_ = manager.Close(context.Background())
		adapters.Close()
		return err
	}
	// The export service requires an absolute, resolvable path. A directory is
	// intentionally not an executable, so the test reports FFmpeg unavailable
	// deterministically even on developers' machines that have FFmpeg installed.
	disabledFFmpegPath := filepath.Join(dataDir, "ffmpeg-disabled")
	if err := os.MkdirAll(disabledFFmpegPath, 0o700); err != nil {
		_ = manager.Close(context.Background())
		adapters.Close()
		return err
	}
	exportService, err := derivative.Open(dataDir, store, disabledFFmpegPath, 1)
	if err != nil {
		_ = integrityService.Close(context.Background())
		_ = manager.Close(context.Background())
		adapters.Close()
		return err
	}
	previewService, err := preview.OpenWithGet(dataDir, store, manager.List, manager.Get, ffmpegPath)
	if err != nil {
		_ = exportService.Close(context.Background())
		_ = integrityService.Close(context.Background())
		_ = manager.Close(context.Background())
		adapters.Close()
		return err
	}
	watchService, err := watch.New(dataDir, adapters, manager, watch.Options{})
	if err != nil {
		_ = previewService.Close(context.Background())
		_ = exportService.Close(context.Background())
		_ = integrityService.Close(context.Background())
		_ = manager.Close(context.Background())
		adapters.Close()
		return err
	}
	auth, err := authn.Open(dataDir)
	if err != nil {
		_ = watchService.Close(context.Background())
		_ = previewService.Close(context.Background())
		_ = exportService.Close(context.Background())
		_ = integrityService.Close(context.Background())
		_ = manager.Close(context.Background())
		adapters.Close()
		return err
	}
	if err := auth.Bootstrap("owner", "browser-e2e-strong-password"); err != nil {
		_ = watchService.Close(context.Background())
		_ = previewService.Close(context.Background())
		_ = exportService.Close(context.Background())
		_ = integrityService.Close(context.Background())
		_ = manager.Close(context.Background())
		adapters.Close()
		return fmt.Errorf("seed isolated E2E administrator: %w", err)
	}
	identityStore, err := globalidentity.Open(dataDir)
	if err != nil {
		_ = watchService.Close(context.Background())
		_ = previewService.Close(context.Background())
		_ = exportService.Close(context.Background())
		_ = integrityService.Close(context.Background())
		_ = manager.Close(context.Background())
		adapters.Close()
		return fmt.Errorf("open isolated global identity store: %w", err)
	}
	identityRegistry, err := globalidentity.OpenHistoryRegistry(dataDir)
	if err != nil {
		_ = watchService.Close(context.Background())
		_ = previewService.Close(context.Background())
		_ = exportService.Close(context.Background())
		_ = integrityService.Close(context.Background())
		_ = manager.Close(context.Background())
		adapters.Close()
		return fmt.Errorf("open isolated public identity history registry: %w", err)
	}
	nodeIdentityStore, err := nodeidentity.Open(dataDir)
	if err != nil {
		_ = watchService.Close(context.Background())
		_ = previewService.Close(context.Background())
		_ = exportService.Close(context.Background())
		_ = integrityService.Close(context.Background())
		_ = manager.Close(context.Background())
		adapters.Close()
		return fmt.Errorf("open isolated Node Key store: %w", err)
	}
	if os.Getenv("IR_E2E_CROSS_IDENTITY") == "1" {
		if _, err := nodeIdentityStore.Create(); err != nil {
			return fmt.Errorf("prepare isolated cross-identity Node Key: %w", err)
		}
	}
	ownerAuthorityStore, err := authority.Open(dataDir)
	if err != nil {
		return fmt.Errorf("open isolated OwnerSubject authority store: %w", err)
	}
	var playbackPeer *e2ePlaybackPeer
	var identityFederation *discovery.FederationClient
	var identityWitness identitywitness.FreshnessVerifier
	var crossPeerSessions *e2eDiagnosticPeerSessions
	var crossReplicaLeases *lease.Store
	var crossReplicaCiphertexts *replication.Store
	var crossArchiveCatalog *archivecatalog.Store
	if os.Getenv("IR_E2E_SECOND_NODE") == "1" {
		playbackPeer = newE2EPlaybackPeer(identityStore)
	}
	crossIdentityEnabled := os.Getenv("IR_E2E_CROSS_IDENTITY") == "1"
	if os.Getenv("IR_E2E_SECOND_NODE") == "1" || crossIdentityEnabled {
		if os.Getenv("IR_E2E_RELAY_ONLY") == "1" {
			relay, err := startBrowserRelay(dataDir)
			if err != nil {
				return err
			}
			defer relay.Close()
		}
		crossDiscovery, discoveryErr := startE2ECrossDiscovery(dataDir)
		if discoveryErr != nil {
			return fmt.Errorf("start isolated cross-identity Discovery mirrors: %w", discoveryErr)
		}
		defer crossDiscovery.Close()
		if err := os.Setenv("IR_E2E_CROSS_IDENTITY_DISCOVERY_CONFIG", crossDiscovery.configA); err != nil {
			return err
		}
		if crossIdentityEnabled {
			if err := os.Setenv("IR_E2E_CROSS_IDENTITY_DISCOVERY_CONFIG_B", crossDiscovery.configB); err != nil {
				return err
			}
		}
		identityFederation, err = e2eCrossFederationFromConfig(crossDiscovery.configA)
		if err != nil {
			return fmt.Errorf("configure isolated cross-identity Discovery client: %w", err)
		}
		identityWitness, err = e2eCrossWitnessFromConfig(crossDiscovery.configA)
		if err != nil {
			return fmt.Errorf("configure isolated cross-identity Witness client: %w", err)
		}
	}
	if crossIdentityEnabled {
		archive, archiveErr := newE2ECrossArchiveService()
		if archiveErr != nil {
			return fmt.Errorf("prepare encrypted cross-identity archive fixture: %w", archiveErr)
		}
		crossArchiveCatalog, err = newE2ECrossArchiveCatalog(filepath.Join(dataDir, "cross-replica", "archive-catalog"), archive)
		if err != nil {
			return fmt.Errorf("prepare cross-identity archive catalog: %w", err)
		}
		crossReplicaLeases, crossReplicaCiphertexts, archive.authorizer, _, err = newE2ECrossLeaseState(filepath.Join(dataDir, "cross-replica"), crossArchiveCatalog, identityStore, identityRegistry, ownerAuthorityStore, nodeIdentityStore, identityFederation, identityWitness)
		if err != nil {
			return fmt.Errorf("prepare durable cross-identity replica state: %w", err)
		}
		archive.replicas = crossReplicaCiphertexts
		archive.leases = crossReplicaLeases
		crossPeerSessions, err = newE2ECrossPeerSlot("node-a", identityStore, identityRegistry, ownerAuthorityStore, nodeIdentityStore, identityFederation, identityWitness, archive)
		if err != nil {
			return fmt.Errorf("prepare authenticated cross-identity peer session: %w", err)
		}
		defer crossPeerSessions.Close()
	}
	// The recordings screen always loads the local read-only copy catalog,
	// including when the peer transport is the in-process playback fixture.
	restoreCopies, err := replication.OpenRestoreCopyStore(filepath.Join(dataDir, "recordings", ".ir-restored-copies"))
	if err != nil {
		return fmt.Errorf("prepare browser restore catalog: %w", err)
	}
	serverOptions := server.Options{
		RestoreCopies: restoreCopies,
		Management:    products, Integrity: integrityService, Derivatives: exportService,
		Previews: previewService, Watches: watchService,
		Auth: auth, GlobalIdentity: identityStore, GlobalIdentityRegistry: identityRegistry, OwnerAuthority: ownerAuthorityStore, NodeIdentity: nodeIdentityStore, Settings: settings, InitialIntegrityConcurrency: startupSettings.Integrity.Concurrency, InitialStorageSettings: &startupSettings.Storage,
		IdentityFederation: identityFederation, IdentityWitness: identityWitness,
		StartedAt: time.Now().UTC(), Version: "browser-e2e", Commit: "test-fixture",
	}
	if crossReplicaLeases != nil {
		serverOptions.ArchiveCatalog = crossArchiveCatalog
		serverOptions.ReplicaLeases = crossReplicaLeases
		serverOptions.ReplicaCiphertexts = crossReplicaCiphertexts
		serverOptions.ReplicaImportGate = replication.NewImportGate()
	}
	if crossPeerSessions != nil {
		serverOptions.PeerSessions = crossPeerSessions
	} else {
		serverOptions.PeerSessions = playbackPeer
	}
	api := server.NewWithOptions(manager, adapters, configs, serverOptions)
	httpsProbe, err := browserListener(openBrowserIPv4)
	if err != nil {
		return fmt.Errorf("select HTTPS browser fixture port: %w", err)
	}
	httpsPort := httpsProbe.Addr().(*net.TCPAddr).Port
	_ = httpsProbe.Close()
	httpsAddress := net.JoinHostPort("127.0.0.1", strconv.Itoa(httpsPort))
	httpsManager, err := tlsserver.Open(dataDir, httpsAddress, httpsPort)
	if err != nil {
		return fmt.Errorf("initialize HTTPS browser fixture: %w", err)
	}
	if err := httpsManager.SetHTTPPublicPort(4173); err != nil {
		_ = httpsManager.Close(context.Background())
		return fmt.Errorf("configure HTTP browser fixture port: %w", err)
	}
	publicHandler, err := httpapi.WithHTTPS(auth, false, httpsManager, legacyWorkflowReadyHostProjection(api, auth))
	if err != nil {
		_ = httpsManager.Close(context.Background())
		return err
	}
	publicHandler = httpsManager.WrapHTTP(publicHandler)
	if err := httpsManager.SetHandler(publicHandler); err != nil {
		_ = httpsManager.Close(context.Background())
		return fmt.Errorf("start HTTPS browser fixture: %w", err)
	}
	if os.Getenv("IR_E2E_CROSS_IDENTITY") == "1" {
		if err := httpsManager.EnableSelfSigned([]string{"localhost", "127.0.0.1"}, false); err != nil {
			_ = httpsManager.Close(context.Background())
			return fmt.Errorf("enable isolated cross-identity HTTPS: %w", err)
		}
	}
	defer func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = httpsManager.Close(closeCtx)
	}()
	initialHTTPSHost := "127.0.0.1"
	if os.Getenv("IR_E2E_CROSS_IDENTITY") == "1" {
		initialHTTPSHost = "localhost"
	}
	initialHTTPSURL := "https://" + net.JoinHostPort(initialHTTPSHost, strconv.Itoa(httpsPort))
	if err := os.WriteFile(filepath.Join(dataDir, "e2e-https-url"), []byte(initialHTTPSURL), 0o600); err != nil {
		return fmt.Errorf("record HTTPS browser fixture URL: %w", err)
	}
	var identityPeer *identityPeerManager
	var replicaPeer *identityPeerManager
	if os.Getenv("IR_E2E_SECOND_NODE") == "1" {
		if err := os.WriteFile(filepath.Join(dataDir, "e2e-node-a-pid"), []byte(strconv.Itoa(os.Getpid())), 0o600); err != nil {
			return fmt.Errorf("record isolated first-node process identity: %w", err)
		}
		identityPeer, err = startIdentityPeerManager(dataDir)
		if err != nil {
			return fmt.Errorf("start isolated second identity process: %w", err)
		}
		defer identityPeer.Close()
		if os.Getenv("IR_E2E_REPLICA_LIFECYCLE") == "1" {
			replicaPeer, err = startIdentityPeerManagerRole(dataDir, "c")
			if err != nil {
				return fmt.Errorf("start isolated replica receiver process: %w", err)
			}
			defer replicaPeer.Close()
		}
	}

	addr := strings.TrimSpace(os.Getenv("ADDR"))
	if addr == "" {
		addr = "127.0.0.1:4173"
	}
	web := &http.Server{Addr: addr, Handler: identityPeerTestControl(publicHandler, identityPeer, replicaPeer, playbackPeer), ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 15 * time.Second, WriteTimeout: 30 * time.Second, IdleTimeout: 60 * time.Second}
	serveErr := make(chan error, 1)
	go func() { serveErr <- web.ListenAndServe() }()
	log.Printf("browser e2e API listening on %s", addr)
	previewCtx, cancelPreview := context.WithCancel(context.Background())
	previewDone := make(chan error, 1)
	go func() { previewDone <- previewService.Run(previewCtx) }()
	watchCtx, cancelWatch := context.WithCancel(context.Background())
	watchDone := make(chan error, 1)
	go func() { watchDone <- watchService.Run(watchCtx) }()

	shutdown, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	select {
	case err = <-serveErr:
		if !errors.Is(err, http.ErrServerClosed) {
			cancelPreview()
			cancelWatch()
			<-watchDone
			<-previewDone
			_ = watchService.Close(context.Background())
			_ = closeServices(manager, integrityService, exportService, previewService, adapters)
			return err
		}
	case <-shutdown.Done():
	}
	stop()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	_ = web.Shutdown(ctx)
	cancelWatch()
	<-watchDone
	cancelPreview()
	<-previewDone
	if err = previewService.Close(ctx); err != nil {
		return err
	}
	if err = watchService.Close(ctx); err != nil {
		return err
	}
	if err = manager.Close(ctx); err != nil {
		return err
	}
	if err = exportService.Close(ctx); err != nil {
		return err
	}
	if err = integrityService.Close(ctx); err != nil {
		return err
	}
	adapters.Close()
	return nil
}

// startIdentityPeer starts a separate OS process with its own durable state and
// Control Plane listener. The focused identity Playwright project enables it
// only with an isolated temporary data root.
type identityPeerProcess struct {
	cmd     *exec.Cmd
	done    chan struct{}
	waitErr error
}

type identityPeerManager struct {
	mu      sync.Mutex
	dataDir string
	role    string
	process *identityPeerProcess
}

func startIdentityPeerManager(dataDir string) (*identityPeerManager, error) {
	return startIdentityPeerManagerRole(dataDir, "b")
}

func startIdentityPeerManagerRole(dataDir, role string) (*identityPeerManager, error) {
	_, process, err := startIdentityPeerRole(dataDir, role)
	if err != nil {
		return nil, err
	}
	return &identityPeerManager{dataDir: dataDir, role: role, process: process}, nil
}

func (m *identityPeerManager) Restart() error {
	if m == nil {
		return errors.New("identity peer manager is unavailable")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	stopIdentityPeerProcess(m.process)
	m.process = nil
	_, process, err := startIdentityPeerRole(m.dataDir, m.role)
	if err != nil {
		return err
	}
	m.process = process
	return nil
}

func (m *identityPeerManager) Close() {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	stopIdentityPeerProcess(m.process)
	m.process = nil
}

func identityPeerTestControl(next http.Handler, peer, replica *identityPeerManager, playback *e2ePlaybackPeer) http.Handler {
	if peer == nil && playback == nil {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/__e2e/peer-playback/connect" && playback != nil {
			if r.Method != http.MethodPost {
				w.Header().Set("Allow", http.MethodPost)
				http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
				return
			}
			var request struct {
				NodeID string `json:"node_id"`
			}
			if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1024)).Decode(&request); err != nil || !validE2EPeerNodeID(request.NodeID) {
				http.Error(w, "invalid isolated peer fixture", http.StatusBadRequest)
				return
			}
			playback.ConnectNode(request.NodeID)
			w.WriteHeader(http.StatusNoContent)
			return
		}
		target := peer
		if r.URL.Path == "/__e2e/replica-peer/restart" {
			target = replica
		} else if r.URL.Path != "/__e2e/identity-peer/restart" {
			next.ServeHTTP(w, r)
			return
		}
		if target == nil {
			next.ServeHTTP(w, r)
			return
		}
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		if err := target.Restart(); err != nil {
			http.Error(w, "identity peer restart failed", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
}

func startIdentityPeer(dataDir string) (string, *identityPeerProcess, error) {
	return startIdentityPeerRole(dataDir, "b")
}

func startIdentityPeerRole(dataDir, role string) (string, *identityPeerProcess, error) {
	if role != "b" && role != "c" {
		return "", nil, errors.New("unsupported isolated identity peer role")
	}
	peerData := filepath.Join(dataDir, "identity-peer-"+role)
	if err := os.MkdirAll(peerData, 0o700); err != nil {
		return "", nil, err
	}
	urlFile := filepath.Join(dataDir, "e2e-node-"+role+"-url")
	if err := os.Remove(urlFile); err != nil && !errors.Is(err, os.ErrNotExist) {
		return "", nil, err
	}
	pidFile := filepath.Join(dataDir, "e2e-node-"+role+"-pid")
	if err := os.Remove(pidFile); err != nil && !errors.Is(err, os.ErrNotExist) {
		return "", nil, err
	}
	executable, err := os.Executable()
	if err != nil {
		return "", nil, err
	}
	peer := exec.Command(executable, "--identity-peer")
	peer.Env = replaceEnvironment(os.Environ(), map[string]string{
		"IR_E2E_IDENTITY_PEER_DATA_DIR": peerData,
		"IR_E2E_IDENTITY_PEER_ROLE":     role,
		"IR_E2E_IDENTITY_PEER_URL_FILE": urlFile,
		"IR_E2E_IDENTITY_PEER_PID_FILE": pidFile,
	})
	if configPath := strings.TrimSpace(os.Getenv("IR_E2E_CROSS_IDENTITY_DISCOVERY_CONFIG_B")); configPath != "" {
		peer.Env = replaceEnvironment(peer.Env, map[string]string{"IR_E2E_CROSS_IDENTITY_DISCOVERY_CONFIG": configPath})
	} else if os.Getenv("IR_E2E_CROSS_IDENTITY") != "1" {
		// The identity lifecycle E2E uses a local Discovery only for publication
		// checks on node A; node B must remain an uninitialized enrollment target.
		peer.Env = replaceEnvironment(peer.Env, map[string]string{
			"IR_E2E_CROSS_IDENTITY_DISCOVERY_CONFIG":   "",
			"IR_E2E_CROSS_IDENTITY_DISCOVERY_CONFIG_B": "",
		})
	}
	peer.Stdout = os.Stdout
	peer.Stderr = os.Stderr
	if err := peer.Start(); err != nil {
		return "", nil, err
	}
	process := &identityPeerProcess{cmd: peer, done: make(chan struct{})}
	go func() {
		process.waitErr = peer.Wait()
		close(process.done)
	}()
	ready := false
	defer func() {
		if !ready {
			stopIdentityPeerProcess(process)
		}
	}()
	deadline := time.Now().Add(10 * time.Second)
	client := &http.Client{Timeout: time.Second}
	for time.Now().Before(deadline) {
		select {
		case <-process.done:
			if process.waitErr != nil {
				return "", nil, fmt.Errorf("identity peer exited during startup: %w", process.waitErr)
			}
			return "", nil, errors.New("identity peer exited cleanly before becoming ready")
		default:
		}
		if data, readErr := os.ReadFile(urlFile); readErr == nil {
			url := strings.TrimSpace(string(data))
			request, requestErr := http.NewRequest(http.MethodGet, url+"/login", nil)
			if requestErr != nil {
				return "", nil, fmt.Errorf("create identity peer readiness request: %w", requestErr)
			}
			request.Header.Set("Accept", "text/html")
			response, requestErr := client.Do(request)
			if requestErr == nil {
				_ = response.Body.Close()
				if response.StatusCode == http.StatusOK {
					ready = true
					return url, process, nil
				}
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	return "", nil, errors.New("identity peer did not become ready within 10 seconds")
}

func runIdentityPeerProcess() error {
	dataDir := strings.TrimSpace(os.Getenv("IR_E2E_IDENTITY_PEER_DATA_DIR"))
	role := strings.TrimSpace(os.Getenv("IR_E2E_IDENTITY_PEER_ROLE"))
	if role == "" {
		role = "b"
	}
	urlFile := strings.TrimSpace(os.Getenv("IR_E2E_IDENTITY_PEER_URL_FILE"))
	pidFile := strings.TrimSpace(os.Getenv("IR_E2E_IDENTITY_PEER_PID_FILE"))
	if dataDir == "" || urlFile == "" {
		return errors.New("isolated identity peer configuration is missing")
	}
	if role != "b" && role != "c" {
		return errors.New("isolated identity peer role is invalid")
	}
	if err := os.MkdirAll(dataDir, 0o700); err != nil {
		return err
	}
	auth, err := authn.Open(dataDir)
	if err != nil {
		return err
	}
	if auth.NeedsBootstrap() {
		if err := auth.Bootstrap("owner", "browser-e2e-strong-password"); err != nil {
			return err
		}
	}
	identity, err := globalidentity.Open(dataDir)
	if err != nil {
		return err
	}
	node, err := nodeidentity.Open(dataDir)
	if err != nil {
		return err
	}
	configPath := strings.TrimSpace(os.Getenv("IR_E2E_CROSS_IDENTITY_DISCOVERY_CONFIG_B"))
	if configPath == "" {
		configPath = strings.TrimSpace(os.Getenv("IR_E2E_CROSS_IDENTITY_DISCOVERY_CONFIG"))
	}
	if configPath != "" && role != "c" {
		if _, err := node.Info(); err != nil {
			if _, createErr := node.Create(); createErr != nil {
				return fmt.Errorf("prepare isolated cross-identity Node Key: %w", createErr)
			}
		}
	}
	ownerAuthority, err := authority.Open(dataDir)
	if err != nil {
		return err
	}
	registry, err := globalidentity.OpenHistoryRegistry(dataDir)
	if err != nil {
		return err
	}
	products, err := management.Open(dataDir)
	if err != nil {
		return err
	}
	var identityFederation *discovery.FederationClient
	var identityWitness identitywitness.FreshnessVerifier
	var peerSessions *e2eDiagnosticPeerSessions
	var replicaLeases *lease.Store
	var replicaCiphertexts *replication.Store
	var restoreCopies *replication.RestoreCopyStore
	var replicaCatalog *archivecatalog.Store
	var sourceManager *recorderengine.ManagerClient
	recordingRoot := filepath.Join(dataDir, "recordings")
	if configPath != "" {
		// Keep replica fixtures isolated from the ordinary identity-peer store.
		recordingRoot = filepath.Join(dataDir, "cross-replica", "recordings")
	}
	backing, storageErr := storage.New(recordingRoot)
	if storageErr != nil {
		return fmt.Errorf("prepare identity peer fixture storage: %w", storageErr)
	}
	var manager *acquire.Manager
	lifecycle := configPath != "" && os.Getenv("IR_E2E_REPLICA_LIFECYCLE") == "1"
	capture := lifecycle && role == "b"
	if !capture {
		manager, err = acquire.NewManager(backing, &http.Client{Timeout: 5 * time.Second}, nil, nil)
		if err != nil {
			return err
		}
	}
	if configPath != "" {
		identityFederation, err = e2eCrossFederationFromConfig(configPath)
		if err != nil {
			return fmt.Errorf("configure identity peer Discovery: %w", err)
		}
		identityWitness, err = e2eCrossWitnessFromConfig(configPath)
		if err != nil {
			return fmt.Errorf("configure identity peer Witness: %w", err)
		}
		catalogDir := filepath.Join(dataDir, "cross-replica", "archive-catalog")
		var archive *e2eCrossArchiveService
		if lifecycle {
			replicaCatalog, err = archivecatalog.Open(catalogDir)
			if err != nil {
				return err
			}
			archive = &e2eCrossArchiveService{catalog: replicaCatalog}
			if capture {
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				manager, _, err = captureReplicaSource(ctx, backing, replicaCatalog)
				cancel()
				if err != nil {
					return fmt.Errorf("capture replica source: %w", err)
				}
			}
		} else {
			archive, err = newE2ECrossArchiveService()
			if err != nil {
				return err
			}
			replicaCatalog, err = newE2ECrossArchiveCatalog(catalogDir, archive)
			if err != nil {
				return err
			}
		}
		var resolveRenewal authority.AuthorityIdentityResolver
		replicaLeases, replicaCiphertexts, archive.authorizer, resolveRenewal, err = newE2ECrossLeaseState(filepath.Join(dataDir, "cross-replica"), replicaCatalog, identity, registry, ownerAuthority, node, identityFederation, identityWitness)
		if err != nil {
			return fmt.Errorf("prepare durable identity peer replica state: %w", err)
		}
		restoreCopies, err = replication.OpenRestoreCopyStore(filepath.Join(recordingRoot, ".ir-restored-copies"))
		if err != nil {
			return fmt.Errorf("prepare private identity peer restore-copy store: %w", err)
		}
		archive.replicas = replicaCiphertexts
		archive.leases = replicaLeases
		if capture {
			var closeEngine func()
			sourceManager, closeEngine, err = startReplicaEngine(manager, replicaCatalog, replicaCiphertexts, identity, ownerAuthority, node)
			if err != nil {
				return fmt.Errorf("start replica Engine: %w", err)
			}
			defer closeEngine()
		}
		peerSessions, err = newE2ECrossPeerSlot("node-"+role, identity, registry, ownerAuthority, node, identityFederation, identityWitness, archive)
		if err != nil {
			return err
		}
		defer peerSessions.Close()
		if lifecycle && os.Getenv("IR_E2E_REKEY_TRANSFER") == "1" {
			cursor, err := peercoordinator.OpenCursorStore(filepath.Join(dataDir, "peer-connection"))
			if err != nil {
				return err
			}
			connections := &peercoordinator.Reconciler{
				Identity: identity, Node: node, Peers: peerSessions, Resolve: resolveRenewal,
				Owners: ownerAuthority, CursorStore: cursor,
			}
			pass := replicacoordinator.NewRenewalPass(replicacoordinator.RenewalConfig{Leases: replicaLeases, Identity: identity, Resolve: resolveRenewal, Owners: ownerAuthority, Node: node, Peers: peerSessions, Catalog: replicaCatalog, Ciphertexts: replicaCiphertexts})
			maintenanceCtx, stop := context.WithCancel(context.Background())
			// Run the Control Plane pass with a shorter fixture interval. Each side
			// must independently acquire its witnessed head and elect a single dialer.
			connectionsDone := make(chan struct{})
			go func() {
				defer close(connectionsDone)
				ticker := time.NewTicker(3 * time.Second)
				defer ticker.Stop()
				for {
					select {
					case <-maintenanceCtx.Done():
						return
					case <-ticker.C:
						if connections.Reconcile(maintenanceCtx) != nil && maintenanceCtx.Err() == nil {
							log.Print("peer reconciliation unavailable")
						}
					}
				}
			}()

			done := make(chan struct{})
			go func() {
				defer close(done)
				lease.RunMaintenanceLoop(maintenanceCtx, replicaLeases, 2*time.Second, pass, nil)
			}()
			defer func() { stop(); <-done; <-connectionsDone }()
		}

	}
	serverOptions := server.Options{Auth: auth, GlobalIdentity: identity, GlobalIdentityRegistry: registry, IdentityFederation: identityFederation, IdentityWitness: identityWitness, OwnerAuthority: ownerAuthority, NodeIdentity: node, Management: products}
	if replicaLeases != nil {
		// Propose a shorter first term so the real scheduler is due without
		// advancing witness clocks or rewriting signed records.
		if lifecycle && os.Getenv("IR_E2E_REKEY_TRANSFER") == "1" {
			serverOptions.InitialReplicaTerm = time.Hour
		}
		serverOptions.ArchiveCatalog = replicaCatalog
		serverOptions.ReplicaLeases = replicaLeases
		serverOptions.ReplicaCiphertexts = replicaCiphertexts
		serverOptions.RestoreCopies = restoreCopies
		serverOptions.ReplicaImportGate = replication.NewImportGate()
	}
	if peerSessions != nil {
		serverOptions.PeerSessions = peerSessions
	}
	var backend http.Handler
	if sourceManager != nil {
		backend = server.NewWithOptions(sourceManager, nil, nil, serverOptions)
	} else {
		backend = server.NewWithOptions(manager, nil, nil, serverOptions)
	}
	handler := legacyWorkflowReadyHostProjection(backend, auth)
	listener, err := browserListener(openBrowserIPv4)
	if err != nil {
		return err
	}
	address := listener.Addr().(*net.TCPAddr)
	host := "127.0.0.1"
	// The cross-identity browser fixture exercises real WebAuthn ceremonies on
	// both independent processes. Use localhost for the second process so the
	// browser treats the dynamically-port-bound HTTP origin as a secure
	// context, matching the primary E2E origin without relaxing RP validation.
	if strings.TrimSpace(os.Getenv("IR_E2E_CROSS_IDENTITY_DISCOVERY_CONFIG")) != "" {
		host = "localhost"
	}
	url := "http://" + net.JoinHostPort(host, strconv.Itoa(address.Port))
	httpsProbe, err := browserListener(openBrowserIPv4)
	if err != nil {
		_ = listener.Close()
		return err
	}
	httpsPort := httpsProbe.Addr().(*net.TCPAddr).Port
	_ = httpsProbe.Close()
	httpsAddress := net.JoinHostPort("127.0.0.1", strconv.Itoa(httpsPort))
	httpsManager, err := tlsserver.Open(filepath.Join(dataDir, "https"), httpsAddress, httpsPort)
	if err != nil {
		_ = listener.Close()
		return err
	}
	_ = httpsManager.SetHTTPPublicPort(address.Port)
	publicHandler, err := httpapi.WithHTTPS(auth, false, httpsManager, handler)
	if err != nil {
		_ = listener.Close()
		return err
	}
	publicHandler = httpsManager.WrapHTTP(publicHandler)
	if err := httpsManager.SetHandler(publicHandler); err != nil {
		_ = listener.Close()
		return err
	}
	if err := httpsManager.EnableSelfSigned([]string{"localhost", "127.0.0.1"}, false); err != nil {
		_ = listener.Close()
		return err
	}
	httpsURL := "https://" + net.JoinHostPort(host, strconv.Itoa(httpsPort))
	if err := os.WriteFile(filepath.Join(filepath.Dir(urlFile), "e2e-node-"+role+"-https-url"), []byte(httpsURL), 0o600); err != nil {
		_ = listener.Close()
		return err
	}
	if pidFile == "" {
		pidFile = filepath.Join(filepath.Dir(urlFile), "e2e-node-"+role+"-pid")
	}
	if err := os.WriteFile(urlFile, []byte(url), 0o600); err != nil {
		_ = listener.Close()
		return err
	}
	if err := os.WriteFile(pidFile, []byte(strconv.Itoa(os.Getpid())), 0o600); err != nil {
		_ = listener.Close()
		return err
	}
	web := &http.Server{Handler: handler, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 15 * time.Second, WriteTimeout: 30 * time.Second, IdleTimeout: 60 * time.Second}
	serveErr := make(chan error, 1)
	go func() { serveErr <- web.Serve(listener) }()
	shutdown, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	select {
	case err := <-serveErr:
		if !errors.Is(err, http.ErrServerClosed) {
			return err
		}
	case <-shutdown.Done():
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		shutdownErr := web.Shutdown(ctx)
		_ = httpsManager.Close(ctx)
		if manager != nil {
			_ = manager.Close(ctx)
		}
		return shutdownErr
	}
	return nil
}

func stopIdentityPeerProcess(peer *identityPeerProcess) {
	if peer == nil || peer.cmd == nil || peer.cmd.Process == nil {
		return
	}
	select {
	case <-peer.done:
		return
	default:
	}
	_ = peer.cmd.Process.Signal(syscall.SIGTERM)
	select {
	case <-peer.done:
	case <-time.After(5 * time.Second):
		_ = peer.cmd.Process.Kill()
		<-peer.done
	}
}

func replaceEnvironment(environment []string, values map[string]string) []string {
	output := make([]string, 0, len(environment)+len(values))
	for _, entry := range environment {
		key, _, found := strings.Cut(entry, "=")
		if _, replace := values[key]; !replace || !found {
			output = append(output, entry)
		}
	}
	for key, value := range values {
		output = append(output, key+"="+value)
	}
	return output
}

// legacyWorkflowReadyHostProjection exists only for the legacy application-
// workflow E2E server, which runs the Control Plane in process without a
// Runtime Host. The separate setup E2E exercises the real Host-owned setup API.
// Keep this projection narrowly scoped so every other request reaches the real
// application server unchanged.
func legacyWorkflowReadyHostProjection(next http.Handler, auth *authn.Service) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && r.URL.Path == "/api/setup/status" {
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("Cache-Control", "no-store")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"state": "ready", "administrator_configured": true,
				"recovery_required": false,
				"auth_disabled":     false, "version": "browser-e2e",
				"release_channel": "development",
			})
			return
		}
		if r.Method == http.MethodGet && r.URL.Path == "/api/runtime/plugins" {
			serveFixtureRuntimeRead(w, r, auth, authn.PermissionPluginManage, httpapi.PluginStatus{
				State: "not_configured", Plugins: []httpapi.PluginStatusItem{},
			})
			return
		}
		if r.Method == http.MethodGet && r.URL.Path == "/api/runtime/storage/provider" {
			// This legacy in-process fixture uses Core's local archive backend,
			// not Runtime Host. Project it as the Host's bundled local provider so
			// the current UI sees the same ready local-storage contract.
			serveFixtureRuntimeRead(w, r, auth, authn.PermissionStorageManage, httpapi.StorageProviderStatus{
				Primary: httpapi.PrimaryStorageStatus{Kind: "plugin", ProviderID: "local", Version: "browser-e2e", State: "ready"},
				Providers: []httpapi.StorageProviderSummary{{
					ID: "local", Name: "Local Storage", Version: "browser-e2e",
					Distribution: "bundled", ConfigurationManaged: true, Uninstallable: false,
					Configured: true, Active: true, Health: "ready",
					ConfigurationSchema: storageproto.Schema{Fields: []storageproto.Field{}},
				}},
			})
			return
		}
		if r.Method == http.MethodGet && r.URL.Path == "/api/runtime/storage/instances" {
			// The in-process E2E server has no Runtime Host storage catalog.
			// Return its truthful empty instance inventory, not an API failure.
			serveFixtureRuntimeRead(w, r, auth, authn.PermissionStorageManage, []httpapi.StorageInstanceSummary{})
			return
		}
		next.ServeHTTP(w, r)
	})
}

func serveFixtureRuntimeRead(w http.ResponseWriter, r *http.Request, auth *authn.Service, permission authn.Permission, value any) {
	if auth == nil {
		http.Error(w, "authentication required", http.StatusUnauthorized)
		return
	}
	session, err := auth.Authenticate(authn.SessionToken(r))
	if err != nil {
		http.Error(w, "authentication required", http.StatusUnauthorized)
		return
	}
	principal := authn.Principal{UserID: session.UserID, Login: session.Login, Roles: session.Roles, Permissions: session.Permissions, Role: session.Role}
	if !authn.HasPermission(principal, permission) {
		http.Error(w, "permission denied", http.StatusForbidden)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	if err := json.NewEncoder(w).Encode(value); err != nil {
		return
	}
}

func closeServices(manager *acquire.Manager, integrityService *integrity.Service, exportService *derivative.Service, previewService *preview.Service, adapters *adapterhost.Host) error {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	defer adapters.Close()
	return errors.Join(manager.Close(ctx), exportService.Close(ctx), integrityService.Close(ctx), previewService.Close(ctx))
}

func repositoryRoot() string {
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		return "."
	}
	return filepath.Clean(filepath.Join(filepath.Dir(file), "../../.."))
}

func buildSourceFixture(dataDir string) (*sourceFixture, string) {
	fallback := &sourceFixture{playlist: []byte("#EXTM3U\n#EXT-X-TARGETDURATION:2\n#EXT-X-MEDIA-SEQUENCE:7\n#EXTINF:1.5,browser fixture\nsegment-7.ts\n"), segments: map[string][]byte{"segment-7.ts": []byte(segmentPayload)}, streamTitle: "Fixture broadcast title", streamDescription: "Initial fixture description"}
	_ = os.WriteFile(filepath.Join(dataDir, "e2e-source-segment"), fallback.segments["segment-7.ts"], 0600)
	ffmpegPath, err := exec.LookPath("ffmpeg")
	if err != nil {
		return fallback, ""
	}
	outputDir := filepath.Join(dataDir, "e2e-hls-source")
	if err := os.MkdirAll(outputDir, 0700); err != nil {
		return fallback, ""
	}
	manifestPath := filepath.Join(outputDir, "stream.m3u8")
	segmentPattern := filepath.Join(outputDir, "source-%03d.ts")
	base := []string{"-nostdin", "-hide_banner", "-loglevel", "error", "-y", "-f", "lavfi", "-i", "testsrc2=size=320x180:rate=25", "-t", "10"}
	variants := [][]string{
		{"-c:v", "libx264", "-preset", "ultrafast", "-pix_fmt", "yuv420p", "-g", "50", "-sc_threshold", "0", "-an"},
		{"-c:v", "mpeg2video", "-pix_fmt", "yuv420p", "-g", "12", "-an"},
	}
	generated := false
	for _, codec := range variants {
		_ = os.RemoveAll(outputDir)
		if err := os.MkdirAll(outputDir, 0700); err != nil {
			return fallback, ""
		}
		arguments := append(append([]string{}, base...), codec...)
		arguments = append(arguments, "-f", "hls", "-hls_time", "2", "-hls_list_size", "0", "-hls_segment_filename", segmentPattern, manifestPath)
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		command := exec.CommandContext(ctx, ffmpegPath, arguments...)
		_, runErr := command.CombinedOutput()
		cancel()
		if runErr == nil {
			generated = true
			break
		}
	}
	if !generated {
		_ = os.RemoveAll(outputDir)
		return fallback, ""
	}
	playlist, err := os.ReadFile(manifestPath)
	if err != nil {
		return fallback, ""
	}
	scanner := bufio.NewScanner(bytes.NewReader(playlist))
	var published strings.Builder
	segments := map[string][]byte{}
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || line == "#EXT-X-ENDLIST" {
			continue
		}
		if strings.HasPrefix(line, "#EXT-X-MEDIA-SEQUENCE:") {
			line = "#EXT-X-MEDIA-SEQUENCE:7"
		}
		if !strings.HasPrefix(line, "#") {
			name := filepath.Base(line)
			payload, readErr := os.ReadFile(filepath.Join(outputDir, name))
			if readErr != nil || len(payload) == 0 {
				return fallback, ""
			}
			segments[name] = payload
		}
		published.WriteString(line)
		published.WriteByte('\n')
	}
	if scanner.Err() != nil || len(segments) < 2 {
		return fallback, ""
	}
	fallback.playlist, fallback.segments = []byte(published.String()), segments
	for _, name := range playlistSegmentNames(playlist) {
		fallback.continuousTS = append(fallback.continuousTS, segments[name]...)
	}
	for _, name := range playlistSegmentNames(playlist) {
		if payload := segments[name]; len(payload) > 0 {
			if err := os.WriteFile(filepath.Join(dataDir, "e2e-source-segment"), payload, 0600); err != nil {
				return fallback, ""
			}
			break
		}
	}
	return fallback, ffmpegPath
}

func playlistSegmentNames(playlist []byte) []string {
	scanner := bufio.NewScanner(bytes.NewReader(playlist))
	var names []string
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line != "" && !strings.HasPrefix(line, "#") {
			names = append(names, filepath.Base(line))
		}
	}
	return names
}

func (fixture *sourceFixture) serveHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/stream/transport" {
		w.Header().Set("Content-Type", "video/mp2t")
		// The recorder receives only a continuous response. No manifest or
		// segment boundaries are visible in the HTTP input.
		w.(http.Flusher).Flush()
		for data := fixture.continuousTS; len(data) > 0; {
			n := min(1487, len(data))
			if _, err := w.Write(data[:n]); err != nil {
				return
			}
			data = data[n:]
		}
		return
	}
	if r.URL.Path == "/stream/bytes" {
		w.Header().Set("Content-Type", "application/octet-stream")
		_, _ = w.Write(streamFixturePayload)
		return
	}
	if r.URL.Path == "/stream/packets" {
		w.Header().Set("Content-Type", "application/octet-stream")
		// One null record and a binary packet, repeated over multiple batches.
		_, _ = w.Write(bytes.Repeat([]byte{0, 0, 0, 4, 0x80, 0x60, 0, 0xff}, 40000))
		return
	}
	if r.URL.Path == "/api/status" {
		fixture.mu.RLock()
		online := fixture.online
		fixture.mu.RUnlock()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]bool{"online": online})
		return
	}
	if r.URL.Path == "/e2e/set-online" {
		online, onlineErr := strconv.ParseBool(r.URL.Query().Get("value"))
		endlist, endlistErr := strconv.ParseBool(r.URL.Query().Get("endlist"))
		if onlineErr != nil || endlistErr != nil {
			http.Error(w, "invalid fixture state", http.StatusBadRequest)
			return
		}
		fixture.mu.Lock()
		fixture.online, fixture.endlist = online, endlist
		fixture.mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
		return
	}
	if r.URL.Path == "/e2e/metadata" {
		fixture.mu.RLock()
		title, description := fixture.streamTitle, fixture.streamDescription
		fixture.mu.RUnlock()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]string{"title": title, "description": description})
		return
	}
	if r.URL.Path == "/e2e/set-metadata" {
		title := r.URL.Query().Get("title")
		description := r.URL.Query().Get("description")
		if len(title) > 4096 || len(description) > 64<<10 {
			http.Error(w, "metadata is too long", http.StatusBadRequest)
			return
		}
		fixture.mu.Lock()
		fixture.streamTitle, fixture.streamDescription = title, description
		fixture.mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
		return
	}
	if r.URL.Path == "/hls/stream.m3u8" {
		fixture.mu.RLock()
		playlist := append([]byte(nil), fixture.playlist...)
		endlist := fixture.endlist
		fixture.mu.RUnlock()
		if endlist && !bytes.Contains(playlist, []byte("#EXT-X-ENDLIST")) {
			playlist = append(playlist, []byte("#EXT-X-ENDLIST\n")...)
		}
		w.Header().Set("Content-Type", "application/vnd.apple.mpegurl")
		_, _ = w.Write(playlist)
		return
	}
	if !strings.HasPrefix(r.URL.Path, "/hls/") {
		http.NotFound(w, r)
		return
	}
	name := filepath.Base(r.URL.Path)
	fixture.mu.RLock()
	payload, ok := fixture.segments[name]
	payload = append([]byte(nil), payload...)
	fixture.mu.RUnlock()
	if !ok {
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Content-Type", "video/mp2t")
	_, _ = w.Write(payload)
}
func openBrowserIPv4() (net.Listener, error) {
	return net.Listen("tcp4", "127.0.0.1:0")
}

// The Discovery and Witness IPv6 listeners are already running by the time
// we allocate browser ports. localhost can route to either address family,
// but a successful TCP connection to the wrong service won't fall back.
func browserListener(open func() (net.Listener, error)) (net.Listener, error) {
	for range 16 {
		listener, err := open()
		if err != nil {
			return nil, err
		}
		port := listener.Addr().(*net.TCPAddr).Port
		probe, err := net.ListenTCP("tcp6", &net.TCPAddr{IP: net.IPv6loopback, Port: port})
		if err == nil {
			_ = probe.Close()
			return listener, nil
		}
		if errors.Is(err, syscall.EAFNOSUPPORT) || errors.Is(err, syscall.EADDRNOTAVAIL) {
			return listener, nil
		}
		_ = listener.Close()
		if !errors.Is(err, syscall.EADDRINUSE) {
			return nil, err
		}
	}
	return nil, errors.New("no unambiguous localhost browser port")
}
