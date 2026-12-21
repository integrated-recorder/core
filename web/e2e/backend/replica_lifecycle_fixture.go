package main

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/integrated-recorder/core/internal/acquire"
	"github.com/integrated-recorder/core/internal/adapterhost"
	"github.com/integrated-recorder/core/internal/adapterproto"
	"github.com/integrated-recorder/core/internal/archivecatalog"
	"github.com/integrated-recorder/core/internal/archivesnapshot"
	"github.com/integrated-recorder/core/internal/authority"
	"github.com/integrated-recorder/core/internal/discovery"
	"github.com/integrated-recorder/core/internal/domain"
	"github.com/integrated-recorder/core/internal/globalidentity"
	"github.com/integrated-recorder/core/internal/identitywitness"
	"github.com/integrated-recorder/core/internal/lease"
	"github.com/integrated-recorder/core/internal/nodeidentity"
	"github.com/integrated-recorder/core/internal/recorderengine"
	"github.com/integrated-recorder/core/internal/replication"
	"github.com/integrated-recorder/core/internal/runtimeipc"
	"github.com/integrated-recorder/core/internal/storage"
)

// Recording route identifiers use the same fixed-width hexadecimal contract
// as production IDs; keeping the fixture valid exercises the public route
// instead of bypassing its path validation.
const e2eReplicaRecordingID = "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee"

func newE2ECrossLeaseState(root string, catalog *archivecatalog.Store, identity *globalidentity.Store, registry *globalidentity.HistoryRegistry, owner *authority.Store, node *nodeidentity.Store, federation *discovery.FederationClient, witness identitywitness.FreshnessVerifier) (*lease.Store, *replication.Store, lease.Authorizer, authority.AuthorityIdentityResolver, error) {
	if catalog == nil || identity == nil || registry == nil || owner == nil || node == nil || federation == nil || witness == nil {
		return nil, nil, nil, nil, errors.New("E2E replica lifecycle state is unavailable")
	}
	resolve := authority.IdentityStateResolverFromFederated(identity, authority.NewFederatedIdentityResolver(registry, federation, witness))
	authorizer := lease.FederatedAuthority{Store: owner, Federation: federation, Witness: witness, Resolve: resolve}
	ciphertexts, err := replication.Open(root + "/ciphertexts")
	if err != nil {
		return nil, nil, nil, nil, err
	}
	leases, err := lease.Open(lease.Options{
		LockSourceEpoch: func(ctx context.Context, o lease.Offer) (func(), error) {
			snapshot, err := catalog.Snapshot(ctx, o.ArchiveID, o.SnapshotID)
			if err != nil {
				return nil, err
			}
			return ciphertexts.LockSourceEpoch(ctx, snapshot, o.KeyEpoch)
		},
		Root: root + "/leases", Keys: lease.HistoryKeyResolver{Identity: identity, Registry: registry},
		Authorizer: authorizer, ReadLocalProviderID: node.LocalProviderID,
		ProviderSpaceAvailable: func(needed uint64) bool { return replication.ProviderSpaceAvailable(root+"/ciphertexts", needed) },
		Diagnostic: func(stage string) {
			log.Printf("[replica-e2e] durable lease validation failed stage=%s", stage)
		}})
	if err != nil {
		return nil, nil, nil, nil, err
	}
	return leases, ciphertexts, authorizer, resolve, nil
}

// Only the upstream playlist and its media are fixtures. Acquire must commit
// the fMP4 objects, finish the recording and seal its canonical archive.
func captureReplicaSource(ctx context.Context, backing *storage.Store, catalog *archivecatalog.Store) (*acquire.Manager, archivesnapshot.Snapshot, error) {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /live.m3u8", func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, `#EXTM3U
#EXT-X-VERSION:7
#EXT-X-TARGETDURATION:1
#EXT-X-MEDIA-SEQUENCE:0
#EXT-X-MAP:URI="init.mp4"
#EXTINF:1,
segment00.m4s
#EXTINF:1,
segment01.m4s
#EXTINF:1,
segment02.m4s
#EXT-X-ENDLIST
`)
	})
	mux.Handle("/", http.FileServer(http.Dir(filepath.Join(repositoryRoot(), "web", "e2e", "fixtures", "peer-playback"))))
	upstream := httptest.NewServer(mux)
	defer upstream.Close()
	var empty archivesnapshot.Snapshot
	manager, err := acquire.NewManager(backing, upstream.Client(), nil, func(ctx context.Context, raw string) error {
		if !strings.HasPrefix(raw, upstream.URL+"/") {
			return errors.New("unexpected replica media origin")
		}
		return ctx.Err()
	})
	if err != nil {
		return nil, empty, err
	}
	_, err = manager.StartResolvedWithID(ctx, e2eReplicaRecordingID, "fixture", adapterproto.MediaSource{Type: "hls", ManifestURL: upstream.URL + "/live.m3u8"}, nil, "Cross-node replica fixture", nil)
	if err != nil {
		return nil, empty, err
	}
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	if err := waitForReplicaSeal(ctx, manager, ticker.C); err != nil {
		return nil, empty, err
	}
	snapshot, err := manager.PersistArchiveSnapshot(ctx, catalog, e2eReplicaRecordingID)
	return manager, snapshot, err
}

type replicaCapture interface {
	Get(string) (*domain.Recording, error)
	SealArchiveContext(context.Context, string) error
}

func waitForReplicaSeal(ctx context.Context, manager replicaCapture, ticks <-chan time.Time) error {
	for {
		record, err := manager.Get(e2eReplicaRecordingID)
		if err != nil {
			return err
		}
		switch record.State {
		case domain.StateCompleted:
			// ENDLIST publishes completed before runWorker clears cancel
			// and run closes done. Only the seal gate confirms quiescence.
			// This fixture has one capture and no handover or other writer.
			err = manager.SealArchiveContext(ctx, e2eReplicaRecordingID)
			if err != acquire.ErrLifecycleConflict {
				return err
			}
		case domain.StateRecording:
		default:
			return fmt.Errorf("unexpected capture state %s", record.State)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticks:
		}
	}
}

// Run the production IPC handler inside the source peer process. The browser
// route cannot access a synthetic DEK or bypass the Engine's grant checks.
func startReplicaEngine(manager *acquire.Manager, catalog *archivecatalog.Store, store *replication.Store, identity *globalidentity.Store, owner *authority.Store, node *nodeidentity.Store) (*recorderengine.ManagerClient, func(), error) {
	gen := strings.Repeat("a", 32)
	engine, err := recorderengine.New(manager, &adapterhost.Host{}, gen, strings.Repeat("b", 32))
	if err != nil {
		return nil, nil, err
	}
	if err := engine.ConfigureArchiveCatalog(catalog); err != nil {
		return nil, nil, err
	}
	if err := engine.ConfigureArchiveReplication(store, identity, owner, node); err != nil {
		return nil, nil, err
	}
	var token [32]byte
	if _, err := rand.Read(token[:]); err != nil {
		return nil, nil, err
	}
	dir, err := os.MkdirTemp("/tmp", "ir-engine-")
	if err != nil {
		return nil, nil, err
	}
	socket := filepath.Join(dir, "engine.sock")
	ctx, cancel := context.WithCancel(context.Background())
	var done chan struct{}
	closeEngine := func() {
		cancel()
		if done != nil {
			<-done
		}
		stop, stopCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer stopCancel()
		_ = engine.Close(stop)
		_ = os.RemoveAll(dir)
	}
	success := false
	defer func() {
		if !success {
			closeEngine()
		}
	}()
	srv, err := runtimeipc.NewServer(socket, gen, token[:], engine)
	if err != nil {
		return nil, nil, err
	}
	client, err := runtimeipc.NewClient(socket, gen, token[:], 10*time.Second)
	if err != nil {
		return nil, nil, err
	}
	done = make(chan struct{})
	go func() { defer close(done); _ = srv.Serve(ctx) }()
	readyCtx, stop := context.WithTimeout(ctx, 5*time.Second)
	defer stop()
	for {
		var result recorderengine.ReadyResult
		if err := client.Call(readyCtx, recorderengine.OperationReady, nil, &result); err == nil && result.Ready {
			break
		}
		select {
		case <-done:
			return nil, nil, errors.New("replica engine exited")
		case <-readyCtx.Done():
			return nil, nil, readyCtx.Err()
		case <-time.After(10 * time.Millisecond):
		}
	}
	proxy, err := recorderengine.NewManagerClient(client)
	if err != nil {
		return nil, nil, err
	}
	success = true
	return proxy, closeEngine, nil
}

func newE2ECrossArchiveCatalog(root string, archive *e2eCrossArchiveService) (*archivecatalog.Store, error) {
	store, err := archivecatalog.Open(root)
	if err != nil {
		return nil, err
	}
	if err := store.Append(context.Background(), archive.archive.snapshot); err != nil {
		return nil, err
	}
	return store, nil
}
