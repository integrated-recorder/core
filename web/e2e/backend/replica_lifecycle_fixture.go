package main

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"errors"
	"io"
	"log"
	"strconv"
	"time"

	"github.com/integrated-recorder/core/internal/acquire"
	"github.com/integrated-recorder/core/internal/adapterproto"
	"github.com/integrated-recorder/core/internal/archivecatalog"
	"github.com/integrated-recorder/core/internal/archiveindex"
	"github.com/integrated-recorder/core/internal/archivesnapshot"
	"github.com/integrated-recorder/core/internal/authority"
	"github.com/integrated-recorder/core/internal/cryptoarchive"
	"github.com/integrated-recorder/core/internal/discovery"
	"github.com/integrated-recorder/core/internal/domain"
	"github.com/integrated-recorder/core/internal/globalidentity"
	"github.com/integrated-recorder/core/internal/identitywitness"
	"github.com/integrated-recorder/core/internal/lease"
	"github.com/integrated-recorder/core/internal/nodeidentity"
	"github.com/integrated-recorder/core/internal/recorderengine"
	"github.com/integrated-recorder/core/internal/replication"
)

// Recording route identifiers use the same fixed-width hexadecimal contract
// as production IDs; keeping the fixture valid exercises the public route
// instead of bypassing its path validation.
const e2eReplicaRecordingID = "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee"

func newE2ECrossLeaseState(root string, identity *globalidentity.Store, registry *globalidentity.HistoryRegistry, owner *authority.Store, node *nodeidentity.Store, federation *discovery.FederationClient, witness identitywitness.FreshnessVerifier) (*lease.Store, *replication.Store, lease.Authorizer, authority.AuthorityIdentityResolver, error) {
	if identity == nil || registry == nil || owner == nil || node == nil || federation == nil || witness == nil {
		return nil, nil, nil, nil, errors.New("E2E replica lifecycle state is unavailable")
	}
	resolve := authority.IdentityStateResolverFromFederated(identity, authority.NewFederatedIdentityResolver(registry, federation, witness))
	authorizer := lease.FederatedAuthority{Store: owner, Federation: federation, Witness: witness, Resolve: resolve}
	nodeInfo, err := node.Info()
	if err != nil || nodeInfo.NodeID == "" {
		return nil, nil, nil, nil, errors.New("E2E replica Node identity is unavailable")
	}
	leases, err := lease.Open(lease.Options{Root: root + "/leases", Keys: lease.HistoryKeyResolver{Identity: identity, Registry: registry}, Authorizer: authorizer, LocalProviderNodeID: nodeInfo.NodeID, Diagnostic: func(stage string) {
		log.Printf("[replica-e2e] durable lease validation failed stage=%s", stage)
	}})
	if err != nil {
		return nil, nil, nil, nil, err
	}
	ciphertexts, err := replication.Open(root + "/ciphertexts")
	if err != nil {
		return nil, nil, nil, nil, err
	}
	return leases, ciphertexts, authorizer, resolve, nil
}

type e2eCrossCanonicalSource struct {
	objects map[archiveindex.Coordinate][]byte
}

func (s e2eCrossCanonicalSource) OpenCanonical(ctx context.Context, coordinate archiveindex.Coordinate) (io.ReadCloser, error) {
	if ctx == nil || ctx.Err() != nil {
		return nil, replication.ErrObjectUnavailable
	}
	data := s.objects[coordinate]
	if len(data) == 0 {
		return nil, replication.ErrObjectUnavailable
	}
	return io.NopCloser(bytes.NewReader(data)), nil
}

// e2eCrossRecordingManager exposes one immutable synthetic completed archive
// through the public source-offer route while retaining the real replication
// encryption, signature and durable-store implementation.
type e2eCrossRecordingManager struct {
	*acquire.Manager
	archive     *e2eCrossArchiveService
	ciphertexts *replication.Store
	identity    *globalidentity.Store
	authority   *authority.Store
	node        *nodeidentity.Store
	resolve     authority.AuthorityIdentityResolver
}

func (m *e2eCrossRecordingManager) Get(id string) (*domain.Recording, error) {
	if id == e2eReplicaRecordingID && m.archive != nil {
		stopped := time.Now().UTC()
		return &domain.Recording{FormatVersion: 1, ID: id, ArchiveID: e2eCrossArchiveID, Title: "Cross-node replica fixture", AdapterID: "e2e-fixture", State: domain.StateStopped, ArchiveSealed: true, CreatedAt: stopped, StartedAt: stopped.Add(-time.Minute), StoppedAt: &stopped}, nil
	}
	return m.Manager.Get(id)
}

func (m *e2eCrossRecordingManager) EncryptArchiveSnapshot(ctx context.Context, request recorderengine.EncryptArchiveSnapshotRequest) (replication.ReplicaManifest, error) {
	defer clear(request.DataKey)
	if ctx == nil || ctx.Err() != nil || request.RecordingID != e2eReplicaRecordingID || request.SubjectID == "" || request.KeyEpoch == 0 || len(request.DataKey) != 32 || m.archive == nil || m.ciphertexts == nil || m.identity == nil || m.authority == nil || m.node == nil || m.resolve == nil {
		return replication.ReplicaManifest{}, replication.ErrInvalid
	}
	snapshot := m.archive.archive.snapshot
	if request.SnapshotID != snapshot.SnapshotID || archivesnapshot.Verify(snapshot) != nil {
		return replication.ReplicaManifest{}, replication.ErrInvalid
	}
	local, initialized, err := m.identity.Snapshot()
	if err != nil || !initialized || local.Frozen {
		return replication.ReplicaManifest{}, replication.ErrUnauthorized
	}
	state, err := m.resolve(local.IdentityID, "", time.Now().UTC())
	if err != nil || state.Frozen {
		return replication.ReplicaManifest{}, replication.ErrUnauthorized
	}
	rootPublic := ed25519.PublicKey(state.CurrentKeys[authority.PrincipalIdentity+":"+local.IdentityID])
	if len(rootPublic) != ed25519.PublicKeySize || request.KeyEnvelope.ArchiveID != snapshot.Content.ArchiveID || request.KeyEnvelope.KeyEpoch != strconv.FormatUint(request.KeyEpoch, 10) {
		return replication.ReplicaManifest{}, cryptoarchive.ErrEnvelopeUnauthorized
	}
	if err := m.ciphertexts.PersistArchiveDEK(snapshot, request.KeyEpoch, request.DataKey, m.node); err != nil {
		return replication.ReplicaManifest{}, err
	}
	dek, err := cryptoarchive.DEKFromBytes(request.DataKey)
	if err != nil {
		return replication.ReplicaManifest{}, err
	}
	defer dek.Destroy()
	chain := append([]authority.SignedGrant(nil), request.GrantChain...)
	bundle, err := m.ciphertexts.EncryptSnapshot(ctx, snapshot, e2eCrossCanonicalSource{objects: m.archive.archive.canonical}, dek, request.KeyEpoch,
		replication.Authorization{SubjectID: request.SubjectID, Actor: authority.Principal{Kind: authority.PrincipalNode, ID: mustE2ENodeID(m.node)}, Chain: chain, Verifier: lease.DurableAuthority{Store: m.authority, Resolve: m.resolve}})
	if err != nil {
		return replication.ReplicaManifest{}, err
	}
	if err := m.ciphertexts.PersistKeyEnvelope(snapshot, request.KeyEnvelope, rootPublic); err != nil {
		return replication.ReplicaManifest{}, err
	}
	return replication.PublicReplicaManifest(snapshot, bundle)
}

func mustE2ENodeID(node *nodeidentity.Store) string {
	info, err := node.Info()
	if err != nil {
		return ""
	}
	return info.NodeID
}

// e2eCrossArchiveCatalog is the immutable source-side catalog used by the
// public archive identity and replica-offer routes.
type e2eCrossArchiveCatalog struct{ store *archivecatalog.Store }

func (c e2eCrossArchiveCatalog) Head(ctx context.Context, archiveID string) (archivesnapshot.Snapshot, error) {
	return c.store.Head(ctx, archiveID)
}

func (c e2eCrossArchiveCatalog) Snapshot(ctx context.Context, archiveID, snapshotID string) (archivesnapshot.Snapshot, error) {
	return c.store.Snapshot(ctx, archiveID, snapshotID)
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

var _ interface {
	StartResolved(context.Context, string, adapterproto.MediaSource, *adapterproto.ResourceRef, string, *adapterproto.AdapterProvenance) (*domain.Recording, error)
	StartResolvedWithID(context.Context, string, string, adapterproto.MediaSource, *adapterproto.ResourceRef, string, *adapterproto.AdapterProvenance) (*domain.Recording, error)
	Get(string) (*domain.Recording, error)
	List() []*domain.Recording
	ListForManagement(context.Context, int) ([]*domain.Recording, error)
	LifecycleSnapshot(context.Context, string) (acquire.LifecycleSnapshot, error)
	Stop(string) (*domain.Recording, error)
	CompleteRecording(context.Context, string) (*domain.Recording, error)
	SealArchiveContext(context.Context, string) error
	Delete(string) error
} = (*e2eCrossRecordingManager)(nil)
