package server

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/integrated-recorder/core/internal/archiveindex"
	"github.com/integrated-recorder/core/internal/archivesnapshot"
	"github.com/integrated-recorder/core/internal/authn"
	"github.com/integrated-recorder/core/internal/authority"
	"github.com/integrated-recorder/core/internal/cryptoarchive"
	"github.com/integrated-recorder/core/internal/discovery"
	"github.com/integrated-recorder/core/internal/globalidentity"
	"github.com/integrated-recorder/core/internal/identityprotocol"
	"github.com/integrated-recorder/core/internal/identitywitness"
	"github.com/integrated-recorder/core/internal/lease"
	"github.com/integrated-recorder/core/internal/management"
	"github.com/integrated-recorder/core/internal/nodeidentity"
	"github.com/integrated-recorder/core/internal/peerapi"
	"github.com/integrated-recorder/core/internal/peerprotocol"
	"github.com/integrated-recorder/core/internal/peertransport"
	"github.com/integrated-recorder/core/internal/replication"
)

// This is a command/data-channel fixture, not a WebRTC fixture. It keeps the
// authenticated Node session boundary explicit while exercising the actual
// peerapi command signatures, current-authority checks, replay journal,
// encrypted transfer, durable lease transitions, and HTTP handlers.
type replicaInboxMemoryLink struct {
	commands [2]chan []byte
	data     [2]chan []byte
}

type replicaInboxMemorySession struct {
	link      *replicaInboxMemoryLink
	side      int
	remote    authority.Principal
	sessionID string
}

func newReplicaInboxMemorySessions(localNodeID, sourceNodeID string) (*replicaInboxMemorySession, *replicaInboxMemorySession) {
	link := &replicaInboxMemoryLink{}
	for i := range 2 {
		link.commands[i] = make(chan []byte, 32)
		link.data[i] = make(chan []byte, 128)
	}
	const sessionID = "ps_" + "AAAAAAAAAAAAAAAAAAAAAA"
	return &replicaInboxMemorySession{link: link, side: 0, remote: authority.Principal{Kind: authority.PrincipalNode, ID: sourceNodeID}, sessionID: sessionID},
		&replicaInboxMemorySession{link: link, side: 1, remote: authority.Principal{Kind: authority.PrincipalNode, ID: localNodeID}, sessionID: sessionID}
}

func (s *replicaInboxMemorySession) Remote() authority.Principal { return s.remote }
func (s *replicaInboxMemorySession) SessionID() string           { return s.sessionID }
func (s *replicaInboxMemorySession) SendCommand(ctx context.Context, command peerprotocol.Command) error {
	raw, err := json.Marshal(command)
	if err != nil {
		return err
	}
	select {
	case s.link.commands[1-s.side] <- raw:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
func (s *replicaInboxMemorySession) Send(ctx context.Context, payload []byte) error {
	copyOfPayload := append([]byte(nil), payload...)
	select {
	case s.link.data[1-s.side] <- copyOfPayload:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
func (s *replicaInboxMemorySession) Receive(ctx context.Context) ([]byte, error) {
	select {
	case payload := <-s.link.data[s.side]:
		return append([]byte(nil), payload...), nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}
func (s *replicaInboxMemorySession) ReceiveAuthorizedCommand(ctx context.Context, resolve peerprotocol.IdentityResolver, authorizer peerprotocol.CommandAuthorizer,
	replay peertransport.PeerCommandReplayConsumer, localIdentityID, localNodeID string) (peerprotocol.Command, error) {
	select {
	case raw := <-s.link.commands[s.side]:
		command, err := peerprotocol.ParseCommand(raw)
		if err != nil {
			return peerprotocol.Command{}, err
		}
		now := time.Now().UTC()
		if err := peerprotocol.VerifyAndAuthorizeCommand(ctx, command, resolve, authorizer, now, s.sessionID, s.remote, localIdentityID, localNodeID); err != nil {
			return peerprotocol.Command{}, err
		}
		if err := replay.ConsumeCommand(command, resolve, now, s.sessionID, s.remote, localIdentityID, localNodeID); err != nil {
			return peerprotocol.Command{}, err
		}
		return command, nil
	case <-ctx.Done():
		return peerprotocol.Command{}, ctx.Err()
	}
}

type replicaInboxMemoryPeerManager struct {
	beforeImport func()
	localSession *replicaInboxMemorySession
	infos        []peerapi.SessionInfo
	lastErr      error
}

func (m *replicaInboxMemoryPeerManager) List() []peerapi.SessionInfo {
	return append([]peerapi.SessionInfo(nil), m.infos...)
}
func (m *replicaInboxMemoryPeerManager) Connect(context.Context, string, string) error { return nil }
func (m *replicaInboxMemoryPeerManager) Disconnect(string) error                       { return nil }
func (m *replicaInboxMemoryPeerManager) ListReplicaOffers(ctx context.Context, nodeID string, scope peerapi.RequestScope) ([]lease.PendingOffer, error) {
	if nodeID != m.infos[0].NodeID {
		return nil, peerapi.ErrPeerNotConnected
	}
	client, err := peerapi.NewScopedClient(m.localSession, peerapi.MaxPeerResponseBytes, scope)
	if err != nil {
		return nil, err
	}
	offers, err := client.ReplicaOffers(ctx)
	m.lastErr = err
	return offers, err
}
func (m *replicaInboxMemoryPeerManager) ImportReplicaFromPeer(ctx context.Context, sourceNodeID string, scope peerapi.RequestScope, leases *lease.Store,
	ciphertexts *replication.Store, acceptance peerapi.ReplicaAcceptanceSigner, checkpoint replication.ReplicaCheckpointSigner,
	archiveID, snapshotID, leaseID string) (peerapi.ReplicaImportResult, error) {
	if sourceNodeID != m.infos[0].NodeID {
		return peerapi.ReplicaImportResult{}, peerapi.ErrPeerNotConnected
	}
	if m.beforeImport != nil {
		m.beforeImport()
	}
	client, err := peerapi.NewScopedClient(m.localSession, peerapi.MaxPeerResponseBytes, scope)
	if err != nil {
		return peerapi.ReplicaImportResult{}, err
	}
	return client.ImportReplicaFromPeer(ctx, leases, ciphertexts, acceptance, checkpoint, archiveID, snapshotID, leaseID)
}

type replicaInboxAuthorityAdapter struct {
	store   *authority.Store
	resolve authority.AuthorityIdentityResolver
}

func (a replicaInboxAuthorityAdapter) Authorize(ctx context.Context, subjectID, archiveID, snapshotID, action string,
	actor authority.Principal, chain []authority.SignedGrant, now time.Time) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return a.store.AuthorizeChain(subjectID, chain, a.resolve, now, actor, archiveID, snapshotID, action)
}

type replicaInboxKeys map[string]ed25519.PublicKey

func (k replicaInboxKeys) VerifiedKey(_ context.Context, principal authority.Principal, _ time.Time) (ed25519.PublicKey, error) {
	key, ok := k[string(principal.Kind)+":"+principal.ID]
	if !ok {
		return nil, authority.ErrDenied
	}
	return append(ed25519.PublicKey(nil), key...), nil
}

type replicaInboxCanonicalObject struct {
	coordinate archiveindex.Coordinate
	data       []byte
}

func (s replicaInboxCanonicalObject) OpenCanonical(_ context.Context, coordinate archiveindex.Coordinate) (io.ReadCloser, error) {
	if coordinate != s.coordinate {
		return nil, replication.ErrObjectUnavailable
	}
	return io.NopCloser(bytes.NewReader(s.data)), nil
}

func TestReplicaInboxHTTPImportsCrossIdentityCiphertextThroughPeerAPI(t *testing.T) {
	ctx := t.Context()
	root := t.TempDir()
	now := time.Now().UTC().Truncate(time.Second)

	users, err := authn.Open(filepath.Join(root, "auth"))
	if err != nil {
		t.Fatal(err)
	}
	if err := users.Bootstrap("replica-owner", "replica-owner-password"); err != nil {
		t.Fatal(err)
	}
	webSession, err := users.LoginAs("replica-owner", "replica-owner-password")
	if err != nil {
		t.Fatal(err)
	}

	localIdentity, localRootKey, localIdentityID := replicaInboxCreateIdentity(t, filepath.Join(root, "local-identity"))
	sourceIdentity, sourceRootKey, sourceIdentityID := replicaInboxCreateIdentity(t, filepath.Join(root, "source-identity"))
	localNodeStore, localNode := replicaInboxCreateDelegatedNode(t, filepath.Join(root, "local-node"), localIdentity, localRootKey, now)
	sourceNodeStore, sourceNode := replicaInboxCreateDelegatedNode(t, filepath.Join(root, "source-node"), sourceIdentity, sourceRootKey, now)
	sourceState, err := authority.IdentityStateFromStore(sourceIdentity, now)
	if err != nil {
		t.Fatal(err)
	}
	resolve := authority.IdentityStateResolverFromStores(map[string]*globalidentity.Store{
		localIdentityID: localIdentity, sourceIdentityID: sourceIdentity,
	})
	registry, err := globalidentity.OpenHistoryRegistry(filepath.Join(root, "identity-registry"))
	if err != nil {
		t.Fatal(err)
	}
	sourceHistory, err := sourceIdentity.ExportHistory()
	if err != nil {
		t.Fatal(err)
	}
	if err := registry.Import(sourceHistory); err != nil {
		t.Fatal(err)
	}
	directoryOne, err := discovery.OpenDirectory(filepath.Join(root, "directory-one"))
	if err != nil {
		t.Fatal(err)
	}
	directoryTwo, err := discovery.OpenDirectory(filepath.Join(root, "directory-two"))
	if err != nil {
		t.Fatal(err)
	}
	if err := directoryOne.PublishIdentityHistory(sourceHistory); err != nil {
		t.Fatal(err)
	}
	if err := directoryTwo.PublishIdentityHistory(sourceHistory); err != nil {
		t.Fatal(err)
	}
	federation, err := discovery.NewFederationClient([]string{"https://directory-one.example", "https://directory-two.example"}, &http.Client{
		Transport: &serverHistoryFederationTransport{handlers: map[string]http.Handler{
			"directory-one.example": discovery.HTTPHandler(directoryOne), "directory-two.example": discovery.HTTPHandler(directoryTwo),
		}},
	})
	if err != nil {
		t.Fatal(err)
	}

	archiveSession, err := archiveindex.NewSessionIdentity("replica-inbox-integration", "hls", nil, "source-broadcast")
	if err != nil {
		t.Fatal(err)
	}
	inventory, err := archiveindex.NewInventory("replica-inbox-integration", archiveSession)
	if err != nil {
		t.Fatal(err)
	}
	archiveID, err := archivesnapshot.ArchiveIDForRecording(inventory.RecordingID)
	if err != nil {
		t.Fatal(err)
	}
	inventory.ArchiveID = archiveID
	canonical := []byte("cross-identity canonical segment bytes")
	digest := sha256.Sum256(canonical)
	coordinate := archiveindex.Coordinate{SessionID: inventory.Session.ID, TrackID: "main", SourceEpoch: 1, DiscontinuitySequence: 1, Sequence: 1, Kind: archiveindex.ObjectMedia}
	if _, err := archiveindex.ApplyClaim(&inventory, archiveindex.ClaimInput{
		Coordinate: coordinate, ClaimID: "replica-inbox-canonical", Source: archiveindex.ClaimLiveOrigin,
		AcquiredAt: now, PayloadPath: "private/segment.bin", Size: int64(len(canonical)), SHA256: hex.EncodeToString(digest[:]),
		Verification: archiveindex.VerificationVerified, Duration: 2.5,
	}); err != nil {
		t.Fatal(err)
	}
	snapshot, err := archivesnapshot.Build(inventory, 1, "")
	if err != nil {
		t.Fatal(err)
	}

	subject, err := authority.NewPersonOwnerSubject(sourceIdentityID, "1", now, bytes.NewReader(bytes.Repeat([]byte{0x41}, 16)))
	if err != nil {
		t.Fatal(err)
	}
	ownerStore, err := authority.Open(filepath.Join(root, "owner-authority"))
	if err != nil {
		t.Fatal(err)
	}
	create, err := authority.NewAuthorityEvent(subject.ID, "1", "", authority.AuthorityCreateSubject,
		authority.SubjectCreatePayload{Subject: subject, ArchiveIDs: []string{archiveID}}, sourceState, now)
	if err != nil {
		t.Fatal(err)
	}
	createSigned, err := authority.SignAuthorityEvent(create, sourceRootKey)
	if err != nil {
		t.Fatal(err)
	}
	if err := ownerStore.Apply(createSigned, resolve, now); err != nil {
		t.Fatal(err)
	}
	sourceGrant := replicaInboxIssueGrant(t, ownerStore, sourceRootKey, sourceState, subject, archiveID, sourceNode.NodeID, now, "source")
	targetGrant := replicaInboxIssueGrant(t, ownerStore, sourceRootKey, sourceState, subject, archiveID, localNode.NodeID, now, "target")

	// Model separate source/target OwnerSubject stores after authority-history
	// synchronization: each side independently replays the same signed events.
	targetOwnerStore, err := authority.Open(filepath.Join(root, "target-owner-authority"))
	if err != nil {
		t.Fatal(err)
	}
	authorityEvents, err := ownerStore.Export(subject.ID)
	if err != nil {
		t.Fatal(err)
	}
	for _, event := range authorityEvents {
		if err := targetOwnerStore.Apply(event, resolve, now); err != nil {
			t.Fatalf("replicate signed OwnerSubject history to target: %v", err)
		}
	}
	sourceAuthorizer := replicaInboxAuthorityAdapter{store: ownerStore, resolve: resolve}
	targetAuthorizer := lease.DurableAuthority{Store: targetOwnerStore, Resolve: resolve}
	keys := replicaInboxKeys{}
	for _, entry := range []struct {
		kind string
		id   string
		key  ed25519.PublicKey
	}{{"identity", localIdentityID, localRootKey.Public().(ed25519.PublicKey)}, {"identity", sourceIdentityID, sourceRootKey.Public().(ed25519.PublicKey)},
		{"node", localNode.NodeID, replicaInboxNodePublic(t, localNode)}, {"node", sourceNode.NodeID, replicaInboxNodePublic(t, sourceNode)}} {
		keys[entry.kind+":"+entry.id] = entry.key
	}
	leaseID := "rl_" + strings.Repeat("B", 22)
	sourceLeases, err := lease.Open(lease.Options{Root: filepath.Join(root, "source-leases"), Keys: keys, Authorizer: sourceAuthorizer})
	if err != nil {
		t.Fatal(err)
	}
	targetLeaseRoot := filepath.Join(root, "target-leases")
	targetLeases, err := lease.Open(lease.Options{Root: targetLeaseRoot, Keys: keys, Authorizer: targetAuthorizer, LocalProviderNodeID: localNode.NodeID})
	if err != nil {
		t.Fatal(err)
	}
	sourceCiphertexts, err := replication.Open(filepath.Join(root, "source-ciphertexts"))
	if err != nil {
		t.Fatal(err)
	}
	targetCiphertextRoot := filepath.Join(root, "target-ciphertexts")
	targetCiphertexts, err := replication.Open(targetCiphertextRoot)
	if err != nil {
		t.Fatal(err)
	}
	rawKey := make([]byte, 32)
	defer clear(rawKey)
	rand.Read(rawKey)
	dek, err := cryptoarchive.DEKFromBytes(rawKey)
	if err != nil {
		t.Fatal(err)
	}
	defer dek.Destroy()
	sourceAuth := replication.Authorization{SubjectID: subject.ID, Actor: authority.Principal{Kind: authority.PrincipalNode, ID: sourceNode.NodeID}, Chain: []authority.SignedGrant{sourceGrant}, Verifier: sourceAuthorizer}
	bundle, err := sourceCiphertexts.EncryptSnapshot(ctx, snapshot, replicaInboxCanonicalObject{coordinate: coordinate, data: canonical}, dek, 1, sourceAuth)
	if err != nil || len(bundle.Objects) != 1 {
		t.Fatalf("encrypt source snapshot: objects=%d err=%v", len(bundle.Objects), err)
	}
	if err := sourceCiphertexts.PersistArchiveDEK(snapshot, 1, rawKey, sourceNodeStore); err != nil {
		t.Fatal(err)
	}
	clear(rawKey)
	sourcePublic := sourceRootKey.Public().(ed25519.PublicKey)
	signerID, err := identityprotocol.KeyID(sourcePublic)
	if err != nil {
		t.Fatal(err)
	}
	recovery, err := cryptoarchive.WrapDEK(dek, archiveID, 1, sourceState.RecoveryEncryptionPublicKey, signerID, sourceRootKey)
	if err != nil {
		t.Fatal(err)
	}
	if err := sourceCiphertexts.PersistKeyEnvelope(snapshot, recovery, sourcePublic); err != nil {
		t.Fatal(err)
	}
	publicManifest, err := replication.PublicReplicaManifest(snapshot, bundle)
	if err != nil {
		t.Fatal(err)
	}
	manifestHash, err := replication.ReplicaManifestHash(snapshot, publicManifest)
	if err != nil {
		t.Fatal(err)
	}
	refs := bundle.CiphertextRefs()
	objects := make([]lease.EncryptedObject, 0, len(refs))
	var reserved int64
	for _, ref := range refs {
		size, parseErr := strconv.ParseInt(ref.CiphertextSize, 10, 64)
		if parseErr != nil {
			t.Fatal(parseErr)
		}
		reserved += size
		objects = append(objects, lease.EncryptedObject{ObjectID: ref.ObjectID, CiphertextSize: ref.CiphertextSize, CiphertextSHA256: ref.CiphertextSHA256})
	}
	offer, err := sourceNodeStore.SignReplicaOffer(lease.Offer{
		Version: lease.ProtocolVersion, LeaseID: leaseID, ArchiveID: archiveID, SnapshotID: snapshot.SnapshotID, KeyEpoch: "1",
		PlaintextManifestHash: snapshot.ContentHash, ReplicaManifestHash: manifestHash, EncryptedObjectSet: objects,
		ProviderNodeID: localNode.NodeID, OwnerSubjectID: subject.ID, ReservedBytes: strconv.FormatInt(reserved, 10),
		IssuedAt: now.Format(time.RFC3339), ExpiresAt: now.Add(30 * time.Minute).Format(time.RFC3339), RenewalPolicy: "manual",
	}, []authority.SignedGrant{sourceGrant})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := sourceLeases.IssueOffer(ctx, offer); err != nil {
		t.Fatalf("persist source offer: %v", err)
	}

	localPeerSession, sourcePeerSession := newReplicaInboxMemorySessions(localNode.NodeID, sourceNode.NodeID)
	sourceService := &peerapi.Service{Catalog: replicaInboxSnapshotCatalog{snapshot}, Ciphertexts: sourceCiphertexts, Leases: sourceLeases, Authorizer: sourceAuthorizer,
		Signer: sourceNodeStore, IdentityID: sourceIdentityID, NodeID: sourceNode.NodeID, Resolve: peerprotocol.IdentityResolver(resolve),
		Replay: nodeidentity.PeerCommandReplayConsumer{NodeStore: sourceNodeStore}}
	targetService := &peerapi.Service{Catalog: replicaInboxSnapshotCatalog{snapshot}, ReplicaSnapshots: targetCiphertexts, Ciphertexts: targetCiphertexts,
		Leases: targetLeases, Authorizer: targetAuthorizer, Signer: localNodeStore, IdentityID: localIdentityID, NodeID: localNode.NodeID,
		Resolve: peerprotocol.IdentityResolver(resolve), Replay: nodeidentity.PeerCommandReplayConsumer{NodeStore: localNodeStore}}
	serveCtx, stopServe := context.WithCancel(ctx)
	defer stopServe()
	serveErr := make(chan error, 2)
	go func() { serveErr <- sourceService.Serve(serveCtx, sourcePeerSession) }()
	go func() { serveErr <- targetService.Serve(serveCtx, localPeerSession) }()
	manager := &replicaInboxMemoryPeerManager{localSession: localPeerSession,
		infos: []peerapi.SessionInfo{{IdentityID: sourceIdentityID, NodeID: sourceNode.NodeID}}}

	products, err := management.Open(filepath.Join(root, "management"))
	if err != nil {
		t.Fatal(err)
	}
	handler := NewWithOptions(nil, nil, nil, Options{Auth: users, Management: products, GlobalIdentity: localIdentity, GlobalIdentityRegistry: registry, IdentityFederation: federation, IdentityWitness: allowServerIdentityWitness{},
		NodeIdentity: localNodeStore, OwnerAuthority: targetOwnerStore, PeerSessions: manager, ReplicaLeases: targetLeases, ReplicaCiphertexts: targetCiphertexts})
	query := "/api/peer-archives/" + sourceNode.NodeID + "/replica-offers?owner_subject_id=" + subject.ID + "&archive_id=" + archiveID
	inbox := httptest.NewRecorder()
	// Budget each HTTP request independently of key generation, fixture setup
	// and the other request. Both clients must cancel blocked peer receives.
	inboxCtx, inboxCancel := context.WithTimeout(ctx, 20*time.Second)
	handler.ServeHTTP(inbox, authenticatedIdentityRequest(http.MethodGet, "https://recorder.example.test"+query, "", webSession).WithContext(inboxCtx))
	inboxCancel()
	if inbox.Code != http.StatusOK || !strings.Contains(inbox.Body.String(), leaseID) {
		t.Fatalf("real cross-identity inbox status=%d peer_error=%v body=%s", inbox.Code, manager.lastErr, inbox.Body.String())
	}
	if _, err := targetLeases.Get(ctx, leaseID); err == nil {
		t.Fatal("listing an offer unexpectedly accepted or persisted a target lease")
	}
	targetGrantHash, err := authority.GrantHash(targetGrant.Grant)
	if err != nil {
		t.Fatal(err)
	}
	requestBody := `{"source_node_id":"` + sourceNode.NodeID + `","owner_subject_id":"` + subject.ID + `","grant_hash":"` + targetGrantHash +
		`","archive_id":"` + archiveID + `","snapshot_id":"` + snapshot.SnapshotID + `","lease_id":"` + leaseID + `"}`
	var listing replicaInboxResponse
	if err := json.Unmarshal(inbox.Body.Bytes(), &listing); err != nil || len(listing.Offers) != 1 {
		t.Fatalf("read preview: %v count=%d", err, len(listing.Offers))
	}
	withPreview := func(preview lease.PendingOffer) string {
		data, err := json.Marshal(preview)
		if err != nil {
			t.Fatal(err)
		}
		return strings.TrimSuffix(requestBody, "}") + `,"expected_offer":` + string(data) + "}"
	}
	altered := listing.Offers[0].PendingOffer
	altered.ObjectCount++
	rejected := httptest.NewRecorder()
	handler.ServeHTTP(rejected, authenticatedIdentityRequest(http.MethodPost, "https://recorder.example.test/api/replica-imports", withPreview(altered), webSession).WithContext(ctx))
	if _, err := targetLeases.Get(ctx, leaseID); rejected.Code != http.StatusBadGateway || !errors.Is(err, lease.ErrNotFound) {
		t.Fatalf("changed preview: response=%d target=%v", rejected.Code, err)
	}
	requestBody = withPreview(listing.Offers[0].PendingOffer)
	// Logout after the HTTP permission check, before the peer returns the signed offer.
	revoked, err := users.LoginAs("replica-owner", "replica-owner-password")
	if err != nil {
		t.Fatal(err)
	}
	manager.beforeImport = func() {
		if err := users.Logout(revoked.Token); err != nil {
			t.Fatal(err)
		}
	}
	interrupted := httptest.NewRecorder()
	handler.ServeHTTP(interrupted, authenticatedIdentityRequest(http.MethodPost, "https://recorder.example.test/api/replica-imports", requestBody, revoked).WithContext(ctx))
	manager.beforeImport = nil
	if pending, err := targetLeases.Get(ctx, leaseID); err != nil || pending.Status != lease.StatusOffered || pending.Acceptance.Signature != "" || interrupted.Code != http.StatusForbidden {
		t.Fatalf("consent after logout: http=%d status=%s receipt=%t read=%v", interrupted.Code, pending.Status, pending.Acceptance.Signature != "", err)
	}
	// A current source delegation cannot also stand in for the provider's
	// own grant, even with a valid local session and provider signature.
	offerHash, hashErr := lease.OfferHash(offer.Offer)
	if hashErr != nil {
		t.Fatal(hashErr)
	}
	receipt, err := localNodeStore.SignReplicaAcceptance(lease.Acceptance{
		Version: lease.ProtocolVersion, LeaseID: leaseID, OfferHash: offerHash,
		ProviderNodeID: localNode.NodeID, ReservedBytes: offer.Offer.ReservedBytes, AcceptedAt: now.Format(time.RFC3339),
	})
	if err != nil {
		t.Fatal(err)
	}
	_, denied := targetLeases.AcceptWithConsent(ctx, receipt, lease.ProviderConsent{
		Chain: []authority.SignedGrant{sourceGrant},
		Guard: func(commit func() error) error {
			return users.WithSessionPermission(webSession.Token, webSession.UserID, authn.PermissionRecordingExport, commit)
		},
	})
	if pending, err := targetLeases.Get(ctx, leaseID); !errors.Is(denied, lease.ErrDenied) || err != nil || pending.Status != lease.StatusOffered || pending.Acceptance.Signature != "" {
		t.Fatalf("receiver grant mismatch: denial=%v status=%s receipt=%t read=%v", denied, pending.Status, pending.Acceptance.Signature != "", err)
	}
	imported := httptest.NewRecorder()
	importedCtx, importedCancel := context.WithTimeout(ctx, 20*time.Second)
	handler.ServeHTTP(imported, authenticatedIdentityRequest(http.MethodPost, "https://recorder.example.test/api/replica-imports", requestBody, webSession).WithContext(importedCtx))
	importedCancel()
	if imported.Code != http.StatusOK || !strings.Contains(imported.Body.String(), `"objects":1`) {
		t.Fatalf("real cross-identity import status=%d body=%s", imported.Code, imported.Body.String())
	}
	active, err := targetLeases.Get(ctx, leaseID)
	if err != nil || active.Status != lease.StatusActive {
		t.Fatalf("target durable lease status=%q err=%v", active.Status, err)
	}
	sourceActive, err := sourceLeases.Get(ctx, leaseID)
	if err != nil || sourceActive.Status != lease.StatusActive || sourceActive.Acceptance.Signature == "" {
		t.Fatalf("source durable lease status=%q accepted=%t err=%v", sourceActive.Status, sourceActive.Acceptance.Signature != "", err)
	}
	storedSnapshot, err := targetCiphertexts.LoadSnapshot(archiveID, snapshot.SnapshotID)
	if err != nil || storedSnapshot.ContentHash != snapshot.ContentHash {
		t.Fatalf("target persisted snapshot hash=%q err=%v", storedSnapshot.ContentHash, err)
	}
	storedBundle, err := targetCiphertexts.LoadBundle(snapshot, 1)
	if err != nil || len(storedBundle.Objects) != 1 || storedBundle.Objects[0].CiphertextSHA256 != bundle.Objects[0].CiphertextSHA256 {
		t.Fatalf("target persisted ciphertext binding=%+v err=%v", storedBundle.Objects, err)
	}
	reopenedTargetLeases, err := lease.Open(lease.Options{Root: targetLeaseRoot, Keys: keys, Authorizer: targetAuthorizer, LocalProviderNodeID: localNode.NodeID})
	if err != nil {
		t.Fatalf("reopen target durable lease store: %v", err)
	}
	reopenedActive, err := reopenedTargetLeases.Get(ctx, leaseID)
	if err != nil || reopenedActive.Status != lease.StatusActive || reopenedActive.OfferHash != active.OfferHash {
		t.Fatalf("reopened target lease status=%q hash=%q err=%v", reopenedActive.Status, reopenedActive.OfferHash, err)
	}
	reopenedTargetCiphertexts, err := replication.Open(targetCiphertextRoot)
	if err != nil {
		t.Fatalf("reopen target durable ciphertext store: %v", err)
	}
	storedRecovery, err := reopenedTargetCiphertexts.LoadKeyEnvelope(snapshot, 1, recovery.RecipientKeyID)
	if err != nil || storedRecovery != recovery {
		t.Fatalf("reopened replica did not retain the exact signed owner recovery envelope: %v", err)
	}
	// A replica must not import the source's node-local key, even in sealed form.
	localKey, err := reopenedTargetCiphertexts.LoadArchiveDEK(archiveID, 1, localNodeStore)
	clear(localKey)
	if !errors.Is(err, replication.ErrObjectUnavailable) {
		t.Fatalf("expected no local archive DEK on replica: %v", err)
	}
	reopenedBundle, err := reopenedTargetCiphertexts.LoadBundle(snapshot, 1)
	if err != nil || len(reopenedBundle.Objects) != 1 || reopenedBundle.Objects[0].CiphertextSHA256 != bundle.Objects[0].CiphertextSHA256 {
		t.Fatalf("reopened ciphertext binding=%+v err=%v", reopenedBundle.Objects, err)
	}
	if err := ctx.Err(); err != nil {
		t.Fatal(err)
	}
	stopServe()
	for range 2 {
		select {
		case err := <-serveErr:
			if err != nil && err != context.Canceled {
				t.Fatalf("peer service stopped unexpectedly: %v", err)
			}
		case <-time.After(time.Second):
			t.Fatal("peer service did not stop")
		}
	}
	// Exercise the scheduler's witnessed publication separately from the
	// manual offer used for the peer exchange above.
	t.Run("automatic offer bound to planning head", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
		defer cancel()
		history, err := ownerStore.ExportFederatedHistory(subject.ID, resolve, now)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := federation.PublishOwnerAuthorityHistory(ctx, subject.ID, history); err != nil {
			t.Fatal(err)
		}
		current, err := ownerStore.Snapshot(subject.ID, resolve, now)
		if err != nil {
			t.Fatal(err)
		}
		clock := now
		witness := &publicationClockWitness{clock: &clock}
		federated := lease.FederatedAuthority{Store: ownerStore, Federation: federation, Witness: witness, Resolve: resolve}
		prepared, err := federated.PreparePublication(ctx, subject.ID, now)
		if err != nil {
			t.Fatal(err)
		}
		check := func(a lease.DurableAuthority, at time.Time) error {
			return a.Authorize(ctx, subject.ID, archiveID, snapshot.SnapshotID, "archive.replicate", sourceAuth.Actor, sourceAuth.Chain, at)
		}
		if !errors.Is(check(prepared, witness.observed.Add(-time.Nanosecond)), lease.ErrDenied) {
			t.Fatal("prepared preflight accepted time before witness observation")
		}
		if err := check(prepared, clock); err != nil {
			t.Fatalf("fresh prepared authority denied: %v", err)
		}
		expiry := witness.expires
		if err := check(lease.DurableAuthority{Store: ownerStore, Resolve: resolve}, expiry); err != nil {
			t.Fatalf("fixture grant must outlive witness: %v", err)
		}
		if !errors.Is(check(prepared, expiry), lease.ErrDenied) {
			t.Fatal("prepared preflight accepted expired witness")
		}
		planned, err := lease.Open(lease.Options{
			LocalProviderNodeID: sourceNode.NodeID,
			LockSourceEpoch: func(ctx context.Context, o lease.Offer) (func(), error) {
				return sourceCiphertexts.LockSourceEpoch(ctx, snapshot, o.KeyEpoch)
			},
			Root: filepath.Join(t.TempDir(), "leases"), Keys: keys, Now: func() time.Time { return clock },
			Authorizer: lease.FederatedAuthority{Store: ownerStore, Federation: federation, Witness: witness, Resolve: resolve},
		})
		if err != nil {
			t.Fatal(err)
		}
		place := func(items []lease.Lease, _ time.Time) error {
			if len(items) != 0 {
				return lease.ErrConflict
			}
			return nil
		}
		if _, err := planned.IssuePlannedOffer(ctx, offer, "stale", place); err == nil {
			t.Fatal("stale plan accepted")
		}
		// Advance only the fixture clock while placement holds the lease
		// lock. The witness expires, but the signed offer still has 29 minutes.
		reached := false
		if _, err := planned.IssuePlannedOffer(ctx, offer, current.HeadHash, func([]lease.Lease, time.Time) error {
			reached = true
			clock = clock.Add(time.Minute)
			return nil
		}); err == nil || !reached {
			t.Fatalf("expired observation reached=%t err=%v", reached, err)
		}
		if items, _, err := planned.Snapshot(ctx); err != nil || len(items) != 0 {
			t.Fatalf("rejected placement persisted: %d %v", len(items), err)
		}
		clock = now
		if _, err := planned.IssuePlannedOffer(ctx, offer, current.HeadHash, place); err != nil {
			t.Fatalf("witnessed placement: %v", err)
		}
		saved, err := planned.Get(ctx, leaseID)
		if err != nil || saved.Status != lease.StatusOffered {
			t.Fatalf("planned offer not durable: %v", err)
		}
		// A UI request can finish encryption just before a second publisher
		// commits a newer bundle for the same snapshot. Both signatures remain
		// valid, but neither a new placement nor a retry may use the old epoch.
		manual := offer.Offer
		manual.LeaseID = "rl_" + strings.Repeat("D", 22)
		signed, err := sourceNodeStore.SignReplicaOffer(manual, []authority.SignedGrant{sourceGrant})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := planned.IssueSourceOffer(ctx, signed, "stale"); !errors.Is(err, lease.ErrDenied) {
			t.Fatalf("manual offer with stale authority: %v", err)
		}
		if retry, err := planned.IssueSourceOffer(ctx, offer, current.HeadHash); err != nil || retry.Revision != saved.Revision {
			t.Fatalf("fresh manual replay: %v", err)
		}
		next, err := cryptoarchive.NewDEK()
		if err != nil {
			t.Fatal(err)
		}
		defer next.Destroy()
		if _, err := sourceCiphertexts.EncryptSnapshot(ctx, snapshot, replicaInboxCanonicalObject{coordinate: coordinate, data: canonical}, next, 2, sourceAuth); err != nil {
			t.Fatal(err)
		}
		if epoch, err := sourceCiphertexts.LatestBundleEpoch(snapshot); err != nil || epoch != 2 {
			t.Fatalf("new bundle epoch=%d err=%v", epoch, err)
		}
		for _, old := range []lease.SignedOffer{signed, offer} {
			if _, err := planned.IssueOffer(ctx, old); !errors.Is(err, lease.ErrDenied) {
				t.Fatalf("outbound offer via inbox: %v", err)
			}
			if _, err := planned.IssueSourceOffer(ctx, old, current.HeadHash); !errors.Is(err, lease.ErrDenied) {
				t.Fatalf("manual publication after epoch advance: %v", err)
			}
		}
		if items, _, err := planned.Snapshot(ctx); err != nil || len(items) != 1 || items[0].OfferHash != saved.OfferHash || items[0].Revision != saved.Revision {
			t.Fatalf("stale publication changed durable state: %d %v", len(items), err)
		}
	})
	t.Run("witness lifetime fences both renewal writes", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
		defer cancel()
		history, err := ownerStore.ExportFederatedHistory(subject.ID, resolve, now)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := federation.PublishOwnerAuthorityHistory(ctx, subject.ID, history); err != nil {
			t.Fatal(err)
		}
		accepted, err := time.Parse(time.RFC3339, sourceActive.Acceptance.Acceptance.AcceptedAt)
		if err != nil {
			t.Fatal(err)
		}
		clock := accepted.Add(time.Second)
		request, err := sourceNodeStore.SignReplicaRenewalRequest(lease.Renewal{
			Version: lease.ProtocolVersion, LeaseID: leaseID, OfferHash: sourceActive.OfferHash, OwnerSubjectID: subject.ID,
			IssuedAt: clock.Format(time.RFC3339), ExpiresAt: now.Add(45 * time.Minute).Format(time.RFC3339),
		}, []authority.SignedGrant{sourceGrant})
		if err != nil {
			t.Fatal(err)
		}
		witness := &publicationClockWitness{clock: &clock}
		delay := true
		auth := delayedPublication{lease.FederatedAuthority{Store: ownerStore, Federation: federation, Witness: witness, Resolve: resolve}, func() {
			if delay {
				clock = clock.Add(time.Minute)
			}
		}}
		open := func() *lease.Store {
			l, err := lease.Open(lease.Options{Root: filepath.Join(root, "source-leases"), Keys: keys, Now: func() time.Time { return clock }, Authorizer: auth})
			if err != nil {
				t.Fatal(err)
			}
			return l
		}
		assertState := func(want lease.Lease) {
			got, err := open().Get(ctx, leaseID)
			if err != nil || got.Revision != want.Revision || got.Status != want.Status || len(got.Renewals) != len(want.Renewals) {
				t.Fatalf("unexpected durable renewal state: %s revision %s %v", got.Status, got.Revision, err)
			}
		}
		before := witness.observed
		if _, err := open().BeginRenewal(ctx, request); err == nil || !witness.observed.After(before) || !clock.Equal(witness.observed.Add(time.Minute)) {
			t.Fatal("stale checkpoint published a request")
		}
		assertState(sourceActive)
		delay = false
		pending, err := open().BeginRenewal(ctx, request)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := targetLeases.BeginRenewal(ctx, request); err != nil {
			t.Fatal(err)
		}
		signed, err := localNodeStore.SignReplicaRenewalReceipt(request)
		if err != nil {
			t.Fatal(err)
		}
		delay = true
		before = witness.observed
		if _, err := open().CompleteRenewal(ctx, signed); err == nil || !witness.observed.After(before) || !clock.Equal(witness.observed.Add(time.Minute)) {
			t.Fatal("stale checkpoint published a receipt")
		}
		assertState(pending)
		delay = false
		renewed, err := open().CompleteRenewal(ctx, signed)
		if err != nil || renewed.Status != lease.StatusActive || len(renewed.Renewals) != 1 {
			t.Fatalf("fresh receipt: %s %v", renewed.Status, err)
		}
		assertState(renewed)
		provider, err := reopenedTargetLeases.CompleteRenewal(ctx, signed)
		if err != nil || provider.Status != lease.StatusActive || len(provider.Renewals) != 1 || provider.Renewals[0].ProviderSignature != renewed.Renewals[0].ProviderSignature {
			t.Fatalf("provider renewal did not converge: %s %v", provider.Status, err)
		}
	})
}

type replicaInboxSnapshotCatalog struct{ snapshot archivesnapshot.Snapshot }

func (c replicaInboxSnapshotCatalog) Head(context.Context, string) (archivesnapshot.Snapshot, error) {
	return c.snapshot, nil
}
func (c replicaInboxSnapshotCatalog) Snapshot(_ context.Context, archiveID, snapshotID string) (archivesnapshot.Snapshot, error) {
	if archiveID != c.snapshot.Content.ArchiveID || snapshotID != c.snapshot.SnapshotID {
		return archivesnapshot.Snapshot{}, peerapi.ErrInvalidRequest
	}
	return c.snapshot, nil
}

func replicaInboxCreateIdentity(t *testing.T, root string) (*globalidentity.Store, ed25519.PrivateKey, string) {
	t.Helper()
	identity, err := globalidentity.Open(root)
	if err != nil {
		t.Fatal(err)
	}
	private, genesis, signature, handle, credential, challenge, identityID := signedTestGenesis(t)
	if err := identity.CreateGenesis(genesis, signature, handle, credential, challenge); err != nil {
		t.Fatal(err)
	}
	return identity, private, identityID
}

func replicaInboxCreateDelegatedNode(t *testing.T, root string, identity *globalidentity.Store, rootKey ed25519.PrivateKey, now time.Time) (*nodeidentity.Store, nodeidentity.Info) {
	t.Helper()
	store, err := nodeidentity.Open(root)
	if err != nil {
		t.Fatal(err)
	}
	info, err := store.Create()
	if err != nil {
		t.Fatal(err)
	}
	state, initialized, err := identity.Snapshot()
	if err != nil || !initialized {
		t.Fatalf("read identity before node delegation: initialized=%t err=%v", initialized, err)
	}
	proof, err := store.BeginEnrollmentProof(state.IdentityID, state.HeadHash, now)
	if err != nil {
		t.Fatal(err)
	}
	event, signature := signedTestNodeDelegation(t, rootKey, proof, "1", now)
	if err := identity.ApplyNodeEvent(event, signature); err != nil {
		t.Fatal(err)
	}
	if err := store.ConsumeEnrollmentEvent(event, signature, now); err != nil {
		t.Fatal(err)
	}
	return store, info
}

func replicaInboxIssueGrant(t *testing.T, store *authority.Store, rootKey ed25519.PrivateKey, issuerState authority.IdentityState,
	subject authority.OwnerSubject, archiveID, audienceNode string, now time.Time, nonceSuffix string) authority.SignedGrant {
	t.Helper()
	keyID, err := identityprotocol.KeyID(rootKey.Public().(ed25519.PublicKey))
	if err != nil {
		t.Fatal(err)
	}
	nonceHash := sha256.Sum256([]byte("replica-inbox-" + nonceSuffix))
	grant, err := authority.SignGrant(authority.Grant{
		Version: authority.ProfileVersion, SubjectID: subject.ID,
		Issuer:   authority.Principal{Kind: authority.PrincipalIdentity, ID: subject.Controller.ID},
		Audience: authority.Principal{Kind: authority.PrincipalNode, ID: audienceNode}, ArchiveID: archiveID,
		Actions: []string{"archive.replicate"}, NotBefore: now.Add(-time.Minute).Format(time.RFC3339), ExpiresAt: now.Add(time.Hour).Format(time.RFC3339),
		DelegationDepth: "0", Nonce: base64.RawURLEncoding.EncodeToString(nonceHash[:]), PolicyEpoch: subject.PolicyEpoch, IssuerKeyID: keyID,
	}, rootKey)
	if err != nil {
		t.Fatal(err)
	}
	current, err := store.Snapshot(subject.ID, func(id, head string, at time.Time) (authority.IdentityState, error) {
		if id != issuerState.IdentityID || head != "" && head != issuerState.HeadHash || !issuerState.FreshUntil.After(at) {
			return authority.IdentityState{}, authority.ErrStaleIdentity
		}
		return issuerState, nil
	}, now)
	if err != nil {
		t.Fatal(err)
	}
	event, err := authority.NewAuthorityEvent(subject.ID, strconv.Itoa(len(current.Grants)+2), current.HeadHash, authority.AuthorityIssueGrant,
		authority.GrantIssuePayload{Chain: []authority.SignedGrant{grant}}, issuerState, now)
	if err != nil {
		t.Fatal(err)
	}
	signedEvent, err := authority.SignAuthorityEvent(event, rootKey)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Apply(signedEvent, func(id, head string, at time.Time) (authority.IdentityState, error) {
		if id != issuerState.IdentityID || head != "" && head != issuerState.HeadHash || !issuerState.FreshUntil.After(at) {
			return authority.IdentityState{}, authority.ErrStaleIdentity
		}
		return issuerState, nil
	}, now); err != nil {
		t.Fatal(err)
	}
	return grant
}

func replicaInboxNodePublic(t *testing.T, info nodeidentity.Info) ed25519.PublicKey {
	t.Helper()
	key, err := base64.RawURLEncoding.DecodeString(info.PublicKey)
	if err != nil || len(key) != ed25519.PublicKeySize {
		t.Fatalf("decode node public key: %v", err)
	}
	return ed25519.PublicKey(key)
}

// Advance the fixture clock through history replay to the actual witness
// observation. Keeping it at the preflight start simulates a clock rollback.
type publicationClockWitness struct {
	allowServerIdentityWitness
	clock             *time.Time
	observed, expires time.Time
}

func (w *publicationClockWitness) Lookup(ctx context.Context, kind identitywitness.SubjectKind, subject, sequence, head string, at time.Time) (identitywitness.Checkpoint, []identitywitness.Status, error) {
	cp, status, err := w.allowServerIdentityWitness.Lookup(ctx, kind, subject, sequence, head, at)
	if err == nil {
		w.expires, err = time.Parse(time.RFC3339, cp.ExpiresAt)
		w.observed, *w.clock = at, at
	}
	return cp, status, err
}

type delayedPublication struct {
	lease.FederatedAuthority
	after func()
}

func (a delayedPublication) PreparePublication(ctx context.Context, id string, at time.Time) (lease.DurableAuthority, error) {
	observed, err := a.FederatedAuthority.PreparePublication(ctx, id, at)
	if err == nil {
		a.after()
	}
	return observed, err
}

func TestReplicaConsentChecksBothIdentityWindowsAfterSessionLock(t *testing.T) {
	now := time.Now().UTC()
	later := now.Add(time.Minute)
	for _, tt := range []struct {
		name                 string
		check, local, source time.Time
		allow                bool
	}{
		{"current", now, later, later, true},
		{"clock rollback", now.Add(-time.Second), later, later, false},
		{"local expired", now, now, later, false},
		{"source expired", now, later, now, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			called := false
			err := commitFreshReplicaConsent(now, tt.check, tt.local, tt.source, func() error { called = true; return nil })
			if called != tt.allow || (err == nil) != tt.allow {
				t.Fatalf("commit=%t err=%v", called, err)
			}
		})
	}
}
