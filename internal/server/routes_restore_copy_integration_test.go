package server

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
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
	"github.com/integrated-recorder/core/internal/replication"
)

// Reject only the final OwnerSubject refresh after the complete private
// copy has been staged. A fresh Global Identity alone must not suffice.
type restorePublicationWitness struct {
	allowServerIdentityWitness
	copiesDir string
	rejected  bool
	onStaged  func() error
}

func (w *restorePublicationWitness) VerifyFreshness(_ context.Context, kind identitywitness.SubjectKind, _, _, _ string, _ time.Time) error {
	if kind == identitywitness.OwnerSubject {
		entries, err := os.ReadDir(w.copiesDir)
		if err != nil {
			return err
		}
		for _, entry := range entries {
			if _, err := os.Stat(filepath.Join(w.copiesDir, entry.Name(), "copy.json")); err == nil {
				if w.onStaged != nil {
					return w.onStaged()
				}
				w.rejected = true
				return identitywitness.ErrQuorum
			}
		}
	}
	return nil
}

func (w *restorePublicationWitness) Lookup(ctx context.Context, kind identitywitness.SubjectKind, subject, sequence, head string, now time.Time) (identitywitness.Checkpoint, []identitywitness.Status, error) {
	if err := w.VerifyFreshness(ctx, kind, subject, sequence, head, now); err != nil {
		return identitywitness.Checkpoint{}, nil, err
	}
	return identitywitness.Checkpoint{SubjectKind: kind, SubjectID: subject, Sequence: sequence, HeadHash: head, ExpiresAt: now.Add(time.Minute).Format(time.RFC3339)}, nil, nil
}

type restoreRouteSource map[archiveindex.Coordinate][]byte

func (s restoreRouteSource) OpenCanonical(_ context.Context, coordinate archiveindex.Coordinate) (io.ReadCloser, error) {
	payload, ok := s[coordinate]
	if !ok {
		return nil, io.EOF
	}
	return io.NopCloser(bytes.NewReader(payload)), nil
}

type restoreRouteEncryptAuthorizer struct{}

func (restoreRouteEncryptAuthorizer) Authorize(_ context.Context, _, _, _, action string, _ authority.Principal, _ []authority.SignedGrant, _ time.Time) error {
	if action != "archive.replicate" {
		return authority.ErrDenied
	}
	return nil
}

func TestReplicaRestoreHTTPCreatesReadOnlyByteExactCopyBehindCurrentCapability(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	const archiveID = "arc_AAAAAAAAAAAAAAAAAAAAAA"
	payload := []byte("restored original segment bytes preserved exactly")
	session, err := archiveindex.NewSessionIdentity("restore-recording", "hls", nil, "restore-broadcast")
	if err != nil {
		t.Fatal(err)
	}
	inventory, err := archiveindex.NewInventory("restore-recording", session)
	if err != nil {
		t.Fatal(err)
	}
	inventory.ArchiveID = archiveID
	source := restoreRouteSource{}
	tracks := []string{"main", "second"}
	for index, track := range tracks {
		data := payload
		if index == 1 {
			data = []byte("second-track")
		}
		coordinate := archiveindex.Coordinate{SessionID: session.ID, TrackID: track, SourceEpoch: 1, DiscontinuitySequence: 1, Sequence: 1, Kind: archiveindex.ObjectMedia}
		source[coordinate] = data
		digest := sha256.Sum256(data)
		if _, err := archiveindex.ApplyClaim(&inventory, archiveindex.ClaimInput{
			Coordinate: coordinate, ClaimID: "restore-route-" + track, Source: archiveindex.ClaimLiveOrigin,
			AcquiredAt: time.Now().UTC(), PayloadPath: "recordings/source/" + track + ".ts", Size: int64(len(data)),
			SHA256: hex.EncodeToString(digest[:]), Verification: archiveindex.VerificationVerified, Duration: 2,
		}); err != nil {
			t.Fatal(err)
		}
	}
	snapshot, err := archivesnapshot.Build(inventory, 1, "")
	if err != nil {
		t.Fatal(err)
	}
	dataKey := bytes.Repeat([]byte{0x4c}, 32)
	dek, err := cryptoarchive.DEKFromBytes(dataKey)
	if err != nil {
		t.Fatal(err)
	}
	defer dek.Destroy()
	actor := authority.Principal{Kind: authority.PrincipalNode, ID: "nd_AAAAAAAAAAAAAAAAAAAAAA"}
	prepareReplica := func(t *testing.T) (*replication.Store, replication.Bundle) {
		t.Helper()
		cipherStore, err := replication.Open(filepath.Join(t.TempDir(), "ciphertext"))
		if err != nil {
			t.Fatal(err)
		}
		if err := cipherStore.PersistSnapshot(snapshot); err != nil {
			t.Fatalf("persist snapshot descriptor: %v", err)
		}
		bundle, err := cipherStore.EncryptSnapshot(ctx, snapshot, source, dek, 1, replication.Authorization{
			SubjectID: "os_AAAAAAAAAAAAAAAAAAAAAA", Actor: actor,
			Chain: []authority.SignedGrant{{Grant: authority.Grant{SubjectID: "os_AAAAAAAAAAAAAAAAAAAAAA"}}}, Verifier: restoreRouteEncryptAuthorizer{},
		})
		if err != nil {
			t.Fatalf("prepare locally imported ciphertext fixture: %v", err)
		}
		return cipherStore, bundle
	}
	cipherStore, bundle := prepareReplica(t)

	users, err := openRestoreTestAuth(t, root)
	if err != nil {
		t.Fatal(err)
	}
	login, err := users.LoginAs("restore-owner", "restore-owner-secure-password")
	if err != nil {
		t.Fatal(err)
	}
	identity, err := globalidentity.Open(filepath.Join(root, "identity"))
	if err != nil {
		t.Fatal(err)
	}
	rootKey, genesis, signature, handle, credential, challenge, identityID := signedTestGenesis(t)
	if err := identity.CreateGenesis(genesis, signature, handle, credential, challenge); err != nil {
		t.Fatal(err)
	}
	nodes, err := nodeidentity.Open(filepath.Join(root, "node"))
	if err != nil {
		t.Fatal(err)
	}
	localNode, err := nodes.Create()
	if err != nil {
		t.Fatal(err)
	}
	identityBefore, _, err := identity.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	proof, err := nodes.BeginEnrollmentProof(identityID, identityBefore.HeadHash, time.Now().UTC())
	if err != nil {
		t.Fatal(err)
	}
	delegation, delegationSignature := signedTestNodeDelegation(t, rootKey, proof, "1", time.Now().UTC())
	if err := identity.ApplyNodeEvent(delegation, delegationSignature); err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	identityState, err := authority.IdentityStateFromStore(identity, now)
	if err != nil {
		t.Fatal(err)
	}
	owners, err := authority.Open(filepath.Join(root, "owner-authority"))
	if err != nil {
		t.Fatal(err)
	}
	ownerSubject, err := authority.NewPersonOwnerSubject(identityID, "1", now, bytes.NewReader(bytes.Repeat([]byte{0x5a}, 16)))
	if err != nil {
		t.Fatal(err)
	}
	create, err := authority.NewAuthorityEvent(ownerSubject.ID, "1", "", authority.AuthorityCreateSubject,
		authority.SubjectCreatePayload{Subject: ownerSubject, ArchiveIDs: []string{archiveID}}, identityState, now)
	if err != nil {
		t.Fatal(err)
	}
	createSigned, err := authority.SignAuthorityEvent(create, rootKey)
	if err != nil {
		t.Fatal(err)
	}
	resolve := resolverForGlobalIdentity(identity)
	if err := owners.Apply(createSigned, resolve, now); err != nil {
		t.Fatal(err)
	}
	rootKeyID, err := identityprotocol.KeyID(rootKey.Public().(ed25519.PublicKey))
	if err != nil {
		t.Fatal(err)
	}
	nonce := sha256.Sum256([]byte("restore route capability"))
	grant := authority.Grant{
		Version: authority.ProfileVersion, SubjectID: ownerSubject.ID,
		Issuer:    authority.Principal{Kind: authority.PrincipalIdentity, ID: identityID},
		Audience:  authority.Principal{Kind: authority.PrincipalNode, ID: localNode.NodeID},
		ArchiveID: archiveID, Actions: []string{"archive.delete", "archive.restore"},
		NotBefore: now.Add(-time.Minute).Format(time.RFC3339), ExpiresAt: now.Add(time.Hour).Format(time.RFC3339),
		DelegationDepth: "0", Nonce: base64.RawURLEncoding.EncodeToString(nonce[:]), PolicyEpoch: ownerSubject.PolicyEpoch, IssuerKeyID: rootKeyID,
	}
	signedGrant, err := authority.SignGrant(grant, rootKey)
	if err != nil {
		t.Fatal(err)
	}
	ownerState, err := owners.Snapshot(ownerSubject.ID, resolve, now)
	if err != nil {
		t.Fatal(err)
	}
	grantEvent, err := authority.NewAuthorityEvent(ownerSubject.ID, "2", ownerState.HeadHash, authority.AuthorityIssueGrant,
		authority.GrantIssuePayload{Chain: []authority.SignedGrant{signedGrant}}, identityState, now)
	if err != nil {
		t.Fatal(err)
	}
	grantEventSigned, err := authority.SignAuthorityEvent(grantEvent, rootKey)
	if err != nil {
		t.Fatal(err)
	}
	if err := owners.Apply(grantEventSigned, resolve, now); err != nil {
		t.Fatal(err)
	}
	grantHash, err := authority.GrantHash(grant)
	if err != nil {
		t.Fatal(err)
	}
	recordingsRoot := filepath.Join(root, "recordings")
	if err := os.MkdirAll(recordingsRoot, 0700); err != nil {
		t.Fatal(err)
	}
	restoreCopies, err := replication.OpenRestoreCopyStore(filepath.Join(recordingsRoot, ".ir-restored-copies"))
	if err != nil {
		t.Fatal(err)
	}
	products, err := management.Open(filepath.Join(root, "management"))
	if err != nil {
		t.Fatal(err)
	}
	handler := NewWithOptions(nil, nil, nil, Options{
		Auth: users, Management: products, GlobalIdentity: identity, OwnerAuthority: owners, NodeIdentity: nodes,
		ReplicaLeases:      replicaLeaseSnapshotFixture{tombstones: []lease.TombstoneRecord{{Signed: lease.SignedTombstone{Tombstone: lease.Tombstone{ArchiveID: archiveID}}}}},
		ReplicaCiphertexts: cipherStore, RestoreCopies: restoreCopies,
	})
	body, err := json.Marshal(map[string]any{
		"owner_subject_id": ownerSubject.ID, "grant_hash": grantHash, "archive_id": archiveID,
		"snapshot_id": snapshot.SnapshotID, "key_epoch": "1", "data_key": base64.RawURLEncoding.EncodeToString(dataKey),
		"confirm_plaintext_restore": true,
	})
	if err != nil {
		t.Fatal(err)
	}
	leases := handler.replicaLeases
	handler.replicaLeases = replicaLeaseSnapshotFixture{}
	unavailable := httptest.NewRecorder()
	handler.ServeHTTP(unavailable, authenticatedIdentityRequest(http.MethodPost, "https://recorder.example.com/api/replica-restores", string(body), login))
	copiesBefore, listErr := restoreCopies.List(context.Background())
	if unavailable.Code != http.StatusServiceUnavailable || listErr != nil || len(copiesBefore) != 0 {
		t.Fatalf("restore without distributed freshness: status=%d copies=%d listErr=%v", unavailable.Code, len(copiesBefore), listErr)
	}
	transport := &serverAuthorityDirectoryTransport{handlers: map[string]http.Handler{}, failures: map[string]bool{}}
	for _, host := range []string{"one.example", "two.example"} {
		directory, err := discovery.OpenDirectory(filepath.Join(t.TempDir(), host))
		if err != nil {
			t.Fatal(err)
		}
		transport.handlers[host] = discovery.HTTPHandler(directory)
	}
	federation, err := discovery.NewFederationClient([]string{"https://one.example", "https://two.example"}, &http.Client{Transport: transport})
	if err != nil {
		t.Fatal(err)
	}
	history, err := owners.ExportFederatedHistory(ownerSubject.ID, resolve, now)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := federation.PublishOwnerAuthorityHistory(context.Background(), ownerSubject.ID, history); err != nil {
		t.Fatal(err)
	}
	registry, err := globalidentity.OpenHistoryRegistry(filepath.Join(root, "registry"))
	if err != nil {
		t.Fatal(err)
	}
	handler.identityFederation = federation
	handler.identityWitness = allowServerIdentityWitness{}
	handler.federatedIdentityResolver = authority.NewFederatedIdentityResolver(registry, federation, handler.identityWitness)
	capabilities := httptest.NewRecorder()
	handler.ServeHTTP(capabilities, authenticatedIdentityRequest(http.MethodGet, "https://recorder.example.com/api/peer-archives/capabilities", "", login))
	var available peerArchiveCapabilitiesResponse
	if capabilities.Code != http.StatusOK || json.Unmarshal(capabilities.Body.Bytes(), &available) != nil || len(available.RestoreCapabilities) != 1 || available.RestoreCapabilities[0].GrantHash != grantHash {
		t.Fatalf("restore capability was not advertised with full trust configuration: %d", capabilities.Code)
	}
	checkBody, err := json.Marshal(map[string]any{
		"owner_subject_id": ownerSubject.ID, "grant_hash": grantHash, "archive_id": archiveID,
		"snapshot_id": snapshot.SnapshotID, "key_epoch": "1", "confirm_plaintext_restore": true,
	})
	if err != nil {
		t.Fatal(err)
	}
	preflight := func(payload []byte, want int) {
		t.Helper()
		reply := httptest.NewRecorder()
		handler.ServeHTTP(reply, authenticatedIdentityRequest(http.MethodPost, "https://recorder.example.com/api/replica-restores/preflight", string(payload), login))
		if reply.Code != want || reply.Header().Get("Cache-Control") != "private, no-store" || strings.Contains(reply.Body.String(), base64.RawURLEncoding.EncodeToString(dataKey)) {
			t.Fatalf("preflight status=%d want=%d or unsafe response", reply.Code, want)
		}
		if want == http.StatusOK {
			var got map[string]string
			if json.Unmarshal(reply.Body.Bytes(), &got) != nil || len(got) != 3 || got["local_node_id"] != available.LocalNodeID || got["snapshot_id"] != snapshot.SnapshotID || got["key_epoch"] != "1" {
				t.Fatal("incorrect preflight scope")
			}
		}
	}
	preflight(body, http.StatusBadRequest)
	handler.replicaLeases = leases
	preflight(checkBody, http.StatusConflict)
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, authenticatedIdentityRequest(http.MethodPost, "https://recorder.example.com/api/replica-restores", string(body), login))
	if response.Code != http.StatusConflict || !strings.Contains(response.Body.String(), "replica_restore_tombstoned") {
		t.Fatalf("tombstoned restore status=%d body=%s", response.Code, response.Body.String())
	}
	if copies, err := restoreCopies.List(context.Background()); err != nil || len(copies) != 0 {
		t.Fatalf("tombstoned request created plaintext copy: copies=%d err=%v", len(copies), err)
	}
	handler.replicaLeases = replicaLeaseSnapshotFixture{}
	witness := &restorePublicationWitness{copiesDir: filepath.Join(recordingsRoot, ".ir-restored-copies", "copies")}
	handler.identityWitness = struct {
		identitywitness.FreshnessVerifier
	}{handler.identityWitness}
	preflight(checkBody, http.StatusForbidden)
	// A freshness-only verifier cannot supply the validity bound needed
	// across the publication locks, even if it reports a fresh history.
	response = httptest.NewRecorder()
	handler.ServeHTTP(response, authenticatedIdentityRequest(http.MethodPost, "https://recorder.example.com/api/replica-restores", string(body), login))
	if files, err := os.ReadDir(witness.copiesDir); err != nil || len(files) != 0 || response.Code != http.StatusForbidden {
		t.Fatalf("missing publication deadline: status=%d files=%d err=%v", response.Code, len(files), err)
	}
	handler.identityWitness = witness
	response = httptest.NewRecorder()
	handler.ServeHTTP(response, authenticatedIdentityRequest(http.MethodPost, "https://recorder.example.com/api/replica-restores", string(body), login))
	if !witness.rejected || response.Code != http.StatusForbidden || !strings.Contains(response.Body.String(), "replica_restore_denied") {
		t.Fatalf("late witness failure: rejected=%t status=%d", witness.rejected, response.Code)
	}
	if entries, err := os.ReadDir(witness.copiesDir); err != nil || len(entries) != 0 {
		t.Fatalf("plaintext after witness failure: entries=%d err=%v", len(entries), err)
	}
	t.Run("local node revoked after staging before publication", func(t *testing.T) {
		local, err := globalidentity.Open(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		if err := local.CreateGenesis(genesis, signature, handle, credential, challenge); err != nil {
			t.Fatal(err)
		}
		if err := local.ApplyNodeEvent(delegation, delegationSignature); err != nil {
			t.Fatal(err)
		}
		revoke, sig := signedTestNodeRevocation(t, rootKey, identityID, "2", identityState.HeadHash, localNode.NodeID, now.Add(time.Second))
		handler.globalIdentity = local
		defer func() { handler.globalIdentity = identity; witness.onStaged = nil }()
		revoked := false
		witness.onStaged = func() error {
			if !revoked {
				if err := local.ApplyNodeEvent(revoke, sig); err != nil {
					return err
				}
				revoked = true
			}
			return nil
		}
		reply := httptest.NewRecorder()
		handler.ServeHTTP(reply, authenticatedIdentityRequest(http.MethodPost, "https://recorder.example.com/api/replica-restores", string(body), login))
		if files, err := os.ReadDir(witness.copiesDir); !revoked || err != nil || len(files) != 0 || reply.Code != http.StatusForbidden {
			t.Fatalf("local node revoked=%t status=%d copies=%d err=%v", revoked, reply.Code, len(files), err)
		}
	})
	t.Run("signed tombstone commits after staging before publication", func(t *testing.T) {
		options := lease.Options{
			Root: filepath.Join(t.TempDir(), "leases"), Keys: replicaTombstoneKeys{identityID: identityID, resolve: resolve},
			Authorizer: lease.DurableAuthority{Store: owners, Resolve: resolve},
		}
		reader, err := lease.Open(options)
		if err != nil {
			t.Fatal(err)
		}
		writer, err := lease.Open(options)
		if err != nil {
			t.Fatal(err)
		}
		isolated, _ := prepareReplica(t)
		handler.replicaCiphertexts = isolated
		defer func() { handler.replicaCiphertexts = cipherStore }()
		var erased replication.ReplicaErasure
		previous := handler.replicaLeases
		handler.replicaLeases = reader
		defer func() { handler.replicaLeases = previous; witness.onStaged = nil }()
		witness.onStaged = func() error {
			decision, err := writer.CreateTombstone(context.Background(), ownerSubject.ID, archiveID, "owner_requested", time.Now().UTC(),
				func(decision lease.Tombstone) (lease.SignedTombstone, error) {
					return nodes.SignReplicaTombstone(decision, []authority.SignedGrant{signedGrant})
				})
			if err == nil && erased.CiphertextRemoved == 0 {
				cleanup, cancel := context.WithTimeout(ctx, 5*time.Second)
				defer cancel()
				erased, err = isolated.EraseTombstonedArchive(cleanup, archiveID, decision.Hash, writer)
			}
			return err
		}
		reply := httptest.NewRecorder()
		handler.ServeHTTP(reply, authenticatedIdentityRequest(http.MethodPost, "https://recorder.example.com/api/replica-restores", string(body), login))
		if erased.CiphertextRemoved != 2 || erased.BundleFilesRemoved != 1 {
			t.Fatalf("replica cleanup did not complete during staging: objects=%d bundles=%d", erased.CiphertextRemoved, erased.BundleFilesRemoved)
		}
		reopened, err := lease.Open(options)
		if err != nil {
			t.Fatal(err)
		}
		_, decisions, err := reopened.Snapshot(context.Background())
		if err != nil || len(decisions) != 1 || decisions[0].Signed.Tombstone.ArchiveID != archiveID {
			t.Fatalf("durable tombstone missing: count=%d err=%v", len(decisions), err)
		}
		files, err := os.ReadDir(witness.copiesDir)
		if reply.Code != http.StatusConflict || !strings.Contains(reply.Body.String(), "replica_restore_tombstoned") || err != nil || len(files) != 0 {
			t.Fatalf("late tombstone: status=%d files=%d err=%v", reply.Code, len(files), err)
		}
	})
	// Keep the success case independent. Replay the same signed history in
	// another target store, then mutate through a second handle at the final
	// freshness check. The remote directories still serve the older head.
	for _, operation := range []string{authority.AuthorityRevokeGrant, authority.AuthorityTransfer} {
		t.Run(operation+" after plaintext staging", func(t *testing.T) {
			dir := t.TempDir()
			target, err := authority.Open(dir)
			if err != nil {
				t.Fatal(err)
			}
			for _, event := range []authority.SignedAuthorityEvent{createSigned, grantEventSigned} {
				if err := target.Apply(event, resolve, now); err != nil {
					t.Fatal(err)
				}
			}
			writer, err := authority.Open(dir)
			if err != nil {
				t.Fatal(err)
			}
			head, err := writer.Snapshot(ownerSubject.ID, resolve, now)
			if err != nil {
				t.Fatal(err)
			}
			var payload any = authority.GrantRevokePayload{GrantHash: grantHash}
			writeResolve := resolve
			var recipient authority.Principal
			if operation == authority.AuthorityTransfer {
				key, genesis, signature, handle, credential, challenge, id := signedTestGenesis(t)
				recipientStore, err := globalidentity.Open(filepath.Join(t.TempDir(), "recipient"))
				if err != nil {
					t.Fatal(err)
				}
				if err := recipientStore.CreateGenesis(genesis, signature, handle, credential, challenge); err != nil {
					t.Fatal(err)
				}
				recipientResolve := resolverForGlobalIdentity(recipientStore)
				writeResolve = func(candidate, hash string, at time.Time) (authority.IdentityState, error) {
					if candidate == id {
						return recipientResolve(candidate, hash, at)
					}
					return resolve(candidate, hash, at)
				}
				at := time.Now().UTC()
				recipientState, err := recipientResolve(id, "", at)
				if err != nil {
					t.Fatal(err)
				}
				recipient = authority.Principal{Kind: authority.PrincipalIdentity, ID: id}
				offer, err := authority.NewTransferOffer(authority.VerificationContext{Subject: ownerSubject, SubjectPolicyEpoch: "1", Identity: identityState, Now: at}, recipient, at.Add(time.Hour), nil)
				if err != nil {
					t.Fatal(err)
				}
				offer, err = authority.BindRecipientHead(offer, recipientState, at)
				if err != nil {
					t.Fatal(err)
				}
				signed, err := authority.SignTransferOffer(offer, rootKey)
				if err != nil {
					t.Fatal(err)
				}
				accepted, err := authority.AcceptTransferOffer(signed, key)
				if err != nil {
					t.Fatal(err)
				}
				payload = authority.TransferPayload{Accepted: accepted}
			}
			event, err := authority.NewAuthorityEvent(ownerSubject.ID, "3", head.HeadHash, operation, payload, identityState, time.Now().UTC())
			if err != nil {
				t.Fatal(err)
			}
			decision, err := authority.SignAuthorityEvent(event, rootKey)
			if err != nil {
				t.Fatal(err)
			}
			handler.ownerAuthority = target
			defer func() { handler.ownerAuthority = owners; witness.onStaged = nil }()
			committed := false
			witness.onStaged = func() error {
				if !committed {
					if err := writer.Apply(decision, writeResolve, time.Now().UTC()); err != nil {
						return err
					}
					committed = true
				}
				return nil
			}
			reply := httptest.NewRecorder()
			handler.ServeHTTP(reply, authenticatedIdentityRequest(http.MethodPost, "https://recorder.example.com/api/replica-restores", string(body), login))
			files, err := os.ReadDir(witness.copiesDir)
			if !committed || reply.Code != http.StatusForbidden || err != nil || len(files) != 0 {
				t.Fatalf("authority change committed=%t status=%d entries=%d err=%v", committed, reply.Code, len(files), err)
			}
			if operation == authority.AuthorityTransfer {
				latest, err := target.Snapshot(ownerSubject.ID, writeResolve, time.Now().UTC())
				_, pending := latest.RekeyRequiredArchives[archiveID]
				if err != nil || latest.Subject.Controller != recipient || !pending || len(latest.Grants) != 0 {
					t.Fatalf("transfer not preserved: pending=%t grants=%d err=%v", pending, len(latest.Grants), err)
				}
				return
			}
			if err := target.AuthorizeChain(ownerSubject.ID, []authority.SignedGrant{signedGrant}, resolve, time.Now().UTC(), grant.Audience, archiveID, snapshot.SnapshotID, "archive.restore"); !errors.Is(err, authority.ErrRevoked) {
				t.Fatalf("stale directory erased revocation: %v", err)
			}
		})
	}
	// End this separate session after plaintext staging, before publication.
	revoked, err := users.LoginAs("restore-owner", "restore-owner-secure-password")
	if err != nil {
		t.Fatal(err)
	}
	otherProcess, err := authn.Open(filepath.Join(root, "auth"))
	if err != nil {
		t.Fatal(err)
	}
	loggedOut := false
	witness.onStaged = func() error {
		if err := otherProcess.Logout(revoked.Token); err != nil {
			return err
		}
		loggedOut = true
		return nil
	}
	response = httptest.NewRecorder()
	handler.ServeHTTP(response, authenticatedIdentityRequest(http.MethodPost, "https://recorder.example.com/api/replica-restores", string(body), revoked))
	entries, listErr := os.ReadDir(witness.copiesDir)
	if !loggedOut || response.Code != http.StatusForbidden || listErr != nil || len(entries) != 0 {
		t.Fatalf("post-staging logout: loggedOut=%t status=%d entries=%d err=%v", loggedOut, response.Code, len(entries), listErr)
	}
	role, err := users.CreateCustomRole("restore exporter", []authn.Permission{authn.PermissionRecordingRead, authn.PermissionRecordingExport})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := users.CreateUserWithRolesAs(login.UserID, "exporter", "replica-exporter-passphrase", []string{role.ID}); err != nil {
		t.Fatal(err)
	}
	exporter, err := users.LoginAs("exporter", "replica-exporter-passphrase")
	if err != nil {
		t.Fatal(err)
	}
	permissionRemoved := false
	witness.onStaged = func() error {
		_, err := otherProcess.UpdateCustomRole(role.ID, role.Name, []authn.Permission{authn.PermissionRecordingRead})
		permissionRemoved = err == nil
		return err
	}
	response = httptest.NewRecorder()
	handler.ServeHTTP(response, authenticatedIdentityRequest(http.MethodPost, "https://recorder.example.com/api/replica-restores", string(body), exporter))
	entries, listErr = os.ReadDir(witness.copiesDir)
	if !permissionRemoved || response.Code != http.StatusForbidden || listErr != nil || len(entries) != 0 {
		t.Fatalf("post-staging role change: removed=%t status=%d entries=%d err=%v", permissionRemoved, response.Code, len(entries), listErr)
	}
	handler.identityWitness = &restorePublicationWitness{copiesDir: witness.copiesDir, onStaged: func() error { return nil }}
	preflight(checkBody, http.StatusOK)
	if copies, err := restoreCopies.List(context.Background()); err != nil || len(copies) != 0 {
		t.Fatal("preflight must not publish a copy")
	}
	response = httptest.NewRecorder()
	handler.ServeHTTP(response, authenticatedIdentityRequest(http.MethodPost, "https://recorder.example.com/api/replica-restores", string(body), login))
	if response.Code != http.StatusOK {
		t.Fatalf("restore status=%d body=%s", response.Code, response.Body.String())
	}
	var restored replicaRestoreResponse
	if err := json.Unmarshal(response.Body.Bytes(), &restored); err != nil {
		t.Fatal(err)
	}
	if restored.ArchiveID != archiveID || restored.SnapshotID != snapshot.SnapshotID || !restored.ReadOnly || restored.RecordingID == "" || restored.PlaylistURL == "" {
		t.Fatalf("unexpected restored copy response: %+v", restored)
	}
	playlist := httptest.NewRecorder()
	handler.ServeHTTP(playlist, authenticatedIdentityRequest(http.MethodGet, "https://recorder.example.com"+restored.PlaylistURL, "", login))
	if playlist.Code != http.StatusOK || !bytes.Contains(playlist.Body.Bytes(), []byte("playlists/track-001.m3u8")) {
		t.Fatalf("restored master playlist status=%d body=%s", playlist.Code, playlist.Body.String())
	}
	list := httptest.NewRecorder()
	for query, want := range map[string]int{"?after=" + restored.RecordingID: 200, "?after=../": 400, "?after=" + restored.RecordingID + "&after=x": 400, "?after=": 400} {
		page := httptest.NewRecorder()
		handler.ServeHTTP(page, authenticatedIdentityRequest(http.MethodGet, "https://recorder.example.com/api/restored-archives"+query, "", login))
		if page.Code != want || bytes.Contains(page.Body.Bytes(), []byte(restored.RecordingID)) {
			t.Fatalf("cursor %q status=%d", query, page.Code)
		}
	}
	handler.ServeHTTP(list, authenticatedIdentityRequest(http.MethodGet, "https://recorder.example.com/api/restored-archives", "", login))
	if list.Code != http.StatusOK || !bytes.Contains(list.Body.Bytes(), []byte(restored.RecordingID)) || bytes.Contains(list.Body.Bytes(), []byte("data_key")) {
		t.Fatalf("restored copy list status=%d body=%s", list.Code, list.Body.String())
	}
	if len(bundle.Objects) != 2 {
		t.Fatalf("fixture bundle object count=%d", len(bundle.Objects))
	}
	for index, binding := range bundle.Objects {
		want, ok := source[binding.Coordinate]
		if !ok || binding.Coordinate.TrackID != tracks[index] {
			t.Fatal("unexpected snapshot track order")
		}
		relative := fmt.Sprintf("playlists/track-%03d.m3u8", index+1)
		if !strings.Contains(playlist.Body.String(), relative) {
			t.Fatal("track missing")
		}
		recBase := "https://recorder.example.com/api/restored-archives/" + restored.RecordingID + "/play/"
		pl := httptest.NewRecorder()
		handler.ServeHTTP(pl, authenticatedIdentityRequest(http.MethodGet, recBase+relative, "", login))
		if pl.Code != 200 || !strings.Contains(pl.Body.String(), "../objects/"+binding.ObjectID+".payload") || strings.Count(pl.Body.String(), "#EXTINF:") != 1 {
			t.Fatal("track binding mismatch")
		}
		asset := httptest.NewRecorder()
		handler.ServeHTTP(asset, authenticatedIdentityRequest(http.MethodGet, recBase+"objects/"+binding.ObjectID+".payload", "", login))
		if asset.Code != 200 || !bytes.Equal(asset.Body.Bytes(), want) {
			t.Fatal("unexpected restored bytes")
		}
	}
	objectPath := "/api/restored-archives/" + restored.RecordingID + "/play/objects/" + bundle.Objects[0].ObjectID + ".payload"
	t.Run("local playback rechecks read permission independently of export", func(t *testing.T) {
		// This session lost export during staging. Local read still governs an
		// already published copy. Reuse the session after another process edits RBAC.
		paths := []string{"/api/restored-archives", restored.PlaylistURL, "/api/restored-archives/" + restored.RecordingID + "/play/playlists/track-001.m3u8", objectPath}
		verify := func(allowed bool) {
			t.Helper()
			for _, path := range paths {
				for _, method := range []string{http.MethodGet, http.MethodHead} {
					req := authenticatedIdentityRequest(method, "https://recorder.example.com"+path, "", exporter)
					want := http.StatusOK
					if path == objectPath {
						req.Header.Set("Range", "bytes=2-7")
						want = http.StatusPartialContent
					}
					if !allowed {
						want = http.StatusForbidden
					}
					res := httptest.NewRecorder()
					handler.ServeHTTP(res, req)
					if res.Code != want || !allowed && (res.Header().Get("Content-Range") != "" || bytes.Contains(res.Body.Bytes(), []byte(restored.RecordingID)) || bytes.Contains(res.Body.Bytes(), payload[2:8])) {
						t.Fatalf("local access %s %s: got %d want %d", method, path, res.Code, want)
					}
				}
			}
		}
		verify(true)
		if _, err := otherProcess.UpdateCustomRole(role.ID, role.Name, []authn.Permission{authn.PermissionRecordingExport}); err != nil {
			t.Fatal(err)
		}
		verify(false)
	})

	objectResponse := httptest.NewRecorder()
	handler.ServeHTTP(objectResponse, authenticatedIdentityRequest(http.MethodGet, "https://recorder.example.com"+objectPath, "", login))
	if objectResponse.Code != http.StatusOK || !bytes.Equal(objectResponse.Body.Bytes(), payload) {
		t.Fatalf("restored object status=%d bytes=%d body=%q", objectResponse.Code, objectResponse.Body.Len(), objectResponse.Body.String())
	}
	for _, test := range []struct {
		header       string
		status       int
		contentRange string
		body         []byte
	}{
		{"bytes=2-7", 206, fmt.Sprintf("bytes 2-7/%d", len(payload)), payload[2:8]},
		{"bytes=-3", 206, fmt.Sprintf("bytes %d-%d/%d", len(payload)-3, len(payload)-1, len(payload)), payload[len(payload)-3:]},
		{"bytes=9999-", 416, fmt.Sprintf("bytes */%d", len(payload)), nil},
		{"bytes=0-1,5-6", 416, fmt.Sprintf("bytes */%d", len(payload)), nil},
	} {
		req := authenticatedIdentityRequest(http.MethodGet, "https://recorder.example.com"+objectPath, "", login)
		req.Header.Set("Range", test.header)
		res := httptest.NewRecorder()
		handler.ServeHTTP(res, req)
		if res.Code != test.status || res.Header().Get("Content-Range") != test.contentRange || res.Header().Get("Content-Length") != fmt.Sprint(len(test.body)) || res.Header().Get("Accept-Ranges") != "bytes" || res.Header().Get("Cache-Control") != "private, no-store" || !bytes.Equal(res.Body.Bytes(), test.body) {
			t.Fatalf("restored range %s: status=%d range=%q bytes=%d", test.header, res.Code, res.Header().Get("Content-Range"), res.Body.Len())
		}
	}
	manifest, err := restoreCopies.Get(context.Background(), restored.RecordingID)
	if err != nil || len(manifest.Objects) != 2 {
		t.Fatalf("read restored manifest: %v", err)
	}
	damaged := bytes.Clone(payload)
	damaged[len(damaged)-1] ^= 1
	if err := os.WriteFile(filepath.Join(witness.copiesDir, restored.RecordingID, "content", manifest.Objects[0].Path), damaged, 0600); err != nil {
		t.Fatal(err)
	}
	req := authenticatedIdentityRequest(http.MethodGet, "https://recorder.example.com"+objectPath, "", login)
	req.Header.Set("Range", "bytes=9-24")
	res := httptest.NewRecorder()
	handler.ServeHTTP(res, req)
	if res.Code != http.StatusNotFound || bytes.Contains(res.Body.Bytes(), payload[9:25]) {
		t.Fatalf("corruption outside requested range was not rejected: %d", res.Code)
	}
}

func openRestoreTestAuth(t *testing.T, root string) (*authn.Service, error) {
	t.Helper()
	users, err := authn.Open(filepath.Join(root, "auth"))
	if err != nil {
		return nil, err
	}
	if err := users.Bootstrap("restore-owner", "restore-owner-secure-password"); err != nil {
		return nil, err
	}
	return users, nil
}
