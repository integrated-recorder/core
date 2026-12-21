package main

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"io"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/integrated-recorder/core/internal/authority"
	"github.com/integrated-recorder/core/internal/globalidentity"
	"github.com/integrated-recorder/core/internal/identityprotocol"
	"github.com/integrated-recorder/core/internal/lease"
	"github.com/integrated-recorder/core/internal/nodeidentity"
	"github.com/integrated-recorder/core/internal/peerapi"
	"github.com/integrated-recorder/core/internal/peerprotocol"
	"github.com/integrated-recorder/core/internal/replication"
)

type replicaIntegrityRangeFixture struct {
	data      []byte
	responses [][]byte
	err       error
	calls     int
	sessions  []peerapi.SessionInfo
	nodeID    string
	sourceID  string
	clock     *time.Time
	advance   time.Duration
	issued    []time.Time
	wantGrant string
	objects   []string
}

func (f *replicaIntegrityRangeFixture) List() []peerapi.SessionInfo {
	return append([]peerapi.SessionInfo(nil), f.sessions...)
}

type replicaIntegritySignerFixture struct{}

func (replicaIntegritySignerFixture) SignPeerCommand(command peerprotocol.Command, _ peerprotocol.IdentityResolver, _ time.Time) (peerprotocol.Command, error) {
	return command, nil
}

type replicaIntegrityIdentityFixture struct{ snapshot globalidentity.Snapshot }

func (f replicaIntegrityIdentityFixture) Snapshot() (globalidentity.Snapshot, bool, error) {
	return f.snapshot, true, nil
}

type replicaIntegrityOwnerFixture struct{ snapshot authority.AuthoritySnapshot }

func (f replicaIntegrityOwnerFixture) Snapshot(string, authority.AuthorityIdentityResolver, time.Time) (authority.AuthoritySnapshot, error) {
	return f.snapshot, nil
}
func (replicaIntegrityOwnerFixture) AuthorizeChain(_ string, chain []authority.SignedGrant, _ authority.AuthorityIdentityResolver, _ time.Time, _ authority.Principal, _, _, _ string) error {
	if len(chain) != 1 || string(chain[0].Signature) != "current" {
		return authority.ErrDenied
	}
	return nil
}

type replicaIntegrityLeaseFixture struct {
	items    []lease.Lease
	failures int
}

func (f *replicaIntegrityLeaseFixture) Snapshot(context.Context) ([]lease.Lease, []lease.TombstoneRecord, error) {
	return append([]lease.Lease(nil), f.items...), nil, nil
}
func (f *replicaIntegrityLeaseFixture) FailReadbackMismatch(_ context.Context, leaseID, offerHash, revision string, at time.Time) (lease.Lease, error) {
	for i := range f.items {
		if f.items[i].Offer.Offer.LeaseID == leaseID && f.items[i].OfferHash == offerHash && f.items[i].Revision == revision && f.items[i].Status == lease.StatusActive {
			f.failures++
			f.items[i].Status = lease.StatusFailed
			f.items[i].FailureCode = "ciphertext_readback_mismatch"
			f.items[i].FailureAt = at.UTC().Format(time.RFC3339)
			return f.items[i], nil
		}
	}
	return lease.Lease{}, lease.ErrConflict
}

func (f *replicaIntegrityRangeFixture) OpenCiphertextRange(_ context.Context, nodeID string, scope peerapi.RequestScope,
	snapshotID, objectID string, keyEpoch uint64, offset, length int64) (io.ReadCloser, error) {
	f.calls++
	f.objects = append(f.objects, objectID)
	if f.wantGrant != "" && (len(scope.GrantChain) != 1 || string(scope.GrantChain[0].Signature) != f.wantGrant) {
		return nil, peerapi.ErrInvalidRequest
	}
	if scope.Now != nil {
		f.issued = append(f.issued, scope.Now())
	}
	if f.clock != nil && f.advance > 0 {
		*f.clock = f.clock.Add(f.advance)
	}
	if f.err != nil {
		return nil, f.err
	}
	data := f.data
	if f.calls <= len(f.responses) {
		data = f.responses[f.calls-1]
	}
	expectedNode := f.nodeID
	if expectedNode == "" {
		expectedNode = "nd_provider"
	}
	expectedSource := f.sourceID
	if expectedSource == "" {
		expectedSource = "nd_source"
	}
	if nodeID != expectedNode || scope.Action != "archive.replicate" || scope.NodeID != expectedSource ||
		snapshotID != "snap_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa" ||
		(objectID != "ob_aaaaaaaaaaaaaaaa" && objectID != "ob_bbbbbbbbbbbbbbbb") || keyEpoch != 1 || offset < 0 || length <= 0 || offset+length > int64(len(data)) {
		return nil, peerapi.ErrInvalidRequest
	}
	return io.NopCloser(bytes.NewReader(data[offset : offset+length])), nil
}

func TestVerifyRemoteReplicaObjectsReadsBoundedExactRanges(t *testing.T) {
	data := bytes.Repeat([]byte("replica-integrity"), int(replication.MaxCiphertextChunkBytes/17)+3)
	digest := sha256.Sum256(data)
	provider := &peerapi.SessionInfo{
		IdentityID: "gi_aaaaaaaaaaaaaaaaaaaaaa", NodeID: "nd_provider",
	}
	peers := &replicaIntegrityRangeFixture{data: data}
	offer := lease.Offer{
		ArchiveID:  "arc_aaaaaaaaaaaaaaaaaaaaaa",
		SnapshotID: "snap_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
		KeyEpoch:   "1", ProviderNodeID: provider.NodeID,
		OwnerSubjectID:     "os_aaaaaaaaaaaaaaaaaaaaaa",
		EncryptedObjectSet: []lease.EncryptedObject{{ObjectID: "ob_aaaaaaaaaaaaaaaa", CiphertextSize: strconv.FormatInt(int64(len(data)), 10), CiphertextSHA256: "sha256:" + hex.EncodeToString(digest[:])}},
	}
	matched, err := new(replicaIntegrityCheck).verifyRemoteReplicaObjects(context.Background(), peers, provider, nil, replicaIntegritySignerFixture{},
		"gi_bbbbbbbbbbbbbbbbbbbbbb", "head", "nd_source", offer, []authority.SignedGrant{{}}, func() time.Time { return time.Now() }, nil)
	if err != nil || !matched {
		t.Fatalf("matching remote objects: matched=%t err=%v", matched, err)
	}
	if peers.calls < 2 {
		t.Fatalf("large ciphertext was not read in bounded ranges: calls=%d", peers.calls)
	}
	// A link that can deliver only one full range per pass must eventually
	// complete the same authenticated object without restarting from zero.
	progress := new(replicaIntegrityCheck)
	peers = &replicaIntegrityRangeFixture{data: data, responses: [][]byte{data, nil}}
	scan := func() (bool, error) {
		return progress.verifyRemoteReplicaObjects(context.Background(), peers, provider, nil, replicaIntegritySignerFixture{},
			"gi_bbbbbbbbbbbbbbbbbbbbbb", "head", "nd_source", offer, []authority.SignedGrant{{}}, time.Now, nil)
	}
	if ok, err := scan(); ok || err == nil || peers.calls != 2 {
		t.Fatalf("interrupted scan: %t %v %d", ok, err, peers.calls)
	}
	if ok, err := scan(); !ok || err != nil || peers.calls != 3 {
		t.Fatalf("resume: %t %v calls=%d, want 3", ok, err, peers.calls)
	}
}

func TestVerifyRemoteReplicaObjectsDistinguishesMismatchFromUnavailable(t *testing.T) {
	provider := &peerapi.SessionInfo{IdentityID: "gi_aaaaaaaaaaaaaaaaaaaaaa", NodeID: "nd_provider"}
	data := []byte("ciphertext")
	digest := sha256.Sum256([]byte("other-bytes"))
	offer := lease.Offer{
		ArchiveID:  "arc_aaaaaaaaaaaaaaaaaaaaaa",
		SnapshotID: "snap_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
		KeyEpoch:   "1", ProviderNodeID: provider.NodeID, OwnerSubjectID: "os_aaaaaaaaaaaaaaaaaaaaaa",
		EncryptedObjectSet: []lease.EncryptedObject{{ObjectID: "ob_aaaaaaaaaaaaaaaa", CiphertextSize: strconv.FormatInt(int64(len(data)), 10), CiphertextSHA256: "sha256:" + hex.EncodeToString(digest[:])}},
	}
	peers := &replicaIntegrityRangeFixture{data: data}
	matched, err := new(replicaIntegrityCheck).verifyRemoteReplicaObjects(context.Background(), peers, provider, nil, replicaIntegritySignerFixture{},
		"gi_bbbbbbbbbbbbbbbbbbbbbb", "head", "nd_source", offer, nil, func() time.Time { return time.Now() }, nil)
	if err != nil || matched {
		t.Fatalf("digest mismatch should be explicit: matched=%t err=%v", matched, err)
	}
	peers.err = io.ErrUnexpectedEOF
	matched, err = new(replicaIntegrityCheck).verifyRemoteReplicaObjects(context.Background(), peers, provider, nil, replicaIntegritySignerFixture{},
		"gi_bbbbbbbbbbbbbbbbbbbbbb", "head", "nd_source", offer, nil, func() time.Time { return time.Now() }, nil)
	if err == nil || matched {
		t.Fatalf("incomplete readback must remain unknown, not corruption: matched=%t err=%v", matched, err)
	}
}

func TestVerifyRemoteReplicaObjectsUsesFreshClockAcrossLongScan(t *testing.T) {
	data := bytes.Repeat([]byte("fresh-command-time"), int(replication.MaxCiphertextChunkBytes/18)+2)
	digest := sha256.Sum256(data)
	provider := &peerapi.SessionInfo{IdentityID: "gi_aaaaaaaaaaaaaaaaaaaaaa", NodeID: "nd_provider"}
	now := time.Date(2026, 11, 26, 12, 0, 0, 0, time.UTC)
	peers := &replicaIntegrityRangeFixture{data: data, clock: &now, advance: peerprotocol.MaxCommandTTL + time.Second}
	offer := lease.Offer{
		ArchiveID: "arc_aaaaaaaaaaaaaaaaaaaaaa", SnapshotID: "snap_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
		KeyEpoch: "1", ProviderNodeID: provider.NodeID, OwnerSubjectID: "os_aaaaaaaaaaaaaaaaaaaaaa",
		EncryptedObjectSet: []lease.EncryptedObject{{ObjectID: "ob_aaaaaaaaaaaaaaaa", CiphertextSize: strconv.Itoa(len(data)), CiphertextSHA256: "sha256:" + hex.EncodeToString(digest[:])}},
	}
	matched, err := new(replicaIntegrityCheck).verifyRemoteReplicaObjects(context.Background(), peers, provider, nil, replicaIntegritySignerFixture{},
		"gi_bbbbbbbbbbbbbbbbbbbbbb", "head", "nd_source", offer, nil, func() time.Time { return *peers.clock }, nil)
	if err != nil || !matched {
		t.Fatalf("long readback with refreshed command time: matched=%t err=%v", matched, err)
	}
	if len(peers.issued) < 2 || !peers.issued[1].After(peers.issued[0].Add(peerprotocol.MaxCommandTTL)) {
		t.Fatalf("range commands did not receive fresh issued times: %v", peers.issued)
	}
}

func TestReplicaIntegrityReconcilerFailsOnlyVerifiedOutboundMismatch(t *testing.T) {
	now := time.Date(2026, 11, 26, 12, 0, 0, 0, time.UTC)
	localRootPublic, _, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	localIdentityID, err := identityprotocol.IdentityID(localRootPublic)
	if err != nil {
		t.Fatal(err)
	}
	providerRootPublic, _, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	providerIdentityID, err := identityprotocol.IdentityID(providerRootPublic)
	if err != nil {
		t.Fatal(err)
	}
	nodeStore, err := nodeidentity.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	localNode, err := nodeStore.Create()
	if err != nil {
		t.Fatal(err)
	}
	localNodePublic, err := base64.RawURLEncoding.DecodeString(localNode.PublicKey)
	if err != nil {
		t.Fatal(err)
	}
	providerNodePublic, _, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	providerNodeID, err := identityprotocol.NodeID(providerNodePublic)
	if err != nil {
		t.Fatal(err)
	}
	localState := authority.IdentityState{
		IdentityID: localIdentityID, HeadHash: "sha256:" + strings.Repeat("a", 64), VerifiedAt: now.Add(-time.Minute), FreshUntil: now.Add(10 * time.Minute),
		CurrentKeys: map[string]ed25519.PublicKey{
			authority.PrincipalIdentity + ":" + localIdentityID: localRootPublic,
			authority.PrincipalNode + ":" + localNode.NodeID:    localNodePublic,
		},
	}
	providerState := authority.IdentityState{
		IdentityID: providerIdentityID, HeadHash: "sha256:" + strings.Repeat("b", 64), VerifiedAt: now.Add(-time.Minute), FreshUntil: now.Add(10 * time.Minute),
		CurrentKeys: map[string]ed25519.PublicKey{
			authority.PrincipalIdentity + ":" + providerIdentityID: providerRootPublic,
			authority.PrincipalNode + ":" + providerNodeID:         providerNodePublic,
		},
	}
	resolver := func(identityID, _ string, at time.Time) (authority.IdentityState, error) {
		switch identityID {
		case localIdentityID:
			localState.VerifiedAt = at.Add(-time.Minute)
			localState.FreshUntil = at.Add(4 * time.Minute)
			return localState, nil
		case providerIdentityID:
			providerState.VerifiedAt = at.Add(-time.Minute)
			providerState.FreshUntil = at.Add(4 * time.Minute)
			return providerState, nil
		default:
			return authority.IdentityState{}, authority.ErrDenied
		}
	}
	archiveID := "arc_aaaaaaaaaaaaaaaaaaaaaa"
	snapshotID := "snap_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	ownerID := "os_aaaaaaaaaaaaaaaaaaaaaa"
	data := []byte("locally verified ciphertext differs from signed manifest")
	expected := bytes.Repeat([]byte("x"), len(data))
	want := sha256.Sum256(expected)
	object := lease.EncryptedObject{ObjectID: "ob_aaaaaaaaaaaaaaaa", CiphertextSize: strconv.FormatInt(int64(len(data)), 10), CiphertextSHA256: "sha256:" + hex.EncodeToString(want[:])}
	item := lease.Lease{
		Offer: lease.SignedOffer{Offer: lease.Offer{
			LeaseID: "rl_aaaaaaaaaaaaaaaaaaaaaa", ArchiveID: archiveID, SnapshotID: snapshotID, KeyEpoch: "1",
			ProviderNodeID: providerNodeID, OwnerSubjectID: ownerID, ExpiresAt: now.Add(-time.Hour).Format(time.RFC3339),
			EncryptedObjectSet: []lease.EncryptedObject{object},
		}, Actor: authority.Principal{Kind: authority.PrincipalNode, ID: localNode.NodeID}, GrantChain: []authority.SignedGrant{{}}},
		// The initial grant has expired. Only the latest signed term has
		// the current replication grant, which must also reach the wire.
		Renewals: []lease.SignedRenewal{{
			Actor:      authority.Principal{Kind: authority.PrincipalNode, ID: localNode.NodeID},
			GrantChain: []authority.SignedGrant{{Signature: []byte("current")}},
			Renewal:    lease.Renewal{ExpiresAt: now.Add(24 * time.Hour).Format(time.RFC3339)},
		}},
		OfferHash: "sha256:" + strings.Repeat("c", 64), Status: lease.StatusActive, Revision: "1",
	}
	leaseStore := &replicaIntegrityLeaseFixture{items: []lease.Lease{item}}
	peers := &replicaIntegrityRangeFixture{data: data, responses: [][]byte{data, expected}, nodeID: providerNodeID, sourceID: localNode.NodeID, wantGrant: "current",
		sessions: []peerapi.SessionInfo{{IdentityID: providerIdentityID, NodeID: providerNodeID}}}
	buildReconciler := func() *replicaIntegrityReconciler {
		return &replicaIntegrityReconciler{
			leases: leaseStore, identity: replicaIntegrityIdentityFixture{snapshot: globalidentity.Snapshot{IdentityID: localIdentityID}}, resolve: resolver,
			owners: replicaIntegrityOwnerFixture{snapshot: authority.AuthoritySnapshot{
				Subject:    authority.OwnerSubject{ID: ownerID, Controller: authority.Principal{Kind: authority.PrincipalIdentity, ID: localIdentityID}},
				ArchiveIDs: []string{archiveID},
			}}, node: nodeStore, peers: peers, interval: time.Hour, clock: func() time.Time { return now },
		}
	}
	for _, scenario := range []string{"expired", "revoked", "expired during read", "revoked during read", "expired in resolver", "rollback"} {
		t.Run(scenario, func(t *testing.T) {
			scan := buildReconciler()
			current := now.Add(24 * time.Hour)
			p := *peers
			scan.peers = &p
			wantCalls := 0
			if scenario == "rollback" {
				current = now.Add(-time.Second)
			}
			if scenario == "revoked" || scenario == "expired in resolver" {
				current = now.Add(time.Minute)
			}
			if scenario == "expired during read" || scenario == "revoked during read" {
				wantCalls = 1
				current = now
				p.clock, p.advance = &current, time.Minute
				if scenario == "expired during read" {
					p.advance = 24 * time.Hour
				}
			}
			scan.clock = func() time.Time { return current }
			scan.resolve = func(id, head string, at time.Time) (authority.IdentityState, error) {
				state, err := resolver(id, head, at)
				if scenario == "expired in resolver" && id == localIdentityID && at.After(now) {
					current = now.Add(24 * time.Hour)
				}
				if id == localIdentityID && at.After(now) && (scenario == "revoked" || scenario == "revoked during read") {
					state.CurrentKeys = nil
				}
				return state, err
			}
			err := scan.Reconcile(t.Context(), now)
			if (err == nil) != (scenario == "expired") || p.calls != wantCalls || leaseStore.failures != 0 || (wantCalls == 0 && (scan.cursorID != "" || len(scan.last) != 0)) {
				t.Fatalf("reads=%d failures=%d cursor=%q err=%v", p.calls, leaseStore.failures, scan.cursorID, err)
			}
		})
	}
	// A lease in its original term still uses its Offer authority.
	initial := item
	initial.Offer.GrantChain = item.Renewals[0].GrantChain
	initial.Offer.Offer.ExpiresAt = item.Renewals[0].Renewal.ExpiresAt
	initial.Renewals = nil
	leaseStore.items[0] = initial
	if err := buildReconciler().Reconcile(context.Background(), now); err != nil || peers.calls != 2 {
		t.Fatalf("initial lease readback: calls=%d err=%v", peers.calls, err)
	}
	peers.calls = 0
	// A once-valid Offer must not override the latest term.
	leaseStore.items[0] = item
	leaseStore.items[0].Offer.GrantChain = initial.Offer.GrantChain
	for _, invalid := range []lease.SignedRenewal{
		{Actor: item.Offer.Actor, GrantChain: []authority.SignedGrant{{Signature: []byte("revoked")}}},
		{Actor: authority.Principal{Kind: authority.PrincipalNode, ID: providerNodeID}, GrantChain: item.Renewals[0].GrantChain},
	} {
		invalid.Renewal = item.Renewals[0].Renewal
		leaseStore.items[0].Renewals = []lease.SignedRenewal{invalid}
		if err := buildReconciler().Reconcile(context.Background(), now); err != nil || peers.calls != 0 {
			t.Fatalf("unauthorized term used for readback: calls=%d err=%v", peers.calls, err)
		}
	}
	leaseStore.items[0] = item
	if err := buildReconciler().Reconcile(context.Background(), now); err != nil {
		if diagnostic, ok := err.(replicaIntegrityReconcileError); ok {
			t.Fatalf("integrity reconcile stage=%s: %v", diagnostic.stage, err)
		}
		t.Fatal(err)
	}
	if peers.calls != 2 {
		t.Fatalf("renewed lease skipped integrity scan: reads=%d", peers.calls)
	}
	if leaseStore.failures != 0 || leaseStore.items[0].Status != lease.StatusActive {
		t.Fatalf("single inconsistent read across atomic replacement was treated as damage: failures=%d lease=%+v", leaseStore.failures, leaseStore.items[0])
	}
	// Two transient mismatches on different objects are not a confirmed
	// failure of either one. Check each object again before advancing.
	second := object
	second.ObjectID = "ob_bbbbbbbbbbbbbbbb"
	leaseStore.items[0].Offer.Offer.EncryptedObjectSet = []lease.EncryptedObject{object, second}
	peers.calls = 0
	peers.responses = [][]byte{data, expected, data, expected}
	if err := buildReconciler().Reconcile(context.Background(), now); err != nil || leaseStore.failures != 0 || peers.calls != 4 {
		t.Fatalf("unrelated transient mismatches: failures=%d calls=%d err=%v", leaseStore.failures, peers.calls, err)
	}
	// A bounded scan can repeatedly exhaust its time budget on large
	// archives. Only a complete range under the same offer and revision
	// survives a timeout. A new scan must re-read both objects from zero.
	large := make([]byte, replication.MaxCiphertextChunkBytes+1)
	largeDigest := sha256.Sum256(large)
	second.CiphertextSize = strconv.Itoa(len(large))
	second.CiphertextSHA256 = "sha256:" + hex.EncodeToString(largeDigest[:])
	leaseStore.items[0].Offer.Offer.EncryptedObjectSet = []lease.EncryptedObject{object, second}
	for _, change := range []string{"none", "revision", "offer", "restart"} {
		scan := buildReconciler()
		peers.calls = 0
		peers.responses = [][]byte{expected, large, nil}
		if err := scan.Reconcile(t.Context(), now); err == nil || peers.calls != 3 || leaseStore.failures != 0 {
			t.Fatalf("partial read: %v calls=%d", err, peers.calls)
		}
		switch change {
		case "revision":
			leaseStore.items[0].Revision = "2"
		case "offer":
			leaseStore.items[0].OfferHash = "sha256:" + strings.Repeat("b", 64)
		case "restart":
			scan = buildReconciler()
		}
		peers.calls = 0
		peers.responses = [][]byte{large}
		if change != "none" {
			peers.responses = [][]byte{expected, large, large}
		}
		peers.objects = nil
		scan.clock = func() time.Time { return now.Add(replicaIntegrityRetryInterval) }
		if err := scan.Reconcile(t.Context(), now.Add(replicaIntegrityRetryInterval)); err != nil {
			t.Fatal(err)
		}
		want := []string{second.ObjectID}
		if change != "none" {
			want = []string{object.ObjectID, second.ObjectID, second.ObjectID}
		}
		if !slices.Equal(peers.objects, want) {
			t.Fatalf("change=%s resumed %v want %v", change, peers.objects, want)
		}
		peers.objects = nil
		peers.calls = 0
		peers.responses = [][]byte{expected, large, large}
		scan.clock = func() time.Time { return now.Add(2 * time.Hour) }
		if err := scan.Reconcile(t.Context(), now.Add(2*time.Hour)); err != nil || !slices.Equal(peers.objects, []string{object.ObjectID, second.ObjectID, second.ObjectID}) {
			t.Fatalf("next full scan: %v err=%v", peers.objects, err)
		}
		leaseStore.items[0].Revision = item.Revision
		leaseStore.items[0].OfferHash = item.OfferHash
	}
	leaseStore.items[0] = item
	peers.calls = 0
	peers.responses = [][]byte{data, data}
	observed := now
	peers.clock = &observed
	peers.advance = 2 * time.Minute
	scan := buildReconciler()
	scan.clock = func() time.Time { return observed }
	if err := scan.Reconcile(context.Background(), now); err != nil {
		if diagnostic, ok := err.(replicaIntegrityReconcileError); ok {
			t.Fatalf("integrity reconcile stage=%s: %v", diagnostic.stage, err)
		}
		t.Fatal(err)
	}
	if leaseStore.failures != 1 || leaseStore.items[0].Status != lease.StatusFailed || leaseStore.items[0].FailureCode != "ciphertext_readback_mismatch" {
		t.Fatalf("complete mismatch did not fail exact source lease: failures=%d lease=%+v", leaseStore.failures, leaseStore.items[0])
	}
	if peers.calls != 2 {
		t.Fatalf("expected the mismatching object to be read twice before marking failed, got %d", peers.calls)
	}
	if got, want := leaseStore.items[0].FailureAt, now.Add(4*time.Minute).UTC().Format(time.RFC3339); got != want {
		t.Fatalf("relocation grace started before confirmed damage: got %s want %s", got, want)
	}
	for _, offset := range []time.Duration{-5 * time.Minute, 24*time.Hour - 4*time.Minute} {
		leaseStore.items[0] = item
		leaseStore.failures = 0
		peers.calls = 0
		peers.responses = [][]byte{data, data}
		observed = now.Add(offset)
		retry := buildReconciler()
		retry.clock = func() time.Time {
			if offset < 0 && peers.calls < 2 {
				return now
			}
			return observed
		}
		if err := retry.Reconcile(context.Background(), now); err == nil || peers.calls != 2 || leaseStore.failures != 0 || leaseStore.items[0].Status != lease.StatusActive {
			t.Fatalf("unsafe damage transition at %s: err=%v reads=%d failures=%d", observed, err, peers.calls, leaseStore.failures)
		}
	}
	// A later transport failure is uncertainty and must leave a fresh active
	// lease unchanged; only two complete mismatching reads may fail it.
	leaseStore.items[0] = item
	leaseStore.failures = 0
	peers.calls = 0
	peers.responses = nil
	peers.clock = nil
	peers.advance = 0
	peers.issued = nil
	peers.err = io.ErrUnexpectedEOF
	unavailableReconciler := buildReconciler()
	unavailableReconciler.clock = func() time.Time { return now.Add(2 * time.Minute) }
	if err := unavailableReconciler.Reconcile(context.Background(), now.Add(2*time.Minute)); err == nil {
		t.Fatal("unavailable peer should produce a sanitized reconcile error")
	}
	if leaseStore.failures != 0 || leaseStore.items[0].Status != lease.StatusActive {
		t.Fatalf("unavailable peer was treated as damage: failures=%d lease=%+v", leaseStore.failures, leaseStore.items[0])
	}
	if calls := peers.calls; calls != 1 {
		t.Fatalf("unavailable readback calls=%d, want one range request", calls)
	}
	unavailableReconciler.clock = func() time.Time { return now.Add(6 * time.Minute) }
	if err := unavailableReconciler.Reconcile(context.Background(), now.Add(6*time.Minute)); err != nil || peers.calls != 1 {
		t.Fatalf("availability retry was not bounded by backoff: calls=%d err=%v", peers.calls, err)
	}
	unavailableReconciler.clock = func() time.Time { return now.Add(8 * time.Minute) }
	if err := unavailableReconciler.Reconcile(context.Background(), now.Add(8*time.Minute)); err == nil || peers.calls != 2 {
		t.Fatalf("availability retry did not resume after backoff: calls=%d err=%v", peers.calls, err)
	}
}
