package main

import (
	"context"
	"crypto/ecdh"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/integrated-recorder/core/internal/archivecatalog"
	"github.com/integrated-recorder/core/internal/archiveindex"
	"github.com/integrated-recorder/core/internal/archivesnapshot"
	"github.com/integrated-recorder/core/internal/authority"
	"github.com/integrated-recorder/core/internal/cryptoarchive"
	"github.com/integrated-recorder/core/internal/domain"
	"github.com/integrated-recorder/core/internal/globalidentity"
	"github.com/integrated-recorder/core/internal/identityprotocol"
	"github.com/integrated-recorder/core/internal/lease"
	"github.com/integrated-recorder/core/internal/nodeidentity"
	"github.com/integrated-recorder/core/internal/peerapi"
	"github.com/integrated-recorder/core/internal/recorderengine"
	"github.com/integrated-recorder/core/internal/replicacoordinator"
	"github.com/integrated-recorder/core/internal/replication"
)

func TestReplicaOfferPlannerCountsActiveAndPendingOnceAndTargetsLatestSnapshot(t *testing.T) {
	now := time.Date(2026, 11, 5, 0, 0, 0, 0, time.UTC)
	policy := authority.ReplicationPolicy{MinimumReplicas: "2", GracePeriodSeconds: "0", CapacityLimitBytes: "0", RelocateAfterGrace: true}
	base := replicaOfferPlanningLease("rl_0000000000000000000001", "owner", "archive", "snapshot-current", "provider-a", lease.StatusActive, "20", now.Add(time.Hour))
	duplicatePending := replicaOfferPlanningLease("rl_0000000000000000000002", "owner", "archive", "snapshot-current", "provider-a", lease.StatusOffered, "20", now.Add(time.Hour))
	if got, err := lease.PlanReplicaOffers(policy, "owner", "archive", "snapshot-current", "source", 1,
		[]lease.Lease{base, duplicatePending}, nil, []string{"provider-a"}, now, 2, 10); err != nil || len(got) != 0 {
		t.Fatalf("duplicate active/pending provider created extra offer: providers=%v err=%v", got, err)
	}
	// A provider holding an older immutable snapshot may be offered the new
	// snapshot. Content-addressed ciphertext import can reuse matching objects.
	oldSnapshotLease := replicaOfferPlanningLease("rl_0000000000000000000003", "owner", "archive", "snapshot-old", "provider-b", lease.StatusActive, "20", now.Add(time.Hour))
	got, err := lease.PlanReplicaOffers(policy, "owner", "archive", "snapshot-current", "source", 1,
		[]lease.Lease{base, oldSnapshotLease}, nil, []string{"provider-a", "provider-b", "provider-c"}, now, 2, 10)
	if err != nil || !reflect.DeepEqual(got, []string{"provider-b"}) {
		t.Fatalf("latest snapshot plan=%v err=%v, want provider-b only", got, err)
	}
}

func TestReplicaOfferPlannerDoesNotCountPreRotationLeasesAsCoverage(t *testing.T) {
	now := time.Date(2026, 11, 5, 0, 0, 0, 0, time.UTC)
	policy := authority.ReplicationPolicy{MinimumReplicas: "1", GracePeriodSeconds: "60", CapacityLimitBytes: "100", RelocateAfterGrace: true}
	for _, status := range []lease.Status{lease.StatusActive, lease.StatusOffered} {
		old := replicaOfferPlanningLease("rl_0000000000000000000001", "owner", "archive", "snapshot", "provider", status, "90", now.Add(time.Hour))
		for _, size := range []uint64{10, 11} {
			got, err := lease.PlanReplicaOffers(policy, "owner", "archive", "snapshot", "source", 2,
				[]lease.Lease{old}, nil, []string{"provider"}, now, 1, size)
			if err != nil || (size == 10 && !reflect.DeepEqual(got, []string{"provider"})) || (size == 11 && len(got) != 0) {
				t.Fatalf("old status=%s bytes=%d plan=%v err=%v", status, size, got, err)
			}
		}
	}
}

func TestReplicaOfferPlannerEnforcesSubjectCapacityAndRelocationGrace(t *testing.T) {
	now := time.Date(2026, 11, 5, 0, 0, 0, 0, time.UTC)
	policy := authority.ReplicationPolicy{MinimumReplicas: "1", GracePeriodSeconds: "60", CapacityLimitBytes: "100", RelocateAfterGrace: true}
	otherArchive := replicaOfferPlanningLease("rl_0000000000000000000001", "owner", "other-archive", "old", "provider-x", lease.StatusActive, "90", now.Add(time.Hour))
	if got, err := lease.PlanReplicaOffers(policy, "owner", "archive", "snapshot", "source", 1,
		[]lease.Lease{otherArchive}, nil, []string{"provider-a"}, now, 2, 11); err != nil || len(got) != 0 {
		t.Fatalf("subject-wide capacity overcommit plan=%v err=%v", got, err)
	}
	if got, err := lease.PlanReplicaOffers(policy, "owner", "archive", "snapshot", "source", 1,
		[]lease.Lease{otherArchive}, nil, []string{"provider-a", "provider-b"}, now, 2, 10); err != nil || !reflect.DeepEqual(got, []string{"provider-a"}) {
		t.Fatalf("capacity-limited plan=%v err=%v, want one provider", got, err)
	}

	expired := replicaOfferPlanningLease("rl_0000000000000000000002", "owner", "archive", "snapshot", "provider-old", lease.StatusExpired, "20", now.Add(-30*time.Second))
	policy.CapacityLimitBytes = "0"
	if got, err := lease.PlanReplicaOffers(policy, "owner", "archive", "snapshot", "source", 1,
		[]lease.Lease{expired}, nil, []string{"provider-new"}, now, 1, 10); err != nil || len(got) != 0 {
		t.Fatalf("relocation occurred inside grace: providers=%v err=%v", got, err)
	}
	if got, err := lease.PlanReplicaOffers(policy, "owner", "archive", "snapshot", "source", 1,
		[]lease.Lease{expired}, nil, []string{"provider-new"}, now.Add(31*time.Second), 1, 10); err != nil || !reflect.DeepEqual(got, []string{"provider-new"}) {
		t.Fatalf("relocation after grace=%v err=%v", got, err)
	}
	policy.RelocateAfterGrace = false
	if got, err := lease.PlanReplicaOffers(policy, "owner", "archive", "snapshot", "source", 1,
		[]lease.Lease{expired}, nil, []string{"provider-new"}, now.Add(time.Hour), 1, 10); err != nil || len(got) != 0 {
		t.Fatalf("disabled relocation produced offer: providers=%v err=%v", got, err)
	}
}

func TestReplicaOfferPlannerRelocatesReadbackMismatchAfterFailureGrace(t *testing.T) {
	now := time.Date(2026, 11, 26, 12, 0, 0, 0, time.UTC)
	policy := authority.ReplicationPolicy{MinimumReplicas: "1", GracePeriodSeconds: "60", CapacityLimitBytes: "0", RelocateAfterGrace: true}
	damaged := replicaOfferPlanningLease("rl_0000000000000000000011", "owner", "archive", "snapshot", "provider-bad", lease.StatusFailed, "20", now.Add(24*time.Hour))
	damaged.FailureCode = "ciphertext_readback_mismatch"
	damaged.FailureAt = now.Add(-30 * time.Second).Format(time.RFC3339)
	if got, err := lease.PlanReplicaOffers(policy, "owner", "archive", "snapshot", "source", 1,
		[]lease.Lease{damaged}, nil, []string{"provider-bad", "provider-good"}, now, 2, 10); err != nil || len(got) != 0 {
		t.Fatalf("relocation bypassed configured grace: providers=%v err=%v", got, err)
	}
	got, err := lease.PlanReplicaOffers(policy, "owner", "archive", "snapshot", "source", 1,
		[]lease.Lease{damaged}, nil, []string{"provider-bad", "provider-good"}, now.Add(31*time.Second), 2, 10)
	if err != nil || !reflect.DeepEqual(got, []string{"provider-good"}) {
		t.Fatalf("relocation after observed mismatch=%v err=%v, want only provider-good", got, err)
	}
	policy.CapacityLimitBytes = "20"
	if got, err := lease.PlanReplicaOffers(policy, "owner", "archive", "snapshot", "source", 1,
		[]lease.Lease{damaged}, nil, []string{"provider-bad", "provider-good"}, now.Add(31*time.Second), 2, 10); err != nil || !reflect.DeepEqual(got, []string{"provider-good"}) {
		t.Fatalf("valid replacement was blocked by failed lease or returned to damaged provider: providers=%v err=%v", got, err)
	}
}

func TestReplicaOfferPlannerDoesNotApplyOldSnapshotGraceToNewSnapshot(t *testing.T) {
	now := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	policy := authority.ReplicationPolicy{MinimumReplicas: "1", GracePeriodSeconds: "3600", CapacityLimitBytes: "0", RelocateAfterGrace: true}
	oldSnapshotExpired := replicaOfferPlanningLease(
		"rl_0000000000000000000012", "owner", "archive", "snapshot-old", "provider-old",
		lease.StatusExpired, "20", now.Add(-time.Minute),
	)

	got, err := lease.PlanReplicaOffers(policy, "owner", "archive", "snapshot-new", "source", 1,
		[]lease.Lease{oldSnapshotExpired}, nil, []string{"provider-new"}, now, 1, 10)
	if err != nil || !reflect.DeepEqual(got, []string{"provider-new"}) {
		t.Fatalf("old snapshot grace blocked a new snapshot offer: providers=%v err=%v", got, err)
	}

	// The grace remains in force when replanning the exact failed snapshot.
	got, err = lease.PlanReplicaOffers(policy, "owner", "archive", "snapshot-old", "source", 1,
		[]lease.Lease{oldSnapshotExpired}, nil, []string{"provider-new"}, now, 1, 10)
	if err != nil || len(got) != 0 {
		t.Fatalf("same-snapshot relocation bypassed grace: providers=%v err=%v", got, err)
	}
}

func TestReplicaOfferPlannerNeverReintroducesTombstonedArchive(t *testing.T) {
	now := time.Date(2026, 11, 5, 0, 0, 0, 0, time.UTC)
	policy := authority.ReplicationPolicy{MinimumReplicas: "1", GracePeriodSeconds: "0", CapacityLimitBytes: "0", RelocateAfterGrace: true}
	tombstone := lease.TombstoneRecord{Signed: lease.SignedTombstone{Tombstone: lease.Tombstone{ArchiveID: "archive"}}}
	got, err := lease.PlanReplicaOffers(policy, "owner", "archive", "snapshot", "source", 1, nil,
		[]lease.TombstoneRecord{tombstone}, []string{"provider"}, now, 1, 1)
	if err != nil || len(got) != 0 {
		t.Fatalf("tombstoned archive plan=%v err=%v", got, err)
	}
}

func TestReplicaOfferPlannerHonorsBoundedPassAndProviderGrantScope(t *testing.T) {
	now := time.Date(2026, 11, 5, 0, 0, 0, 0, time.UTC)
	policy := authority.ReplicationPolicy{MinimumReplicas: "4", GracePeriodSeconds: "0", CapacityLimitBytes: "0", RelocateAfterGrace: true}
	got, err := lease.PlanReplicaOffers(policy, "owner", "archive", "snapshot", "source", 1,
		nil, nil, []string{"provider-a", "provider-b", "provider-c", "provider-d"}, now, 2, 10)
	if err != nil || !reflect.DeepEqual(got, []string{"provider-a", "provider-b"}) {
		t.Fatalf("bounded per-pass plan=%v err=%v", got, err)
	}
	grant := authority.Grant{
		Audience:  authority.Principal{Kind: authority.PrincipalNode, ID: "provider-a"},
		ArchiveID: "archive", Actions: []string{"archive.replicate"},
	}
	chain := []authority.SignedGrant{{Grant: grant}}
	if !replicacoordinator.GrantTargets(chain, grant.Audience, "archive", "snapshot") {
		t.Fatal("matching provider/archive grant was rejected")
	}
	if replicacoordinator.GrantTargets(chain, authority.Principal{Kind: authority.PrincipalNode, ID: "provider-b"}, "archive", "snapshot") ||
		replicacoordinator.GrantTargets(chain, grant.Audience, "other-archive", "snapshot") {
		t.Fatal("provider grant was accepted outside its audience or archive scope")
	}
	grant.Actions = []string{"archive.view"}
	chain[0].Grant = grant
	if replicacoordinator.GrantTargets(chain, grant.Audience, "archive", "snapshot") {
		t.Fatal("non-replication grant authorized an offer")
	}
	grant.Actions = []string{"archive.replicate"}
	grant.SnapshotID = "snapshot-exact"
	chain[0].Grant = grant
	if replicacoordinator.GrantTargets(chain, grant.Audience, "archive", "snapshot") || !replicacoordinator.GrantTargets(chain, grant.Audience, "archive", "snapshot-exact") {
		t.Fatal("snapshot-scoped provider grant was widened")
	}
}

func TestReplicaOfferDiagnosticExposesOnlyBoundedStage(t *testing.T) {
	if got := (replicaOfferReconcileError{stage: "snapshot_encryption"}).DiagnosticStage(); got != "snapshot_encryption" {
		t.Fatalf("safe diagnostic stage=%q", got)
	}
	if got := (replicaOfferReconcileError{stage: "/private/path?token=secret"}).DiagnosticStage(); got != "unknown" {
		t.Fatalf("unbounded diagnostic stage leaked: %q", got)
	}
	if got := (replicaOfferReconcileError{stage: "snapshot_encryption"}).Error(); strings.Contains(got, "snapshot_encryption") || strings.Contains(got, "secret") {
		t.Fatalf("error string exposes internal diagnostics: %q", got)
	}
}

func TestReplicaOfferReconcilerCancellationAfterPersistedOfferIsReportedAndRetryContinues(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	now := time.Date(2026, 11, 5, 0, 0, 0, 0, time.UTC)
	identityID, rootPrivate, localNodeID, localNodePrivate, providerNodeID, providerNodePublic := replicaOfferTestIdentity(t)
	secondProviderPublic, _, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	secondProviderNodeID, err := identityprotocol.NodeID(secondProviderPublic)
	if err != nil {
		t.Fatal(err)
	}
	archiveID, err := domain.NewArchiveID()
	if err != nil {
		t.Fatal(err)
	}
	ownerID := "os_aaaaaaaaaaaaaaaaaaaaaa"
	recordingID := "recording-replica-policy-test"
	snapshot := replicaOfferTestSnapshot(t, recordingID, archiveID)
	recipientPrivate, err := ecdh.X25519().GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	rootPublic := rootPrivate.Public().(ed25519.PublicKey)
	rootKeyID, err := identityprotocol.KeyID(rootPublic)
	if err != nil {
		t.Fatal(err)
	}
	dek, err := cryptoarchive.DEKFromBytes(make([]byte, 32))
	if err != nil {
		t.Fatal(err)
	}
	envelope, err := cryptoarchive.WrapDEK(dek, archiveID, 1, recipientPrivate.PublicKey().Bytes(), rootKeyID, rootPrivate)
	dek.Destroy()
	if err != nil {
		t.Fatal(err)
	}
	grant, err := authority.SignGrant(authority.Grant{
		Version: authority.ProfileVersion, SubjectID: ownerID,
		Issuer:    authority.Principal{Kind: authority.PrincipalIdentity, ID: identityID},
		Audience:  authority.Principal{Kind: authority.PrincipalNode, ID: localNodeID},
		ArchiveID: archiveID, Actions: []string{"archive.replicate"},
		NotBefore: now.Add(-time.Hour).Format(time.RFC3339), ExpiresAt: now.Add(24 * time.Hour).Format(time.RFC3339),
		DelegationDepth: "0", Nonce: base64.RawURLEncoding.EncodeToString(make([]byte, 32)), PolicyEpoch: "1", IssuerKeyID: rootKeyID,
	}, rootPrivate)
	if err != nil {
		t.Fatal(err)
	}
	providerGrant, err := authority.SignGrant(authority.Grant{
		Version: authority.ProfileVersion, SubjectID: ownerID,
		Issuer:    authority.Principal{Kind: authority.PrincipalIdentity, ID: identityID},
		Audience:  authority.Principal{Kind: authority.PrincipalNode, ID: providerNodeID},
		ArchiveID: archiveID, Actions: []string{"archive.replicate"},
		NotBefore: now.Add(-time.Hour).Format(time.RFC3339), ExpiresAt: now.Add(24 * time.Hour).Format(time.RFC3339),
		DelegationDepth: "0", Nonce: base64.RawURLEncoding.EncodeToString([]byte(strings.Repeat("\x01", 32))), PolicyEpoch: "1", IssuerKeyID: rootKeyID,
	}, rootPrivate)
	if err != nil {
		t.Fatal(err)
	}
	secondProviderGrant, err := authority.SignGrant(authority.Grant{
		Version: authority.ProfileVersion, SubjectID: ownerID,
		Issuer:    authority.Principal{Kind: authority.PrincipalIdentity, ID: identityID},
		Audience:  authority.Principal{Kind: authority.PrincipalNode, ID: secondProviderNodeID},
		ArchiveID: archiveID, Actions: []string{"archive.replicate"},
		NotBefore: now.Add(-time.Hour).Format(time.RFC3339), ExpiresAt: now.Add(24 * time.Hour).Format(time.RFC3339),
		DelegationDepth: "0", Nonce: base64.RawURLEncoding.EncodeToString([]byte(strings.Repeat("\x02", 32))), PolicyEpoch: "1", IssuerKeyID: rootKeyID,
	}, rootPrivate)
	if err != nil {
		t.Fatal(err)
	}
	unauthorizedProviderPublic, _, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	unauthorizedProviderID, err := identityprotocol.NodeID(unauthorizedProviderPublic)
	if err != nil {
		t.Fatal(err)
	}
	owner := authority.AuthoritySnapshot{
		HeadHash:          "sha256:" + strings.Repeat("7", 64),
		Subject:           authority.OwnerSubject{ID: ownerID, Controller: authority.Principal{Kind: authority.PrincipalIdentity, ID: identityID}},
		ReplicationPolicy: authority.ReplicationPolicy{MinimumReplicas: "2", GracePeriodSeconds: "0", CapacityLimitBytes: "0", RelocateAfterGrace: true},
		ArchiveIDs:        []string{archiveID}, Grants: map[string][]authority.SignedGrant{"source-grant": {grant}, "provider-grant": {providerGrant}, "second-provider-grant": {secondProviderGrant}},
	}
	state := authority.IdentityState{
		IdentityID: identityID, HeadHash: "sha256:" + strings.Repeat("1", 64),
		VerifiedAt: now.Add(-time.Minute), FreshUntil: now.Add(4 * time.Minute),
		CurrentKeys: map[string]ed25519.PublicKey{
			authority.PrincipalIdentity + ":" + identityID:         rootPublic,
			authority.PrincipalNode + ":" + localNodeID:            localNodePrivate.Public().(ed25519.PublicKey),
			authority.PrincipalNode + ":" + providerNodeID:         providerNodePublic,
			authority.PrincipalNode + ":" + secondProviderNodeID:   secondProviderPublic,
			authority.PrincipalNode + ":" + unauthorizedProviderID: unauthorizedProviderPublic,
		},
	}
	manifestCiphertext := []byte(strings.Repeat("c", 100))
	cipherHash := sha256.Sum256(manifestCiphertext)
	manifest := replication.ReplicaManifest{
		Version: replication.ReplicaManifestVersion, ArchiveID: archiveID, SnapshotID: snapshot.SnapshotID, KeyEpoch: "1",
		Objects: []replication.ReplicaObject{{
			Coordinate:     snapshot.Content.Objects[0].Coordinate,
			ObjectID:       "ob_" + base64.RawURLEncoding.EncodeToString(cipherHash[:]),
			CiphertextSize: strconv.Itoa(len(manifestCiphertext)), CiphertextSHA256: "sha256:" + hex.EncodeToString(cipherHash[:]),
		}},
	}
	leases := &replicaOfferTestLeaseStore{}
	manager := &replicaOfferTestManager{
		recordings: []*domain.Recording{{ID: recordingID, ArchiveID: archiveID, ArchiveSealed: true, State: domain.StateStopped}},
		manifest:   manifest,
	}
	reconciler := &replicaOfferReconciler{
		clock:  func() time.Time { return now.Add(3 * time.Second) },
		leases: leases,
		identity: fakeIdentitySnapshotReader{snapshot: globalidentity.Snapshot{
			IdentityID:                  identityID,
			RecoveryEncryptionPublicKey: base64.RawURLEncoding.EncodeToString(recipientPrivate.PublicKey().Bytes()),
		}, found: true},
		resolve: func(candidate, head string, at time.Time) (authority.IdentityState, error) {
			if candidate != identityID || head != "" || at.Before(now) {
				return authority.IdentityState{}, errors.New("unexpected identity resolution")
			}
			return state, nil
		},
		authority: replicaOfferTestAuthority{owner: owner},
		node:      replicaOfferTestNode{info: nodeidentity.Info{NodeID: localNodeID, PublicKey: base64.RawURLEncoding.EncodeToString(localNodePrivate.Public().(ed25519.PublicKey))}, private: localNodePrivate},
		peers: &fakePeerConnectionManager{sessions: []peerapi.SessionInfo{
			{IdentityID: identityID, NodeID: providerNodeID},
			{IdentityID: identityID, NodeID: secondProviderNodeID},
			{IdentityID: identityID, NodeID: unauthorizedProviderID},
		}, connectErr: map[string]error{}},
		catalog:    replicaOfferTestCatalog{snapshot: snapshot},
		ciphertext: replicaOfferTestCiphertext{envelope: envelope},
		manager:    manager,
	}
	for name, wrongBinding := range map[string]bool{"catalog error": false, "archive mismatch": true} {
		t.Run("bounded pass preserves "+name, func(t *testing.T) {
			bad, err := domain.NewArchiveID()
			if err != nil {
				t.Fatal(err)
			}
			unvisited, err := domain.NewArchiveID()
			if err != nil {
				t.Fatal(err)
			}
			plan := owner
			plan.ArchiveIDs = []string{bad, archiveID, unvisited}
			source := *manager
			source.recordings = append([]*domain.Recording{{ID: "other", ArchiveID: bad, ArchiveSealed: true, State: domain.StateStopped}}, manager.recordings...)
			work := &replicaOfferTestLeaseStore{}
			bounded := &replicaOfferReconciler{
				identity: reconciler.identity, resolve: reconciler.resolve, node: reconciler.node,
				peers: reconciler.peers, ciphertext: reconciler.ciphertext, clock: reconciler.clock,
				manager: &source, leases: work, maxPerPass: 1,
				catalog:   replicaOfferTestCatalog{snapshot: snapshot, failedArchive: bad, wrongBinding: wrongBinding},
				authority: replicaOfferTestAuthority{owner: plan},
			}
			err = bounded.Reconcile(context.Background(), now)
			var failure replicaOfferReconcileError
			if !errors.As(err, &failure) || failure.DiagnosticStage() != "snapshot_lookup" || len(work.issued) != 1 || work.issued[0].Offer.Offer.ArchiveID != archiveID {
				t.Fatalf("wrongBinding=%t issued=%d failure=%v", wrongBinding, len(work.issued), err)
			}
		})
	}
	// Encryption can run long enough for a different process to change
	// policy, rotate the DEK or establish coverage. No preflight decision
	// is itself permission to publish.
	for _, tc := range []struct {
		name   string
		change func()
	}{
		{"policy disabled", func() {
			updated := owner
			updated.HeadHash = "sha256:" + strings.Repeat("8", 64)
			updated.ReplicationPolicy.MinimumReplicas = "0"
			reconciler.authority = replicaOfferTestAuthority{owner: updated}
		}},
		{"provider disconnected", func() { reconciler.peers = &fakePeerConnectionManager{} }},
		{"key rotated", func() { reconciler.ciphertext = replicaOfferTestCiphertext{envelope: envelope, epoch: 2} }},
		{"freshness lost", func() {
			reconciler.resolve = func(string, string, time.Time) (authority.IdentityState, error) {
				return authority.IdentityState{}, authority.ErrDenied
			}
		}},
		{"other process offered", func() {
			for _, id := range []string{providerNodeID, secondProviderNodeID} {
				leases.issued = append(leases.issued, replicaOfferPlanningLease("existing", ownerID, archiveID, snapshot.SnapshotID, id, lease.StatusOffered, "50", now.Add(time.Hour)))
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			auth, peers, ciphertext, resolve := reconciler.authority, reconciler.peers, reconciler.ciphertext, reconciler.resolve
			defer func() {
				reconciler.authority, reconciler.peers, reconciler.ciphertext, reconciler.resolve = auth, peers, ciphertext, resolve
				leases.issued = nil
				manager.afterEncrypt = nil
				manager.encryptCalls = 0
			}()
			existing := 0
			manager.afterEncrypt = func() { tc.change(); existing = len(leases.issued) }
			err := reconciler.Reconcile(context.Background(), now)
			if manager.encryptCalls != 1 || len(leases.issued) != existing {
				t.Fatalf("encryption calls=%d new offers=%d err=%v", manager.encryptCalls, len(leases.issued)-existing, err)
			}
		})
	}
	leases.cancel = cancel
	if err := reconciler.Reconcile(ctx, now); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled offer pass error=%v, want context.Canceled (encrypt calls=%d issued=%d)", err, manager.encryptCalls, len(leases.issued))
	}
	if len(leases.issued) != 1 || manager.encryptCalls != 1 {
		t.Fatalf("canceled pass offers=%d manager encrypt calls=%d", len(leases.issued), manager.encryptCalls)
	}
	if manager.lastRequest.SubjectID != ownerID || manager.lastRequest.SnapshotID != snapshot.SnapshotID ||
		manager.lastRequest.KeyEpoch != 1 || !manager.lastRequest.UseStoredKey || len(manager.lastRequest.DataKey) != 0 || manager.lastRequest.KeyEnvelope != envelope {
		t.Fatalf("scheduler did not use the existing protected DEK/recovery envelope scope: %+v", manager.lastRequest)
	}
	if got := leases.issued[0].Offer.Offer.ExpiresAt; got != grant.Grant.ExpiresAt {
		t.Fatalf("automatic offer outlived grant: %s", got)
	}
	if got := leases.issued[0].Offer.Offer.ReservedBytes; got != strconv.Itoa(len(manifestCiphertext)) {
		t.Fatalf("reserved bytes=%q, want exact ciphertext size %d", got, len(manifestCiphertext))
	}
	if err := reconciler.Reconcile(context.Background(), now.Add(time.Second)); err != nil {
		t.Fatalf("retry after canceled offer pass: %v", err)
	}
	if len(leases.issued) != 2 || manager.encryptCalls != 2 {
		t.Fatalf("retry did not continue to remaining provider: offers=%d encrypt calls=%d", len(leases.issued), manager.encryptCalls)
	}
	if leases.issued[0].Offer.Offer.ProviderNodeID == leases.issued[1].Offer.Offer.ProviderNodeID {
		t.Fatalf("retry duplicated provider target: %q", leases.issued[0].Offer.Offer.ProviderNodeID)
	}
	if err := reconciler.Reconcile(context.Background(), now.Add(2*time.Second)); err != nil {
		t.Fatalf("idempotent final pass: %v", err)
	}
	if len(leases.issued) != 2 || manager.encryptCalls != 2 {
		t.Fatalf("pending offers were duplicated: offers=%d encrypt calls=%d", len(leases.issued), manager.encryptCalls)
	}
	t.Run("damage relocates only after grace and still requires provider consent", func(t *testing.T) {
		// Start with one failed copy and two other connected peers. Only one
		// alternative holds an explicit grant. Do not fabricate its consent.
		damaged := leases.issued[0]
		damaged.Status = lease.StatusFailed
		damaged.FailureCode = "ciphertext_readback_mismatch"
		damaged.FailureAt = now.Add(3 * time.Second).Format(time.RFC3339)
		replacement := leases.issued[1].Offer.Offer.ProviderNodeID
		work := &replicaOfferTestLeaseStore{issued: []lease.Lease{damaged}}
		source := *manager
		// Force the damaged archive beyond the Engine's one-shot list limit.
		source.recordings = nil
		for i := 0; i < recorderengine.DefaultListLimit; i++ {
			source.recordings = append(source.recordings, &domain.Recording{ID: fmt.Sprintf("%032x", i+1), State: domain.StateRecording})
		}
		source.recordings = append(source.recordings, manager.recordings...)
		reconciler.manager = &source
		defer func() { reconciler.manager = manager }()
		prior, priorAuthority, priorClock := reconciler.leases, reconciler.authority, reconciler.clock
		defer func() { reconciler.leases, reconciler.authority, reconciler.clock = prior, priorAuthority, priorClock }()
		plan := owner
		plan.ReplicationPolicy.MinimumReplicas = "1"
		plan.ReplicationPolicy.GracePeriodSeconds = "60"
		reconciler.authority = replicaOfferTestAuthority{owner: plan}
		reconciler.leases = work
		before := source.encryptCalls
		at := now.Add(63 * time.Second)
		reconciler.clock = func() time.Time { return at }
		for _, fault := range []func(string) (string, error){
			func(string) (string, error) { return "", errors.New("private IPC detail") },
			func(cursor string) (string, error) { return cursor, nil },
		} {
			source.pageFault = fault
			err := reconciler.Reconcile(t.Context(), at)
			var diag replicaOfferReconcileError
			if !errors.As(err, &diag) || diag.DiagnosticStage() != "recording_page" || strings.Contains(err.Error(), "private") || len(work.issued) != 1 || source.encryptCalls != before {
				t.Fatalf("partial scan did not stop safely: %v", err)
			}
		}
		source.pageFault = nil
		for _, step := range []struct{ second, count int }{{62, 1}, {63, 2}, {64, 2}} {
			at := now.Add(time.Duration(step.second) * time.Second)
			reconciler.clock = func() time.Time { return at }
			if err := reconciler.Reconcile(context.Background(), at); err != nil || len(work.issued) != step.count {
				t.Fatalf("at +%ds: leases=%d err=%v", step.second, len(work.issued), err)
			}
		}
		got := work.issued[1]
		if source.encryptCalls != before+1 || source.lastRequest.RecordingID != recordingID || !reflect.DeepEqual(work.issued[0], damaged) || got.Status != lease.StatusOffered ||
			got.Offer.Offer.ProviderNodeID != replacement || got.Offer.Offer.LeaseID == damaged.Offer.Offer.LeaseID ||
			got.Offer.Offer.SnapshotID != snapshot.SnapshotID || got.Offer.Offer.KeyEpoch != "1" {
			t.Fatal("lost damage evidence, reused a lease, or exceeded placement authority")
		}
	})
	// A known newer epoch cannot be bypassed by falling back to a still
	// readable older envelope when its replacement is missing.
	localIdentity, _, _ := reconciler.identity.Snapshot()
	newer := leases.issued[0]
	newer.Offer.Offer.KeyEpoch = "2"
	if epoch, _, ok := reconciler.preparedRecoveryEnvelope(snapshot, state, localIdentity, []lease.Lease{newer}, ownerID); ok {
		t.Fatalf("downgraded to epoch %d after losing the current envelope", epoch)
	}

}

type replicaOfferTestLeaseStore struct {
	issued []lease.Lease
	cancel context.CancelFunc
}

func (s *replicaOfferTestLeaseStore) Snapshot(context.Context) ([]lease.Lease, []lease.TombstoneRecord, error) {
	return append([]lease.Lease(nil), s.issued...), nil, nil
}

func (s *replicaOfferTestLeaseStore) IssuePlannedOffer(_ context.Context, signed lease.SignedOffer, _ string, check func([]lease.Lease, time.Time) error) (lease.Lease, error) {
	if err := check(s.issued, parseReplicaExpiry(signed.Offer.IssuedAt)); err != nil {
		return lease.Lease{}, err
	}
	hash, err := lease.OfferHash(signed.Offer)
	if err != nil {
		return lease.Lease{}, err
	}
	item := lease.Lease{Offer: signed, OfferHash: hash, Status: lease.StatusOffered, Revision: "1", Progress: []lease.Progress{}}
	s.issued = append(s.issued, item)
	if s.cancel != nil && len(s.issued) == 1 {
		s.cancel()
	}
	return item, nil
}

type replicaOfferTestAuthority struct{ owner authority.AuthoritySnapshot }

func (a replicaOfferTestAuthority) Snapshot(_ string, _ authority.AuthorityIdentityResolver, _ time.Time) (authority.AuthoritySnapshot, error) {
	return a.owner, nil
}

func (a replicaOfferTestAuthority) List(_ authority.AuthorityIdentityResolver, _ time.Time) ([]authority.AuthoritySnapshot, error) {
	return []authority.AuthoritySnapshot{a.owner}, nil
}

func (a replicaOfferTestAuthority) AuthorizeChain(subjectID string, chain []authority.SignedGrant, _ authority.AuthorityIdentityResolver,
	_ time.Time, audience authority.Principal, archiveID, snapshotID, action string) error {
	if subjectID != a.owner.Subject.ID || len(chain) != 1 || audience.Kind != authority.PrincipalNode ||
		audience != chain[0].Grant.Audience || archiveID != chain[0].Grant.ArchiveID ||
		(snapshotID != "" && chain[0].Grant.SnapshotID != "" && snapshotID != chain[0].Grant.SnapshotID) || action != "archive.replicate" {
		return authority.ErrDenied
	}
	return nil
}

type replicaOfferTestNode struct {
	info    nodeidentity.Info
	private ed25519.PrivateKey
}

func (n replicaOfferTestNode) Info() (nodeidentity.Info, error) { return n.info, nil }
func (n replicaOfferTestNode) SignReplicaOffer(offer lease.Offer, chain []authority.SignedGrant) (lease.SignedOffer, error) {
	return lease.SignOffer(offer, authority.Principal{Kind: authority.PrincipalNode, ID: n.info.NodeID}, chain, n.private)
}

type replicaOfferTestCatalog struct {
	snapshot      archivesnapshot.Snapshot
	failedArchive string
	wrongBinding  bool
}

func (c replicaOfferTestCatalog) Head(_ context.Context, archiveID string) (archivesnapshot.Snapshot, error) {
	if archiveID == c.failedArchive {
		if c.wrongBinding {
			return c.snapshot, nil
		}
		return archivesnapshot.Snapshot{}, errors.New("catalog unavailable")
	}
	if archiveID != c.snapshot.Content.ArchiveID {
		return archivesnapshot.Snapshot{}, archivecatalog.ErrNotFound
	}
	return c.snapshot, nil
}

type replicaOfferTestCiphertext struct {
	envelope cryptoarchive.KeyEnvelope
	epoch    uint64
}

func (c replicaOfferTestCiphertext) LatestBundleEpoch(archivesnapshot.Snapshot) (uint64, error) {
	return max(1, c.epoch), nil
}
func (c replicaOfferTestCiphertext) LoadKeyEnvelope(_ archivesnapshot.Snapshot, epoch uint64, _ string) (cryptoarchive.KeyEnvelope, error) {
	if epoch != 1 {
		return cryptoarchive.KeyEnvelope{}, errors.New("missing test envelope")
	}
	return c.envelope, nil
}

type replicaOfferTestManager struct {
	pageFault func(after string) (string, error)

	recordings   []*domain.Recording
	manifest     replication.ReplicaManifest
	lastRequest  recorderengine.EncryptArchiveSnapshotRequest
	encryptCalls int
	afterEncrypt func()
}

func (m *replicaOfferTestManager) ListForManagementPage(ctx context.Context, after string, limit int) ([]*domain.Recording, string, error) {
	if m.pageFault != nil && after != "" {
		next, err := m.pageFault(after)
		return nil, next, err
	}
	if limit < 1 || limit > recorderengine.MaximumListPageLimit {
		return nil, "", errors.New("invalid page limit")
	}
	start := 0
	for start < len(m.recordings) && m.recordings[start].ID <= after {
		start++
	}
	end := min(start+limit, len(m.recordings))
	next := ""
	if end < len(m.recordings) {
		next = m.recordings[end-1].ID
	}
	return m.recordings[start:end], next, ctx.Err()
}

func (m *replicaOfferTestManager) EncryptArchiveSnapshot(_ context.Context, request recorderengine.EncryptArchiveSnapshotRequest) (replication.ReplicaManifest, error) {
	m.lastRequest = request
	m.encryptCalls++
	if request.SnapshotID != m.manifest.SnapshotID || strconv.FormatUint(request.KeyEpoch, 10) != m.manifest.KeyEpoch {
		return replication.ReplicaManifest{}, errors.New("unexpected snapshot encryption request")
	}
	if m.afterEncrypt != nil {
		m.afterEncrypt()
	}
	return m.manifest, nil
}

func replicaOfferPlanningLease(id, ownerID, archiveID, snapshotID, providerID string, status lease.Status, reserved string, expires time.Time) lease.Lease {
	return lease.Lease{Offer: lease.SignedOffer{Offer: lease.Offer{
		LeaseID: id, OwnerSubjectID: ownerID, ArchiveID: archiveID, SnapshotID: snapshotID, KeyEpoch: "1",
		ProviderNodeID: providerID, ReservedBytes: reserved, ExpiresAt: expires.UTC().Format(time.RFC3339),
	}}, Status: status}
}

func replicaOfferTestIdentity(t *testing.T) (string, ed25519.PrivateKey, string, ed25519.PrivateKey, string, ed25519.PublicKey) {
	t.Helper()
	rootPublic, rootPrivate, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	identityID, err := identityprotocol.IdentityID(rootPublic)
	if err != nil {
		t.Fatal(err)
	}
	localPublic, localPrivate, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	localNodeID, err := identityprotocol.NodeID(localPublic)
	if err != nil {
		t.Fatal(err)
	}
	providerPublic, _, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	providerNodeID, err := identityprotocol.NodeID(providerPublic)
	if err != nil {
		t.Fatal(err)
	}
	return identityID, rootPrivate, localNodeID, localPrivate, providerNodeID, providerPublic
}

func replicaOfferTestSnapshot(t *testing.T, recordingID, archiveID string) archivesnapshot.Snapshot {
	t.Helper()
	session, err := archiveindex.NewSessionIdentity(recordingID, "hls", nil, "broadcast-test")
	if err != nil {
		t.Fatal(err)
	}
	inventory, err := archiveindex.NewInventory(recordingID, session)
	if err != nil {
		t.Fatal(err)
	}
	inventory.ArchiveID = archiveID
	payload := []byte("canonical media")
	digest := sha256.Sum256(payload)
	_, err = archiveindex.ApplyClaim(&inventory, archiveindex.ClaimInput{
		Coordinate: archiveindex.Coordinate{SessionID: session.ID, TrackID: "main", SourceEpoch: 1, DiscontinuitySequence: 1, Sequence: 1, Kind: archiveindex.ObjectMedia},
		ClaimID:    "claim-scheduler-1", Source: archiveindex.ClaimLiveOrigin, AcquiredAt: time.Date(2026, 11, 4, 0, 0, 0, 0, time.UTC),
		PayloadPath: "recordings/test/media.bin", Size: int64(len(payload)), SHA256: hex.EncodeToString(digest[:]),
		Verification: archiveindex.VerificationVerified, Duration: 2.5,
	})
	if err != nil {
		t.Fatal(err)
	}
	inventory.Capture = archiveindex.CaptureClosed
	inventory.Archive = archiveindex.ArchiveSealed
	snapshot, err := archivesnapshot.Build(inventory, 1, "")
	if err != nil {
		t.Fatal(err)
	}
	return snapshot
}

func TestReplicaOfferPlannerUnconfirmedRenewalDoesNotProveCoverage(t *testing.T) {
	deadline := time.Date(2026, 12, 20, 1, 0, 0, 0, time.UTC)
	item := replicaOfferPlanningLease("rl_0000000000000000000001", "owner", "archive", "snapshot", "provider-a", lease.StatusRenewing, "20", deadline)
	renewal := lease.Renewal{ExpiresAt: deadline.Add(24 * time.Hour).Format(time.RFC3339)}
	for _, status := range []lease.Status{lease.StatusActive, lease.StatusRenewing} {
		item.Status = status
		if status == lease.StatusActive {
			item.PendingRenewal = nil
		} else {
			item.PendingRenewal = &lease.SignedRenewalRequest{Renewal: renewal}
		}
		for _, tc := range []struct {
			name     string
			since    time.Duration
			relocate bool
			capacity string
			want     bool
		}{
			{"before expiry", -time.Second, true, "30", false},
			{"grace", 59 * time.Second, true, "30", false},
			{"after grace", time.Minute, true, "30", true},
			{"no consent", time.Hour, false, "30", false},
			{"keep old reservation", time.Hour, true, "29", false},
		} {
			t.Run(string(status)+"/"+tc.name, func(t *testing.T) {
				policy := authority.ReplicationPolicy{MinimumReplicas: "1", GracePeriodSeconds: "60", CapacityLimitBytes: tc.capacity, RelocateAfterGrace: tc.relocate}
				got, err := lease.PlanReplicaOffers(policy, "owner", "archive", "snapshot", "source", 1, []lease.Lease{item}, nil, []string{"provider-a", "provider-b"}, deadline.Add(tc.since), 1, 10)
				if err != nil || (tc.want && !reflect.DeepEqual(got, []string{"provider-b"})) || (!tc.want && len(got) != 0) {
					t.Fatalf("planned %v, want relocation %v, err=%v", got, tc.want, err)
				}
			})
		}
	}
	item.Status = lease.StatusActive
	item.Renewals = []lease.SignedRenewal{{Renewal: renewal}}
	item.PendingRenewal = nil
	policy := authority.ReplicationPolicy{MinimumReplicas: "1", GracePeriodSeconds: "60", CapacityLimitBytes: "30", RelocateAfterGrace: true}
	got, err := lease.PlanReplicaOffers(policy, "owner", "archive", "snapshot", "source", 1, []lease.Lease{item}, nil, []string{"provider-b"}, deadline.Add(time.Hour), 1, 10)
	if err != nil || len(got) != 0 {
		t.Fatalf("committed renewal not honored: %v %v", got, err)
	}
}

func TestReplicaOfferPlannerDistinctProvidersAndInvalidRenewal(t *testing.T) {
	now := time.Date(2026, 12, 20, 1, 0, 0, 0, time.UTC)
	policy := authority.ReplicationPolicy{MinimumReplicas: "2", GracePeriodSeconds: "0", CapacityLimitBytes: "0", RelocateAfterGrace: true}
	plan := func(items []lease.Lease, tombs []lease.TombstoneRecord) ([]string, error) {
		return lease.PlanReplicaOffers(policy, "owner", "archive", "snapshot", "source", 1, items, tombs,
			[]string{"source", "a", "a", "b"}, now, 2, 10)
	}
	if got, err := plan(nil, nil); err != nil || !reflect.DeepEqual(got, []string{"a", "b"}) {
		t.Fatalf("duplicate destination: %v %v", got, err)
	}
	tombs := make([]lease.TombstoneRecord, 2)
	tombs[0].Signed.Tombstone.ArchiveID = "z"
	tombs[1].Signed.Tombstone.ArchiveID = "archive"
	if got, err := plan(nil, tombs); err != nil || len(got) != 0 {
		t.Fatalf("unsorted tombstones: %v %v", got, err)
	}
	item := replicaOfferPlanningLease("rl_0000000000000000000001", "owner", "archive", "snapshot", "a", lease.StatusActive, "20", now.Add(-time.Hour))
	item.Renewals = []lease.SignedRenewal{{Renewal: lease.Renewal{ExpiresAt: "broken"}}}
	if got, err := plan([]lease.Lease{item}, nil); err == nil || len(got) != 0 {
		t.Fatalf("invalid renewal fell back to previous expiry: %v %v", got, err)
	}
}

func TestReplicaOfferPlannerRotatesExpiredDestinations(t *testing.T) {
	now := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	policy := authority.ReplicationPolicy{MinimumReplicas: "1", GracePeriodSeconds: "60", CapacityLimitBytes: "0", RelocateAfterGrace: true}
	expired := func(id, provider string, age time.Duration) lease.Lease {
		return replicaOfferPlanningLease(id, "owner", "archive", "snapshot", provider, lease.StatusExpired, "20", now.Add(-age))
	}
	recent := expired("rl_0000000000000000000001", "a", time.Minute)
	older := expired("rl_0000000000000000000002", "b", 2*time.Minute)
	oldest := expired("rl_0000000000000000000003", "a", 3*time.Minute)
	other := expired("rl_0000000000000000000004", "c", time.Second)
	other.Offer.Offer.SnapshotID = "previous"
	for _, tc := range []struct {
		name      string
		items     []lease.Lease
		providers []string
		want      string
	}{
		{"prefer unused after grace", []lease.Lease{recent, older, other}, []string{"a", "b", "c"}, "c"},
		{"rotate by latest expiry per peer", []lease.Lease{recent, older, oldest}, []string{"a", "b"}, "b"},
		{"retry sole destination", []lease.Lease{recent}, []string{"a"}, "a"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			original := append([]string(nil), tc.providers...)
			got, err := lease.PlanReplicaOffers(policy, "owner", "archive", "snapshot", "source", 1, tc.items, nil, tc.providers, now, 1, 10)
			if err != nil || !reflect.DeepEqual(got, []string{tc.want}) || !reflect.DeepEqual(original, tc.providers) {
				t.Fatalf("plan=%v err=%v input=%v want %q without changing candidate order", got, err, tc.providers, tc.want)
			}
		})
	}
}

func TestReplicaOfferPlannerPagesConnectedProviders(t *testing.T) {
	var r replicaOfferReconciler
	peers := make([]string, maxAutomaticReplicaProviders+3)
	for i := range peers {
		peers[i] = strconv.Itoa(10000 + i)
	}
	first := r.providerPage(peers)
	if !reflect.DeepEqual(first, peers[:maxAutomaticReplicaProviders]) {
		t.Fatal("first page exceeded the authorization work bound")
	}
	// A peer disappearing between scans must not skip its successor.
	tail := r.providerPage(peers[1:])
	if !reflect.DeepEqual(tail, peers[maxAutomaticReplicaProviders:]) {
		t.Fatalf("later peers starved: %v", tail)
	}
	if !reflect.DeepEqual(r.providerPage(peers), first) {
		t.Fatal("scan did not wrap")
	}
	if !reflect.DeepEqual(r.providerPage(peers[:2]), peers[:2]) || !reflect.DeepEqual(r.providerPage(peers), first) {
		t.Fatal("small peer set did not reset the cursor")
	}
}

func TestReplicaOfferLegacyArchiveAcrossEmptyPage(t *testing.T) {
	id := "00000000000000000000000000000011"
	archive, err := archivesnapshot.ArchiveIDForRecording(id)
	if err != nil {
		t.Fatal(err)
	}
	wanted := map[string]string{archive: ""}
	manager := &replicaOfferTestManager{recordings: []*domain.Recording{{ID: id, State: domain.StateCompleted, ArchiveSealed: true}}}
	r := replicaOfferReconciler{manager: emptyFirstPage{manager}}
	if err := r.findSealedRecordings(t.Context(), wanted); err != nil || wanted[archive] != id {
		t.Fatalf("legacy archive after concurrently deleted page: %v %v", wanted, err)
	}
}

type emptyFirstPage struct{ *replicaOfferTestManager }

func (m emptyFirstPage) ListForManagementPage(ctx context.Context, after string, limit int) ([]*domain.Recording, string, error) {
	if after == "" {
		return nil, "00000000000000000000000000000010", nil
	}
	return m.replicaOfferTestManager.ListForManagementPage(ctx, after, limit)
}
