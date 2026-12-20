package witnessservice

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/integrated-recorder/core/internal/authority"
	"github.com/integrated-recorder/core/internal/discovery"
	"github.com/integrated-recorder/core/internal/globalidentity"
	"github.com/integrated-recorder/core/internal/identityprotocol"
	"github.com/integrated-recorder/core/internal/identitywitness"
)

func TestApproveLegacyIdentityRequiresExactRecoverySignedHistoryAndPersistsApproval(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	genesis, legacy, recoveryKey, identityID := testIdentityHistory(t, 0x76, 0x77, now)
	service := newTestService(t)
	transition := makeIdentityTransition(t, legacy, recoveryKey, now)
	if summary, err := service.ApproveLegacyIdentityTransition(legacy, transition, now.Add(time.Second)); err != nil || summary.Sequence != "1" || summary.HeadHash != transition.HeadHash {
		t.Fatalf("approve exact legacy identity history: summary=%+v err=%v", summary, err)
	}
	path := filepath.Join(service.dataRoot, "legacy-transition-approvals", string(identitywitness.GlobalIdentity)+"-"+identityID+".json")
	info, err := os.Stat(path)
	if err != nil || info.Mode().Perm() != 0600 {
		t.Fatalf("approval audit record missing/private: info=%v err=%v", info, err)
	}
	var record legacyApprovalRecord
	encoded, err := os.ReadFile(path)
	if err != nil || json.Unmarshal(encoded, &record) != nil || record.State != "committed" || record.WitnessID != service.WitnessID() || record.HistoryHash != transition.HistoryHash {
		t.Fatalf("approval record not committed: %+v err=%v", record, err)
	}
	if _, err := service.ApproveLegacyIdentityTransition(legacy, transition, now.Add(2*time.Second)); err != nil {
		t.Fatalf("exact replay was not idempotent: %v", err)
	}
	if _, err := service.ApproveLegacyIdentityTransition(genesis, transition, now.Add(2*time.Second)); !errors.Is(err, ErrLegacyApproval) {
		t.Fatalf("stale history replay accepted: %v", err)
	}
	wrongKey := ed25519.NewKeyFromSeed([]byte(strings.Repeat("x", ed25519.SeedSize)))
	wrongSigner := makeIdentityTransition(t, legacy, wrongKey, now)
	if _, err := service.ApproveLegacyIdentityTransition(legacy, wrongSigner, now.Add(2*time.Second)); !errors.Is(err, ErrLegacyApproval) {
		t.Fatalf("second conflicting transition accepted: %v", err)
	}
	changed := legacy
	changed.Events = append([]globalidentity.HistoryEvent(nil), legacy.Events...)
	changed.Events[0].Signature = strings.Repeat("A", len(changed.Events[0].Signature))
	if _, err := service.ApproveLegacyIdentityTransition(changed, transition, now.Add(2*time.Second)); !errors.Is(err, ErrLegacyApproval) {
		t.Fatalf("changed history accepted: %v", err)
	}
}

func TestApproveLegacyIdentityRejectsForkedOrMalformedHistory(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	first, _, recoveryKey, identityID := testIdentityHistory(t, 0x78, 0x79, now)
	competing, _, _, _ := testIdentityHistory(t, 0x78, 0x7a, now)
	service := newTestService(t)
	if _, err := service.PublishIdentityHistory(first); err != nil {
		t.Fatal(err)
	}
	if _, err := service.PublishIdentityHistory(competing); !errors.Is(err, ErrFrozen) {
		t.Fatalf("fixture did not freeze fork: %v", err)
	}
	transition := makeIdentityTransition(t, first, recoveryKey, now)
	if _, err := service.ApproveLegacyIdentityTransition(first, transition, now.Add(time.Second)); !errors.Is(err, ErrLegacyApproval) {
		t.Fatalf("frozen identity accepted transition: %v", err)
	}
	malformed := first
	malformed.Events = []globalidentity.HistoryEvent{{CanonicalEvent: "not-base64", Signature: "bad"}}
	malformedTransition := transition
	malformedTransition.SubjectID = identityID
	if _, err := service.ApproveLegacyIdentityTransition(malformed, malformedTransition, now.Add(time.Second)); !errors.Is(err, ErrLegacyApproval) {
		t.Fatalf("malformed history accepted: %v", err)
	}
}

func TestSameRecoverySignedTransitionCanAnchorTwoIndependentWitnesses(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	_, firstHistory, recoveryKey, identityID := testIdentityHistory(t, 0x7f, 0x80, now)
	_, otherValidHistory, _, otherIdentityID := testIdentityHistory(t, 0x7f, 0x81, now)
	if otherIdentityID != identityID {
		t.Fatal("competing valid history must share the same recovery-root identity")
	}
	firstTransition := makeIdentityTransition(t, firstHistory, recoveryKey, now)
	otherTransition := makeIdentityTransition(t, otherValidHistory, recoveryKey, now)
	if firstTransition.HeadHash == otherTransition.HeadHash || firstTransition.HistoryHash == otherTransition.HistoryHash {
		t.Fatal("independent branch fixtures must produce distinct valid transition anchors")
	}
	firstWitness := newTestService(t)
	secondWitness := newTestService(t)
	if firstWitness.dataRoot == secondWitness.dataRoot || firstWitness.WitnessID() == secondWitness.WitnessID() {
		t.Fatal("witnesses must have independent durable stores and signing keys")
	}
	for name, witness := range map[string]*Service{"first": firstWitness, "second": secondWitness} {
		summary, err := witness.ApproveLegacyIdentityTransition(firstHistory, firstTransition, now.Add(time.Second))
		if err != nil || summary.HeadHash != firstTransition.HeadHash || summary.Sequence != firstTransition.Sequence {
			t.Fatalf("%s witness rejected shared signed transition: summary=%+v err=%v", name, summary, err)
		}
	}
	if _, err := firstWitness.ApproveLegacyIdentityTransition(otherValidHistory, otherTransition, now.Add(2*time.Second)); !errors.Is(err, ErrLegacyApproval) {
		t.Fatalf("different valid branch silently replaced the first witness anchor: %v", err)
	}
	checkpoint, err := firstWitness.Checkpoint(identitywitness.GlobalIdentity, identityID, testNonce(), now.Add(3*time.Second))
	if err != nil || checkpoint.Checkpoint.HeadHash != firstTransition.HeadHash {
		t.Fatalf("first witness no longer serves its approved head: checkpoint=%+v err=%v", checkpoint, err)
	}
}

func TestResolvedIdentityWithRetainedForkEvidenceCanWitnessOwnerSubject(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	genesis, firstBranch, recoveryKey, identityID := testIdentityHistory(t, 0x82, 0x83, now)
	_, secondBranch, _, secondIdentityID := testIdentityHistory(t, 0x82, 0x84, now)
	if identityID != secondIdentityID {
		t.Fatal("fork histories must have the same recovery-root identity")
	}
	witness := newTestService(t)
	if _, err := witness.PublishIdentityHistory(genesis); err != nil {
		t.Fatal(err)
	}
	if _, err := witness.PublishIdentityHistory(firstBranch); err != nil {
		t.Fatal(err)
	}
	if _, err := witness.PublishIdentityHistory(secondBranch); !errors.Is(err, ErrFrozen) {
		t.Fatalf("competing valid branch did not freeze: %v", err)
	}
	forked, found, err := witness.identities.Get(identityID)
	if err != nil || !found || len(forked.ForkEvidence) != 1 {
		t.Fatalf("fork evidence not retained: found=%v err=%v forks=%d", found, err, len(forked.ForkEvidence))
	}

	firstEvent, err := decodeIdentityHistoryEvent(firstBranch.Events[1])
	if err != nil {
		t.Fatal(err)
	}
	firstHead := firstEvent.EventHash
	evidence := forked.ForkEvidence[0]
	forkFirst, err := decodeIdentityHistoryEvent(evidence.First)
	if err != nil {
		t.Fatal(err)
	}
	forkSecond, err := decodeIdentityHistoryEvent(evidence.Second)
	if err != nil {
		t.Fatal(err)
	}
	firstBranchHead, err := decodeIdentityHistoryEvent(evidence.FirstBranch[len(evidence.FirstBranch)-1])
	if err != nil {
		t.Fatal(err)
	}
	secondBranchHead, err := decodeIdentityHistoryEvent(evidence.SecondBranch[len(evidence.SecondBranch)-1])
	if err != nil {
		t.Fatal(err)
	}
	// The fork ID binds the first divergent events, while fork_resolve binds
	// the two complete branch heads offered for operator selection.
	a, b := forkFirst.EventHash, forkSecond.EventHash
	if b < a {
		a, b = b, a
	}
	forkDigest := sha256.Sum256([]byte("IR/global-identity-fork/v1\x00" + evidence.PreviousHash + "\x00" + a + "\x00" + b))
	forkID := "sha256:" + hex.EncodeToString(forkDigest[:])
	rootKeyID, err := identityprotocol.KeyID(recoveryKey.Public().(ed25519.PublicKey))
	if err != nil {
		t.Fatal(err)
	}
	resolutionInput, err := json.Marshal(map[string]any{
		"event_version": identityprotocol.EventVersion, "identity_id": identityID,
		"sequence": "2", "previous_event_hash": firstHead, "operation": "fork_resolve",
		"issued_at": now.Add(2 * time.Second).Format(time.RFC3339), "signer_key_id": rootKeyID,
		"signer_public_key": base64.RawURLEncoding.EncodeToString(recoveryKey.Public().(ed25519.PublicKey)),
		"payload": map[string]any{
			"fork_id": forkID, "previous_event_hash": evidence.PreviousHash,
			"first_head_hash": firstBranchHead.EventHash, "second_head_hash": secondBranchHead.EventHash,
			"selected_head_hash": firstHead,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	canonical, signature, err := identityprotocol.SignEvent(resolutionInput, recoveryKey)
	if err != nil {
		t.Fatal(err)
	}
	resolved := firstBranch
	resolved.Events = append(append([]globalidentity.HistoryEvent(nil), firstBranch.Events...), globalidentity.HistoryEvent{
		CanonicalEvent: base64.RawURLEncoding.EncodeToString(canonical), Signature: base64.RawURLEncoding.EncodeToString(signature),
	})
	resolved.ForkEvidence = forked.ForkEvidence
	resolvedSummary, err := globalidentity.SummarizeHistoryBundle(resolved)
	if err != nil || resolvedSummary.Frozen || resolvedSummary.ForkCount != 1 {
		t.Fatalf("resolved identity should retain fork evidence without remaining frozen: summary=%+v err=%v", resolvedSummary, err)
	}
	accepted, err := witness.PublishIdentityHistory(resolved)
	if err != nil || accepted.HeadHash != resolvedSummary.HeadHash || accepted.ForkCount != 1 {
		t.Fatalf("root resolution did not unfreeze witness history: accepted=%+v err=%v", accepted, err)
	}
	if _, err := witness.Checkpoint(identitywitness.GlobalIdentity, identityID, testNonce(), now.Add(3*time.Second)); err != nil {
		t.Fatalf("resolved identity could not serve freshness: %v", err)
	}

	ownerTime := now.Add(4 * time.Second)
	subject, err := authority.NewPersonOwnerSubject(identityID, "1", ownerTime, strings.NewReader(strings.Repeat("r", 64)))
	if err != nil {
		t.Fatal(err)
	}
	ownerBundle := createOwnerBundleForWitness(t, witness, identityID, subject, recoveryKey, ownerTime)
	ownerSnapshot, err := witness.PublishOwnerAuthorityHistory(ownerBundle, ownerTime.Add(time.Second))
	if err != nil || ownerSnapshot.Subject.ID != subject.ID {
		t.Fatalf("OwnerSubject publication against resolved identity failed: snapshot=%+v err=%v", ownerSnapshot, err)
	}
	if _, err := witness.Checkpoint(identitywitness.OwnerSubject, subject.ID, testNonce(), ownerTime.Add(2*time.Second)); err != nil {
		t.Fatalf("OwnerSubject could not receive a freshness checkpoint: %v", err)
	}

	competingSubject := subject
	competingSubject.CreatedAt = subject.CreatedAt.Add(-time.Hour)
	competingBundle := createOwnerBundleForWitness(t, witness, identityID, competingSubject, recoveryKey, ownerTime.Add(3*time.Second))
	if _, err := witness.PublishOwnerAuthorityHistory(competingBundle, ownerTime.Add(4*time.Second)); !errors.Is(err, ErrFrozen) {
		t.Fatalf("forked OwnerSubject was not fail-closed: %v", err)
	}
	if _, err := witness.Checkpoint(identitywitness.OwnerSubject, subject.ID, testNonce(), ownerTime.Add(5*time.Second)); !errors.Is(err, ErrFrozen) {
		t.Fatalf("forked OwnerSubject received a checkpoint: %v", err)
	}
}

func decodeIdentityHistoryEvent(event globalidentity.HistoryEvent) (identityprotocol.Event, error) {
	canonical, err := base64.RawURLEncoding.DecodeString(event.CanonicalEvent)
	if err != nil {
		return identityprotocol.Event{}, err
	}
	signature, err := base64.RawURLEncoding.DecodeString(event.Signature)
	if err != nil {
		return identityprotocol.Event{}, err
	}
	return identityprotocol.VerifyEvent(canonical, signature)
}

func createOwnerBundleForWitness(t *testing.T, witness *Service, identityID string, subject authority.OwnerSubject, recoveryKey ed25519.PrivateKey, now time.Time) discovery.OwnerAuthorityHistoryBundle {
	t.Helper()
	state, err := witness.identityResolver(now)(identityID, "", now)
	if err != nil {
		t.Fatal(err)
	}
	event, err := authority.NewAuthorityEvent(subject.ID, "1", "", authority.AuthorityCreateSubject, authority.SubjectCreatePayload{Subject: subject}, state, now)
	if err != nil {
		t.Fatal(err)
	}
	signed, err := authority.SignAuthorityEvent(event, recoveryKey)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(signed)
	if err != nil {
		t.Fatal(err)
	}
	return discovery.OwnerAuthorityHistoryBundle{Version: 1, Identity: identityID, Subject: subject.ID, Events: []json.RawMessage{raw}}
}

func TestLegacyApprovalStateIsBoundToWitnessKeyAndFailsClosedWhenCorrupt(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	_, history, recoveryKey, identityID := testIdentityHistory(t, 0x7d, 0x7e, now)
	service := newTestService(t)
	transition := makeIdentityTransition(t, history, recoveryKey, now)
	if _, err := service.ApproveLegacyIdentityTransition(history, transition, now.Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	_, otherWitnessKey, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	otherService, err := Open(service.dataRoot, otherWitnessKey)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := otherService.ApproveLegacyIdentityTransition(history, transition, now.Add(2*time.Second)); !errors.Is(err, ErrLegacyApproval) {
		t.Fatalf("approval state was not bound to the witness key: %v", err)
	}
	path := filepath.Join(service.dataRoot, "legacy-transition-approvals", string(identitywitness.GlobalIdentity)+"-"+identityID+".json")
	encoded, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	digest, err := service.InventoryDigest()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if missing, err := service.InventoryDigest(); err == nil && missing == digest {
		t.Fatal("missing legacy approval did not change backup inventory")
	}
	var record legacyApprovalRecord
	if json.Unmarshal(encoded, &record) != nil {
		t.Fatal("approval record could not be decoded")
	}
	record.State = "unknown"
	corrupt, err := json.Marshal(record)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, corrupt, 0600); err != nil {
		t.Fatal("could not create malformed approval fixture")
	}
	if _, err := service.InventoryDigest(); !errors.Is(err, ErrInventory) {
		t.Fatalf("corrupt approval admitted to inventory: %v", err)
	}
	if _, err := service.ApproveLegacyIdentityTransition(history, transition, now.Add(3*time.Second)); !errors.Is(err, ErrStateUnavailable) {
		t.Fatalf("malformed approval state was not fail-closed: %v", err)
	}
}

func TestApproveLegacyOwnerSubjectRequiresWitnessedControllerAndExactHistory(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	identity, _, recoveryKey, identityID := testIdentityHistory(t, 0x7b, 0x7c, now)
	service := newTestService(t)
	subject, err := authority.NewPersonOwnerSubject(identityID, "1", now, strings.NewReader(strings.Repeat("q", 64)))
	if err != nil {
		t.Fatal(err)
	}
	bundle := createOwnerBundle(t, identity, identityID, subject, recoveryKey, now)
	transition := makeOwnerTransition(t, identity, bundle, recoveryKey, now)
	if _, err := service.ApproveLegacyOwnerSubjectTransition(bundle, transition, now.Add(time.Second)); !errors.Is(err, ErrNotFound) {
		t.Fatalf("OwnerSubject accepted before controlling identity: %v", err)
	}
	if _, err := service.ApproveLegacyIdentityTransition(identity, makeIdentityTransition(t, identity, recoveryKey, now), now.Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	snapshot, err := service.ApproveLegacyOwnerSubjectTransition(bundle, transition, now.Add(2*time.Second))
	if err != nil || snapshot.Subject.ID != subject.ID || snapshot.Sequence != "1" {
		t.Fatalf("OwnerSubject transition failed: snapshot=%+v err=%v", snapshot, err)
	}
	if _, err := service.ApproveLegacyOwnerSubjectTransition(bundle, transition, now.Add(3*time.Second)); err != nil {
		t.Fatalf("OwnerSubject exact replay failed: %v", err)
	}
	changed := bundle
	changed.Events = append([]json.RawMessage(nil), bundle.Events...)
	changed.Events[0] = json.RawMessage(`{"changed":true}`)
	if _, err := service.ApproveLegacyOwnerSubjectTransition(changed, transition, now.Add(3*time.Second)); !errors.Is(err, ErrLegacyApproval) {
		t.Fatalf("changed OwnerSubject history accepted: %v", err)
	}
	_, wrongPrivate, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	wrongSigner, err := identitywitness.SignLegacyTransition(identitywitness.OwnerSubject, bundle.Subject, transition.Sequence, transition.HeadHash, transition.HistoryHash, now, wrongPrivate)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := service.ApproveLegacyOwnerSubjectTransition(bundle, wrongSigner, now.Add(3*time.Second)); !errors.Is(err, ErrLegacyApproval) {
		t.Fatalf("wrong OwnerSubject signer accepted: %v", err)
	}
	if _, err := service.Checkpoint(identitywitness.OwnerSubject, subject.ID, testNonce(), now.Add(4*time.Second)); err != nil {
		t.Fatalf("approved OwnerSubject was not checkpointable: %v", err)
	}
}

func makeIdentityTransition(t *testing.T, bundle globalidentity.HistoryBundle, recoveryKey ed25519.PrivateKey, now time.Time) identitywitness.LegacyTransition {
	t.Helper()
	summary, err := globalidentity.SummarizeHistoryBundle(bundle)
	if err != nil {
		t.Fatal(err)
	}
	digest, err := digestJSON(bundle)
	if err != nil {
		t.Fatal(err)
	}
	transition, err := identitywitness.SignLegacyTransition(identitywitness.GlobalIdentity, summary.IdentityID, summary.Sequence, summary.HeadHash, digest, now, recoveryKey)
	if err != nil {
		t.Fatal(err)
	}
	return transition
}

func createOwnerBundle(t *testing.T, identity globalidentity.HistoryBundle, identityID string, subject authority.OwnerSubject, recoveryKey ed25519.PrivateKey, now time.Time) discovery.OwnerAuthorityHistoryBundle {
	t.Helper()
	service := newTestService(t)
	if _, err := service.PublishIdentityHistory(identity); err != nil {
		t.Fatal(err)
	}
	state, err := service.identityResolver(now)(identityID, "", now)
	if err != nil {
		t.Fatal(err)
	}
	event, err := authority.NewAuthorityEvent(subject.ID, "1", "", authority.AuthorityCreateSubject, authority.SubjectCreatePayload{Subject: subject}, state, now)
	if err != nil {
		t.Fatal(err)
	}
	signed, err := authority.SignAuthorityEvent(event, recoveryKey)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(signed)
	if err != nil {
		t.Fatal(err)
	}
	return discovery.OwnerAuthorityHistoryBundle{Version: 1, Identity: identityID, Subject: subject.ID, Events: []json.RawMessage{raw}}
}

func makeOwnerTransition(t *testing.T, identity globalidentity.HistoryBundle, bundle discovery.OwnerAuthorityHistoryBundle, recoveryKey ed25519.PrivateKey, now time.Time) identitywitness.LegacyTransition {
	service := newTestService(t)
	if _, err := service.PublishIdentityHistory(identity); err != nil {
		t.Fatalf("publish identity for owner transition: %v", err)
	}
	snapshot, err := service.preflightOwner(bundle, service.identityResolver(now), now)
	if err != nil {
		t.Fatalf("preflight owner transition: %v", err)
	}
	digest, err := digestJSON(bundle)
	if err != nil {
		t.Fatalf("digest owner transition: %v", err)
	}
	transition, err := identitywitness.SignLegacyTransition(identitywitness.OwnerSubject, bundle.Subject, snapshot.Sequence, snapshot.HeadHash, digest, now, recoveryKey)
	if err != nil {
		t.Fatalf("sign owner transition kind=%s subject=%q seq=%q head=%q digest=%q: %v", identitywitness.OwnerSubject, bundle.Subject, snapshot.Sequence, snapshot.HeadHash, digest, err)
	}
	return transition
}
