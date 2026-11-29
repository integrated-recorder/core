package witnessservice

import (
	"bytes"
	"crypto/ecdh"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-webauthn/webauthn/webauthn"
	"github.com/integrated-recorder/core/internal/authority"
	"github.com/integrated-recorder/core/internal/discovery"
	"github.com/integrated-recorder/core/internal/globalidentity"
	"github.com/integrated-recorder/core/internal/identityprotocol"
	"github.com/integrated-recorder/core/internal/identitywitness"
)

func TestGlobalIdentityEnrollmentAdvanceReplayAndRestart(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	bundle, next, privateKey, identityID := testIdentityHistory(t, 0x31, 0x41, now)
	service := newTestService(t)
	if _, err := service.PublishIdentityHistory(next); !errors.Is(err, ErrBootstrapRequired) {
		t.Fatalf("non-genesis first enrollment accepted: %v", err)
	}
	if _, err := service.PublishIdentityHistory(bundle); err != nil {
		t.Fatalf("publish genesis: %v", err)
	}
	if _, err := service.PublishIdentityHistory(next); err != nil {
		t.Fatalf("publish first successor: %v", err)
	}
	if _, err := service.PublishIdentityHistory(bundle); !errors.Is(err, ErrStale) {
		t.Fatalf("replayed old prefix did not fail stale: %v", err)
	}
	checkpoint, err := service.Checkpoint(identitywitness.GlobalIdentity, identityID, testNonce(), now.Add(time.Second))
	if err != nil || checkpoint.Checkpoint.Sequence != "1" || checkpoint.Checkpoint.HeadHash != historyHead(t, next) {
		t.Fatalf("checkpoint not derived from advanced durable history: checkpoint=%+v err=%v", checkpoint, err)
	}
	verifyReceipt(t, checkpoint, service.private.Public().(ed25519.PublicKey))
	_ = privateKey
	restarted, err := Open(service.dataRoot, service.private)
	if err != nil {
		t.Fatalf("reopen witness service: %v", err)
	}
	restartedCheckpoint, err := restarted.Checkpoint(identitywitness.GlobalIdentity, identityID, testNonce(), now.Add(2*time.Second))
	if err != nil || restartedCheckpoint.Checkpoint.Sequence != "1" || restartedCheckpoint.Checkpoint.HeadHash != checkpoint.Checkpoint.HeadHash {
		t.Fatalf("restart changed witnessed head: checkpoint=%+v err=%v", restartedCheckpoint, err)
	}
}

func TestValidIdentityForkFreezesCheckpointAndSurvivesRestart(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	first, _, privateKey, identityID := testIdentityHistory(t, 0x32, 0x42, now)
	second, _, _, secondID := testIdentityHistory(t, 0x32, 0x43, now)
	if secondID != identityID {
		t.Fatal("fork fixture must share recovery identity")
	}
	service := newTestService(t)
	if _, err := service.PublishIdentityHistory(first); err != nil {
		t.Fatal(err)
	}
	if _, err := service.PublishIdentityHistory(second); !errors.Is(err, ErrFrozen) {
		t.Fatalf("valid competing genesis was not frozen: %v", err)
	}
	if _, err := service.Checkpoint(identitywitness.GlobalIdentity, identityID, testNonce(), now); !errors.Is(err, ErrFrozen) {
		t.Fatalf("frozen identity received a checkpoint: %v", err)
	}
	restarted, err := Open(service.dataRoot, privateKey)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := restarted.Checkpoint(identitywitness.GlobalIdentity, identityID, testNonce(), now); !errors.Is(err, ErrFrozen) {
		t.Fatalf("restart lost identity fork freeze: %v", err)
	}
}

func TestRecoveryResolvedIdentityForkResumesWitnessCheckpoint(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	first, _, recoveryKey, identityID := testIdentityHistory(t, 0x36, 0x47, now)
	second, _, _, _ := testIdentityHistory(t, 0x36, 0x48, now)
	service := newTestService(t)
	if _, err := service.PublishIdentityHistory(first); err != nil {
		t.Fatalf("publish genesis: %v", err)
	}
	if _, err := service.PublishIdentityHistory(second); !errors.Is(err, ErrFrozen) {
		t.Fatalf("conflicting signed history was not frozen: %v", err)
	}
	if _, err := service.Checkpoint(identitywitness.GlobalIdentity, identityID, testNonce(), now); !errors.Is(err, ErrFrozen) {
		t.Fatalf("frozen identity received checkpoint: %v", err)
	}

	resolved := resolveGenesisForkForWitness(t, first, second, recoveryKey)
	resolvedSummary, err := globalidentity.SummarizeHistoryBundle(resolved)
	if err != nil || resolvedSummary.Frozen || resolvedSummary.ForkCount != 1 || resolvedSummary.Sequence != "1" {
		t.Fatalf("resolution fixture summary=%+v err=%v", resolvedSummary, err)
	}
	// A corrupted root signature must not clear the witness freeze.
	malformed := resolved
	malformed.Events = append([]globalidentity.HistoryEvent(nil), resolved.Events...)
	last := malformed.Events[len(malformed.Events)-1]
	signature, decodeErr := base64.RawURLEncoding.DecodeString(last.Signature)
	if decodeErr != nil {
		t.Fatal(decodeErr)
	}
	signature[0] ^= 1
	malformed.Events[len(malformed.Events)-1].Signature = base64.RawURLEncoding.EncodeToString(signature)
	if _, err := service.PublishIdentityHistory(malformed); !errors.Is(err, ErrInvalid) {
		t.Fatalf("invalid resolution was not rejected: %v", err)
	}
	var resolutionEvent struct {
		Sequence  string         `json:"sequence"`
		Previous  string         `json:"previous_event_hash"`
		Operation string         `json:"operation"`
		Payload   map[string]any `json:"payload"`
	}
	resolutionBytes, err := base64.RawURLEncoding.DecodeString(last.CanonicalEvent)
	if err != nil || json.Unmarshal(resolutionBytes, &resolutionEvent) != nil {
		t.Fatalf("decode resolution fixture: %v", err)
	}
	unauthorizedKey := ed25519.NewKeyFromSeed(bytes.Repeat([]byte{0xe1}, ed25519.SeedSize))
	unauthorizedCanonical, unauthorizedSignature := signWitnessIdentityEvent(t, unauthorizedKey, identityID, resolutionEvent.Sequence, resolutionEvent.Previous, resolutionEvent.Operation, resolutionEvent.Payload)
	unauthorized := resolved
	unauthorized.Events = append([]globalidentity.HistoryEvent(nil), resolved.Events...)
	unauthorized.Events[len(unauthorized.Events)-1] = globalidentity.HistoryEvent{
		CanonicalEvent: base64.RawURLEncoding.EncodeToString(unauthorizedCanonical),
		Signature:      base64.RawURLEncoding.EncodeToString(unauthorizedSignature),
	}
	if _, err := service.PublishIdentityHistory(unauthorized); !errors.Is(err, ErrInvalid) {
		t.Fatalf("non-recovery-key resolution was not rejected: %v", err)
	}
	if _, err := service.PublishIdentityHistory(first); !errors.Is(err, ErrFrozen) {
		t.Fatalf("unresolved history was accepted after freeze: %v", err)
	}
	if _, err := service.Checkpoint(identitywitness.GlobalIdentity, identityID, testNonce(), now.Add(time.Second)); !errors.Is(err, ErrFrozen) {
		t.Fatalf("invalid resolution cleared freeze: %v", err)
	}

	accepted, err := service.PublishIdentityHistory(resolved)
	if err != nil || accepted.Frozen || accepted.ForkCount != 1 || accepted.Sequence != resolvedSummary.Sequence || accepted.HeadHash != resolvedSummary.HeadHash {
		t.Fatalf("authorized resolution not accepted: summary=%+v err=%v", accepted, err)
	}
	checkpoint, err := service.Checkpoint(identitywitness.GlobalIdentity, identityID, testNonce(), now.Add(2*time.Second))
	if err != nil || checkpoint.Checkpoint.Sequence != resolvedSummary.Sequence || checkpoint.Checkpoint.HeadHash != resolvedSummary.HeadHash {
		t.Fatalf("witness did not resume at exact resolution head: checkpoint=%+v err=%v", checkpoint, err)
	}
	restarted, err := Open(service.dataRoot, service.private)
	if err != nil {
		t.Fatal(err)
	}
	restartedCheckpoint, err := restarted.Checkpoint(identitywitness.GlobalIdentity, identityID, testNonce(), now.Add(3*time.Second))
	if err != nil || restartedCheckpoint.Checkpoint.Sequence != checkpoint.Checkpoint.Sequence || restartedCheckpoint.Checkpoint.HeadHash != checkpoint.Checkpoint.HeadHash {
		t.Fatalf("resolved checkpoint changed after restart: checkpoint=%+v err=%v", restartedCheckpoint, err)
	}
}

func resolveGenesisForkForWitness(t *testing.T, first, second globalidentity.HistoryBundle, recoveryKey ed25519.PrivateKey) globalidentity.HistoryBundle {
	t.Helper()
	identity := func(bundle globalidentity.HistoryBundle) (canonical, signature []byte, credentialID, challenge string) {
		t.Helper()
		canonical, err := base64.RawURLEncoding.DecodeString(bundle.Events[0].CanonicalEvent)
		if err != nil {
			t.Fatal(err)
		}
		signature, err = base64.RawURLEncoding.DecodeString(bundle.Events[0].Signature)
		if err != nil {
			t.Fatal(err)
		}
		var event struct {
			Payload struct {
				CredentialID string `json:"credential_id"`
				Challenge    string `json:"webauthn_challenge"`
			} `json:"payload"`
		}
		if err := json.Unmarshal(canonical, &event); err != nil {
			t.Fatal(err)
		}
		return canonical, signature, event.Payload.CredentialID, event.Payload.Challenge
	}
	genesis, signature, credentialID, challenge := identity(first)
	credentialBytes, err := base64.RawURLEncoding.DecodeString(credentialID)
	if err != nil {
		t.Fatal(err)
	}
	store, err := globalidentity.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := store.CreateGenesis(genesis, signature, bytes.Repeat([]byte{0x9}, 32), webauthn.Credential{ID: credentialBytes, PublicKey: []byte("fixture-public-key")}, challenge); err != nil {
		t.Fatalf("create recovery-root fixture: %v", err)
	}
	if err := store.ImportHistory(second, ""); !errors.Is(err, globalidentity.ErrIdentityFork) {
		t.Fatalf("second signed genesis did not create retained fork: %v", err)
	}
	choices, err := store.ForkChoices()
	if err != nil || len(choices) != 1 {
		t.Fatalf("fork choices=%+v err=%v", choices, err)
	}
	choice := choices[0]
	resolution, resolutionSignature := signWitnessIdentityEvent(t, recoveryKey, first.IdentityID, "1", choice.FirstHeadHash, "fork_resolve", map[string]any{
		"fork_id": choice.ForkID, "previous_event_hash": choice.PreviousHash,
		"first_head_hash": choice.FirstHeadHash, "second_head_hash": choice.SecondHeadHash,
		"selected_head_hash": choice.FirstHeadHash,
	})
	if err := store.ApplyForkResolution(resolution, resolutionSignature); err != nil {
		t.Fatalf("apply recovery-root resolution: %v", err)
	}
	bundle, err := store.ExportHistory()
	if err != nil {
		t.Fatal(err)
	}
	return bundle
}

func signWitnessIdentityEvent(t *testing.T, key ed25519.PrivateKey, identityID, sequence, previous, operation string, payload map[string]any) ([]byte, []byte) {
	t.Helper()
	public := key.Public().(ed25519.PublicKey)
	keyID, err := identityprotocol.KeyID(public)
	if err != nil {
		t.Fatal(err)
	}
	input, err := json.Marshal(map[string]any{
		"event_version": identityprotocol.EventVersion, "identity_id": identityID,
		"sequence": sequence, "previous_event_hash": previous, "operation": operation,
		"issued_at": time.Now().UTC().Format(time.RFC3339), "signer_key_id": keyID,
		"signer_public_key": base64.RawURLEncoding.EncodeToString(public), "payload": payload,
	})
	if err != nil {
		t.Fatal(err)
	}
	canonical, signature, err := identityprotocol.SignEvent(input, key)
	if err != nil {
		t.Fatal(err)
	}
	return canonical, signature
}

func TestConcurrentValidIdentitySuccessorsFreezeWithoutChoosing(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	genesis, firstBranch, privateKey, identityID := testIdentityHistory(t, 0x33, 0x44, now)
	_, secondBranch, _, _ := testIdentityHistory(t, 0x33, 0x45, now)
	service := newTestService(t)
	if _, err := service.PublishIdentityHistory(genesis); err != nil {
		t.Fatal(err)
	}
	var wait sync.WaitGroup
	wait.Add(2)
	errs := make(chan error, 2)
	for _, branch := range []globalidentity.HistoryBundle{firstBranch, secondBranch} {
		branch := branch
		go func() {
			defer wait.Done()
			_, err := service.PublishIdentityHistory(branch)
			errs <- err
		}()
	}
	wait.Wait()
	close(errs)
	accepted, frozen := 0, 0
	for err := range errs {
		switch {
		case err == nil:
			accepted++
		case errors.Is(err, ErrFrozen):
			frozen++
		default:
			t.Fatalf("unexpected concurrent fork result: %v", err)
		}
	}
	if accepted > 1 || frozen < 1 || accepted+frozen != 2 {
		t.Fatalf("concurrent fork outcomes accepted=%d frozen=%d", accepted, frozen)
	}
	if _, err := service.Checkpoint(identitywitness.GlobalIdentity, identityID, testNonce(), now.Add(time.Second)); !errors.Is(err, ErrFrozen) {
		t.Fatalf("concurrent fork selected a head: %v", err)
	}
	_ = privateKey
}

func TestOwnerSubjectRequiresWitnessedIdentityAndValidatesDurableAuthority(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	identityBundle, _, identityPrivate, identityID := testIdentityHistory(t, 0x35, 0x46, now)
	service := newTestService(t)
	subject, err := authority.NewPersonOwnerSubject(identityID, "1", now, bytes.NewReader(bytes.Repeat([]byte{0x55}, 16)))
	if err != nil {
		t.Fatal(err)
	}
	bundle := ownerSubjectCreateBundle(t, identityID, subject, identityPrivate, now)
	if _, err := service.PublishOwnerAuthorityHistory(bundle, now); !errors.Is(err, ErrNotFound) {
		t.Fatalf("OwnerSubject was accepted before identity enrollment: %v", err)
	}
	if _, err := service.PublishIdentityHistory(identityBundle); err != nil {
		t.Fatal(err)
	}
	longFirstHistory := bundle
	longFirstHistory.Events = append(append([]json.RawMessage(nil), bundle.Events...), bundle.Events[0])
	if _, err := service.PublishOwnerAuthorityHistory(longFirstHistory, now); !errors.Is(err, ErrBootstrapRequired) {
		t.Fatalf("first OwnerSubject enrollment accepted a multi-event history: %v", err)
	}
	snapshot, err := service.PublishOwnerAuthorityHistory(bundle, now)
	if err != nil || snapshot.Sequence != "1" || snapshot.Subject.ID != subject.ID {
		t.Fatalf("valid OwnerSubject history rejected: snapshot=%+v err=%v", snapshot, err)
	}
	receipt, err := service.Checkpoint(identitywitness.OwnerSubject, subject.ID, testNonce(), now)
	if err != nil || receipt.Checkpoint.Sequence != "1" {
		t.Fatalf("OwnerSubject checkpoint missing: receipt=%+v err=%v", receipt, err)
	}
	verifyReceipt(t, receipt, service.private.Public().(ed25519.PublicKey))
	restarted, err := Open(service.dataRoot, service.private)
	if err != nil {
		t.Fatalf("restart with durable OwnerSubject: %v", err)
	}
	if _, err := restarted.Checkpoint(identitywitness.OwnerSubject, subject.ID, testNonce(), now.Add(time.Second)); err != nil {
		t.Fatalf("OwnerSubject checkpoint did not survive restart: %v", err)
	}
}

func TestOwnerSubjectForkIsPersistedAndNeverWitnessed(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	identityBundle, _, identityPrivate, identityID := testIdentityHistory(t, 0x35, 0x46, now)
	service := newTestService(t)
	if _, err := service.PublishIdentityHistory(identityBundle); err != nil {
		t.Fatal(err)
	}
	subject, err := authority.NewPersonOwnerSubject(identityID, "1", now, bytes.NewReader(bytes.Repeat([]byte{0x59}, 16)))
	if err != nil {
		t.Fatal(err)
	}
	first := ownerSubjectCreateBundle(t, identityID, subject, identityPrivate, now)
	if _, err := service.PublishOwnerAuthorityHistory(first, now); err != nil {
		t.Fatalf("publish initial OwnerSubject: %v", err)
	}
	competingSubject := subject
	competingSubject.CreatedAt = now.Add(-time.Hour)
	competing := ownerSubjectCreateBundle(t, identityID, competingSubject, identityPrivate, now)
	if _, err := service.PublishOwnerAuthorityHistory(competing, now); !errors.Is(err, ErrFrozen) {
		t.Fatalf("valid competing OwnerSubject genesis was not frozen: %v", err)
	}
	if _, err := service.Checkpoint(identitywitness.OwnerSubject, subject.ID, testNonce(), now); !errors.Is(err, ErrFrozen) {
		t.Fatalf("forked OwnerSubject received a checkpoint: %v", err)
	}
	restarted, err := Open(service.dataRoot, service.private)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := restarted.Checkpoint(identitywitness.OwnerSubject, subject.ID, testNonce(), now.Add(time.Second)); !errors.Is(err, ErrFrozen) {
		t.Fatalf("restart lost OwnerSubject fork freeze: %v", err)
	}
}

func TestHTTPHandlerBoundsAndStrictlyValidatesHistoryRequests(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	bundle, _, _, identityID := testIdentityHistory(t, 0x36, 0x47, now)
	service := newTestService(t)
	handler := service.Handler()
	genesisJSON, err := json.Marshal(bundle)
	if err != nil {
		t.Fatal(err)
	}
	duplicate := bytes.Replace(genesisJSON, []byte(`"identity_id":`), []byte(`"identity_id":"duplicate","identity_id":`), 1)
	deeplyNested := []byte(strings.Repeat("[", 66) + "0" + strings.Repeat("]", 66))
	for _, body := range [][]byte{duplicate, []byte(`{"unknown":true}`), deeplyNested, bytes.Repeat([]byte("x"), maxIdentityHistoryBody+1)} {
		recorder := httptest.NewRecorder()
		request := httptest.NewRequest(http.MethodPut, "/v1/histories/global_identity/"+identityID, bytes.NewReader(body))
		handler.ServeHTTP(recorder, request)
		if recorder.Code != http.StatusBadRequest {
			t.Fatalf("invalid publication returned %d body=%s", recorder.Code, recorder.Body.String())
		}
	}
	get := httptest.NewRecorder()
	handler.ServeHTTP(get, httptest.NewRequest(http.MethodGet, "/v1/checkpoints/global_identity/"+identityID+"?nonce="+testNonce(), nil))
	if get.Code != http.StatusNotFound {
		t.Fatalf("unregistered identity returned checkpoint: %d", get.Code)
	}
	accepted := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodPut, "/v1/histories/global_identity/"+identityID, bytes.NewReader(genesisJSON))
	handler.ServeHTTP(accepted, request)
	if accepted.Code != http.StatusOK {
		t.Fatalf("valid genesis publication failed: %d %s", accepted.Code, accepted.Body.String())
	}
	checkpoint := httptest.NewRecorder()
	handler.ServeHTTP(checkpoint, httptest.NewRequest(http.MethodGet, "/v1/checkpoints/global_identity/"+identityID+"?nonce="+testNonce(), nil))
	if checkpoint.Code != http.StatusOK || strings.Contains(checkpoint.Body.String(), "private") {
		t.Fatalf("valid checkpoint response: %d %s", checkpoint.Code, checkpoint.Body.String())
	}
}

func TestCorruptDurableHistoryFailsClosed(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	bundle, _, _, identityID := testIdentityHistory(t, 0x37, 0x48, now)
	service := newTestService(t)
	if _, err := service.PublishIdentityHistory(bundle); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(service.dataRoot, "identity-history", "security", "global-identity-registry-v1.json")
	if err := os.WriteFile(path, []byte("not-json"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := service.Checkpoint(identitywitness.GlobalIdentity, identityID, testNonce(), now); !errors.Is(err, ErrStateUnavailable) {
		t.Fatalf("corrupt durable state received checkpoint: %v", err)
	}
}

func TestOpenRejectsInconsistentEd25519PrivateKeyBeforeCreatingState(t *testing.T) {
	_, privateKey, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	privateKey[len(privateKey)-1] ^= 1 // Keep the seed but corrupt the stored public half.
	root := filepath.Join(t.TempDir(), "witness-state")

	if _, err := Open(root, privateKey); !errors.Is(err, ErrInvalid) {
		t.Fatalf("inconsistent key pair was accepted: %v", err)
	}
	if _, err := os.Stat(root); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("invalid key created witness state: stat err=%v", err)
	}
}

func newTestService(t *testing.T) *Service {
	t.Helper()
	_, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	if err := os.Chmod(root, 0700); err != nil {
		t.Fatal(err)
	}
	service, err := Open(root, private)
	if err != nil {
		t.Fatal(err)
	}
	return service
}

func testIdentityHistory(t *testing.T, seedByte, credentialByte byte, now time.Time) (globalidentity.HistoryBundle, globalidentity.HistoryBundle, ed25519.PrivateKey, string) {
	t.Helper()
	privateKey := ed25519.NewKeyFromSeed(bytes.Repeat([]byte{seedByte}, ed25519.SeedSize))
	publicKey := privateKey.Public().(ed25519.PublicKey)
	identityID, err := identityprotocol.IdentityID(publicKey)
	if err != nil {
		t.Fatal(err)
	}
	keyID, err := identityprotocol.KeyID(publicKey)
	if err != nil {
		t.Fatal(err)
	}
	encryptionPrivate, err := ecdh.X25519().NewPrivateKey(bytes.Repeat([]byte{credentialByte}, 32))
	if err != nil {
		t.Fatal(err)
	}
	challenge := bytes.Repeat([]byte{credentialByte}, 32)
	credentialID := base64.RawURLEncoding.EncodeToString(bytes.Repeat([]byte{credentialByte}, 16))
	genesisInput, err := json.Marshal(map[string]any{
		"event_version":       identityprotocol.EventVersion,
		"identity_id":         identityID,
		"sequence":            "0",
		"previous_event_hash": nil,
		"operation":           "genesis",
		"issued_at":           now.Format(time.RFC3339),
		"signer_key_id":       keyID,
		"signer_public_key":   base64.RawURLEncoding.EncodeToString(publicKey),
		"payload": map[string]any{
			"credential_id":                  credentialID,
			"identity_format":                "global-identity/v1",
			"recovery_encryption_public_key": base64.RawURLEncoding.EncodeToString(encryptionPrivate.PublicKey().Bytes()),
			"webauthn_challenge":             base64.RawURLEncoding.EncodeToString(challenge),
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	canonical, signature, err := identityprotocol.SignEvent(genesisInput, privateKey)
	if err != nil {
		t.Fatal(err)
	}
	genesis := globalidentity.HistoryBundle{
		Format: globalidentity.HistoryBundleVersion, IdentityID: identityID,
		Events: []globalidentity.HistoryEvent{{CanonicalEvent: base64.RawURLEncoding.EncodeToString(canonical), Signature: base64.RawURLEncoding.EncodeToString(signature)}},
	}
	genesisSummary, err := globalidentity.SummarizeHistoryBundle(genesis)
	if err != nil {
		t.Fatalf("invalid generated genesis fixture: %v", err)
	}
	challenge2 := base64.RawURLEncoding.EncodeToString(bytes.Repeat([]byte{credentialByte + 1}, 32))
	credentialID2 := base64.RawURLEncoding.EncodeToString(bytes.Repeat([]byte{credentialByte + 1}, 16))
	nextInput, err := json.Marshal(map[string]any{
		"event_version":       identityprotocol.EventVersion,
		"identity_id":         identityID,
		"sequence":            "1",
		"previous_event_hash": genesisSummary.HeadHash,
		"operation":           "credential_add",
		"issued_at":           now.Add(time.Second).Format(time.RFC3339),
		"signer_key_id":       keyID,
		"signer_public_key":   base64.RawURLEncoding.EncodeToString(publicKey),
		"payload":             map[string]any{"credential_id": credentialID2, "webauthn_challenge": challenge2},
	})
	if err != nil {
		t.Fatal(err)
	}
	nextCanonical, nextSignature, err := identityprotocol.SignEvent(nextInput, privateKey)
	if err != nil {
		t.Fatal(err)
	}
	next := globalidentity.HistoryBundle{Format: genesis.Format, IdentityID: identityID, Events: append(append([]globalidentity.HistoryEvent(nil), genesis.Events...), globalidentity.HistoryEvent{CanonicalEvent: base64.RawURLEncoding.EncodeToString(nextCanonical), Signature: base64.RawURLEncoding.EncodeToString(nextSignature)})}
	if _, err := globalidentity.SummarizeHistoryBundle(next); err != nil {
		t.Fatalf("invalid generated successor fixture: %v", err)
	}
	return genesis, next, privateKey, identityID
}

func ownerSubjectCreateBundle(t *testing.T, identityID string, subject authority.OwnerSubject, identityPrivate ed25519.PrivateKey, now time.Time) discovery.OwnerAuthorityHistoryBundle {
	t.Helper()
	service := newTestService(t)
	bundle, _, _, _ := testIdentityHistory(t, 0x35, 0x46, now)
	if _, err := service.PublishIdentityHistory(bundle); err != nil {
		t.Fatal(err)
	}
	resolver := service.identityResolver(now)
	identityState, err := resolver(identityID, "", now)
	if err != nil {
		t.Fatal(err)
	}
	event, err := authority.NewAuthorityEvent(subject.ID, "1", "", authority.AuthorityCreateSubject, authority.SubjectCreatePayload{Subject: subject}, identityState, now)
	if err != nil {
		t.Fatal(err)
	}
	signed, err := authority.SignAuthorityEvent(event, identityPrivate)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(signed)
	if err != nil {
		t.Fatal(err)
	}
	return discovery.OwnerAuthorityHistoryBundle{Version: 1, Identity: identityID, Subject: subject.ID, Events: []json.RawMessage{raw}}
}

func historyHead(t *testing.T, bundle globalidentity.HistoryBundle) string {
	t.Helper()
	summary, err := globalidentity.SummarizeHistoryBundle(bundle)
	if err != nil {
		t.Fatal(err)
	}
	return summary.HeadHash
}

func verifyReceipt(t *testing.T, receipt identitywitness.Receipt, publicKey ed25519.PublicKey) {
	t.Helper()
	canonical, err := identitywitness.CanonicalCheckpoint(receipt.Checkpoint)
	if err != nil {
		t.Fatal(err)
	}
	signature, err := base64.RawURLEncoding.DecodeString(receipt.Signature)
	if err != nil || !ed25519.Verify(publicKey, append([]byte("IR/identity-witness-checkpoint/v1/sign\x00"), canonical...), signature) {
		t.Fatal("witness signature did not verify")
	}
}

func testNonce() string {
	return base64.RawURLEncoding.EncodeToString(bytes.Repeat([]byte{0x61}, 32))
}
