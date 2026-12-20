package main

import (
	"bytes"
	"crypto/ecdh"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/integrated-recorder/core/internal/globalidentity"
	"github.com/integrated-recorder/core/internal/identityprotocol"
	"github.com/integrated-recorder/core/internal/identitywitness"
	"github.com/integrated-recorder/core/internal/witnessservice"
)

func TestApproveTransitionCommandRequiresExactInteractiveConfirmation(t *testing.T) {
	dataDir := filepath.Join(t.TempDir(), "witness-data")
	if err := os.Mkdir(dataDir, 0700); err != nil {
		t.Fatal(err)
	}
	witnessPublic, witnessPrivate, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	_ = witnessPublic
	keyPath := filepath.Join(t.TempDir(), "witness-key.pem")
	if err := os.WriteFile(keyPath, marshalPrivateKey(t, witnessPrivate), 0600); err != nil {
		t.Fatal(err)
	}
	witnessService, err := witnessservice.Open(dataDir, witnessPrivate)
	if err != nil {
		t.Fatal(err)
	}
	witnessID := witnessService.WitnessID()
	bundle, recoveryKey, identityID, now := cliLegacyIdentityFixture(t)
	summary, err := globalidentity.SummarizeHistoryBundle(bundle)
	if err != nil {
		t.Fatal(err)
	}
	digest, err := witnessservice.DigestLegacyHistory(bundle)
	if err != nil {
		t.Fatal(err)
	}
	transition, err := identitywitness.SignLegacyTransition(identitywitness.GlobalIdentity, identityID, summary.Sequence, summary.HeadHash, digest, now, recoveryKey)
	if err != nil {
		t.Fatal(err)
	}
	transitionFilePath := filepath.Join(t.TempDir(), "integrated-recorder-identity-witness-transition.json")
	transitionFileBytes, err := json.Marshal(struct {
		History    globalidentity.HistoryBundle     `json:"history"`
		Transition identitywitness.LegacyTransition `json:"transition"`
	}{History: bundle, Transition: transition})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(transitionFilePath, transitionFileBytes, 0600); err != nil {
		t.Fatal(err)
	}
	args := []string{"approve-transition", "--data-dir", dataDir, "--signing-key", keyPath, "--transition-file", transitionFilePath}
	approvalPath := filepath.Join(dataDir, "legacy-transition-approvals", "global_identity-"+identityID+".json")

	var stdout, stderr bytes.Buffer
	if err := runWithInput(args, strings.NewReader("APPROVE "+witnessID+" "+identityID+" "+string(identitywitness.GlobalIdentity)+" "+identityID+" "+summary.Sequence+" "+summary.HeadHash+" "+digest+" "+transition.IssuedAt+"\n"), &stdout, &stderr, false); err == nil {
		t.Fatal("non-interactive transition approval was accepted")
	}
	if _, err := os.Lstat(approvalPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("non-interactive attempt wrote an approval record: %v", err)
	}
	if err := runWithInput(args, strings.NewReader("APPROVE wrong\n"), &stdout, &stderr, true); err == nil {
		t.Fatal("confirmation not bound to displayed subject/head/digest was accepted")
	}
	if _, err := os.Lstat(approvalPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("mismatched confirmation wrote an approval record: %v", err)
	}

	confirmation := "APPROVE " + witnessID + " " + identityID + " " + string(identitywitness.GlobalIdentity) + " " + identityID + " " + summary.Sequence + " " + summary.HeadHash + " " + digest + " " + transition.IssuedAt + "\n"
	stdout.Reset()
	if err := runWithInput(args, strings.NewReader(confirmation), &stdout, &stderr, true); err != nil {
		t.Fatalf("exact interactive transition approval failed: %v", err)
	}
	if !strings.Contains(stdout.String(), "witness_id="+witnessID) || !strings.Contains(stdout.String(), "controller_identity_id="+identityID) || !strings.Contains(stdout.String(), "subject_id="+identityID) || !strings.Contains(stdout.String(), "head_hash="+summary.HeadHash) || !strings.Contains(stdout.String(), "history_sha256="+digest) || !strings.Contains(stdout.String(), "issued_at="+transition.IssuedAt) {
		t.Fatalf("approval prompt omitted reviewed transition binding: %q", stdout.String())
	}
	if strings.Contains(stderr.String(), "PRIVATE KEY") || strings.Contains(stdout.String(), "PRIVATE KEY") {
		t.Fatal("approval command exposed private key material")
	}
	if _, err := os.Stat(approvalPath); err != nil {
		t.Fatalf("durable operator approval record missing: %v", err)
	}
	service, err := witnessservice.Open(dataDir, witnessPrivate)
	if err != nil {
		t.Fatal(err)
	}
	nonce, err := identitywitness.NewNonce()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := service.Checkpoint(identitywitness.GlobalIdentity, identityID, nonce, time.Now().UTC().Truncate(time.Second)); err != nil {
		t.Fatalf("approved identity is not usable for witness checkpoint: %v", err)
	}
}

func TestApproveTransitionCommandRejectsRecoveryKeyFlag(t *testing.T) {
	var stdout, stderr bytes.Buffer
	err := runWithInput([]string{"approve-transition", "--recovery-key", "/private/key"}, strings.NewReader(""), &stdout, &stderr, true)
	if err == nil {
		t.Fatal("CLI accepted a recovery private-key flag")
	}
	if strings.Contains(err.Error(), "/private/key") || strings.Contains(stderr.String(), "/private/key") {
		t.Fatal("CLI error echoed a private key path")
	}
}

func cliLegacyIdentityFixture(t *testing.T) (globalidentity.HistoryBundle, ed25519.PrivateKey, string, time.Time) {
	t.Helper()
	now := time.Now().UTC().Truncate(time.Second)
	recoveryKey := ed25519.NewKeyFromSeed(bytes.Repeat([]byte{0x71}, ed25519.SeedSize))
	publicKey := recoveryKey.Public().(ed25519.PublicKey)
	identityID, err := identityprotocol.IdentityID(publicKey)
	if err != nil {
		t.Fatal(err)
	}
	keyID, err := identityprotocol.KeyID(publicKey)
	if err != nil {
		t.Fatal(err)
	}
	encryptionPrivate, err := ecdh.X25519().NewPrivateKey(bytes.Repeat([]byte{0x72}, 32))
	if err != nil {
		t.Fatal(err)
	}
	genesisInput, err := json.Marshal(map[string]any{
		"event_version": identityprotocol.EventVersion, "identity_id": identityID, "sequence": "0",
		"previous_event_hash": nil, "operation": "genesis", "issued_at": now.Format(time.RFC3339),
		"signer_key_id": keyID, "signer_public_key": base64.RawURLEncoding.EncodeToString(publicKey),
		"payload": map[string]any{
			"credential_id":                  base64.RawURLEncoding.EncodeToString(bytes.Repeat([]byte{0x73}, 16)),
			"identity_format":                "global-identity/v1",
			"recovery_encryption_public_key": base64.RawURLEncoding.EncodeToString(encryptionPrivate.PublicKey().Bytes()),
			"webauthn_challenge":             base64.RawURLEncoding.EncodeToString(bytes.Repeat([]byte{0x74}, 32)),
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	canonical, signature, err := identityprotocol.SignEvent(genesisInput, recoveryKey)
	if err != nil {
		t.Fatal(err)
	}
	bundle := globalidentity.HistoryBundle{
		Format: globalidentity.HistoryBundleVersion, IdentityID: identityID,
		Events: []globalidentity.HistoryEvent{{CanonicalEvent: base64.RawURLEncoding.EncodeToString(canonical), Signature: base64.RawURLEncoding.EncodeToString(signature)}},
	}
	if _, err := globalidentity.SummarizeHistoryBundle(bundle); err != nil {
		t.Fatal(err)
	}
	return bundle, recoveryKey, identityID, now
}

func TestOfflineInventoryRequiresExistingHeadsAndExternalTrust(t *testing.T) {
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	_, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "priv.pem")
	if err := os.WriteFile(path, marshalPrivateKey(t, key), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("IR_WITNESS_DATA_DIR", dir)
	t.Setenv("IR_WITNESS_SIGNING_KEY", path)
	t.Setenv("IR_IDENTITY_WITNESS_CONFIG", "")
	var out bytes.Buffer
	if err := run([]string{"backup-inventory"}, &out, &out); err == nil || out.Len() != 0 {
		t.Fatal("empty recovery inventory accepted")
	}
	s, err := witnessservice.Open(dir, key)
	if err != nil {
		t.Fatal(err)
	}
	genesis, _, _, _ := cliLegacyIdentityFixture(t)
	if _, err := s.PublishIdentityHistory(genesis); err != nil {
		t.Fatal(err)
	}
	digest, err := s.InventoryDigest()
	if err != nil {
		t.Fatal(err)
	}
	if err := run([]string{"backup-inventory"}, &out, &out); err != nil || out.String() != digest+"\n" {
		t.Fatal("unexpected inventory output")
	}
	out.Reset()
	if err := run([]string{"verify-restore", "--expected-inventory", digest}, &out, &out); !errors.Is(err, identitywitness.ErrTrustSet) || out.Len() != 0 {
		t.Fatal("restore accepted without external trust or produced output")
	}
}

func TestInventoryDiagnosticsDoNotIncludeUnderlyingErrors(t *testing.T) {
	for _, err := range []error{identitywitness.ErrConflict, identitywitness.ErrTrustSet, identitywitness.ErrQuorum, identitywitness.ErrExpired, witnessservice.ErrInventory} {
		msg := inventoryFailure(errors.Join(err, errors.New("/private/secret-key")))
		if msg == "" || strings.Contains(msg, "private") {
			t.Fatal("unsafe inventory error")
		}
	}
}
