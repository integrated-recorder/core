package identitywitness

import (
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"
)

const (
	testIdentityID = "gi_AAAAAAAAAAAAAAAAAAAAAA"
	testSubjectID  = "os_AAAAAAAAAAAAAAAAAAAAAA"
	testHead       = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	testHeadOther  = "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
)

type witnessFixture struct {
	private ed25519.PrivateKey
	key     WitnessKey
}

func newWitnessFixture(t *testing.T) witnessFixture {
	t.Helper()
	public, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	id, err := KeyID(public)
	if err != nil {
		t.Fatal(err)
	}
	return witnessFixture{private: private, key: WitnessKey{ID: id, PublicKey: public}}
}

func newTestTrust(t *testing.T, threshold int) (*TrustSet, []witnessFixture) {
	t.Helper()
	fixtures := []witnessFixture{newWitnessFixture(t), newWitnessFixture(t), newWitnessFixture(t)}
	keys := make([]WitnessKey, len(fixtures))
	for i := range fixtures {
		keys[i] = fixtures[i].key
	}
	trust, err := NewTrustSet(keys, threshold)
	if err != nil {
		t.Fatal(err)
	}
	return trust, fixtures
}

func receiptFor(t *testing.T, fixture witnessFixture, kind SubjectKind, id, seq, head, nonce string, now time.Time) Receipt {
	t.Helper()
	checkpoint := Checkpoint{
		SubjectKind: kind, SubjectID: id, Sequence: seq, HeadHash: head,
		Nonce: nonce, IssuedAt: now.UTC().Truncate(time.Second).Format(time.RFC3339),
		ExpiresAt: now.UTC().Truncate(time.Second).Add(time.Minute).Format(time.RFC3339),
	}
	receipt, err := SignReceipt(checkpoint, fixture.private)
	if err != nil {
		t.Fatal(err)
	}
	return receipt
}

func testNonce() string { return base64.RawURLEncoding.EncodeToString(make([]byte, 32)) }

func TestVerifyQuorumAcceptsDistinctWitnessesForExactCheckpoint(t *testing.T) {
	trust, fixtures := newTestTrust(t, 2)
	now := time.Date(2026, 11, 27, 12, 0, 0, 0, time.UTC)
	nonce := testNonce()
	receipts := []Receipt{
		receiptFor(t, fixtures[0], GlobalIdentity, testIdentityID, "7", testHead, nonce, now),
		receiptFor(t, fixtures[1], GlobalIdentity, testIdentityID, "7", testHead, nonce, now),
	}
	got, err := VerifyQuorum(trust, receipts, GlobalIdentity, testIdentityID, "7", testHead, nonce, now.Add(10*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if got.SubjectKind != GlobalIdentity || got.SubjectID != testIdentityID || got.Sequence != "7" || got.HeadHash != testHead || got.Nonce != nonce {
		t.Fatalf("unexpected checkpoint: %+v", got)
	}
	if _, err := VerifyQuorum(trust, receipts[:1], GlobalIdentity, testIdentityID, "7", testHead, nonce, now); !errors.Is(err, ErrQuorum) {
		t.Fatalf("one witness unexpectedly met threshold: %v", err)
	}
}

func TestVerifyQuorumSupportsOwnerSubjectCheckpoints(t *testing.T) {
	trust, fixtures := newTestTrust(t, 2)
	now := time.Date(2026, 11, 27, 12, 0, 0, 0, time.UTC)
	nonce := testNonce()
	receipts := []Receipt{
		receiptFor(t, fixtures[0], OwnerSubject, testSubjectID, "1", testHead, nonce, now),
		receiptFor(t, fixtures[1], OwnerSubject, testSubjectID, "1", testHead, nonce, now),
	}
	if _, err := VerifyQuorum(trust, receipts, OwnerSubject, testSubjectID, "1", testHead, nonce, now); err != nil {
		t.Fatal(err)
	}
}

func TestVerifyQuorumAllowsIndependentWitnessClockWindows(t *testing.T) {
	trust, fixtures := newTestTrust(t, 2)
	now := time.Date(2026, 11, 27, 12, 0, 0, 0, time.UTC)
	nonce := testNonce()
	first := receiptFor(t, fixtures[0], GlobalIdentity, testIdentityID, "7", testHead, nonce, now)
	second := receiptFor(t, fixtures[1], GlobalIdentity, testIdentityID, "7", testHead, nonce, now.Add(5*time.Second))
	if _, err := VerifyQuorum(trust, []Receipt{first, second}, GlobalIdentity, testIdentityID, "7", testHead, nonce, now.Add(10*time.Second)); err != nil {
		t.Fatalf("independent signed clock windows prevented agreement: %v", err)
	}
}

func TestVerifyQuorumRejectsWrongNonce(t *testing.T) {
	trust, fixtures := newTestTrust(t, 2)
	now := time.Date(2026, 11, 27, 12, 0, 0, 0, time.UTC)
	receipts := []Receipt{
		receiptFor(t, fixtures[0], GlobalIdentity, testIdentityID, "7", testHead, testNonce(), now),
		receiptFor(t, fixtures[1], GlobalIdentity, testIdentityID, "7", testHead, testNonce(), now),
	}
	_, err := VerifyQuorum(trust, receipts, GlobalIdentity, testIdentityID, "7", testHead, base64.RawURLEncoding.EncodeToString(bytesOf(1)), now)
	if !errors.Is(err, ErrReplay) {
		t.Fatalf("wrong challenge did not fail closed: %v", err)
	}
}

func TestVerifyQuorumRejectsStaleFutureAndExpiredReceipts(t *testing.T) {
	trust, fixtures := newTestTrust(t, 2)
	now := time.Date(2026, 11, 27, 12, 0, 0, 0, time.UTC)
	nonce := testNonce()
	tests := []struct {
		name    string
		issued  time.Time
		expires time.Time
		at      time.Time
		want    error
	}{
		{name: "stale", issued: now.Add(-3 * time.Minute), expires: now.Add(-time.Minute), at: now, want: ErrExpired},
		{name: "future", issued: now.Add(time.Minute), expires: now.Add(2 * time.Minute), at: now, want: ErrExpired},
		{name: "expired", issued: now.Add(-time.Minute), expires: now, at: now, want: ErrExpired},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			receipts := make([]Receipt, 2)
			for i := range receipts {
				checkpoint := Checkpoint{SubjectKind: GlobalIdentity, SubjectID: testIdentityID, Sequence: "7", HeadHash: testHead, Nonce: nonce, IssuedAt: tc.issued.UTC().Format(time.RFC3339), ExpiresAt: tc.expires.UTC().Format(time.RFC3339)}
				receipts[i], _ = SignReceipt(checkpoint, fixtures[i].private)
			}
			_, err := VerifyQuorum(trust, receipts, GlobalIdentity, testIdentityID, "7", testHead, nonce, tc.at)
			if !errors.Is(err, tc.want) {
				t.Fatalf("error=%v want %v", err, tc.want)
			}
		})
	}
}

func TestVerifyQuorumRejectsDuplicateWitnessAndConflictingHeads(t *testing.T) {
	trust, fixtures := newTestTrust(t, 2)
	now := time.Date(2026, 11, 27, 12, 0, 0, 0, time.UTC)
	nonce := testNonce()
	first := receiptFor(t, fixtures[0], GlobalIdentity, testIdentityID, "7", testHead, nonce, now)
	if _, err := VerifyQuorum(trust, []Receipt{first, first}, GlobalIdentity, testIdentityID, "7", testHead, nonce, now); !errors.Is(err, ErrQuorum) {
		t.Fatalf("duplicate witness counted: %v", err)
	}
	conflicting := receiptFor(t, fixtures[1], GlobalIdentity, testIdentityID, "7", testHeadOther, nonce, now)
	if _, err := VerifyQuorum(trust, []Receipt{first, conflicting}, GlobalIdentity, testIdentityID, "7", testHead, nonce, now); !errors.Is(err, ErrConflict) {
		t.Fatalf("conflicting valid heads were not frozen: %v", err)
	}
}

func TestVerifyQuorumRejectsBadSignature(t *testing.T) {
	trust, fixtures := newTestTrust(t, 2)
	now := time.Date(2026, 11, 27, 12, 0, 0, 0, time.UTC)
	nonce := testNonce()
	first := receiptFor(t, fixtures[0], GlobalIdentity, testIdentityID, "7", testHead, nonce, now)
	second := receiptFor(t, fixtures[1], GlobalIdentity, testIdentityID, "7", testHead, nonce, now)
	second.Signature = base64.RawURLEncoding.EncodeToString(make([]byte, ed25519.SignatureSize))
	if _, err := VerifyQuorum(trust, []Receipt{first, second}, GlobalIdentity, testIdentityID, "7", testHead, nonce, now); !errors.Is(err, ErrQuorum) {
		t.Fatalf("bad signature unexpectedly counted: %v", err)
	}
}

func TestTrustSetRejectsInvalidAndDuplicateKeys(t *testing.T) {
	first, second := newWitnessFixture(t), newWitnessFixture(t)
	if _, err := NewTrustSet([]WitnessKey{first.key, first.key}, 2); !errors.Is(err, ErrTrustSet) {
		t.Fatalf("duplicate key accepted: %v", err)
	}
	badID := second.key
	badID.ID = first.key.ID
	if _, err := NewTrustSet([]WitnessKey{first.key, badID}, 2); !errors.Is(err, ErrTrustSet) {
		t.Fatalf("mismatched key ID accepted: %v", err)
	}
	if _, err := NewTrustSet([]WitnessKey{first.key, second.key}, 1); !errors.Is(err, ErrTrustSet) {
		t.Fatalf("single-witness threshold accepted: %v", err)
	}
	copyKey, err := NewTrustSet([]WitnessKey{first.key, second.key}, 2)
	if err != nil {
		t.Fatal(err)
	}
	first.key.PublicKey[0] ^= 0xff
	if _, ok := copyKey.keys[fixturesID(t, first.private)]; !ok {
		t.Fatal("trust set did not retain defensive public-key copy")
	}
}

func TestSignReceiptRejectsMalformedFieldsAndOverlongTTL(t *testing.T) {
	fixture := newWitnessFixture(t)
	now := time.Date(2026, 11, 27, 12, 0, 0, 0, time.UTC)
	base := Checkpoint{SubjectKind: GlobalIdentity, SubjectID: testIdentityID, Sequence: "0", HeadHash: testHead, Nonce: testNonce(), IssuedAt: now.Format(time.RFC3339), ExpiresAt: now.Add(time.Minute).Format(time.RFC3339)}
	for name, mutate := range map[string]func(*Checkpoint){
		"subject":           func(c *Checkpoint) { c.SubjectID = "owner" },
		"kind":              func(c *Checkpoint) { c.SubjectKind = "discovery" },
		"sequence":          func(c *Checkpoint) { c.Sequence = "00" },
		"sequence overflow": func(c *Checkpoint) { c.Sequence = "18446744073709551616" },
		"head":              func(c *Checkpoint) { c.HeadHash = "sha256:ABC" },
		"nonce":             func(c *Checkpoint) { c.Nonce = "short" },
		"timestamp":         func(c *Checkpoint) { c.IssuedAt = "2026-11-27T12:00:00+00:00" },
		"ttl":               func(c *Checkpoint) { c.ExpiresAt = now.Add(3 * time.Minute).Format(time.RFC3339) },
	} {
		t.Run(name, func(t *testing.T) {
			checkpoint := base
			mutate(&checkpoint)
			if _, err := SignReceipt(checkpoint, fixture.private); !errors.Is(err, ErrInvalid) {
				t.Fatalf("malformed checkpoint accepted: %v", err)
			}
		})
	}
}

func TestValidateWireJSONRejectsDuplicateUnknownAndTrailingFields(t *testing.T) {
	fixture := newWitnessFixture(t)
	now := time.Date(2026, 11, 27, 12, 0, 0, 0, time.UTC)
	receipt := receiptFor(t, fixture, GlobalIdentity, testIdentityID, "0", testHead, testNonce(), now)
	wire, err := jsonMarshal(receipt)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ValidateWireJSON(wire); err != nil {
		t.Fatalf("valid receipt rejected: %v", err)
	}
	for _, alias := range []string{
		strings.Replace(string(wire), `"signature":`, `"SIGNATURE":"ignored","signature":`, 1),
		strings.Replace(string(wire), `"protocol":`, `"Protocol":`, 1),
		strings.Replace(string(wire), `"sequence":`, `"\u017fequence":"0","sequence":`, 1),
	} {
		if _, err := ValidateWireJSON([]byte(alias)); !errors.Is(err, ErrInvalid) {
			t.Error("noncanonical receipt field accepted")
		}
	}
	duplicate := strings.Replace(string(wire), `"protocol":`, `"protocol":"ignored","protocol":`, 1)
	if _, err := ValidateWireJSON([]byte(duplicate)); !errors.Is(err, ErrInvalid) {
		t.Fatalf("duplicate field accepted: %v", err)
	}
	unknown := strings.Replace(string(wire), `"signature":`, `"extra":"x","signature":`, 1)
	if _, err := ValidateWireJSON([]byte(unknown)); !errors.Is(err, ErrInvalid) {
		t.Fatalf("unknown field accepted: %v", err)
	}
	if _, err := ValidateWireJSON(append(append([]byte(nil), wire...), []byte(` {}`)...)); !errors.Is(err, ErrInvalid) {
		t.Fatalf("trailing JSON accepted: %v", err)
	}
}

func fixturesID(t *testing.T, private ed25519.PrivateKey) string {
	t.Helper()
	id, err := KeyID(private.Public().(ed25519.PublicKey))
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func bytesOf(value byte) []byte {
	out := make([]byte, 32)
	for i := range out {
		out[i] = value
	}
	return out
}

func jsonMarshal(value any) ([]byte, error) { return json.Marshal(value) }

func TestQuorumOnlyCountsCanonicalReceiptsAndReturnsConservativeDeadline(t *testing.T) {
	trust, fixtures := newTestTrust(t, 2)
	now := time.Now().UTC().Truncate(time.Second)
	earlier := receiptFor(t, fixtures[0], GlobalIdentity, testIdentityID, "7", testHead, testNonce(), now.Add(-10*time.Second))
	later := receiptFor(t, fixtures[1], GlobalIdentity, testIdentityID, "7", testHead, testNonce(), now)
	checkpoint, err := VerifyQuorum(trust, []Receipt{later, earlier}, GlobalIdentity, testIdentityID, "7", testHead, testNonce(), now)
	if err != nil || checkpoint != earlier.Checkpoint {
		t.Errorf("expected earliest verified expiry, got %s err=%v", checkpoint.ExpiresAt, err)
	}
	earlier.Signature += "\n"
	if _, err := VerifyQuorum(trust, []Receipt{later, earlier}, GlobalIdentity, testIdentityID, "7", testHead, testNonce(), now); !errors.Is(err, ErrQuorum) {
		t.Errorf("noncanonical receipt counted toward threshold: %v", err)
	}
}

// A differently spelled field must never override a signed or pinned value.
func FuzzWitnessFieldNames(f *testing.F) {
	for _, key := range []string{"accepted", "ACCEPTED", "ſequence", "head_hash", "public_Key", "threshold", ""} {
		f.Add(key)
	}
	f.Fuzz(func(t *testing.T, key string) {
		if len(key) > 128 {
			return
		}
		encoded, err := json.Marshal(key)
		if err != nil {
			t.Fatal(err)
		}
		for _, name := range []string{"accepted", "sequence", "head_hash", "public_key", "threshold"} {
			payload := []byte(`{"` + name + `":false,` + string(encoded) + `:true}`)
			nested := append(append([]byte(`{"checkpoint":`), payload...), '}')
			want := key != "" && !strings.EqualFold(key, name) && strings.Trim(key, "abcdefghijklmnopqrstuvwxyz_") == ""
			if strictWitnessObject(payload) != want || strictWitnessObject(nested) != want {
				t.Fatal("unexpected witness property validation")
			}
		}
	})
}

func TestQuorumsMustIntersect(t *testing.T) {
	keys := make([]WitnessKey, 16)
	for i := range keys {
		keys[i] = newWitnessFixture(t).key
	}
	for n := 4; n <= len(keys); n++ {
		if _, err := NewTrustSet(keys[:n], n/2); !errors.Is(err, ErrTrustSet) {
			t.Errorf("accepted two disjoint groups of %d in %d pins: %v", n/2, n, err)
		}
		if _, err := NewTrustSet(keys[:n], n/2+1); err != nil {
			t.Fatalf("rejected majority of %d: %v", n, err)
		}
	}
}
