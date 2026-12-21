package authority

import (
	"bytes"
	"crypto/ecdh"
	"crypto/ed25519"
	"errors"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/integrated-recorder/core/internal/cryptoarchive"
)

// A new transfer event hash is not evidence that the recipient actually
// moved forward from the last acknowledged archive key.
func TestRepeatedTransferRejectsPreviouslyAcknowledgedRekey(t *testing.T) {
	f := newAuthorityFixture(t)
	root := t.TempDir()
	store, err := Open(root)
	require := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	require(err)
	from, to := f.context().Identity, IdentityState{IdentityID: f.recipient.ID, HeadHash: "sha256:" + strings.Repeat("1", 64), VerifiedAt: f.now, FreshUntil: f.now.Add(5 * time.Minute), CurrentKeys: map[string]ed25519.PublicKey{f.recipient.key(): f.recipientPrivate.Public().(ed25519.PublicKey)}}
	for i, id := range []*IdentityState{&from, &to} {
		key, e := ecdh.X25519().NewPrivateKey(bytes.Repeat([]byte{byte(33 + i)}, 32))
		require(e)
		id.RecoveryEncryptionPublicKey = key.PublicKey().Bytes()
	}
	resolve := staticAuthorityResolver{from.IdentityID: from, to.IdentityID: to}.resolve
	createAuthoritySubjectWithArchives(t, store, f, resolve, []string{f.archiveID})
	fromKey, toKey := f.rootPrivate, f.recipientPrivate
	var first ArchiveRekeyEvidence
	for i := 0; i < 3; i++ {
		at := f.now.Add(time.Duration(i+1) * time.Minute)
		state, e := store.Snapshot(f.subject.ID, resolve, at)
		require(e)
		signed := func(state AuthoritySnapshot, op string, payload any, id IdentityState, key ed25519.PrivateKey) SignedAuthorityEvent {
			t.Helper()
			seq, e := nextDecimal(state.Sequence)
			require(e)
			event, e := NewAuthorityEventForSigner(f.subject.ID, seq, state.HeadHash, op, payload, Principal{Kind: PrincipalIdentity, ID: id.IdentityID}, id, at)
			require(e)
			result, e := SignAuthorityEvent(event, key)
			require(e)
			return result
		}
		dest := Principal{Kind: PrincipalIdentity, ID: to.IdentityID}
		offer, e := NewTransferOffer(VerificationContext{Subject: state.Subject, SubjectPolicyEpoch: state.Subject.PolicyEpoch, Identity: from, Now: at}, dest, at.Add(time.Hour), bytes.NewReader(bytes.Repeat([]byte{byte(80 + i)}, 64)))
		require(e)
		offer, e = BindRecipientHead(offer, to, at)
		require(e)
		proposed, e := SignTransferOffer(offer, fromKey)
		require(e)
		accepted, e := AcceptTransferOffer(proposed, toKey)
		require(e)
		require(store.Apply(signed(state, AuthorityTransfer, TransferPayload{Accepted: accepted}, from, fromKey), resolve, at))
		store, e = Open(root)
		require(e)
		pending, e := store.Snapshot(f.subject.ID, resolve, at)
		require(e)
		complete := func(ev ArchiveRekeyEvidence) error {
			return store.Apply(signed(pending, AuthorityCompleteRekey, CompleteRekeyPayload{TransferEventHash: pending.HeadHash, Archives: []ArchiveRekeyEvidence{ev}}, to, toKey), resolve, at)
		}
		entry := ArchiveRekeyEvidence{ArchiveID: f.archiveID, PreviousKeyEpoch: strconv.Itoa(i + 1), NewKeyEpoch: strconv.Itoa(i + 2), SnapshotCount: "2", HeadSnapshotID: "snap_" + strings.Repeat("a", 64), BundleSetCommitment: "sha256:" + strings.Repeat(strconv.Itoa(i+1), 64), EnvelopeSHA256: "sha256:" + strings.Repeat(strconv.Itoa(i+4), 64), RecipientKeyID: cryptoarchive.RecipientKeyID(to.RecoveryEncryptionPublicKey)}
		if i == 0 {
			first = entry
		}
		if i == 2 {
			if e := complete(first); !errors.Is(e, ErrAuthorityStale) {
				t.Fatalf("reused first transfer evidence accepted: %v", e)
			}
			for _, bad := range []func(*ArchiveRekeyEvidence){
				func(a *ArchiveRekeyEvidence) { a.PreviousKeyEpoch = "1" },
				func(a *ArchiveRekeyEvidence) { a.SnapshotCount = "1" },
				func(a *ArchiveRekeyEvidence) { a.SnapshotCount = "3" },
				func(a *ArchiveRekeyEvidence) { a.HeadSnapshotID = "snap_" + strings.Repeat("b", 64) },
			} {
				invalid := entry
				bad(&invalid)
				if e := complete(invalid); !errors.Is(e, ErrAuthorityStale) {
					t.Fatalf("regressive history accepted: %v", e)
				}
			}
		}
		if i == 2 {
			// Local key rotations and new snapshots between transfers are valid.
			entry.PreviousKeyEpoch, entry.NewKeyEpoch = "10", "11"
			entry.SnapshotCount, entry.HeadSnapshotID = "3", "snap_"+strings.Repeat("c", 64)
		}
		require(complete(entry))
		require(complete(entry))
		from, to = to, from
		fromKey, toKey = toKey, fromKey
	}
}
