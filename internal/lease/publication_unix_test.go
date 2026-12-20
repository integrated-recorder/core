//go:build darwin || linux

package lease

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"
)

func TestReplicaPublicationHoldsLeaseLockAndRejectsStaleState(t *testing.T) {
	f := newLeaseFixture(t)
	ctx := context.Background()
	signed := f.signedOffer(t, f.offer.LeaseID)
	if _, err := f.store.IssueOffer(ctx, signed); err != nil {
		t.Fatal(err)
	}
	if _, err := f.store.Accept(ctx, f.signedAcceptance(t, signed)); err != nil {
		t.Fatal(err)
	}
	observed, err := f.store.BeginTransfer(ctx, f.offer.LeaseID)
	if err != nil {
		t.Fatal(err)
	}
	probe, err := os.OpenFile(filepath.Join(f.root, lockName), os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer probe.Close()
	called := false
	if err := f.store.PublishReplica(ctx, observed, func() error {
		called = true
		// A second open file description cannot enter the tombstone transaction
		// while the ciphertext rename/link is in progress. No timing assumption.
		if err := syscall.Flock(int(probe.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); !errors.Is(err, syscall.EWOULDBLOCK) {
			t.Fatalf("publication did not exclude competing commits: %v", err)
		}
		return nil
	}); err != nil || !called {
		t.Fatalf("publication called=%v err=%v", called, err)
	}
	deny := func(item Lease) {
		t.Helper()
		if err := f.store.PublishReplica(ctx, item, func() error { t.Fatal("stale publication"); return nil }); !errors.Is(err, ErrDenied) {
			t.Fatalf("expected denial: %v", err)
		}
	}
	changed := observed
	changed.Revision = "999"
	deny(changed)
	changed = observed
	changed.OfferHash = ""
	deny(changed)
	f.store.now = func() time.Time { return parseTime(f.offer.ExpiresAt) }
	deny(observed)
	f.store.now = func() time.Time { return f.now }
	tomb, err := SignTombstone(Tombstone{
		Version: TombstoneVersion, ArchiveID: f.offer.ArchiveID, DeletionEpoch: "1", ReasonCode: "owner_requested",
		IssuedAt: f.now.Add(time.Second).Format(time.RFC3339), AuthorizedEvidence: f.offer.AuthorizedEvidence,
	}, f.offer.OwnerSubjectID, f.owner, f.chain, f.ownerPrivate)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.store.AddTombstone(ctx, tomb); err != nil {
		t.Fatal(err)
	}
	deny(observed)
}
