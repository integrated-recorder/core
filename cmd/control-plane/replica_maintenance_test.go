package main

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/integrated-recorder/core/internal/identitywitness"
)

func TestMaintenanceUsesCurrentTimeForWitnessAfterSlowPeer(t *testing.T) {
	start := time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC)
	now := start
	const subject = "os_AAAAAAAAAAAAAAAAAAAAAA"
	head := "sha256:" + strings.Repeat("a", 64)
	nonce, err := identitywitness.NewNonce()
	if err != nil {
		t.Fatal(err)
	}
	var keys []identitywitness.WitnessKey
	var signers []ed25519.PrivateKey
	for range 3 {
		public, private, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		id, err := identitywitness.KeyID(public)
		if err != nil {
			t.Fatal(err)
		}
		keys = append(keys, identitywitness.WitnessKey{ID: id, PublicKey: public})
		signers = append(signers, private)
	}
	trust, err := identitywitness.NewTrustSet(keys, 2)
	if err != nil {
		t.Fatal(err)
	}
	slowPeer := errors.New("two unavailable peers")
	checked := false
	pass := replicaMaintenanceStages(func() time.Time { return now },
		func(context.Context, time.Time) error {
			now = now.Add(2 * tombstoneDeliveryTimeout)
			return slowPeer
		}, nil,
		func(_ context.Context, observed time.Time) error {
			checked = true
			var receipts []identitywitness.Receipt
			for _, signer := range signers[:2] {
				r, err := identitywitness.SignReceipt(identitywitness.Checkpoint{
					SubjectKind: identitywitness.OwnerSubject, SubjectID: subject, Sequence: "1", HeadHash: head, Nonce: nonce,
					IssuedAt: now.Format(time.RFC3339), ExpiresAt: now.Add(15 * time.Second).Format(time.RFC3339),
				}, signer)
				if err != nil {
					t.Fatal(err)
				}
				receipts = append(receipts, r)
			}
			if _, err := identitywitness.VerifyQuorum(trust, receipts, identitywitness.OwnerSubject, subject, "1", head, nonce, observed); err != nil {
				t.Errorf("current quorum denied after slow peer: stage lag %v: %v", now.Sub(observed), err)
			}
			return nil
		})
	if err := pass(t.Context(), start); !checked || !errors.Is(err, slowPeer) {
		t.Fatalf("stage skipped or error lost: %v", err)
	}
}

func TestMaintenanceStopsOnCancellationOrClockRollback(t *testing.T) {
	for _, cancelled := range []bool{false, true} {
		start := time.Now().UTC()
		now := start
		ctx, cancel := context.WithCancel(t.Context())
		pass := replicaMaintenanceStages(func() time.Time { return now },
			func(context.Context, time.Time) error {
				if cancelled {
					cancel()
				} else {
					now = now.Add(-time.Second)
				}
				return nil
			},
			func(context.Context, time.Time) error {
				t.Fatal("entered next phase without valid time or context")
				return nil
			})
		err := pass(ctx, start)
		cancel()
		if err == nil || errors.Is(err, context.Canceled) != cancelled {
			t.Fatalf("cancelled=%t err=%v", cancelled, err)
		}
	}
}
