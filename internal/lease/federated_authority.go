package lease

import (
	"context"
	"time"

	"github.com/integrated-recorder/core/internal/authority"
	"github.com/integrated-recorder/core/internal/discovery"
	"github.com/integrated-recorder/core/internal/identitywitness"
)

// FederatedAuthority refreshes the signed OwnerSubject event history from all
// configured mirrors at every external command boundary before consulting
// the local durable authority store. Mirror agreement is an operational
// freshness signal only; signatures and forks remain verified by authority.Store.
type FederatedAuthority struct {
	Store      *authority.Store
	Federation *discovery.FederationClient
	Witness    identitywitness.FreshnessVerifier
	Resolve    authority.AuthorityIdentityResolver
}

func (a FederatedAuthority) Authorize(ctx context.Context, subjectID, archiveID, snapshotID, action string, audience authority.Principal, chain []authority.SignedGrant, now time.Time) error {
	if ctx == nil || ctx.Err() != nil || a.Store == nil || a.Federation == nil || a.Witness == nil || a.Resolve == nil || now.IsZero() || len(chain) == 0 {
		return ErrDenied
	}
	if err := a.Store.SynchronizeFederatedHistory(ctx, subjectID, a.Federation, a.Witness, a.Resolve, now); err != nil {
		return ErrDenied
	}
	return (DurableAuthority{Store: a.Store, Resolve: a.Resolve}).Authorize(ctx, subjectID, archiveID, snapshotID, action, audience, chain, now)
}

// The non-caching verifier alone does not carry a validity deadline
// across the local locks. Require the actual signed lookup at publication.
type publicationWitness struct {
	client      identitywitness.CheckpointLookup
	observation *authority.PublicationObservation
}

func (w *publicationWitness) VerifyFreshness(ctx context.Context, kind identitywitness.SubjectKind, subject, sequence, head string, now time.Time) error {
	if kind != identitywitness.OwnerSubject || w.observation != nil {
		return ErrDenied
	}
	checkpoint, _, err := w.client.Lookup(ctx, kind, subject, sequence, head, now)
	if err != nil || checkpoint.SubjectKind != kind || checkpoint.SubjectID != subject || checkpoint.Sequence != sequence || checkpoint.HeadHash != head {
		return ErrDenied
	}
	expires, err := time.Parse(time.RFC3339, checkpoint.ExpiresAt)
	if err != nil || !expires.After(now) {
		return ErrDenied
	}
	w.observation = &authority.PublicationObservation{SubjectID: subject, HeadHash: head, ObservedAt: now, ExpiresAt: expires}
	return nil
}

// PreparePublication synchronizes federated identity history before the
// caller acquires any publication locks. The returned DurableAuthority still
// revalidates the current exact OwnerSubject chain under the durable authority
// mutation lock when AuthorizeAndRun is called. The caller must use the same
// subjectID for that final check.
func (a FederatedAuthority) PreparePublication(ctx context.Context, subjectID string, now time.Time) (DurableAuthority, error) {
	if ctx == nil || ctx.Err() != nil || subjectID == "" || a.Store == nil || a.Federation == nil || a.Witness == nil || a.Resolve == nil || now.IsZero() {
		return DurableAuthority{}, ErrDenied
	}
	client, ok := a.Witness.(identitywitness.CheckpointLookup)
	if !ok {
		return DurableAuthority{}, ErrDenied
	}
	witness := &publicationWitness{client: client}
	if err := a.Store.SynchronizeFederatedHistory(ctx, subjectID, a.Federation, witness, a.Resolve, now); err != nil || witness.observation == nil {
		return DurableAuthority{}, ErrDenied
	}
	return DurableAuthority{Store: a.Store, Resolve: a.Resolve, observation: witness.observation}, nil
}

// AuthorizeAndRun refreshes federated identity history and then holds the
// durable OwnerSubject mutation lock across the final exact-chain check and
// publication. Witness freshness is the latest successfully verified local
// observation; this method does not claim global consensus or prevent an
// unseen remote change from arriving after this operation.
func (a FederatedAuthority) AuthorizeAndRun(ctx context.Context, subjectID, archiveID, snapshotID, action string, audience authority.Principal, chain []authority.SignedGrant, clock func() time.Time, guard authority.PublicationGuard, publish func() error) error {
	if clock == nil || len(chain) == 0 || publish == nil {
		return ErrDenied
	}
	prepared, err := a.PreparePublication(ctx, subjectID, clock().UTC())
	if err != nil {
		return err
	}
	return prepared.AuthorizeAndRun(ctx, subjectID, archiveID, snapshotID, action, audience, chain, clock, guard, publish)
}

// CurrentOwnerSubject reads the local replay projection after command authorization.
// It does not replace Authorize's federation and witness freshness checks.
func (a FederatedAuthority) CurrentOwnerSubject(subjectID string, now time.Time) (authority.AuthoritySnapshot, error) {
	if a.Store == nil || a.Federation == nil || a.Witness == nil || a.Resolve == nil || now.IsZero() {
		return authority.AuthoritySnapshot{}, ErrDenied
	}
	return a.Store.Snapshot(subjectID, a.Resolve, now)
}
