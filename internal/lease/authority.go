package lease

import (
	"bytes"
	"context"
	"reflect"
	"time"

	"github.com/integrated-recorder/core/internal/authority"
)

// DurableAuthority binds replica management commands to the current
// OwnerSubject log and an exact grant chain already present in that log.
// Peer-supplied grants are never trusted merely because their signatures are
// valid; the chain must also be committed in the durable, unfrozen subject log.
type DurableAuthority struct {
	Store       *authority.Store
	Resolve     authority.AuthorityIdentityResolver
	observation *authority.PublicationObservation
}

func (a DurableAuthority) Authorize(ctx context.Context, subjectID, archiveID, snapshotID, action string, audience authority.Principal, chain []authority.SignedGrant, now time.Time) error {
	if ctx == nil || now.IsZero() {
		return ErrDenied
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	clock := func() time.Time { return now }
	if observed := a.observation; observed != nil {
		// Stay in the caller's clock domain. Include elapsed time while
		// resolving the controller or waiting for the authority lock.
		if now.Before(observed.ObservedAt) || !now.Before(observed.ExpiresAt) {
			return ErrDenied
		}
		start := time.Now()
		clock = func() time.Time { return now.Add(time.Since(start)) }
	}
	// A preflight authorizes no later mutation. Use the publication checks
	// with an empty effect so a stale head cannot pass just this path.
	err := a.AuthorizeAndRun(ctx, subjectID, archiveID, snapshotID, action, audience, chain, clock,
		func(check func() error) error { return check() }, ctx.Err)
	if err != nil {
		return ErrDenied
	}
	return nil
}

// AuthorizeAndRun rechecks the exact grant against durable authority while
// holding the authority mutation lock through a short publication callback.
// This orders a local revoke, transfer, or policy change either before the
// publication (denied) or after it completes. The callback must not call back
// into the authority Store.
func (a DurableAuthority) AuthorizeAndRun(ctx context.Context, subjectID, archiveID, snapshotID, action string, audience authority.Principal, chain []authority.SignedGrant, clock func() time.Time, guard authority.PublicationGuard, publish func() error) error {
	if ctx == nil || ctx.Err() != nil || a.Store == nil || a.Resolve == nil || clock == nil || len(chain) == 0 || publish == nil {
		return ErrDenied
	}
	return a.Store.AuthorizeChainAtObservation(a.observation, subjectID, chain, a.Resolve, clock, audience, archiveID, snapshotID, action, guard, publish)
}

func equalGrantChains(a, b []authority.SignedGrant) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if !reflect.DeepEqual(a[i].Grant, b[i].Grant) || !bytes.Equal(a[i].Signature, b[i].Signature) {
			return false
		}
	}
	return true
}
