package authority

import (
	"context"
	"errors"
	"time"

	"github.com/integrated-recorder/core/internal/discovery"
	"github.com/integrated-recorder/core/internal/globalidentity"
	"github.com/integrated-recorder/core/internal/identitywitness"
)

const identityFederationRefreshTimeout = 10 * time.Second

// FederatedIdentityResolver obtains remote signed history from every
// configured HTTPS mirror for each authorization decision and accepts only an
// exact agreement. Discovery remains a transport mirror, never a signer.
type FederatedIdentityResolver struct {
	registry   *globalidentity.HistoryRegistry
	federation *discovery.FederationClient
	witness    identitywitness.FreshnessVerifier
}

func NewFederatedIdentityResolver(registry *globalidentity.HistoryRegistry, federation *discovery.FederationClient, witness identitywitness.FreshnessVerifier) *FederatedIdentityResolver {
	return &FederatedIdentityResolver{registry: registry, federation: federation, witness: witness}
}

// Refresh fetches from all configured providers, imports each valid history
// before deciding whether to authorize, and leaves divergent or forked state
// frozen in the durable local registry. It never selects one branch on a
// mismatch. Provider agreement is operational freshness evidence only and
// assumes the configured operators are not all colluding to replay stale data.
func (r *FederatedIdentityResolver) Refresh(ctx context.Context, identityID string, now time.Time) error {
	_, _, err := r.refreshHead(ctx, identityID, now, time.Now())
	return err
}

func (r *FederatedIdentityResolver) refreshHead(ctx context.Context, identityID string, now, started time.Time) (string, time.Time, error) {
	if r == nil || r.registry == nil || r.federation == nil || r.witness == nil || ctx == nil || identityID == "" || now.IsZero() {
		return "", time.Time{}, ErrStaleIdentity
	}
	lookup, lookupErr := r.federation.LookupIdentityHistory(ctx, identityID, now)
	var importErr error
	for _, bundle := range lookup.Bundles {
		if err := r.registry.Import(bundle); err != nil && !errors.Is(err, globalidentity.ErrHistoryStale) {
			importErr = errors.Join(importErr, err)
		}
	}
	if importErr != nil {
		if projection, err := r.registry.AuthorityProjection(identityID); err == nil && projection.Frozen {
			return "", time.Time{}, ErrFrozenIdentity
		}
	}
	if lookupErr != nil || importErr != nil || !lookup.Complete || !lookup.Agreed || lookup.Summary.IdentityID != identityID {
		return "", time.Time{}, ErrStaleIdentity
	}
	projection, err := r.registry.AuthorityProjection(identityID)
	if err != nil {
		return "", time.Time{}, ErrStaleIdentity
	}
	if projection.Frozen {
		return "", time.Time{}, ErrFrozenIdentity
	}
	if projection.HeadHash != lookup.Summary.HeadHash {
		return "", time.Time{}, ErrStaleIdentity
	}
	until, err := r.witnessDeadline(ctx, identityID, lookup.Summary.Sequence, lookup.Summary.HeadHash, now, started)
	return projection.HeadHash, until, err
}

func (r *FederatedIdentityResolver) VerifyLocalHead(ctx context.Context, identityID, sequence, headHash string, now time.Time) error {
	_, err := r.witnessDeadline(ctx, identityID, sequence, headHash, now, time.Now())
	return err
}

func (r *FederatedIdentityResolver) witnessDeadline(ctx context.Context, identityID, sequence, headHash string, now, started time.Time) (time.Time, error) {
	if r == nil || ctx == nil || identityID == "" || now.IsZero() {
		return time.Time{}, ErrStaleIdentity
	}
	client, ok := r.witness.(identitywitness.CheckpointLookup)
	if !ok {
		return time.Time{}, ErrStaleIdentity
	}
	// Discovery and history replay run before the nonce challenge. Charge
	// their elapsed time without changing the caller's clock domain or
	// extending the original local freshness cap.
	cp, _, err := client.Lookup(ctx, identitywitness.GlobalIdentity, identityID, sequence, headHash, now.Add(time.Since(started)))
	if err != nil || cp.SubjectKind != identitywitness.GlobalIdentity || cp.SubjectID != identityID || cp.Sequence != sequence || cp.HeadHash != headHash {
		return time.Time{}, ErrStaleIdentity
	}
	until, err := time.Parse(time.RFC3339, cp.ExpiresAt)
	if err != nil || ctx.Err() != nil || !until.After(now.Add(time.Since(started))) {
		return time.Time{}, ErrStaleIdentity
	}
	if limit := now.Add(maxIdentityFreshness); until.After(limit) {
		until = limit
	}
	return until, nil
}

// Resolve implements AuthorityIdentityResolver for remote identities. Each
// authorization decision refreshes every configured provider; a previous
// successful lookup is not a lease and cannot mask a newly published revoke,
// fork, or provider outage. Local recording remains independent of this path.
func (r *FederatedIdentityResolver) Resolve(identityID, headHash string, now time.Time) (IdentityState, error) {
	return r.resolve(identityID, headHash, now, time.Now())
}

func (r *FederatedIdentityResolver) resolve(identityID, headHash string, now, started time.Time) (IdentityState, error) {
	if r == nil || r.registry == nil || r.federation == nil || identityID == "" || now.IsZero() {
		return IdentityState{}, ErrStaleIdentity
	}
	ctx, cancel := context.WithTimeout(context.Background(), identityFederationRefreshTimeout)
	defer cancel()
	observedHead, until, err := r.refreshHead(ctx, identityID, now, started)
	if err != nil {
		return IdentityState{}, err
	}
	current, err := r.registry.AuthorityProjection(identityID)
	if err != nil {
		return IdentityState{}, ErrStaleIdentity
	}
	if current.Frozen {
		return IdentityState{}, ErrFrozenIdentity
	}
	if current.HeadHash != observedHead {
		return IdentityState{}, ErrStaleIdentity
	}
	projection := current
	if headHash != "" && headHash != current.HeadHash {
		projection, err = r.registry.AuthorityProjectionAt(identityID, headHash)
		if err != nil {
			return IdentityState{}, ErrStaleIdentity
		}
	}
	if projection.Frozen {
		return IdentityState{}, ErrFrozenIdentity
	}
	projection.VerifiedAt = now.UTC()
	state, err := identityStateFromProjection(projection, now)
	if err != nil {
		return IdentityState{}, err
	}
	if ctx.Err() != nil || !now.Add(time.Since(started)).Before(until) {
		return IdentityState{}, ErrStaleIdentity
	}
	state.FreshUntil = until
	return state, nil
}

func IdentityStateResolverFromFederated(local *globalidentity.Store, remote *FederatedIdentityResolver) AuthorityIdentityResolver {
	return func(identityID, headHash string, now time.Time) (IdentityState, error) {
		started := time.Now()
		if local != nil {
			snapshot, initialized, err := local.Snapshot()
			if err != nil {
				return IdentityState{}, ErrStaleIdentity
			}
			if initialized && snapshot.IdentityID == identityID {
				// A local durable history is authoritative for local capture and UI,
				// but a restored old backup is not proof of distributed freshness.
				// The independent witness, rather than Discovery, confirms the local
				// head for external authority decisions.
				state, stateErr := IdentityStateFromStore(local, now)
				if stateErr != nil || remote == nil {
					return IdentityState{}, ErrStaleIdentity
				}
				if headHash != "" && headHash != snapshot.HeadHash {
					state, stateErr = IdentityStateFromStoreAt(local, headHash, now)
					if stateErr != nil {
						return IdentityState{}, ErrStaleIdentity
					}
				}
				ctx, cancel := context.WithTimeout(context.Background(), identityFederationRefreshTimeout)
				defer cancel()
				until, err := remote.witnessDeadline(ctx, identityID, snapshot.Sequence, snapshot.HeadHash, now, started)
				if err != nil {
					return IdentityState{}, err
				}
				// A concurrent import or local revocation while awaiting the
				// witness must not lend its fresh deadline to a different head.
				latest, present, err := local.Snapshot()
				if err != nil || !present || latest.Frozen || latest.IdentityID != identityID || latest.HeadHash != snapshot.HeadHash || (headHash == "" && state.HeadHash != snapshot.HeadHash) {
					return IdentityState{}, ErrStaleIdentity
				}
				if ctx.Err() != nil || !now.Add(time.Since(started)).Before(until) {
					return IdentityState{}, ErrStaleIdentity
				}
				state.VerifiedAt = now.UTC()
				state.FreshUntil = until
				return state, nil
			}
		}
		return remote.resolve(identityID, headHash, now, started)
	}
}
