package main

import (
	"context"
	"encoding/base64"
	"errors"
	"io"
	"sort"
	"strconv"
	"sync"
	"time"

	"github.com/integrated-recorder/core/internal/authority"
	"github.com/integrated-recorder/core/internal/globalidentity"
	"github.com/integrated-recorder/core/internal/identityprotocol"
	"github.com/integrated-recorder/core/internal/lease"
	"github.com/integrated-recorder/core/internal/nodeidentity"
	"github.com/integrated-recorder/core/internal/peerapi"
	"github.com/integrated-recorder/core/internal/peerprotocol"
	"github.com/integrated-recorder/core/internal/replicacoordinator"
	"github.com/integrated-recorder/core/internal/replication"
)

const (
	maxReplicaIntegrityChecksPerPass = 1
	replicaIntegrityCheckInterval    = 24 * time.Hour
	replicaIntegrityRetryInterval    = 5 * time.Minute
	replicaIntegrityCheckTimeout     = 30 * time.Minute
)

type replicaIntegrityLeaseStore interface {
	Snapshot(context.Context) ([]lease.Lease, []lease.TombstoneRecord, error)
	FailReadbackMismatch(context.Context, string, string, string, time.Time) (lease.Lease, error)
}

type replicaIntegrityPeerSessions interface {
	List() []peerapi.SessionInfo
	OpenCiphertextRange(context.Context, string, peerapi.RequestScope, string, string, uint64, int64, int64) (io.ReadCloser, error)
}

type replicaIntegrityCheck struct {
	offerHash  string
	revision   string
	nextObject int
	readback   replication.CiphertextReadback
	attempted  time.Time
	retryAfter time.Duration
}

// replicaIntegrityReconciler performs bounded, source-initiated readback of
// active remote replicas. Only a complete object read whose bytes disagree
// with the immutable signed offer changes source lease state. Transport,
// authorization, and availability errors are observations of uncertainty and
// never count as corruption.
type replicaIntegrityReconciler struct {
	leases   replicaIntegrityLeaseStore
	identity interface {
		Snapshot() (globalidentity.Snapshot, bool, error)
	}
	resolve authority.AuthorityIdentityResolver
	owners  interface {
		Snapshot(string, authority.AuthorityIdentityResolver, time.Time) (authority.AuthoritySnapshot, error)
		AuthorizeChain(string, []authority.SignedGrant, authority.AuthorityIdentityResolver, time.Time, authority.Principal, string, string, string) error
	}
	node interface {
		Info() (nodeidentity.Info, error)
		peerapi.PeerCommandSigner
	}
	peers      replicaIntegrityPeerSessions
	maxPerPass int
	interval   time.Duration
	clock      func() time.Time

	mu       sync.Mutex
	last     map[string]replicaIntegrityCheck
	cursorID string
}

type replicaIntegrityReconcileError struct{ stage string }

func (e replicaIntegrityReconcileError) Error() string {
	return "replica integrity reconciliation failed"
}
func (e replicaIntegrityReconcileError) DiagnosticStage() string {
	switch e.stage {
	case "identity", "node", "lease_state", "authority", "readback", "failure_persist":
		return e.stage
	default:
		return "unknown"
	}
}

func (r *replicaIntegrityReconciler) Reconcile(ctx context.Context, at time.Time) error {
	if r == nil || ctx == nil || ctx.Err() != nil || at.IsZero() || r.leases == nil || r.identity == nil ||
		r.resolve == nil || r.owners == nil || r.node == nil || r.peers == nil {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	now := at.UTC().Truncate(time.Second)
	identity, initialized, err := r.identity.Snapshot()
	if err != nil || !initialized || identity.IdentityID == "" || identity.Frozen {
		return replicaIntegrityReconcileError{stage: "identity"}
	}
	identityState, err := r.resolve(identity.IdentityID, "", now)
	if err != nil || !replicacoordinator.IdentityUsable(identityState, identity.IdentityID, now) {
		return replicaIntegrityReconcileError{stage: "identity"}
	}
	info, err := r.node.Info()
	if err != nil || info.NodeID == "" {
		return replicaIntegrityReconcileError{stage: "node"}
	}
	publicKey, err := base64.RawURLEncoding.DecodeString(info.PublicKey)
	derivedNodeID, deriveErr := identityprotocol.NodeID(publicKey)
	if err != nil || deriveErr != nil || derivedNodeID != info.NodeID ||
		!equalPublicKey(identityState.CurrentKeys[authority.PrincipalNode+":"+info.NodeID], publicKey) {
		return replicaIntegrityReconcileError{stage: "node"}
	}
	items, tombstones, err := r.leases.Snapshot(ctx)
	if err != nil {
		return replicaIntegrityReconcileError{stage: "lease_state"}
	}
	blocked := make(map[string]struct{}, len(tombstones))
	for _, item := range tombstones {
		if item.Signed.Tombstone.ArchiveID != "" {
			blocked[item.Signed.Tombstone.ArchiveID] = struct{}{}
		}
	}
	interval := r.interval
	if interval <= 0 {
		interval = replicaIntegrityCheckInterval
	}
	limit := r.maxPerPass
	if limit <= 0 || limit > maxReplicaIntegrityChecksPerPass {
		limit = maxReplicaIntegrityChecksPerPass
	}
	if r.last == nil {
		r.last = make(map[string]replicaIntegrityCheck)
	}
	clock := r.clock
	if clock == nil {
		clock = time.Now
	}
	// A pass may wait on another scan, and even a single object can
	// require multiple network reads. Never reuse an earlier delegation
	// across a change of command time.
	refresh := func() error {
		current := clock().UTC().Truncate(time.Second)
		if current.Before(now) {
			return replicaIntegrityReconcileError{stage: "readback"}
		}
		if current.After(now) {
			now = current
			state, resolveErr := r.resolve(identity.IdentityID, "", now)
			if resolveErr != nil || !replicacoordinator.IdentityUsable(state, identity.IdentityID, now) ||
				!equalPublicKey(state.CurrentKeys[authority.PrincipalNode+":"+info.NodeID], publicKey) {
				return replicaIntegrityReconcileError{stage: "identity"}
			}
			// Witness resolution may itself outlive the lease or observation.
			checked := clock().UTC().Truncate(time.Second)
			if checked.Before(now) || !state.FreshUntil.After(checked) {
				return replicaIntegrityReconcileError{stage: "identity"}
			}
			now = checked
			identityState = state
		}
		return nil
	}
	sessions := r.peers.List()
	candidates := make([]lease.Lease, 0)
	currentIDs := make(map[string]struct{})
	for _, item := range items {
		offer := item.Offer.Offer
		if item.Status == lease.StatusActive && item.Offer.Actor == (authority.Principal{Kind: authority.PrincipalNode, ID: info.NodeID}) &&
			offer.ProviderNodeID != "" && offer.ProviderNodeID != info.NodeID {
			currentIDs[offer.LeaseID] = struct{}{}
			candidates = append(candidates, item)
		}
	}
	for leaseID := range r.last {
		if _, exists := currentIDs[leaseID]; !exists {
			delete(r.last, leaseID)
		}
	}
	sort.Slice(candidates, func(i, j int) bool {
		return candidates[i].Offer.Offer.LeaseID < candidates[j].Offer.Offer.LeaseID
	})
	checked := 0
	var firstErr error
	start := sort.Search(len(candidates), func(i int) bool { return candidates[i].Offer.Offer.LeaseID > r.cursorID })
	if start == len(candidates) {
		start = 0
	}
	for offset := 0; offset < len(candidates); offset++ {
		item := candidates[(start+offset)%len(candidates)]
		if ctx.Err() != nil {
			return ctx.Err()
		}
		offer := item.Offer.Offer
		if err := refresh(); err != nil {
			return err
		}
		if !item.CommittedExpiry().After(now) {
			continue
		}
		if _, tombstoned := blocked[offer.ArchiveID]; tombstoned {
			continue
		}
		progress := r.last[offer.LeaseID]
		if progress.offerHash != item.OfferHash || progress.revision != item.Revision {
			progress = replicaIntegrityCheck{offerHash: item.OfferHash, revision: item.Revision}
		} else if now.Before(progress.attempted.Add(progress.retryAfter)) {
			continue
		}
		// Use the authority of the committed term for both authorization
		// and readback. A pending extension is not provider consent, and
		// a renewal by a different actor cannot delegate to this node.
		chain := item.Offer.GrantChain
		if n := len(item.Renewals); n > 0 {
			term := item.Renewals[n-1]
			if term.Actor != item.Offer.Actor {
				continue
			}
			chain = term.GrantChain
		}
		owner, ownerErr := r.owners.Snapshot(offer.OwnerSubjectID, r.resolve, now)
		if ownerErr != nil || owner.Frozen || owner.Subject.ID != offer.OwnerSubjectID ||
			owner.Subject.Controller != (authority.Principal{Kind: authority.PrincipalIdentity, ID: identity.IdentityID}) ||
			!containsArchiveID(owner.ArchiveIDs, offer.ArchiveID) || len(chain) == 0 ||
			r.owners.AuthorizeChain(offer.OwnerSubjectID, chain, r.resolve, now,
				authority.Principal{Kind: authority.PrincipalNode, ID: info.NodeID}, offer.ArchiveID, offer.SnapshotID, "archive.replicate") != nil {
			continue
		}
		session := replicaIntegritySession(sessions, offer.ProviderNodeID, r.resolve, now)
		if session == nil {
			continue
		}
		if !replicacoordinator.SessionConnected(sessions, session.IdentityID, session.NodeID) {
			continue
		}
		progress.attempted, progress.retryAfter = now, replicaIntegrityRetryInterval
		r.cursorID = offer.LeaseID
		checkCtx, cancel := context.WithTimeout(ctx, replicaIntegrityCheckTimeout)
		matches, checkErr := progress.verifyRemoteReplicaObjects(checkCtx, r.peers, session, r.resolve, r.node, identity.IdentityID,
			identityState.HeadHash, info.NodeID, offer, chain, clock, func(scope *peerapi.RequestScope) error {
				if err := refresh(); err != nil {
					return err
				}
				if !item.CommittedExpiry().After(now) {
					return lease.ErrTransition
				}
				scope.IdentityHead = identityState.HeadHash
				return nil
			})
		r.last[offer.LeaseID] = progress
		checked++
		if checkErr != nil {
			// A failed or incomplete readback is not evidence that bytes are bad.
			if firstErr == nil {
				firstErr = replicaIntegrityReconcileError{stage: "readback"}
			}
		} else if !matches {
			// Relocation grace starts at confirmation, not at the start of
			// a potentially long multi-lease scan. Leave expired leases to
			// expiry reconciliation and do not backdate after clock rollback.
			observed := clock().UTC().Truncate(time.Second)
			if observed.Before(now) || !item.CommittedExpiry().After(observed) || checkCtx.Err() != nil {
				if firstErr == nil {
					firstErr = replicaIntegrityReconcileError{stage: "readback"}
				}
			} else if _, failErr := r.leases.FailReadbackMismatch(checkCtx, offer.LeaseID, item.OfferHash, item.Revision, observed); failErr != nil &&
				!errors.Is(failErr, lease.ErrConflict) && !errors.Is(failErr, lease.ErrTransition) && firstErr == nil {
				firstErr = replicaIntegrityReconcileError{stage: "failure_persist"}
			}
		} else {
			progress.nextObject, progress.retryAfter = 0, interval
			r.last[offer.LeaseID] = progress
		}
		cancel()
		if checked >= limit {
			break
		}
	}
	return firstErr
}

func replicaIntegritySession(sessions []peerapi.SessionInfo, providerNodeID string,
	resolve authority.AuthorityIdentityResolver, now time.Time) *peerapi.SessionInfo {
	var selected *peerapi.SessionInfo
	for _, session := range sessions {
		if session.NodeID != providerNodeID || session.IdentityID == "" {
			continue
		}
		state, err := resolve(session.IdentityID, "", now)
		if err != nil || !replicacoordinator.IdentityUsable(state, session.IdentityID, now) {
			continue
		}
		publicKey := state.CurrentKeys[authority.PrincipalNode+":"+providerNodeID]
		derived, keyErr := identityprotocol.NodeID(publicKey)
		if keyErr != nil || derived != providerNodeID {
			continue
		}
		if selected != nil && selected.IdentityID != session.IdentityID {
			return nil
		}
		copy := session
		selected = &copy
	}
	return selected
}

// The cursor is a scheduling hint in this Control process only. No hashes,
// authorizations, or partial reads carry over across passes. Restarting or
// changing the signed offer or lease revision always restarts at object zero.
func (progress *replicaIntegrityCheck) verifyRemoteReplicaObjects(ctx context.Context, peers replicaIntegrityPeerSessions, session *peerapi.SessionInfo,
	resolve authority.AuthorityIdentityResolver, signer peerapi.PeerCommandSigner, identityID, identityHead, sourceNodeID string,
	offer lease.Offer, grantChain []authority.SignedGrant, clock func() time.Time, refreshScope func(*peerapi.RequestScope) error) (bool, error) {
	if ctx == nil || peers == nil || session == nil || signer == nil || identityID == "" || identityHead == "" || sourceNodeID == "" ||
		offer.ProviderNodeID != session.NodeID || offer.ArchiveID == "" || offer.SnapshotID == "" || len(offer.EncryptedObjectSet) == 0 || clock == nil {
		return false, errors.New("replica readback scope is invalid")
	}
	keyEpoch, err := strconv.ParseUint(offer.KeyEpoch, 10, 64)
	if err != nil || keyEpoch == 0 {
		return false, errors.New("replica readback epoch is invalid")
	}
	scope := peerapi.RequestScope{
		IdentityID: identityID, IdentityHead: identityHead, NodeID: sourceNodeID,
		TargetIdentityID: session.IdentityID, TargetNodeID: session.NodeID,
		OwnerSubjectID: offer.OwnerSubjectID, ArchiveID: offer.ArchiveID, SnapshotID: offer.SnapshotID,
		Action: "archive.replicate", GrantChain: append([]authority.SignedGrant(nil), grantChain...),
		Resolve: peerprotocol.IdentityResolver(resolve), Signer: signer,
		Now: func() time.Time { return clock().UTC() },
	}
	if progress.nextObject < 0 || progress.nextObject >= len(offer.EncryptedObjectSet) {
		return false, errors.New("invalid replica scan position")
	}
	for ; progress.nextObject < len(offer.EncryptedObjectSet); progress.nextObject++ {
		object := offer.EncryptedObjectSet[progress.nextObject]
		matches, err := progress.readback.Confirm(ctx, object, func(offset, length int64) (io.ReadCloser, error) {
			if refreshScope != nil {
				if err := refreshScope(&scope); err != nil {
					return nil, err
				}
			}
			return peers.OpenCiphertextRange(ctx, session.NodeID, scope, offer.SnapshotID, object.ObjectID, keyEpoch, offset, length)
		})
		if err != nil || !matches {
			return false, err
		}
	}
	return true, nil
}
