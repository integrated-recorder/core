package lease

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/integrated-recorder/core/internal/authority"
	"github.com/integrated-recorder/core/internal/identityprotocol"
)

const (
	stateVersionV1  = "1"
	stateVersion    = "2"
	stateName       = "replica-leases-v1.json"
	lockName        = ".replica-leases.lock"
	privateDirMode  = 0700
	privateFileMode = 0600
)

// Store is the durable authority boundary for local replica retention state.
// A nil authorizer is allowed for read-only recovery, but all mutations fail
// closed. Key resolution must use verified identity history, not Discovery.
type Store struct {
	lockSourceEpoch        SourceEpochLock
	root                   string
	authorizer             Authorizer
	keys                   KeyResolver
	now                    func() time.Time
	providerCapacityBytes  uint64
	providerSpaceAvailable func(uint64) bool
	providerMu             sync.Mutex
	readLocalProviderID    func() string
	localProviderNodeID    string
	diagnostic             func(string)
}

func Open(options Options) (*Store, error) {
	if !filepath.IsAbs(options.Root) || filepath.Clean(options.Root) != options.Root || options.Keys == nil ||
		options.ProviderCapacityBytes > MaxReservedBytes {
		return nil, ErrInvalid
	}
	if options.Now == nil {
		options.Now = time.Now
	}
	if err := ensurePrivateDirectory(options.Root); err != nil {
		return nil, err
	}
	store := &Store{
		lockSourceEpoch: options.LockSourceEpoch,
		root:            options.Root, authorizer: options.Authorizer, keys: options.Keys, now: options.Now,
		providerCapacityBytes:  options.ProviderCapacityBytes,
		providerSpaceAvailable: options.ProviderSpaceAvailable,
		localProviderNodeID:    options.LocalProviderNodeID,
		readLocalProviderID:    options.ReadLocalProviderID,
		diagnostic:             options.Diagnostic,
	}
	// Capture an existing key at startup. A fresh installation may create
	// its first key later, without rebuilding the Control generation.
	store.providerID()
	if err := store.withLocked(context.Background(), func(state *snapshot) (bool, error) { return false, nil }); err != nil {
		return nil, err
	}
	return store, nil
}

func (s *Store) Snapshot(ctx context.Context) ([]Lease, []TombstoneRecord, error) {
	var leases []Lease
	var tombstones []TombstoneRecord
	err := s.withLocked(ctx, func(state *snapshot) (bool, error) {
		leases = make([]Lease, len(state.Leases))
		for i, lease := range state.Leases {
			leases[i] = cloneLease(lease)
		}
		tombstones = cloneTombstones(state.Tombstones)
		return false, nil
	})
	return leases, tombstones, err
}

// PublishRestoreIfNotTombstoned serializes restore-copy visibility with local
// tombstone commits. The callback must be a short, atomic publication step;
// it runs while the cross-process lease-state lock is held. Therefore either
// the restore publication precedes a concurrent tombstone, or the tombstone
// is observed and publication is denied. This does not revoke plaintext that
// was already published before a later tombstone.
func (s *Store) PublishRestoreIfNotTombstoned(ctx context.Context, archiveID string, publish func() error) error {
	if s == nil || ctx == nil || !archiveIDPattern.MatchString(archiveID) || publish == nil {
		return ErrInvalid
	}
	return s.withLocked(ctx, func(state *snapshot) (bool, error) {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		if findTombstone(state.Tombstones, archiveID) != nil {
			return false, ErrDenied
		}
		return false, publish()
	})
}

// PublishReplica serializes the final filesystem commit with local lease
// termination and archive tombstones. The importer already holds its store
// lock. Never perform peer I/O or acquire another lease lock in publish.
func (s *Store) PublishReplica(ctx context.Context, observed Lease, publish func() error) error {
	if s == nil || ctx == nil || publish == nil || (observed.Status != StatusTransferring && observed.Status != StatusActive) {
		return ErrInvalid
	}
	return s.publishObservedReplica(ctx, observed, publish)
}

// RepairEnvelope permits only an existing, accepted retention term. A pending
// receipt may be retried, but cannot extend the repair deadline.
func (s *Store) RepairEnvelope(ctx context.Context, observed Lease, publish func() error) error {
	if s == nil || ctx == nil || publish == nil || observed.Acceptance.Signature == "" ||
		(observed.Status != StatusActive && !(observed.Status == StatusRenewing && observed.PendingRenewal != nil)) {
		return ErrInvalid
	}
	hash, err := OfferHash(observed.Offer.Offer)
	if err != nil || hash != observed.OfferHash {
		return ErrDenied
	}
	return s.publishObservedReplica(ctx, observed, publish)
}

func (s *Store) publishObservedReplica(ctx context.Context, observed Lease, publish func() error) error {
	return s.withLocked(ctx, func(state *snapshot) (bool, error) {
		current, index := findLease(state.Leases, observed.Offer.Offer.LeaseID)
		if index < 0 || current.Revision != observed.Revision || current.OfferHash != observed.OfferHash || current.Status != observed.Status ||
			findTombstone(state.Tombstones, current.Offer.Offer.ArchiveID) != nil || !current.CommittedExpiry().After(s.now().UTC()) {
			return false, ErrDenied
		}
		if err := ctx.Err(); err != nil {
			return false, err
		}
		return false, publish()
	})
}

// GetTombstoneDeliveryCursor returns the last planned tombstone delivery
// target. A zero-value cursor means iteration starts at the first target.
func (s *Store) GetTombstoneDeliveryCursor(ctx context.Context) (TombstoneDeliveryCursor, error) {
	var cursor TombstoneDeliveryCursor
	err := s.withLocked(ctx, func(state *snapshot) (bool, error) {
		if state.DeliveryCursor != nil {
			cursor = *state.DeliveryCursor
		}
		return false, nil
	})
	return cursor, err
}

// SetTombstoneDeliveryCursor atomically persists bounded retry scheduling
// metadata. It does not acknowledge delivery; only MarkTombstoneDelivered
// accepts an authenticated receipt as a durable acknowledgement.
func (s *Store) SetTombstoneDeliveryCursor(ctx context.Context, cursor TombstoneDeliveryCursor) error {
	if !hashPattern.MatchString(cursor.TombstoneHash) || !nodeIDPattern.MatchString(cursor.NodeID) {
		return ErrInvalid
	}
	return s.withLocked(ctx, func(state *snapshot) (bool, error) {
		if state.DeliveryCursor != nil && *state.DeliveryCursor == cursor {
			return false, nil
		}
		copy := cursor
		state.DeliveryCursor = &copy
		return true, nil
	})
}

func (s *Store) Get(ctx context.Context, leaseID string) (Lease, error) {
	return s.get(ctx, leaseID, false)
}

// GetForTransfer checks committed coverage under the store lock. Expiry
// sweeps are asynchronous and a pending renewal reserves space only.
// Recovery, renewal and cleanup still need the full historical Get.
func (s *Store) GetForTransfer(ctx context.Context, leaseID string) (Lease, error) {
	return s.get(ctx, leaseID, true)
}

func (s *Store) get(ctx context.Context, leaseID string, transfer bool) (Lease, error) {
	if !leaseIDPattern.MatchString(leaseID) {
		return Lease{}, ErrInvalid
	}
	var result Lease
	err := s.withLocked(ctx, func(state *snapshot) (bool, error) {
		for _, lease := range state.Leases {
			if lease.Offer.Offer.LeaseID == leaseID {
				if transfer && (terminal(lease.Status) || lease.Status == StatusTerminating ||
					!leaseCommittedExpiry(lease).After(s.now().UTC()) || findTombstone(state.Tombstones, lease.Offer.Offer.ArchiveID) != nil) {
					return false, ErrTransition
				}
				result = cloneLease(lease)
				return false, nil
			}
		}
		return false, ErrNotFound
	})
	return result, err
}

// Pin the first valid local identity for this store lifetime. A missing,
// damaged or replaced key cannot authorize work against the old binding.
func (s *Store) providerID() string {
	if s.readLocalProviderID == nil {
		return s.localProviderNodeID
	}
	s.providerMu.Lock()
	defer s.providerMu.Unlock()
	id := s.readLocalProviderID()
	if !identityprotocol.IsNodeID(id) || (s.localProviderNodeID != "" && id != s.localProviderNodeID) {
		return ""
	}
	s.localProviderNodeID = id
	return id
}

// FailReadbackMismatch marks an outbound replica lease failed
// after the caller has independently observed an exact ciphertext size or
// digest mismatch on source-side readback. This records that observation; it
// is not proof of provider malice or future durability. The expected revision
// and offer hash make the observation conditional on the exact active lease
// generation that was checked by the caller.
func (s *Store) FailReadbackMismatch(ctx context.Context, leaseID, offerHash, expectedRevision string, observedAt time.Time) (Lease, error) {
	if s == nil || ctx == nil || !leaseIDPattern.MatchString(leaseID) || !hashPattern.MatchString(offerHash) || !decimal(expectedRevision) || observedAt.IsZero() {
		return Lease{}, ErrInvalid
	}
	var result Lease
	err := s.withLocked(ctx, func(state *snapshot) (bool, error) {
		current, index := findLease(state.Leases, leaseID)
		if index < 0 {
			return false, ErrNotFound
		}
		if findTombstone(state.Tombstones, current.Offer.Offer.ArchiveID) != nil {
			return false, ErrDenied
		}
		if current.Revision != expectedRevision || current.OfferHash != offerHash {
			return false, ErrConflict
		}
		// A retry against the failed revision is idempotent. Retrying with the
		// old active revision remains a conflict after the first commit.
		if current.Status == StatusFailed && current.FailureCode == "ciphertext_readback_mismatch" {
			result = cloneLease(current)
			return false, nil
		}
		localID := s.providerID()
		if current.Status != StatusActive || localID == "" || current.Offer.Offer.ProviderNodeID == localID {
			return false, ErrTransition
		}
		current.Status = StatusFailed
		current.FailureCode = "ciphertext_readback_mismatch"
		current.FailureAt = observedAt.UTC().Truncate(time.Second).Format(time.RFC3339)
		if err := bumpLease(&current); err != nil {
			return false, err
		}
		state.Leases[index] = current
		result = cloneLease(current)
		return true, nil
	})
	return result, err
}

// OfferForProvider returns the original source-Node-signed offer only while it is
// still awaiting delivery to its designated provider. It does not authorize
// acceptance; the receiving Store must pass the returned value through
// IssueOffer, which rechecks the current authority chain, historical signer,
// expiry, and local tombstones before persisting it.
func (s *Store) OfferForProvider(ctx context.Context, leaseID, providerNodeID string) (SignedOffer, string, error) {
	if !leaseIDPattern.MatchString(leaseID) || !nodeIDPattern.MatchString(providerNodeID) {
		return SignedOffer{}, "", ErrInvalid
	}
	var offer SignedOffer
	var hash string
	err := s.withLocked(ctx, func(state *snapshot) (bool, error) {
		for _, item := range state.Leases {
			if item.Offer.Offer.LeaseID != leaseID {
				continue
			}
			if item.Status != StatusOffered || item.Offer.Offer.ProviderNodeID != providerNodeID ||
				!parseTime(item.Offer.Offer.ExpiresAt).After(s.now().UTC()) {
				return false, ErrDenied
			}
			if tomb := findTombstone(state.Tombstones, item.Offer.Offer.ArchiveID); tomb != nil {
				if tomb.Frozen {
					return false, ErrFrozen
				}
				return false, ErrDenied
			}
			offer, hash = cloneSignedOffer(item.Offer), item.OfferHash
			return false, nil
		}
		return false, ErrNotFound
	})
	return offer, hash, err
}

// PendingOffersForProvider returns only unexpired offers awaiting acceptance
// by the named provider and scoped to the caller's current OwnerSubject and
// archive capability. Pagination is stable because leases are persisted in
// lease-ID order. The returned projection contains no signed offer or object
// identifiers; callers must fetch the offer through OfferForProvider and the
// receiver must validate it again through IssueOffer.
func (s *Store) PendingOffersForProvider(ctx context.Context, providerNodeID, ownerSubjectID, archiveID, snapshotID string, offset, limit int) ([]PendingOffer, int, error) {
	if !nodeIDPattern.MatchString(providerNodeID) || !ownerSubjectPattern.MatchString(ownerSubjectID) ||
		!archiveIDPattern.MatchString(archiveID) || snapshotID != "" && !snapshotIDPattern.MatchString(snapshotID) ||
		offset < 0 || offset > MaxPendingOffers || limit < 1 || limit > MaxPendingOfferPage {
		return nil, 0, ErrInvalid
	}
	items := make([]PendingOffer, 0)
	err := s.withLocked(ctx, func(state *snapshot) (bool, error) {
		if tomb := findTombstone(state.Tombstones, archiveID); tomb != nil {
			if tomb.Frozen {
				return false, ErrFrozen
			}
			return false, ErrDenied
		}
		now := s.now().UTC()
		for _, current := range state.Leases {
			offer := current.Offer.Offer
			if current.Status != StatusOffered || offer.ProviderNodeID != providerNodeID || offer.OwnerSubjectID != ownerSubjectID ||
				offer.ArchiveID != archiveID || snapshotID != "" && offer.SnapshotID != snapshotID || !parseTime(offer.ExpiresAt).After(now) {
				continue
			}
			items = append(items, offer.Preview(current.OfferHash))
			if len(items) > MaxPendingOffers {
				return false, ErrConflict
			}
		}
		return false, nil
	})
	if err != nil {
		return nil, 0, err
	}
	sort.Slice(items, func(i, j int) bool { return items[i].LeaseID < items[j].LeaseID })
	if offset > len(items) {
		return []PendingOffer{}, len(items), nil
	}
	end := offset + limit
	if end > len(items) {
		end = len(items)
	}
	return append([]PendingOffer(nil), items[offset:end]...), len(items), nil
}

// IssueOffer records an incoming offer or a standalone lease. A production
// source must use IssueSourceOffer or IssuePlannedOffer. Duplicate delivery of the
// byte-identical offer is idempotent; a lease ID cannot be rebound.
func (s *Store) IssueOffer(ctx context.Context, signed SignedOffer) (Lease, error) {
	if s.lockSourceEpoch != nil && signed.Offer.ProviderNodeID != s.providerID() {
		return Lease{}, ErrDenied
	}
	return s.issueOffer(ctx, signed, "", nil)
}

// IssueSourceOffer publishes an explicit user request, including a retry,
// under the same witnessed head and source epoch lock as automatic placement.
// It does not require an automatic replication policy.
func (s *Store) IssueSourceOffer(ctx context.Context, signed SignedOffer, head string) (Lease, error) {
	if head == "" || signed.Actor.Kind != authority.PrincipalNode || signed.Actor.ID == "" ||
		signed.Actor.ID != s.providerID() || signed.Actor.ID == signed.Offer.ProviderNodeID {
		return Lease{}, ErrDenied
	}
	return s.issueOffer(ctx, signed, head, nil)
}

// IssuePlannedOffer binds automatic placement to the exact witnessed
// OwnerSubject head containing the policy and both grants.
// The predicate sees a detached snapshot under the same process-shared lock
// as insertion. It must not perform I/O or reenter the lease store. Exact
// retries do not allocate another reservation and bypass only this predicate.
func (s *Store) IssuePlannedOffer(ctx context.Context, signed SignedOffer, head string, check func([]Lease, time.Time) error) (Lease, error) {
	if head == "" || check == nil {
		return Lease{}, ErrDenied
	}
	return s.issueOffer(ctx, signed, head, check)
}

func (s *Store) issueOffer(ctx context.Context, signed SignedOffer, head string, check func([]Lease, time.Time) error) (Lease, error) {
	canonical, err := signed.Offer.canonical()
	if err != nil {
		return Lease{}, err
	}
	evidence, err := grantEvidenceHash(signed.GrantChain)
	if err != nil || evidence != signed.Offer.AuthorizedEvidence {
		return Lease{}, ErrDenied
	}
	guard, err := s.replicationGuard(ctx, signed.Offer, signed.Actor, signed.GrantChain, head, nil)
	if err != nil {
		return Lease{}, err
	}
	if err := s.verifyPrincipalSignature(ctx, signed.Actor, parseTime(signed.Offer.IssuedAt), signed.Signature, offerDomain, canonical); err != nil {
		return Lease{}, err
	}
	now := s.now().UTC()
	issued, expires := parseTime(signed.Offer.IssuedAt), parseTime(signed.Offer.ExpiresAt)
	if issued.After(now.Add(2*time.Minute)) || !expires.After(now) {
		return Lease{}, ErrDenied
	}
	hash, err := OfferHash(signed.Offer)
	if err != nil {
		return Lease{}, err
	}
	if head != "" {
		unlock, err := s.pinSource(ctx, signed.Offer)
		if err != nil {
			return Lease{}, err
		}
		defer unlock()
	}
	// Both a new publication and an exact source retry may have waited
	// behind an epoch change or a lease writer. Recheck at the boundary.
	confirm := func(commit func() error) error {
		return guard(func() error {
			if ctx.Err() != nil || !expires.After(s.now().UTC()) {
				return ErrDenied
			}
			return commit()
		})
	}
	var result Lease
	err = s.withLocked(ctx, func(state *snapshot) (bool, error) {
		if tomb := findTombstone(state.Tombstones, signed.Offer.ArchiveID); tomb != nil {
			if tomb.Frozen {
				return false, ErrFrozen
			}
			return false, ErrDenied
		}
		if existing, index := findLease(state.Leases, signed.Offer.LeaseID); index >= 0 {
			if existing.OfferHash != hash {
				return false, ErrConflict
			}
			if head != "" {
				if err := confirm(func() error { return nil }); err != nil {
					return false, err
				}
			}
			result = existing
			return false, nil
		}
		if check != nil {
			items := make([]Lease, len(state.Leases))
			for i := range items {
				items[i] = cloneLease(state.Leases[i])
			}
			if err := check(items, s.now().UTC()); err != nil {
				return false, err
			}
		}
		if !expires.After(s.now().UTC()) {
			return false, ErrDenied
		}
		lease := Lease{Offer: cloneSignedOffer(signed), OfferHash: hash, Status: StatusOffered, Revision: "1", Progress: initialProgress(signed.Offer)}
		state.Leases = append(state.Leases, lease)
		sort.Slice(state.Leases, func(i, j int) bool { return state.Leases[i].Offer.Offer.LeaseID < state.Leases[j].Offer.Offer.LeaseID })
		err := confirm(func() error { return s.writeState(*state) })
		if err != nil {
			return false, err
		}
		result = cloneLease(lease)
		return false, nil
	})
	return result, err
}

func (s *Store) Accept(ctx context.Context, signed SignedAcceptance) (Lease, error) {
	return s.accept(ctx, signed, false, nil)
}

// AcceptProvider is for standalone stores. Federated providers must supply
// both the receiving grant and the live local operator guard via AcceptWithConsent.
// Its capacity reservation and status transition share one durable mutation,
// so concurrent provider accepts cannot both consume the same remaining space.
// Source-side receipt processing must continue to use Accept, which does not
// apply this local provider's capacity configuration.
func (s *Store) AcceptProvider(ctx context.Context, signed SignedAcceptance) (Lease, error) {
	return s.accept(ctx, signed, true, nil)
}

// ProviderConsent binds a new local reservation to both the receiving Node's
// replication grant and the logged-in operator's live permission.
type ProviderConsent struct {
	Chain []authority.SignedGrant
	Guard authority.PublicationGuard
}

func (s *Store) AcceptWithConsent(ctx context.Context, signed SignedAcceptance, consent ProviderConsent) (Lease, error) {
	if consent.Guard == nil || len(consent.Chain) == 0 {
		return Lease{}, ErrDenied
	}
	return s.accept(ctx, signed, true, &consent)
}

func (s *Store) accept(ctx context.Context, signed SignedAcceptance, enforceProviderCapacity bool, consent *ProviderConsent) (Lease, error) {
	a := signed.Acceptance
	if _, federated := s.authorizer.(publicationPreparer); federated && consent == nil {
		// The receipt-only source path cannot reserve storage on this node.
		if enforceProviderCapacity || s.providerID() == a.ProviderNodeID {
			return Lease{}, ErrDenied
		}
	}
	localID := ""
	if enforceProviderCapacity {
		localID = s.providerID()
		if (s.readLocalProviderID != nil || localID != "" || s.providerCapacityBytes != 0 || s.providerSpaceAvailable != nil) &&
			(!identityprotocol.IsNodeID(localID) || a.ProviderNodeID != localID) {
			return Lease{}, ErrProviderIdentity
		}
	}
	canonical, err := CanonicalAcceptance(a)
	if err != nil {
		return Lease{}, err
	}
	if err := s.verifyNodeSignature(ctx, a.ProviderNodeID, parseTime(a.AcceptedAt), signed.Signature, acceptDomain, canonical); err != nil {
		return Lease{}, err
	}
	proposed, err := s.Get(ctx, a.LeaseID)
	if err != nil {
		return Lease{}, err
	}
	if proposed.OfferHash != a.OfferHash || proposed.Offer.Offer.ProviderNodeID != a.ProviderNodeID {
		return Lease{}, ErrDenied
	}
	offer := proposed.Offer
	guard, err := s.replicationGuard(ctx, offer.Offer, offer.Actor, offer.GrantChain, "", consent)
	if err != nil {
		return Lease{}, err
	}
	var result Lease
	err = s.withLocked(ctx, func(state *snapshot) (bool, error) {
		// Recheck after signature and federated authority resolution, including retries.
		if enforceProviderCapacity && s.providerID() != localID {
			return false, ErrProviderIdentity
		}
		lease, index := findLease(state.Leases, a.LeaseID)
		if index < 0 {
			return false, ErrNotFound
		}
		if acceptanceCanBeConfirmed(lease.Status) && lease.Acceptance.Acceptance == a && lease.Acceptance.Signature == signed.Signature {
			if !leaseCommittedExpiry(lease).After(s.now().UTC()) || findTombstone(state.Tombstones, lease.Offer.Offer.ArchiveID) != nil {
				return false, ErrDenied
			}
			result = cloneLease(lease)
			return false, nil
		}
		if lease.Status != StatusOffered || a.OfferHash != lease.OfferHash || a.ProviderNodeID != lease.Offer.Offer.ProviderNodeID || a.ReservedBytes != lease.Offer.Offer.ReservedBytes {
			return false, ErrTransition
		}
		if enforceProviderCapacity && s.providerCapacityBytes != 0 {
			used, capacityErr := providerReservedBytes(state.Leases, localID)
			if capacityErr != nil {
				return false, capacityErr
			}
			requested, parseErr := strconv.ParseUint(lease.Offer.Offer.ReservedBytes, 10, 64)
			if parseErr != nil {
				return false, ErrInvalid
			}
			if used > s.providerCapacityBytes || requested > s.providerCapacityBytes-used {
				return false, ErrCapacityExceeded
			}
		}
		if enforceProviderCapacity && s.providerSpaceAvailable != nil {
			needed, err := outstandingProviderBytes(state.Leases, localID, a.ReservedBytes)
			if err != nil {
				return false, err
			}
			if !s.providerSpaceAvailable(needed) {
				return false, ErrCapacityExceeded
			}
		}
		acceptedAt := parseTime(a.AcceptedAt)
		now, expires := s.now().UTC(), parseTime(lease.Offer.Offer.ExpiresAt)
		if !expires.After(now) || acceptedAt.Before(parseTime(lease.Offer.Offer.IssuedAt)) ||
			acceptedAt.After(now.Add(2*time.Minute)) || !acceptedAt.Before(expires) {
			return false, ErrDenied
		}
		if findTombstone(state.Tombstones, lease.Offer.Offer.ArchiveID) != nil {
			return false, ErrDenied
		}
		err := guard(func() error {
			if !expires.After(s.now().UTC()) {
				return ErrDenied
			}
			lease.Acceptance = cloneAcceptance(signed)
			lease.Status = StatusAccepted
			if err := bumpLease(&lease); err != nil {
				return err
			}
			state.Leases[index] = lease
			return s.writeState(*state)
		})
		if err != nil {
			return false, err
		}
		result = cloneLease(lease)
		return false, nil
	})
	return result, err
}

// Filesystem free space already excludes committed chunks. Count only
// remaining inbound transfers, separately from the logical lease cap.
func outstandingProviderBytes(items []Lease, nodeID, requested string) (uint64, error) {
	total, err := strconv.ParseUint(requested, 10, 64)
	if err != nil || total == 0 {
		return 0, ErrInvalid
	}
	for _, item := range items {
		offer := item.Offer.Offer
		if offer.ProviderNodeID != nodeID || (item.Status != StatusAccepted && item.Status != StatusTransferring) {
			continue
		}
		if !validateProgress(item) {
			return 0, ErrInvalid
		}
		for i, progress := range item.Progress {
			size, err := strconv.ParseUint(offer.EncryptedObjectSet[i].CiphertextSize, 10, 64)
			if err != nil {
				return 0, ErrInvalid
			}
			offset, err := strconv.ParseUint(progress.CommittedOffset, 10, 64)
			if err != nil || offset > size {
				return 0, ErrInvalid
			}
			if size-offset > ^uint64(0)-total {
				return 0, ErrCapacityOverflow
			}
			total += size - offset
		}
	}
	return total, nil
}

// An offer starts at revision 1. Expiry or a tombstone can end it at
// revision 2 without provider consent. No storage was reserved in that
// transition. Ambiguous states must still count against the cap.
func neverReserved(item Lease) bool {
	if item.Acceptance != (SignedAcceptance{}) {
		return false
	}
	if item.Status == StatusOffered {
		return true
	}
	directExpiry := item.Status == StatusExpired && item.FailureCode == ""
	directTombstone := item.Status == StatusFailed && item.FailureCode == "tombstoned_before_acceptance"
	return (directExpiry || directTombstone) && item.Revision == "2" &&
		len(item.Checkpoints) == 0 && len(item.Renewals) == 0 && item.PendingRenewal == nil &&
		item.DeletionReport == nil && item.TerminationRequestedAt == "" && item.FailureAt == "" &&
		reflect.DeepEqual(item.Progress, initialProgress(item.Offer.Offer))
}

// EndedBeforeAcceptance distinguishes terminal offers without storage
// consent from expired replicas that still require deletion evidence.
func (item Lease) EndedBeforeAcceptance() bool {
	return terminal(item.Status) && neverReserved(item)
}

// providerReservedBytes conservatively counts every lease that might still
// occupy this Node's provider storage. Outbound leases belong to the remote
// provider and must not consume local capacity. Only a never-accepted
// lease and a locally deleted lease with a durable report release capacity.
func providerReservedBytes(leases []Lease, localProviderNodeID string) (uint64, error) {
	if !identityprotocol.IsNodeID(localProviderNodeID) {
		return 0, ErrProviderIdentity
	}
	var used uint64
	for _, current := range leases {
		if current.Offer.Offer.ProviderNodeID != localProviderNodeID {
			continue
		}
		if neverReserved(current) {
			continue
		}
		if current.Status == StatusDeleted && current.DeletionReport != nil &&
			current.DeletionReport.Report.Status == string(StatusDeleted) &&
			current.DeletionReport.Report.LeaseID == current.Offer.Offer.LeaseID &&
			current.DeletionReport.Report.OfferHash == current.OfferHash &&
			current.DeletionReport.Report.ProviderNodeID == current.Offer.Offer.ProviderNodeID {
			continue
		}
		reserved, err := strconv.ParseUint(current.Offer.Offer.ReservedBytes, 10, 64)
		if err != nil {
			return 0, ErrInvalid
		}
		if reserved > ^uint64(0)-used {
			return 0, ErrCapacityOverflow
		}
		used += reserved
	}
	return used, nil
}

// acceptanceCanBeConfirmed reports the nonterminal states in which an exact,
// already persisted provider receipt may be acknowledged again. This makes
// lost-response retries idempotent without allowing an old acceptance to
// resurrect expired, failed, or terminating leases.
func acceptanceCanBeConfirmed(status Status) bool {
	switch status {
	case StatusAccepted, StatusTransferring, StatusVerifying, StatusActive, StatusRenewing:
		return true
	default:
		return false
	}
}

func (s *Store) BeginTransfer(ctx context.Context, leaseID string) (Lease, error) {
	return s.mutateLease(ctx, leaseID, func(lease *Lease) error {
		if lease.Status != StatusAccepted && lease.Status != StatusTransferring {
			return ErrTransition
		}
		if !leaseCommittedExpiry(*lease).After(s.now().UTC()) {
			lease.Status = StatusExpired
			return nil
		}
		lease.Status = StatusTransferring
		return nil
	})
}

// Checkpoint accepts a provider-signed durable prefix offset. Offset rollback
// is rejected. Full ciphertext readback is required before activation.
func (s *Store) Checkpoint(ctx context.Context, signed SignedCheckpoint) (Lease, error) {
	c := signed.Checkpoint
	canonical, err := CanonicalCheckpoint(c)
	if err != nil {
		return Lease{}, err
	}
	if err := s.verifyNodeSignature(ctx, c.ProviderNodeID, parseTime(c.RecordedAt), signed.Signature, checkpointDomain, canonical); err != nil {
		return Lease{}, err
	}
	return s.mutateLease(ctx, c.LeaseID, func(lease *Lease) error {
		if c.OfferHash != lease.OfferHash || c.ProviderNodeID != lease.Offer.Offer.ProviderNodeID {
			return ErrTransition
		}
		if !leaseCommittedExpiry(*lease).After(s.now().UTC()) {
			return ErrTransition
		}
		if lease.Status != StatusTransferring {
			// After a receiver has durably reached verification, a lost peer
			// response may cause it to replay its last checkpoint. Accept only the
			// byte-for-byte same signed checkpoint as an idempotent no-op; never
			// let a new offset or signature advance a lease beyond transfer.
			if lease.Status == StatusVerifying || lease.Status == StatusActive {
				for _, existing := range lease.Checkpoints {
					if existing.Checkpoint.ObjectID == c.ObjectID && existing == signed {
						return nil
					}
				}
			}
			return ErrTransition
		}
		object, ok := findObject(lease.Offer.Offer, c.ObjectID)
		if !ok {
			return ErrInvalid
		}
		limit, _ := strconv.ParseUint(object.CiphertextSize, 10, 64)
		offset, _ := strconv.ParseUint(c.CommittedOffset, 10, 64)
		recordedAt := parseTime(c.RecordedAt)
		// Persisted checkpoints must not predate provider consent. Reject
		// before publication so the next state validation can still succeed.
		if offset > limit || offset == 0 || recordedAt.Before(parseTime(lease.Acceptance.Acceptance.AcceptedAt)) || recordedAt.After(s.now().UTC().Add(2*time.Minute)) {
			return ErrInvalid
		}
		for i := range lease.Progress {
			if lease.Progress[i].ObjectID != c.ObjectID {
				continue
			}
			previous, _ := strconv.ParseUint(lease.Progress[i].CommittedOffset, 10, 64)
			if offset < previous {
				return ErrConflict
			}
			if offset == previous {
				return nil
			}
			// The offset is the monotonic value. Several durable chunks may be
			// committed during one UTC second, so equal timestamps are valid; an
			// older timestamp still indicates a clock rollback or replay.
			if previous != 0 && parseTime(c.RecordedAt).Before(parseTime(lease.Progress[i].UpdatedAt)) {
				return ErrConflict
			}
			lease.Progress[i].CommittedOffset, lease.Progress[i].UpdatedAt = c.CommittedOffset, c.RecordedAt
			checkpointIndex := sort.Search(len(lease.Checkpoints), func(index int) bool {
				return lease.Checkpoints[index].Checkpoint.ObjectID >= c.ObjectID
			})
			if checkpointIndex < len(lease.Checkpoints) && lease.Checkpoints[checkpointIndex].Checkpoint.ObjectID == c.ObjectID {
				lease.Checkpoints[checkpointIndex] = cloneCheckpoint(signed)
			} else {
				lease.Checkpoints = append(lease.Checkpoints, SignedCheckpoint{})
				copy(lease.Checkpoints[checkpointIndex+1:], lease.Checkpoints[checkpointIndex:])
				lease.Checkpoints[checkpointIndex] = cloneCheckpoint(signed)
			}
			if allTransferred(*lease) {
				lease.Status = StatusVerifying
			}
			return nil
		}
		return ErrInvalid
	})
}

// VerifyReplica streams every ciphertext object back from the provider and
// checks the committed size and digest before making the retention lease active.
// The readback is not a claim of future storage durability.
func (s *Store) VerifyReplica(ctx context.Context, leaseID string, reader ObjectReader) (Lease, error) {
	return s.verifyReplica(ctx, leaseID, reader, nil)
}

// VerifyImportedReplica fences provider-side recovery metadata with the
// same authority, tombstone and revision checks as activation. The callback
// must be an idempotent local write, with no network or lock acquisition.
func (s *Store) VerifyImportedReplica(ctx context.Context, leaseID string, reader ObjectReader, persistRecovery func() error) (Lease, error) {
	if persistRecovery == nil {
		return Lease{}, ErrInvalid
	}
	return s.verifyReplica(ctx, leaseID, reader, persistRecovery)
}

func (s *Store) verifyReplica(ctx context.Context, leaseID string, reader ObjectReader, persistRecovery func() error) (Lease, error) {
	if reader == nil {
		return Lease{}, ErrInvalid
	}
	lease, err := s.Get(ctx, leaseID)
	if err != nil {
		return Lease{}, err
	}
	if lease.Status != StatusVerifying || !allTransferred(lease) || !leaseExpiry(lease).After(s.now().UTC()) {
		return Lease{}, ErrTransition
	}
	for _, object := range lease.Offer.Offer.EncryptedObjectSet {
		stream, err := reader.OpenCiphertext(ctx, lease.Offer.Offer.ProviderNodeID, leaseID, object.ObjectID)
		if err != nil {
			return Lease{}, fmt.Errorf("%w: provider object readback", ErrDenied)
		}
		actual, readErr := hashBounded(ctx, stream, object.CiphertextSize)
		closeErr := stream.Close()
		if readErr != nil || closeErr != nil || actual != object.CiphertextSHA256 {
			return Lease{}, ErrConflict
		}
	}
	// Readback may span a revocation, transfer or witness expiry. Prepare
	// authority after streaming, then pin the source epoch through activation.
	return s.mutateAuthorizedLease(ctx, lease, lease.Offer.Actor, lease.Offer.GrantChain, "", false, func(current *Lease) error {
		if current.Revision != lease.Revision || current.Status != StatusVerifying || !allTransferred(*current) || !leaseExpiry(*current).After(s.now().UTC()) {
			return ErrConflict
		}
		if persistRecovery != nil {
			if err := persistRecovery(); err != nil {
				return err
			}
			if !leaseExpiry(*current).After(s.now().UTC()) {
				return ErrConflict
			}
		}
		current.Status = StatusActive
		return nil
	})
}

func (s *Store) Renew(ctx context.Context, signed SignedRenewal) (Lease, error) {
	request := SignedRenewalRequest{Renewal: signed.Renewal, Actor: signed.Actor, GrantChain: cloneChain(signed.GrantChain), OwnerSignature: signed.OwnerSignature}
	canonical, err := CanonicalRenewal(request.Renewal)
	if err != nil {
		return Lease{}, err
	}
	lease, err := s.Get(ctx, signed.Renewal.LeaseID)
	if err != nil {
		return Lease{}, err
	}
	if err := s.verifyNodeSignature(ctx, lease.Offer.Offer.ProviderNodeID, parseTime(signed.Renewal.IssuedAt), signed.ProviderSignature, renewDomain, canonical); err != nil {
		return Lease{}, err
	}
	if lease.Status == StatusActive && len(lease.Renewals) > 0 && reflect.DeepEqual(lease.Renewals[len(lease.Renewals)-1], signed) {
		return s.CompleteRenewal(ctx, signed)
	}
	if _, err := s.BeginRenewal(ctx, request); err != nil {
		return Lease{}, err
	}
	return s.CompleteRenewal(ctx, signed)
}

// BeginRenewal durably records the current-authorized owner request before a
// provider receipt is available. A process restart can resume at CompleteRenewal.
func (s *Store) BeginRenewal(ctx context.Context, request SignedRenewalRequest) (Lease, error) {
	return s.beginRenewal(ctx, request, "")
}

// BeginPlannedRenewal binds the scheduler's policy and provider grant
// selection to the same witnessed subject log at durable publication.
func (s *Store) BeginPlannedRenewal(ctx context.Context, request SignedRenewalRequest, head string) (Lease, error) {
	if head == "" {
		return Lease{}, ErrDenied
	}
	return s.beginRenewal(ctx, request, head)
}

func (s *Store) beginRenewal(ctx context.Context, request SignedRenewalRequest, head string) (Lease, error) {
	r := request.Renewal
	canonical, err := CanonicalRenewal(r)
	if err != nil {
		return Lease{}, err
	}
	evidence, err := grantEvidenceHash(request.GrantChain)
	if err != nil || evidence != r.AuthorizedEvidence {
		return Lease{}, ErrDenied
	}
	if err := s.verifyPrincipalSignature(ctx, request.Actor, parseTime(r.IssuedAt), request.OwnerSignature, renewDomain, canonical); err != nil {
		return Lease{}, err
	}
	lease, err := s.Get(ctx, r.LeaseID)
	if err != nil {
		return Lease{}, err
	}
	completed := lease.Status == StatusActive && len(lease.Renewals) > 0 && renewalRequestMatches(request, lease.Renewals[len(lease.Renewals)-1])
	if !completed {
		if err := validateRenewalForLease(lease, request, s.now().UTC()); err != nil {
			return Lease{}, err
		}
	}
	return s.mutateAuthorizedLease(ctx, lease, request.Actor, request.GrantChain, head, completed, func(current *Lease) error {
		// Even a no-op can authorize a provider signature. Check the
		// signed deadline after federation and lock acquisition.
		if current.Status == StatusRenewing && current.PendingRenewal != nil && reflect.DeepEqual(*current.PendingRenewal, request) {
			return validateRenewalForLease(*current, request, s.now().UTC())
		}
		if current.Status == StatusActive && len(current.Renewals) > 0 && renewalRequestMatches(request, current.Renewals[len(current.Renewals)-1]) {
			if !leaseCommittedExpiry(*current).After(s.now().UTC()) {
				return ErrDenied
			}
			return nil
		}
		if completed || current.Status != StatusActive || current.Revision != lease.Revision {
			return ErrConflict
		}
		if err := validateRenewalForLease(*current, request, s.now().UTC()); err != nil {
			return err
		}
		current.Status = StatusRenewing
		current.PendingRenewal = cloneRenewalRequest(&request)
		return nil
	})
}

// CompleteRenewal commits the provider's independent receipt signature. The
// signed request must exactly match the durable pending owner request.
func (s *Store) CompleteRenewal(ctx context.Context, signed SignedRenewal) (Lease, error) {
	r := signed.Renewal
	canonical, err := CanonicalRenewal(r)
	if err != nil {
		return Lease{}, err
	}
	if err := s.verifyPrincipalSignature(ctx, signed.Actor, parseTime(r.IssuedAt), signed.OwnerSignature, renewDomain, canonical); err != nil {
		return Lease{}, err
	}
	lease, err := s.Get(ctx, r.LeaseID)
	if err != nil {
		return Lease{}, err
	}
	// An acknowledgement can be lost before the source opens the next
	// term. Only replay the exact last durable receipt, leaving any newer
	// pending request untouched.
	if (lease.Status == StatusActive || lease.Status == StatusRenewing) && len(lease.Renewals) > 0 && reflect.DeepEqual(lease.Renewals[len(lease.Renewals)-1], signed) {
		if !leaseCommittedExpiry(lease).After(s.now().UTC()) {
			return Lease{}, ErrDenied
		}
		if err := s.verifyNodeSignature(ctx, lease.Offer.Offer.ProviderNodeID, parseTime(r.IssuedAt), signed.ProviderSignature, renewDomain, canonical); err != nil {
			return Lease{}, err
		}
		return s.mutateAuthorizedLease(ctx, lease, signed.Actor, signed.GrantChain, "", true, func(current *Lease) error {
			if current.Revision != lease.Revision || current.OfferHash != lease.OfferHash {
				return ErrConflict
			}
			if !leaseCommittedExpiry(*current).After(s.now().UTC()) {
				return ErrDenied
			}
			return nil
		})
	}
	if lease.Status != StatusRenewing || lease.PendingRenewal == nil || lease.Offer.Offer.ProviderNodeID == "" {
		return Lease{}, ErrTransition
	}
	if err := validateRenewalForLease(lease, *lease.PendingRenewal, s.now().UTC()); err != nil {
		return Lease{}, err
	}
	if !renewalRequestMatches(*lease.PendingRenewal, signed) {
		return Lease{}, ErrConflict
	}
	if err := s.verifyNodeSignature(ctx, lease.Offer.Offer.ProviderNodeID, parseTime(r.IssuedAt), signed.ProviderSignature, renewDomain, canonical); err != nil {
		return Lease{}, err
	}
	return s.mutateAuthorizedLease(ctx, lease, signed.Actor, signed.GrantChain, "", false, func(current *Lease) error {
		if current.Status != StatusRenewing || current.Revision != lease.Revision || current.PendingRenewal == nil || !renewalRequestMatches(*current.PendingRenewal, signed) {
			return ErrConflict
		}
		// Federation checks and lock contention can outlive the signed
		// deadline. Revalidate under the same lock as the state transition.
		if err := validateRenewalForLease(*current, *current.PendingRenewal, s.now().UTC()); err != nil {
			return err
		}
		current.Renewals = append(current.Renewals, cloneRenewal(signed))
		current.PendingRenewal = nil
		current.Status = StatusActive
		return nil
	})
}

func validateRenewalForLease(lease Lease, request SignedRenewalRequest, now time.Time) error {
	r := request.Renewal
	issued, expires := parseTime(r.IssuedAt), parseTime(r.ExpiresAt)
	// Expiry reconciliation is asynchronous. Only an already durable pending
	// request may bridge the previous deadline while waiting for its receipt.
	if lease.Status != StatusActive && lease.Status != StatusRenewing ||
		lease.Status == StatusActive && !leaseCommittedExpiry(lease).After(now) ||
		lease.OfferHash != r.OfferHash || lease.Offer.Offer.OwnerSubjectID != r.OwnerSubjectID ||
		request.Actor.ID == "" || issued.After(now.Add(2*time.Minute)) ||
		!issued.After(parseTime(lease.Acceptance.Acceptance.AcceptedAt)) || !expires.After(now) || expires.Sub(issued) > MaxLeaseDuration ||
		!expires.After(leaseCommittedExpiry(lease)) {
		return ErrDenied
	}
	if len(lease.Renewals) > 0 && !issued.After(parseTime(lease.Renewals[len(lease.Renewals)-1].Renewal.IssuedAt)) {
		return ErrConflict
	}
	return nil
}

// RenewalForProvider returns the durable owner request only to the provider
// named by the original offer. The requesting peer must still pass command
// authorization, and the provider Store revalidates the signed request before
// it signs a receipt.
func (s *Store) RenewalForProvider(ctx context.Context, leaseID, providerNodeID string) (SignedRenewalRequest, string, error) {
	if !leaseIDPattern.MatchString(leaseID) || !nodeIDPattern.MatchString(providerNodeID) {
		return SignedRenewalRequest{}, "", ErrInvalid
	}
	var request SignedRenewalRequest
	var offerHash string
	err := s.withLocked(ctx, func(state *snapshot) (bool, error) {
		item, index := findLease(state.Leases, leaseID)
		if index < 0 {
			return false, ErrNotFound
		}
		if item.Offer.Offer.ProviderNodeID != providerNodeID || findTombstone(state.Tombstones, item.Offer.Offer.ArchiveID) != nil {
			return false, ErrDenied
		}
		switch item.Status {
		case StatusRenewing:
			if item.PendingRenewal == nil {
				return false, ErrInvalid
			}
			if err := validateRenewalForLease(item, *item.PendingRenewal, s.now().UTC()); err != nil {
				return false, err
			}
			request = *cloneRenewalRequest(item.PendingRenewal)
		case StatusActive:
			if len(item.Renewals) == 0 || !leaseCommittedExpiry(item).After(s.now().UTC()) {
				return false, ErrDenied
			}
			latest := item.Renewals[len(item.Renewals)-1]
			request = SignedRenewalRequest{
				Renewal: latest.Renewal, Actor: latest.Actor, GrantChain: cloneChain(latest.GrantChain),
				OwnerSignature: latest.OwnerSignature,
			}
		default:
			return false, ErrDenied
		}
		offerHash = item.OfferHash
		return false, nil
	})
	return request, offerHash, err
}

func renewalRequestMatches(request SignedRenewalRequest, signed SignedRenewal) bool {
	return request.Renewal == signed.Renewal && request.Actor == signed.Actor && request.OwnerSignature == signed.OwnerSignature && equalGrantChains(request.GrantChain, signed.GrantChain)
}

// Expire advances leases whose retention deadline has passed. It never deletes
// remote objects and never changes canonical local archive state.
func (s *Store) Expire(ctx context.Context, now time.Time) ([]string, error) {
	if now.IsZero() {
		return nil, ErrInvalid
	}
	now = now.UTC()
	var expired []string
	err := s.withLocked(ctx, func(state *snapshot) (bool, error) {
		changed := false
		for i := range state.Leases {
			lease := &state.Leases[i]
			if terminal(lease.Status) {
				continue
			}
			if lease.Status == StatusTerminating {
				requested := parseTime(lease.TerminationRequestedAt)
				if !requested.IsZero() && !now.Before(requested.Add(24*time.Hour)) {
					lease.Status = StatusUnconfirmed
					lease.TerminationRequestedAt = ""
					if err := bumpLease(lease); err != nil {
						return false, err
					}
					expired = append(expired, lease.Offer.Offer.LeaseID)
					changed = true
				}
				continue
			}
			deadline := leaseExpiry(*lease)
			if !deadline.IsZero() && !now.Before(deadline) {
				lease.Status = StatusExpired
				lease.PendingRenewal = nil
				if err := bumpLease(lease); err != nil {
					return false, err
				}
				expired = append(expired, lease.Offer.Offer.LeaseID)
				changed = true
			}
		}
		return changed, nil
	})
	sort.Strings(expired)
	return expired, err
}

// AddTombstone records an owner-authorized deletion decision. It blocks new
// replication and moves existing leases to terminating, but does not delete
// original local archives or assert that a remote peer erased its copy.
func (s *Store) AddTombstone(ctx context.Context, signed SignedTombstone) (TombstoneRecord, error) {
	if _, err := CanonicalTombstone(signed.Tombstone); err != nil {
		return TombstoneRecord{}, err
	}
	return s.commitTombstone(ctx, signed.Tombstone.OwnerSubjectID, signed.Tombstone.ArchiveID, func(*TombstoneRecord) (SignedTombstone, error) { return signed, nil })
}

// CreateTombstone atomically creates the first archive tombstone or returns
// the already persisted decision. Signing occurs while holding the store's
// cross-process mutation lock, so concurrent retries cannot create two
// different epoch-1 tombstones and freeze an otherwise valid archive.
func (s *Store) CreateTombstone(ctx context.Context, ownerSubjectID, archiveID, reasonCode string, now time.Time, sign func(Tombstone) (SignedTombstone, error)) (TombstoneRecord, error) {
	if s == nil || ctx == nil || sign == nil || !ownerSubjectPattern.MatchString(ownerSubjectID) ||
		!archiveIDPattern.MatchString(archiveID) || !validReason(reasonCode) || now.IsZero() {
		return TombstoneRecord{}, ErrInvalid
	}
	issuedAt := now.UTC().Truncate(time.Second).Format(time.RFC3339)
	return s.commitTombstone(ctx, ownerSubjectID, archiveID, func(current *TombstoneRecord) (SignedTombstone, error) {
		if current != nil {
			if current.Frozen {
				return SignedTombstone{}, ErrFrozen
			}
			if current.Signed.Tombstone.OwnerSubjectID != ownerSubjectID {
				return SignedTombstone{}, ErrConflict
			}
			return current.Signed, nil
		}
		tombstone := Tombstone{
			Version: TombstoneVersion, ArchiveID: archiveID, OwnerSubjectID: ownerSubjectID,
			DeletionEpoch: "1", ReasonCode: reasonCode, IssuedAt: issuedAt,
		}
		signed, err := sign(tombstone)
		if err != nil {
			return SignedTombstone{}, err
		}
		unsigned := signed.Tombstone
		unsigned.AuthorizedEvidence = ""
		if unsigned != tombstone {
			return SignedTombstone{}, ErrInvalid
		}
		return signed, nil
	})
}

// Synchronize before locking leases. Serialize signing and retries, then
// hold the authority mutation lock through publication of both decisions
// and fork evidence. Never let withLocked flush a rejected candidate.
func (s *Store) commitTombstone(ctx context.Context, subject, archive string, selectSigned func(*TombstoneRecord) (SignedTombstone, error)) (TombstoneRecord, error) {
	if s == nil || ctx == nil {
		return TombstoneRecord{}, ErrInvalid
	}
	prepared, err := s.prepareAuthority(ctx, subject, "")
	if err != nil {
		return TombstoneRecord{}, err
	}
	var result TombstoneRecord
	err = s.withLocked(ctx, func(state *snapshot) (bool, error) {
		signed, err := selectSigned(findTombstone(state.Tombstones, archive))
		if err != nil {
			return false, err
		}
		hash, err := s.validateSignedTombstone(ctx, signed, prepared)
		if err != nil {
			return false, err
		}
		publish := func() error {
			if err := ctx.Err(); err != nil {
				return err
			}
			changed, decisionErr := applyTombstone(state, signed, hash, &result)
			if changed {
				if err := s.writeState(*state); err != nil {
					return err
				}
			}
			return decisionErr
		}
		if prepared == nil {
			if err := s.authorize(ctx, subject, archive, "", "archive.delete", signed.Actor, signed.GrantChain); err != nil {
				return false, err
			}
			return false, publish()
		}
		entered := false
		err = prepared.AuthorizeAndRun(ctx, subject, archive, "", "archive.delete", signed.Actor, signed.GrantChain, s.now, func(next func() error) error { return next() }, func() error { entered = true; return publish() })
		if !entered {
			return false, ErrDenied
		}
		return false, err
	})
	if err != nil && !errors.Is(err, ErrFrozen) {
		return TombstoneRecord{}, err
	}
	return result, err
}

func applyTombstone(state *snapshot, signed SignedTombstone, hash string, result *TombstoneRecord) (bool, error) {
	t := signed.Tombstone
	current := findTombstone(state.Tombstones, t.ArchiveID)
	if current != nil {
		if current.Frozen {
			return false, ErrFrozen
		}
		old := current.Signed.Tombstone
		if t.DeletionEpoch == old.DeletionEpoch && hash == current.Hash {
			*result = cloneTombstone(*current)
			return false, nil
		}
		oldEpoch, _ := strconv.ParseUint(old.DeletionEpoch, 10, 64)
		newEpoch, _ := strconv.ParseUint(t.DeletionEpoch, 10, 64)
		if newEpoch == oldEpoch && hash != current.Hash {
			if t.OwnerSubjectID != old.OwnerSubjectID || t.PreviousHead != old.PreviousHead {
				return false, ErrConflict
			}
			current.Frozen = true
			current.ForkHashes = sortedUnique(append(current.ForkHashes, current.Hash, hash))
			current.ForkEvidence = append(current.ForkEvidence, cloneSignedTombstone(signed))
			*result = cloneTombstone(*current)
			return true, ErrFrozen
		}
		if newEpoch != oldEpoch+1 || t.PreviousHead != current.Hash || t.OwnerSubjectID != old.OwnerSubjectID {
			return false, ErrConflict
		}
	} else if t.DeletionEpoch != "1" || t.PreviousHead != "" {
		return false, ErrConflict
	}
	record := TombstoneRecord{Signed: cloneSignedTombstone(signed), Hash: hash}
	if current == nil {
		state.Tombstones = append(state.Tombstones, record)
	} else {
		*current = record
	}
	for i := range state.Leases {
		lease := &state.Leases[i]
		if lease.Offer.Offer.ArchiveID == t.ArchiveID && !terminal(lease.Status) {
			if lease.Status == StatusOffered {
				lease.Status = StatusFailed
				lease.FailureCode = "tombstoned_before_acceptance"
			} else {
				lease.Status = StatusTerminating
				lease.TerminationRequestedAt = t.IssuedAt
				lease.PendingRenewal = nil
			}
			if err := bumpLease(lease); err != nil {
				return false, err
			}
		}
	}
	sort.Slice(state.Tombstones, func(i, j int) bool {
		return state.Tombstones[i].Signed.Tombstone.ArchiveID < state.Tombstones[j].Signed.Tombstone.ArchiveID
	})
	*result = cloneTombstone(record)
	return true, nil
}

func (s *Store) validateSignedTombstone(ctx context.Context, signed SignedTombstone, prepared *DurableAuthority) (string, error) {
	tombstone := signed.Tombstone
	canonical, err := CanonicalTombstone(tombstone)
	if err != nil {
		return "", err
	}
	if prepared != nil {
		if err := prepared.Authorize(ctx, tombstone.OwnerSubjectID, tombstone.ArchiveID, "", "archive.delete", signed.Actor, signed.GrantChain, s.now().UTC()); err != nil {
			return "", ErrDenied
		}
	} else if err := s.authorize(ctx, tombstone.OwnerSubjectID, tombstone.ArchiveID, "", "archive.delete", signed.Actor, signed.GrantChain); err != nil {
		return "", err
	}
	evidence, err := grantEvidenceHash(signed.GrantChain)
	if err != nil || evidence != tombstone.AuthorizedEvidence {
		return "", ErrDenied
	}
	if err := s.verifyPrincipalSignature(ctx, signed.Actor, parseTime(tombstone.IssuedAt), signed.Signature, tombstoneDomain, canonical); err != nil {
		return "", err
	}
	return digest("IR/archive-tombstone/v1/hash\x00", canonical), nil
}

// MarkTombstoneDelivered persists that a delegated peer returned the exact
// tombstone receipt over an authenticated session. Replaying an acknowledgement
// is idempotent; a receipt for another tombstone hash cannot advance state.
func (s *Store) MarkTombstoneDelivered(ctx context.Context, archiveID, nodeID, tombstoneHash string, acknowledgedAt time.Time) error {
	if s == nil || ctx == nil || !archiveIDPattern.MatchString(archiveID) || !nodeIDPattern.MatchString(nodeID) ||
		!hashPattern.MatchString(tombstoneHash) || acknowledgedAt.IsZero() {
		return ErrInvalid
	}
	at := acknowledgedAt.UTC().Truncate(time.Second).Format(time.RFC3339)
	var opErr error
	err := s.withLocked(ctx, func(state *snapshot) (bool, error) {
		record := findTombstone(state.Tombstones, archiveID)
		if record == nil {
			return false, ErrNotFound
		}
		if record.Frozen {
			return false, ErrFrozen
		}
		if record.Hash != tombstoneHash || parseTime(at).Before(parseTime(record.Signed.Tombstone.IssuedAt)) {
			return false, ErrConflict
		}
		for _, delivery := range record.Deliveries {
			if delivery.NodeID != nodeID {
				continue
			}
			if delivery.TombstoneHash != tombstoneHash {
				return false, ErrConflict
			}
			return false, nil
		}
		record.Deliveries = append(record.Deliveries, TombstoneDelivery{
			NodeID: nodeID, TombstoneHash: tombstoneHash, AcknowledgedAt: at,
		})
		sort.Slice(record.Deliveries, func(i, j int) bool { return record.Deliveries[i].NodeID < record.Deliveries[j].NodeID })
		return true, nil
	})
	if errors.Is(err, ErrConflict) || errors.Is(err, ErrFrozen) || errors.Is(err, ErrNotFound) || errors.Is(err, ErrInvalid) {
		return err
	}
	if err != nil {
		opErr = errors.New("replica tombstone delivery acknowledgement could not be persisted")
	}
	return opErr
}

// ReportDeletion stores the provider's signed report as an observation only.
// A "deleted" report is not cryptographic proof that all copies were erased.
func (s *Store) ReportDeletion(ctx context.Context, signed SignedDeletionReport) (Lease, error) {
	r := signed.Report
	canonical, err := CanonicalDeletionReport(r)
	if err != nil {
		return Lease{}, err
	}
	if err := s.verifyNodeSignature(ctx, r.ProviderNodeID, parseTime(r.ReportedAt), signed.Signature, deletionReportDomain, canonical); err != nil {
		return Lease{}, err
	}
	if parseTime(r.ReportedAt).After(s.now().UTC().Add(2 * time.Minute)) {
		return Lease{}, ErrDenied
	}
	var result Lease
	err = s.withLocked(ctx, func(state *snapshot) (bool, error) {
		lease, index := findLease(state.Leases, r.LeaseID)
		if index < 0 {
			return false, ErrNotFound
		}
		if r.TombstoneHash != "" {
			tombstone := findTombstone(state.Tombstones, lease.Offer.Offer.ArchiveID)
			if tombstone == nil || tombstone.Frozen || tombstone.Hash != r.TombstoneHash {
				return false, ErrConflict
			}
		}
		if lease.DeletionReport != nil && reflect.DeepEqual(*lease.DeletionReport, signed) && lease.Status == Status(r.Status) {
			result = cloneLease(lease)
			return false, nil
		}
		if lease.OfferHash != r.OfferHash || lease.Offer.Offer.ProviderNodeID != r.ProviderNodeID {
			return false, ErrTransition
		}
		requested := parseTime(lease.TerminationRequestedAt)
		if r.TombstoneHash != "" && (lease.Status == StatusExpired || lease.Status == StatusFailed || lease.Status == StatusUnconfirmed) && r.Status == string(StatusDeleted) {
			if tombstone := findTombstone(state.Tombstones, lease.Offer.Offer.ArchiveID); tombstone != nil && !tombstone.Frozen && tombstone.Hash == r.TombstoneHash {
				requested = parseTime(tombstone.Signed.Tombstone.IssuedAt)
			}
		} else if lease.Status != StatusTerminating {
			return false, ErrTransition
		}
		if requested.IsZero() || parseTime(r.ReportedAt).Before(requested) {
			return false, ErrDenied
		}
		// Only after verifying the provider, offer, decision and report time
		// can a delivery caller distinguish lost acceptance from bad evidence.
		// Never manufacture acceptance or attach a report to an empty lease.
		if lease.Acceptance.Acceptance.LeaseID == "" {
			if r.TombstoneHash != "" && lease.EndedBeforeAcceptance() {
				return false, ErrUnmatchedAcceptance
			}
			return false, ErrTransition
		}
		copyReport := cloneDeletionReport(signed)
		lease.DeletionReport = &copyReport
		lease.TerminationRequestedAt = ""
		lease.Status = Status(r.Status)
		if err := bumpLease(&lease); err != nil {
			return false, err
		}
		state.Leases[index] = lease
		result = cloneLease(lease)
		return true, nil
	})
	return result, err
}

type publicationPreparer interface {
	PreparePublication(context.Context, string, time.Time) (DurableAuthority, error)
}

// Resolve remote history before taking the lease lock. Recheck the observed
// head, grant and freshness under the authority lock through the disk write.
// A provider holds ciphertext only. The source must pin its current epoch
// through activation after readback and every new term after a round trip.
// An acknowledgement replay cannot extend the term and survives key rotation.
func (s *Store) mutateAuthorizedLease(ctx context.Context, lease Lease, actor authority.Principal, chain []authority.SignedGrant, head string, completed bool, mutate func(*Lease) error) (Lease, error) {
	pin := head != ""
	if !completed && s.lockSourceEpoch != nil {
		id := s.providerID()
		if id == "" {
			return Lease{}, ErrDenied
		}
		if id != lease.Offer.Offer.ProviderNodeID {
			if lease.Offer.Actor.Kind != authority.PrincipalNode || lease.Offer.Actor.ID != id {
				return Lease{}, ErrDenied
			}
			pin = true
		}
	}
	o := lease.Offer.Offer
	guard, err := s.replicationGuard(ctx, o, actor, chain, head, nil)
	if err != nil {
		return Lease{}, err
	}
	if pin {
		unlock, err := s.pinSource(ctx, o)
		if err != nil {
			return Lease{}, err
		}
		defer unlock()
	}
	return s.mutateLeaseGuarded(ctx, o.LeaseID, mutate, guard)
}

func (s *Store) pinSource(ctx context.Context, o Offer) (func(), error) {
	if s.lockSourceEpoch == nil {
		return nil, ErrDenied
	}
	unlock, err := s.lockSourceEpoch(ctx, o)
	if err != nil || unlock == nil {
		return nil, ErrDenied
	}
	return unlock, nil
}

func (s *Store) prepareAuthority(ctx context.Context, subject, head string) (*DurableAuthority, error) {
	var prepared DurableAuthority
	if federated, ok := s.authorizer.(publicationPreparer); ok {
		var err error
		prepared, err = federated.PreparePublication(ctx, subject, s.now().UTC())
		if err != nil || prepared.observation == nil || head != "" && prepared.observation.HeadHash != head {
			return nil, ErrDenied
		}
	} else {
		if head != "" {
			return nil, ErrDenied
		}
		switch a := s.authorizer.(type) {
		case DurableAuthority:
			prepared = a
		case *DurableAuthority:
			if a == nil {
				return nil, ErrDenied
			}
			prepared = *a
		default:
			return nil, nil
		}
	}
	return &prepared, nil
}

func (s *Store) replicationGuard(ctx context.Context, o Offer, actor authority.Principal, chain []authority.SignedGrant, head string, consent *ProviderConsent) (authority.PublicationGuard, error) {
	prepared, err := s.prepareAuthority(ctx, o.OwnerSubjectID, head)
	if err != nil {
		return nil, err
	}
	if prepared == nil {
		if consent != nil {
			return nil, ErrDenied
		}
		// Standalone stores may use a synchronous authorizer without federation.
		if err := s.authorize(ctx, o.OwnerSubjectID, o.ArchiveID, o.SnapshotID, "archive.replicate", actor, chain); err != nil {
			return nil, err
		}
		return func(run func() error) error { return run() }, nil
	}
	if err := prepared.Authorize(ctx, o.OwnerSubjectID, o.ArchiveID, o.SnapshotID, "archive.replicate", actor, chain, s.now().UTC()); err != nil {
		return nil, ErrDenied
	}
	grants := []authority.PublicationGrant{{Audience: actor, Chain: chain}}
	local := authority.PublicationGuard(func(next func() error) error { return next() })
	if consent != nil {
		local = consent.Guard
		grants = append(grants, authority.PublicationGrant{Audience: authority.Principal{Kind: authority.PrincipalNode, ID: o.ProviderNodeID}, Chain: consent.Chain})
	}
	return func(run func() error) error {
		entered := false
		err := prepared.Store.AuthorizeGrantsAtObservation(prepared.observation, o.OwnerSubjectID, prepared.Resolve, s.now,
			o.ArchiveID, o.SnapshotID, "archive.replicate", local, func() error {
				if err := ctx.Err(); err != nil {
					return err
				}
				entered = true
				return run()
			}, grants...)
		if !entered {
			return ErrDenied
		}
		return err
	}, nil
}

func (s *Store) mutateLease(ctx context.Context, leaseID string, mutate func(*Lease) error) (Lease, error) {
	return s.mutateLeaseGuarded(ctx, leaseID, mutate, nil)
}

func (s *Store) mutateLeaseGuarded(ctx context.Context, leaseID string, mutate func(*Lease) error, guard authority.PublicationGuard) (Lease, error) {
	if !leaseIDPattern.MatchString(leaseID) {
		return Lease{}, ErrInvalid
	}
	var result Lease
	err := s.withLocked(ctx, func(state *snapshot) (bool, error) {
		lease, index := findLease(state.Leases, leaseID)
		if index < 0 {
			return false, ErrNotFound
		}
		if guard != nil && findTombstone(state.Tombstones, lease.Offer.Offer.ArchiveID) != nil {
			return false, ErrDenied
		}
		apply := func() error {
			before := cloneLease(lease)
			if err := mutate(&lease); err != nil {
				return err
			}
			if !reflect.DeepEqual(lease, before) {
				if err := bumpLease(&lease); err != nil {
					return err
				}
				state.Leases[index] = lease
				if err := s.writeState(*state); err != nil {
					return err
				}
			}
			result = cloneLease(lease)
			return nil
		}
		if guard != nil {
			return false, guard(apply)
		}
		return false, apply()
	})
	return result, err
}

func (s *Store) authorize(ctx context.Context, subjectID, archiveID, snapshotID, action string, actor authority.Principal, chain []authority.SignedGrant) error {
	if s.authorizer == nil || !ownerSubjectPattern.MatchString(subjectID) || !actorValid(actor) || len(chain) == 0 {
		return ErrDenied
	}
	if err := s.authorizer.Authorize(ctx, subjectID, archiveID, snapshotID, action, actor, cloneChain(chain), s.now().UTC()); err != nil {
		return fmt.Errorf("%w: capability verification", ErrDenied)
	}
	return nil
}

func (s *Store) verifyPrincipalSignature(ctx context.Context, actor authority.Principal, at time.Time, signature, domain string, canonical []byte) error {
	if !actorValid(actor) || s.keys == nil {
		return ErrDenied
	}
	key, err := s.keys.VerifiedKey(ctx, actor, at)
	if err != nil {
		return ErrDenied
	}
	return verifySignature(key, signature, domain, canonical)
}

func (s *Store) verifyNodeSignature(ctx context.Context, nodeID string, at time.Time, signature, domain string, canonical []byte) error {
	if !nodeIDPattern.MatchString(nodeID) {
		return ErrDenied
	}
	key, err := s.keys.VerifiedKey(ctx, authority.Principal{Kind: authority.PrincipalNode, ID: nodeID}, at)
	if err != nil {
		return ErrDenied
	}
	return verifySignature(key, signature, domain, canonical)
}

func (s *Store) withLocked(ctx context.Context, fn func(*snapshot) (bool, error)) error {
	if s == nil {
		return ErrInvalid
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	lockPath := filepath.Join(s.root, lockName)
	lock, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, privateFileMode)
	if err != nil {
		return errors.New("replica lease state is unavailable")
	}
	defer lock.Close()
	info, statErr := os.Lstat(lockPath)
	opened, fileErr := lock.Stat()
	if statErr != nil || fileErr != nil || !info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0 || !os.SameFile(info, opened) || info.Mode().Perm() != privateFileMode {
		return ErrInvalid
	}
	if err := leaseLock(lock); err != nil {
		return errors.New("replica lease lock is unavailable")
	}
	defer leaseUnlock(lock)
	state, err := s.readState()
	if err != nil {
		return err
	}
	// Migrate only the validated input. A guarded callback can assemble a
	// candidate and then decline publication; never flush that candidate
	// merely because the file was read from an earlier schema.
	if state.Migrated {
		state.Migrated = false
		if err := s.writeState(state); err != nil {
			return err
		}
	}
	changed, opErr := fn(&state)
	if opErr != nil {
		if changed {
			if writeErr := s.writeState(state); writeErr != nil {
				return writeErr
			}
		}
		return opErr
	}
	if changed {
		return s.writeState(state)
	}
	return nil
}

func (s *Store) readState() (snapshot, error) {
	path := filepath.Join(s.root, stateName)
	f, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return snapshot{Version: stateVersion, Leases: []Lease{}, Tombstones: []TombstoneRecord{}}, nil
	}
	if err != nil {
		return snapshot{}, ErrInvalid
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm() != privateFileMode || info.Size() <= 0 || info.Size() > maxStateBytes {
		return snapshot{}, ErrInvalid
	}
	data, err := io.ReadAll(io.LimitReader(f, maxStateBytes+1))
	if err != nil || len(data) > maxStateBytes {
		return snapshot{}, ErrInvalid
	}
	var header struct {
		Version string `json:"state_version"`
	}
	if json.Unmarshal(data, &header) != nil {
		return snapshot{}, ErrInvalid
	}
	var state snapshot
	switch header.Version {
	case stateVersionV1:
		var old snapshotV1
		if err := strictDecode(data, &old); err != nil || old.Version != stateVersionV1 || old.Leases == nil || old.Tombstones == nil {
			return snapshot{}, ErrInvalid
		}
		state = snapshot{Version: stateVersion, Leases: old.Leases, Tombstones: old.Tombstones, Migrated: true}
	case stateVersion:
		if err := strictDecode(data, &state); err != nil || state.Version != stateVersion || state.Leases == nil || state.Tombstones == nil {
			return snapshot{}, ErrInvalid
		}
	default:
		return snapshot{}, ErrInvalid
	}
	if err := s.validateState(context.Background(), state); err != nil {
		return snapshot{}, err
	}
	return state, nil
}

func (s *Store) validateState(ctx context.Context, state snapshot) (validationErr error) {
	stage := "state_header"
	defer func() {
		if validationErr != nil && s.diagnostic != nil {
			s.diagnostic(stage)
		}
	}()
	if len(state.Leases) > 100000 || len(state.Tombstones) > 100000 {
		return ErrInvalid
	}
	if state.DeliveryCursor != nil && (!hashPattern.MatchString(state.DeliveryCursor.TombstoneHash) || !nodeIDPattern.MatchString(state.DeliveryCursor.NodeID)) {
		return ErrInvalid
	}
	lastLease, lastArchive := "", ""
	for _, lease := range state.Leases {
		stage = "lease_shape"
		if lease.Offer.Offer.LeaseID <= lastLease || !validStatus(lease.Status) || !decimal(lease.Revision) || lease.OfferHash == "" {
			return ErrInvalid
		}
		lastLease = lease.Offer.Offer.LeaseID
		offerBytes, err := lease.Offer.Offer.canonical()
		if err != nil {
			return ErrInvalid
		}
		if digest("IR/replica-lease/v1/hash\x00", offerBytes) != lease.OfferHash {
			return ErrInvalid
		}
		if evidence, err := grantEvidenceHash(lease.Offer.GrantChain); err != nil || evidence != lease.Offer.Offer.AuthorizedEvidence {
			return ErrInvalid
		}
		if s.verifyPrincipalSignature(ctx, lease.Offer.Actor, parseTime(lease.Offer.Offer.IssuedAt), lease.Offer.Signature, offerDomain, offerBytes) != nil {
			stage = "offer_signature"
			return ErrInvalid
		}
		hasAcceptance := lease.Acceptance.Acceptance.LeaseID != ""
		if !hasAcceptance {
			if lease.Status != StatusOffered && lease.Status != StatusExpired && !(lease.Status == StatusFailed && lease.FailureCode == "tombstoned_before_acceptance") {
				return ErrInvalid
			}
			if lease.Acceptance.Signature != "" || lease.Acceptance.Acceptance != (Acceptance{}) {
				return ErrInvalid
			}
		} else {
			stage = "acceptance_signature"
			a := lease.Acceptance.Acceptance
			canonical, err := CanonicalAcceptance(a)
			if err != nil || a.LeaseID != lease.Offer.Offer.LeaseID || a.OfferHash != lease.OfferHash || a.ProviderNodeID != lease.Offer.Offer.ProviderNodeID || a.ReservedBytes != lease.Offer.Offer.ReservedBytes || s.verifyNodeSignature(ctx, lease.Offer.Offer.ProviderNodeID, parseTime(a.AcceptedAt), lease.Acceptance.Signature, acceptDomain, canonical) != nil {
				return ErrInvalid
			}
		}
		if !validateProgress(lease) {
			stage = "progress_shape"
			return ErrInvalid
		}
		if (lease.Status == StatusTransferring && allTransferred(lease)) || ((lease.Status == StatusVerifying || lease.Status == StatusActive || lease.Status == StatusRenewing) && !allTransferred(lease)) {
			stage = "status_progress_consistency"
			return ErrInvalid
		}
		if (lease.Status == StatusRenewing) != (lease.PendingRenewal != nil) {
			return ErrInvalid
		}
		if lease.PendingRenewal != nil {
			stage = "pending_renewal"
			request := *lease.PendingRenewal
			r := request.Renewal
			canonical, err := CanonicalRenewal(r)
			evidence, evidenceErr := grantEvidenceHash(request.GrantChain)
			if err != nil || evidenceErr != nil || evidence != r.AuthorizedEvidence || r.LeaseID != lease.Offer.Offer.LeaseID || r.OfferHash != lease.OfferHash || r.OwnerSubjectID != lease.Offer.Offer.OwnerSubjectID || !parseTime(r.IssuedAt).After(parseTime(lease.Acceptance.Acceptance.AcceptedAt)) || !parseTime(r.ExpiresAt).After(leaseCommittedExpiry(lease)) || s.verifyPrincipalSignature(ctx, request.Actor, parseTime(r.IssuedAt), request.OwnerSignature, renewDomain, canonical) != nil {
				return ErrInvalid
			}
			if len(lease.Renewals) > 0 && !parseTime(r.IssuedAt).After(parseTime(lease.Renewals[len(lease.Renewals)-1].Renewal.IssuedAt)) {
				return ErrInvalid
			}
		}
		if lease.Status == StatusTerminating && (parseTime(lease.TerminationRequestedAt).IsZero() || !hasAcceptance) {
			return ErrInvalid
		}
		if lease.Status != StatusTerminating && lease.TerminationRequestedAt != "" {
			return ErrInvalid
		}
		if lease.Status == StatusDeleted && (lease.DeletionReport == nil || lease.DeletionReport.Report.Status != string(StatusDeleted)) {
			return ErrInvalid
		}
		if lease.FailureCode != "" && lease.FailureCode != "tombstoned_before_acceptance" && lease.FailureCode != "ciphertext_readback_mismatch" {
			return ErrInvalid
		}
		if lease.FailureAt != "" && (lease.FailureCode != "ciphertext_readback_mismatch" ||
			(lease.Status != StatusFailed && lease.Status != StatusDeleted && lease.Status != StatusUnconfirmed) || parseTime(lease.FailureAt).IsZero()) {
			return ErrInvalid
		}
		if len(lease.Checkpoints) > len(lease.Offer.Offer.EncryptedObjectSet) {
			stage = "checkpoint_count"
			return ErrInvalid
		}
		expectedOffsets := make(map[string]uint64, len(lease.Progress))
		progressByObject := make(map[string]Progress, len(lease.Progress))
		for _, progress := range lease.Progress {
			expectedOffsets[progress.ObjectID] = 0
			progressByObject[progress.ObjectID] = progress
		}
		lastCheckpointObject := ""
		for _, checkpoint := range lease.Checkpoints {
			stage = "checkpoint_shape"
			c := checkpoint.Checkpoint
			canonical, err := CanonicalCheckpoint(c)
			progress, hasProgress := progressByObject[c.ObjectID]
			if err != nil || c.ObjectID <= lastCheckpointObject || !hasProgress || c.LeaseID != lease.Offer.Offer.LeaseID || c.OfferHash != lease.OfferHash || c.ProviderNodeID != lease.Offer.Offer.ProviderNodeID || c.CommittedOffset != progress.CommittedOffset || c.RecordedAt != progress.UpdatedAt || parseTime(c.RecordedAt).Before(parseTime(lease.Acceptance.Acceptance.AcceptedAt)) || s.verifyNodeSignature(ctx, c.ProviderNodeID, parseTime(c.RecordedAt), checkpoint.Signature, checkpointDomain, canonical) != nil {
				if err == nil && c.ObjectID > lastCheckpointObject && hasProgress && c.LeaseID == lease.Offer.Offer.LeaseID && c.OfferHash == lease.OfferHash && c.ProviderNodeID == lease.Offer.Offer.ProviderNodeID && c.CommittedOffset == progress.CommittedOffset && c.RecordedAt == progress.UpdatedAt && !parseTime(c.RecordedAt).Before(parseTime(lease.Acceptance.Acceptance.AcceptedAt)) {
					stage = "checkpoint_signature"
				}
				return ErrInvalid
			}
			lastCheckpointObject = c.ObjectID
			object, ok := findObject(lease.Offer.Offer, c.ObjectID)
			if !ok {
				return ErrInvalid
			}
			limit, _ := strconv.ParseUint(object.CiphertextSize, 10, 64)
			offset, _ := strconv.ParseUint(c.CommittedOffset, 10, 64)
			if offset == 0 || offset > limit || offset < expectedOffsets[c.ObjectID] {
				return ErrInvalid
			}
			expectedOffsets[c.ObjectID] = offset
		}
		for _, progress := range lease.Progress {
			offset, _ := strconv.ParseUint(progress.CommittedOffset, 10, 64)
			if offset != expectedOffsets[progress.ObjectID] {
				stage = "checkpoint_progress_consistency"
				return ErrInvalid
			}
		}
		lastRenewalIssue, lastRenewalExpiry := parseTime(lease.Acceptance.Acceptance.AcceptedAt), leaseExpiry(Lease{Offer: lease.Offer})
		for _, renewal := range lease.Renewals {
			stage = "renewal_signature"
			canonical, err := CanonicalRenewal(renewal.Renewal)
			r := renewal.Renewal
			evidence, evidenceErr := grantEvidenceHash(renewal.GrantChain)
			issued, expires := parseTime(r.IssuedAt), parseTime(r.ExpiresAt)
			if err != nil || evidenceErr != nil || evidence != r.AuthorizedEvidence || r.LeaseID != lease.Offer.Offer.LeaseID || r.OfferHash != lease.OfferHash || r.OwnerSubjectID != lease.Offer.Offer.OwnerSubjectID || !issued.After(lastRenewalIssue) || expires.Sub(issued) > MaxLeaseDuration || !expires.After(lastRenewalExpiry) || s.verifyPrincipalSignature(ctx, renewal.Actor, issued, renewal.OwnerSignature, renewDomain, canonical) != nil || s.verifyNodeSignature(ctx, lease.Offer.Offer.ProviderNodeID, issued, renewal.ProviderSignature, renewDomain, canonical) != nil {
				return ErrInvalid
			}
			lastRenewalIssue, lastRenewalExpiry = issued, expires
		}
		if lease.DeletionReport != nil {
			stage = "deletion_report_signature"
			report := lease.DeletionReport.Report
			canonical, err := CanonicalDeletionReport(report)
			if err != nil || report.LeaseID != lease.Offer.Offer.LeaseID || report.OfferHash != lease.OfferHash || report.ProviderNodeID != lease.Offer.Offer.ProviderNodeID || Status(report.Status) != lease.Status || s.verifyNodeSignature(ctx, lease.Offer.Offer.ProviderNodeID, parseTime(report.ReportedAt), lease.DeletionReport.Signature, deletionReportDomain, canonical) != nil {
				return ErrInvalid
			}
		}
	}
	for _, tomb := range state.Tombstones {
		stage = "tombstone_shape"
		if tomb.Signed.Tombstone.ArchiveID <= lastArchive {
			return ErrInvalid
		}
		lastArchive = tomb.Signed.Tombstone.ArchiveID
		canonical, err := CanonicalTombstone(tomb.Signed.Tombstone)
		if err != nil || digest("IR/archive-tombstone/v1/hash\x00", canonical) != tomb.Hash || s.verifyPrincipalSignature(ctx, tomb.Signed.Actor, parseTime(tomb.Signed.Tombstone.IssuedAt), tomb.Signed.Signature, tombstoneDomain, canonical) != nil {
			return ErrInvalid
		}
		if evidence, err := grantEvidenceHash(tomb.Signed.GrantChain); err != nil || evidence != tomb.Signed.Tombstone.AuthorizedEvidence {
			return ErrInvalid
		}
		if tomb.Frozen {
			if len(tomb.ForkHashes) < 2 || len(tomb.ForkEvidence) == 0 {
				return ErrInvalid
			}
			hashes := []string{tomb.Hash}
			for _, evidence := range tomb.ForkEvidence {
				fork := evidence.Tombstone
				forkCanonical, err := CanonicalTombstone(fork)
				if err != nil || fork.ArchiveID != tomb.Signed.Tombstone.ArchiveID || fork.DeletionEpoch != tomb.Signed.Tombstone.DeletionEpoch || digest("IR/archive-tombstone/v1/hash\x00", forkCanonical) == tomb.Hash || s.verifyPrincipalSignature(ctx, evidence.Actor, parseTime(fork.IssuedAt), evidence.Signature, tombstoneDomain, forkCanonical) != nil {
					return ErrInvalid
				}
				if grantHash, err := grantEvidenceHash(evidence.GrantChain); err != nil || grantHash != fork.AuthorizedEvidence {
					return ErrInvalid
				}
				hashes = append(hashes, digest("IR/archive-tombstone/v1/hash\x00", forkCanonical))
			}
			if strings.Join(sortedUnique(hashes), "\x00") != strings.Join(sortedUnique(append([]string(nil), tomb.ForkHashes...)), "\x00") {
				return ErrInvalid
			}
		}
		lastDeliveryNode := ""
		for _, delivery := range tomb.Deliveries {
			acknowledgedAt := parseTime(delivery.AcknowledgedAt)
			if !nodeIDPattern.MatchString(delivery.NodeID) || delivery.NodeID <= lastDeliveryNode ||
				delivery.TombstoneHash != tomb.Hash || acknowledgedAt.IsZero() || acknowledgedAt.Before(parseTime(tomb.Signed.Tombstone.IssuedAt)) {
				return ErrInvalid
			}
			lastDeliveryNode = delivery.NodeID
		}
	}
	return nil
}

func (s *Store) writeState(state snapshot) error {
	sort.Slice(state.Leases, func(i, j int) bool { return state.Leases[i].Offer.Offer.LeaseID < state.Leases[j].Offer.Offer.LeaseID })
	sort.Slice(state.Tombstones, func(i, j int) bool {
		return state.Tombstones[i].Signed.Tombstone.ArchiveID < state.Tombstones[j].Signed.Tombstone.ArchiveID
	})
	data, err := json.Marshal(state)
	if err != nil || len(data) > maxStateBytes {
		return ErrInvalid
	}
	tmp, err := os.CreateTemp(s.root, ".replica-leases-*.tmp")
	if err != nil {
		return errors.New("replica lease state could not be written")
	}
	tmpPath := tmp.Name()
	defer os.Remove(tmpPath)
	if err = tmp.Chmod(privateFileMode); err != nil {
		_ = tmp.Close()
		return errors.New("replica lease state permissions could not be set")
	}
	if _, err = tmp.Write(data); err != nil {
		_ = tmp.Close()
		return errors.New("replica lease state could not be written")
	}
	if err = tmp.Sync(); err != nil {
		_ = tmp.Close()
		return errors.New("replica lease state could not be synchronized")
	}
	if err = tmp.Close(); err != nil {
		return errors.New("replica lease state could not be closed")
	}
	if err = os.Rename(tmpPath, filepath.Join(s.root, stateName)); err != nil {
		return errors.New("replica lease state could not be committed")
	}
	dir, err := os.Open(s.root)
	if err != nil {
		return errors.New("replica lease directory could not be opened")
	}
	syncErr, closeErr := dir.Sync(), dir.Close()
	if syncErr != nil || closeErr != nil {
		return errors.New("replica lease directory could not be synchronized")
	}
	return nil
}

func ensurePrivateDirectory(path string) error {
	if err := os.MkdirAll(path, privateDirMode); err != nil {
		return errors.New("replica lease directory is unavailable")
	}
	info, err := os.Lstat(path)
	if err != nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 || info.Mode().Perm() != privateDirMode {
		return ErrInvalid
	}
	return nil
}

func hashBounded(ctx context.Context, reader io.Reader, sizeText string) (string, error) {
	size, err := strconv.ParseInt(sizeText, 10, 64)
	if err != nil || size < 0 || size > MaxCiphertextObjectBytes {
		return "", ErrInvalid
	}
	h := sha256.New()
	limited := io.LimitReader(&contextReader{ctx: ctx, reader: reader}, size+1)
	n, err := io.Copy(h, limited)
	if err != nil || n != size {
		return "", ErrConflict
	}
	return "sha256:" + hex.EncodeToString(h.Sum(nil)), nil
}

type contextReader struct {
	ctx    context.Context
	reader io.Reader
}

func (r *contextReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.reader.Read(p)
}

func findLease(leases []Lease, id string) (Lease, int) {
	i := sort.Search(len(leases), func(i int) bool { return leases[i].Offer.Offer.LeaseID >= id })
	if i < len(leases) && leases[i].Offer.Offer.LeaseID == id {
		return cloneLease(leases[i]), i
	}
	return Lease{}, -1
}
func findObject(offer Offer, id string) (EncryptedObject, bool) {
	i := sort.Search(len(offer.EncryptedObjectSet), func(i int) bool { return offer.EncryptedObjectSet[i].ObjectID >= id })
	if i < len(offer.EncryptedObjectSet) && offer.EncryptedObjectSet[i].ObjectID == id {
		return offer.EncryptedObjectSet[i], true
	}
	return EncryptedObject{}, false
}
func findTombstone(records []TombstoneRecord, archive string) *TombstoneRecord {
	i := sort.Search(len(records), func(i int) bool { return records[i].Signed.Tombstone.ArchiveID >= archive })
	if i < len(records) && records[i].Signed.Tombstone.ArchiveID == archive {
		return &records[i]
	}
	return nil
}
func initialProgress(offer Offer) []Progress {
	out := make([]Progress, len(offer.EncryptedObjectSet))
	for i, o := range offer.EncryptedObjectSet {
		out[i] = Progress{ObjectID: o.ObjectID, CommittedOffset: "0"}
	}
	return out
}
func allTransferred(lease Lease) bool {
	if len(lease.Progress) != len(lease.Offer.Offer.EncryptedObjectSet) {
		return false
	}
	for i, p := range lease.Progress {
		if p.ObjectID != lease.Offer.Offer.EncryptedObjectSet[i].ObjectID || p.CommittedOffset != lease.Offer.Offer.EncryptedObjectSet[i].CiphertextSize {
			return false
		}
	}
	return true
}
func validateProgress(lease Lease) bool {
	if len(lease.Progress) != len(lease.Offer.Offer.EncryptedObjectSet) {
		return false
	}
	for i, p := range lease.Progress {
		object := lease.Offer.Offer.EncryptedObjectSet[i]
		if p.ObjectID != object.ObjectID || !decimal(p.CommittedOffset) {
			return false
		}
		offset, _ := strconv.ParseUint(p.CommittedOffset, 10, 64)
		limit, _ := strconv.ParseUint(object.CiphertextSize, 10, 64)
		if offset > limit {
			return false
		}
		if p.CommittedOffset != "0" && parseTime(p.UpdatedAt).IsZero() {
			return false
		}
	}
	return true
}
func bumpLease(lease *Lease) error {
	v, err := nextRevision(lease.Revision)
	if err != nil {
		return err
	}
	lease.Revision = v
	return nil
}
func validStatus(s Status) bool {
	switch s {
	case StatusOffered, StatusAccepted, StatusTransferring, StatusVerifying, StatusActive, StatusRenewing, StatusExpired, StatusFailed, StatusTerminating, StatusDeleted, StatusUnconfirmed:
		return true
	}
	return false
}
func terminal(s Status) bool {
	return s == StatusExpired || s == StatusFailed || s == StatusDeleted || s == StatusUnconfirmed
}
func leaseExpiry(l Lease) time.Time {
	if l.PendingRenewal != nil {
		if pendingExpiry := parseTime(l.PendingRenewal.Renewal.ExpiresAt); pendingExpiry.After(leaseCommittedExpiry(l)) {
			return pendingExpiry
		}
	}
	return leaseCommittedExpiry(l)
}

func leaseCommittedExpiry(l Lease) time.Time {
	if len(l.Renewals) > 0 {
		return parseTime(l.Renewals[len(l.Renewals)-1].Renewal.ExpiresAt)
	}
	return parseTime(l.Offer.Offer.ExpiresAt)
}
func actorValid(p authority.Principal) bool {
	return p.Kind == authority.PrincipalIdentity && identityIDPattern.MatchString(p.ID) || p.Kind == authority.PrincipalNode && nodeIDPattern.MatchString(p.ID)
}
func digest(domain string, b []byte) string {
	h := sha256.Sum256(append([]byte(domain), b...))
	return "sha256:" + hex.EncodeToString(h[:])
}
func grantEvidenceHash(chain []authority.SignedGrant) (string, error) {
	if len(chain) == 0 {
		return "", ErrDenied
	}
	b, err := canonicalRecord(chain)
	if err != nil {
		return "", err
	}
	return digest("IR/replica-lease/v1/authorization\x00", b), nil
}
func sortedUnique(values []string) []string {
	sort.Strings(values)
	out := values[:0]
	for _, v := range values {
		if len(out) == 0 || out[len(out)-1] != v {
			out = append(out, v)
		}
	}
	return out
}

func cloneSignedOffer(v SignedOffer) SignedOffer {
	v.Offer = cloneOffer(v.Offer)
	v.GrantChain = cloneChain(v.GrantChain)
	return v
}
func cloneAcceptance(v SignedAcceptance) SignedAcceptance { return v }
func cloneRenewal(v SignedRenewal) SignedRenewal          { v.GrantChain = cloneChain(v.GrantChain); return v }
func cloneSignedTombstone(v SignedTombstone) SignedTombstone {
	v.GrantChain = cloneChain(v.GrantChain)
	return v
}
func cloneDeletionReport(v SignedDeletionReport) SignedDeletionReport { return v }
func cloneTombstone(v TombstoneRecord) TombstoneRecord {
	v.Signed = cloneSignedTombstone(v.Signed)
	v.ForkHashes = append([]string(nil), v.ForkHashes...)
	v.ForkEvidence = append([]SignedTombstone(nil), v.ForkEvidence...)
	for i := range v.ForkEvidence {
		v.ForkEvidence[i] = cloneSignedTombstone(v.ForkEvidence[i])
	}
	v.Deliveries = append([]TombstoneDelivery(nil), v.Deliveries...)
	return v
}
func cloneTombstones(in []TombstoneRecord) []TombstoneRecord {
	out := make([]TombstoneRecord, len(in))
	for i, v := range in {
		out[i] = cloneTombstone(v)
	}
	return out
}

func stateError() error { return fmt.Errorf("%w: persisted state is invalid", ErrInvalid) }
