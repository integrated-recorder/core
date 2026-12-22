package main

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"math"
	"slices"
	"sort"
	"strconv"
	"sync"
	"time"

	"github.com/integrated-recorder/core/internal/archivecatalog"
	"github.com/integrated-recorder/core/internal/archiveindex"
	"github.com/integrated-recorder/core/internal/archivesnapshot"
	"github.com/integrated-recorder/core/internal/authority"
	"github.com/integrated-recorder/core/internal/cryptoarchive"
	"github.com/integrated-recorder/core/internal/domain"
	"github.com/integrated-recorder/core/internal/globalidentity"
	"github.com/integrated-recorder/core/internal/identityprotocol"
	"github.com/integrated-recorder/core/internal/lease"
	"github.com/integrated-recorder/core/internal/nodeidentity"
	"github.com/integrated-recorder/core/internal/peerapi"
	"github.com/integrated-recorder/core/internal/recorderengine"
	"github.com/integrated-recorder/core/internal/replicacoordinator"
	"github.com/integrated-recorder/core/internal/replication"
)

const (
	maxAutomaticReplicaOffersPass = 2
	maxAutomaticReplicaProviders  = 128
)

type replicaOfferReconcileError struct{ stage string }

func (e replicaOfferReconcileError) Error() string { return "replica offer reconciliation failed" }

// DiagnosticStage is a bounded internal label. It intentionally excludes raw
// child, storage, filesystem, and authority errors.
func (e replicaOfferReconcileError) DiagnosticStage() string {
	switch e.stage {
	case "recording_page", "snapshot_lookup", "offer_refresh", "policy_plan", "snapshot_encryption", "manifest_validation", "lease_id", "offer_build", "offer_sign", "lease_persist":
		return e.stage
	default:
		return "unknown"
	}
}

type replicaOfferLeaseStore interface {
	Snapshot(context.Context) ([]lease.Lease, []lease.TombstoneRecord, error)
	IssuePlannedOffer(context.Context, lease.SignedOffer, string, func([]lease.Lease, time.Time) error) (lease.Lease, error)
}

type replicaOfferAuthorityStore interface {
	Snapshot(string, authority.AuthorityIdentityResolver, time.Time) (authority.AuthoritySnapshot, error)
	List(authority.AuthorityIdentityResolver, time.Time) ([]authority.AuthoritySnapshot, error)
	AuthorizeChain(string, []authority.SignedGrant, authority.AuthorityIdentityResolver, time.Time, authority.Principal, string, string, string) error
}

type replicaOfferIdentityStore interface {
	Snapshot() (globalidentity.Snapshot, bool, error)
}

type replicaOfferNodeStore interface {
	Info() (nodeidentity.Info, error)
	SignReplicaOffer(lease.Offer, []authority.SignedGrant) (lease.SignedOffer, error)
}

type replicaOfferPeerSessions interface {
	List() []peerapi.SessionInfo
}

type replicaOfferArchiveCatalog interface {
	Head(context.Context, string) (archivesnapshot.Snapshot, error)
}

type replicaOfferCiphertextStore interface {
	LatestBundleEpoch(archivesnapshot.Snapshot) (uint64, error)
	LoadKeyEnvelope(archivesnapshot.Snapshot, uint64, string) (cryptoarchive.KeyEnvelope, error)
}

type replicaOfferManager interface {
	ListForManagementPage(context.Context, string, int) ([]*domain.Recording, string, error)
	EncryptArchiveSnapshot(context.Context, recorderengine.EncryptArchiveSnapshotRequest) (replication.ReplicaManifest, error)
}

// replicaOfferReconciler applies an OwnerSubject's minimum-replica target by
// creating bounded, signed offers for already encrypted or locally prepared
// sealed snapshots. It never accepts an offer or begins a transfer: the
// provider must explicitly accept the storage obligation.
//
// Initial encryption still requires an Owner-signed recovery envelope and a
// locally protected DEK prepared through the existing explicit flow. The
// reconciler will not generate or replace either authority artifact.
type replicaOfferReconciler struct {
	leases         replicaOfferLeaseStore
	identity       replicaOfferIdentityStore
	resolve        authority.AuthorityIdentityResolver
	authority      replicaOfferAuthorityStore
	node           replicaOfferNodeStore
	peers          replicaOfferPeerSessions
	catalog        replicaOfferArchiveCatalog
	ciphertext     replicaOfferCiphertextStore
	manager        replicaOfferManager
	maxPerPass     int
	providerCursor string
	clock          func() time.Time

	mu sync.Mutex
}

func automaticPlacementEnabled(owner authority.AuthoritySnapshot, identityID string) bool {
	if owner.Frozen || owner.Subject.Controller != (authority.Principal{Kind: authority.PrincipalIdentity, ID: identityID}) || !authority.ValidReplicationPolicy(owner.ReplicationPolicy) {
		return false
	}
	minimum, _ := strconv.ParseUint(owner.ReplicationPolicy.MinimumReplicas, 10, 64)
	return minimum > 0
}

// ManagerRouter.List collapses an over-limit library and an IPC error into an
// empty slice. Traverse bounded ID pages before issuing any offer. This is a
// lookup hint only: encryption and publication recheck the exact snapshot.
func (r *replicaOfferReconciler) findSealedRecordings(ctx context.Context, wanted map[string]string) error {
	remaining := len(wanted)
	cursor := ""
	for remaining > 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		rows, next, err := r.manager.ListForManagementPage(ctx, cursor, recorderengine.MaximumListPageLimit)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err != nil || next != "" && next <= cursor {
			return replicaOfferReconcileError{stage: "recording_page"}
		}
		for _, recording := range rows {
			if recording == nil || recording.ID == "" {
				return replicaOfferReconcileError{stage: "recording_page"}
			}
			if !recording.ArchiveSealed || (recording.State != domain.StateStopped && recording.State != domain.StateCompleted && recording.State != domain.StateInterrupted) {
				continue
			}
			archiveID := recording.ArchiveID
			if archiveID == "" {
				archiveID, err = archivesnapshot.ArchiveIDForRecording(recording.ID)
				if err != nil {
					continue
				}
			}
			if prior, ok := wanted[archiveID]; ok && prior == "" {
				wanted[archiveID] = recording.ID
				remaining--
			}
		}
		if next == "" {
			break
		}
		cursor = next
	}
	return nil
}

func (r *replicaOfferReconciler) Reconcile(ctx context.Context, at time.Time) error {
	if r == nil || ctx == nil || ctx.Err() != nil || at.IsZero() || r.leases == nil || r.identity == nil ||
		r.resolve == nil || r.authority == nil || r.node == nil || r.peers == nil || r.catalog == nil ||
		r.ciphertext == nil || r.manager == nil {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	now := at.UTC().Truncate(time.Second)
	clock := r.clock
	if clock == nil {
		clock = time.Now
	}

	localIdentity, initialized, err := r.identity.Snapshot()
	if err != nil || !initialized || localIdentity.IdentityID == "" || localIdentity.Frozen {
		return errors.New("replica offer identity is unavailable")
	}
	identityState, err := r.resolve(localIdentity.IdentityID, "", now)
	if err != nil || !replicacoordinator.IdentityUsable(identityState, localIdentity.IdentityID, now) {
		return errors.New("replica offer identity is stale or frozen")
	}
	localNode, err := r.node.Info()
	if err != nil || localNode.NodeID == "" {
		return errors.New("replica offer Node identity is unavailable")
	}
	localNodePublic, err := base64.RawURLEncoding.DecodeString(localNode.PublicKey)
	localNodeID, nodeIDErr := identityprotocol.NodeID(localNodePublic)
	if err != nil || nodeIDErr != nil || localNodeID != localNode.NodeID ||
		!equalPublicKey(identityState.CurrentKeys[authority.PrincipalNode+":"+localNode.NodeID], localNodePublic) {
		return errors.New("replica offer Node is not currently delegated")
	}

	leaseItems, tombstones, err := r.leases.Snapshot(ctx)
	if err != nil {
		return errors.New("replica offer lease state is unavailable")
	}
	ownerSnapshots, err := r.authority.List(r.resolve, now)
	if err != nil {
		return errors.New("replica offer authority state is unavailable")
	}
	providers := r.providerPage(automaticReplicaProviders(localNode.NodeID, identityState, r.resolve, r.peers.List(), now))
	if len(providers) == 0 {
		return nil
	}
	// Do not retain summaries of unrelated archives or scan an idle library.
	recordingsByArchive := make(map[string]string)
	for _, owner := range ownerSnapshots {
		if !automaticPlacementEnabled(owner, localIdentity.IdentityID) {
			continue
		}
		for _, archiveID := range owner.ArchiveIDs {
			if _, pending := owner.RekeyRequiredArchives[archiveID]; !pending && !lease.ArchiveTombstoned(archiveID, tombstones) {
				recordingsByArchive[archiveID] = ""
			}
		}
	}
	if len(recordingsByArchive) == 0 {
		return nil
	}
	if err := r.findSealedRecordings(ctx, recordingsByArchive); err != nil {
		return err
	}

	maxPerPass := r.maxPerPass
	if maxPerPass <= 0 || maxPerPass > maxAutomaticReplicaOffersPass {
		maxPerPass = maxAutomaticReplicaOffersPass
	}
	created := 0
	failed := false
	failureStage := ""
	markFailed := func(stage string) {
		if !failed {
			failed = true
			failureStage = stage
		}
	}
owners:
	for _, owner := range ownerSnapshots {
		if err := ctx.Err(); err != nil {
			return err
		}
		if !automaticPlacementEnabled(owner, localIdentity.IdentityID) {
			continue
		}
		for _, archiveID := range owner.ArchiveIDs {
			if created >= maxPerPass {
				break owners
			}
			if _, rekeyPending := owner.RekeyRequiredArchives[archiveID]; rekeyPending {
				continue
			}
			if lease.ArchiveTombstoned(archiveID, tombstones) {
				continue
			}
			recordingID := recordingsByArchive[archiveID]
			if recordingID == "" {
				continue
			}
			snapshot, snapshotErr := r.catalog.Head(ctx, archiveID)
			if snapshotErr != nil {
				if !errors.Is(snapshotErr, archivecatalog.ErrNotFound) {
					markFailed("snapshot_lookup")
				}
				continue
			}
			if archivesnapshot.Verify(snapshot) != nil || snapshot.Content.ArchiveID != archiveID {
				markFailed("snapshot_lookup")
				continue
			}
			if snapshot.Content.Archive != archiveindex.ArchiveSealed {
				continue
			}

			chain := r.authorizedReplicaOfferChain(owner, now, localNode.NodeID, archiveID, snapshot.SnapshotID)
			if len(chain) == 0 {
				continue
			}
			// A connected peer is only a transport candidate. It must also be an
			// explicit audience of a current OwnerSubject archive.replicate grant
			// before the scheduler discloses even an offer for this snapshot.
			eligibleProviders := r.authorizedReplicaProviders(owner, now, archiveID, snapshot.SnapshotID, providers)
			if len(eligibleProviders) == 0 {
				continue
			}
			epoch, envelope, ok := r.preparedRecoveryEnvelope(snapshot, identityState, localIdentity, leaseItems, owner.Subject.ID)
			if !ok {
				// A Node cannot manufacture Owner recovery authority. First-time
				// archive encryption remains an explicit Owner browser operation.
				continue
			}
			// Preflight with one byte prevents expensive encryption when the target
			// is already met, all providers have pending offers, or no capacity is
			// available. The exact manifest size is checked again before signing.
			if plan, planErr := lease.PlanReplicaOffers(owner.ReplicationPolicy, owner.Subject.ID, archiveID,
				snapshot.SnapshotID, localNode.NodeID, epoch, leaseItems, tombstones, eligibleProviders, now, 1, 1); planErr != nil {
				markFailed("policy_plan")
				continue
			} else if len(plan) == 0 {
				continue
			}

			manifest, encryptErr := r.manager.EncryptArchiveSnapshot(ctx, recorderengine.EncryptArchiveSnapshotRequest{
				RecordingID: recordingID, SnapshotID: snapshot.SnapshotID, SubjectID: owner.Subject.ID,
				GrantChain: chain, KeyEpoch: epoch, UseStoredKey: true, KeyEnvelope: envelope,
			})
			if encryptErr != nil {
				markFailed("snapshot_encryption")
				continue
			}
			reservedBytes, sizeErr := replicaManifestReservedBytes(manifest)
			if sizeErr != nil {
				markFailed("manifest_validation")
				continue
			}
			plan, planErr := lease.PlanReplicaOffers(owner.ReplicationPolicy, owner.Subject.ID, archiveID,
				snapshot.SnapshotID, localNode.NodeID, epoch, leaseItems, tombstones, eligibleProviders, now,
				maxPerPass-created, reservedBytes)
			if planErr != nil {
				markFailed("policy_plan")
				continue
			}
			for _, providerID := range plan {
				if err := ctx.Err(); err != nil {
					return err
				}
				if created >= maxPerPass {
					break
				}
				// Encryption and earlier offers may have blocked for longer than a
				// witness receipt. The preflight plan is only a set of candidates.
				issuedAt := clock().UTC().Truncate(time.Second)
				if issuedAt.Before(now) {
					markFailed("offer_refresh")
					break
				}
				providerChain, refreshErr := r.refreshOffer(ctx, owner, snapshot, epoch, identityState, localNode.NodeID, providerID, chain, issuedAt)
				if refreshErr != nil {
					markFailed("offer_refresh")
					break
				}
				if len(providerChain) == 0 {
					continue
				}
				leaseID, idErr := newAutomaticReplicaLeaseID()
				if idErr != nil {
					markFailed("lease_id")
					break
				}
				expiresAt := replicacoordinator.TermDeadline(issuedAt, chain, providerChain)
				if !expiresAt.After(clock().UTC()) {
					continue
				}
				offer, offerErr := replication.BuildLeaseOffer(snapshot, manifest, replication.LeaseOfferSpec{
					LeaseID: leaseID, ProviderNodeID: providerID, OwnerSubjectID: owner.Subject.ID,
					KeyEpoch: epoch, IssuedAt: issuedAt, ExpiresAt: expiresAt,
				})
				if offerErr != nil {
					markFailed("offer_build")
					break
				}
				signed, signErr := r.node.SignReplicaOffer(offer, chain)
				if signErr != nil {
					markFailed("offer_sign")
					break
				}
				// Another Control process may have filled the target or used
				// the remaining quota while this offer was being prepared.
				superseded := errors.New("replica placement no longer needed")
				issued, issueErr := r.leases.IssuePlannedOffer(ctx, signed, owner.HeadHash, func(current []lease.Lease, commitAt time.Time) error {
					// IssuePlannedOffer checks tombstones in this same transaction.
					selected, err := lease.PlanReplicaOffers(owner.ReplicationPolicy, owner.Subject.ID, archiveID,
						snapshot.SnapshotID, localNode.NodeID, epoch, current, nil, []string{providerID}, commitAt, 1, reservedBytes)
					if err != nil {
						return err
					}
					if len(selected) == 0 {
						return superseded
					}
					return nil
				})
				if errors.Is(issueErr, superseded) {
					continue
				}
				if issueErr != nil {
					markFailed("lease_persist")
					break
				}
				leaseItems = append(leaseItems, issued)
				created++
			}
			if err := ctx.Err(); err != nil {
				return err
			}
		}
	}
	if failed {
		return replicaOfferReconcileError{stage: failureStage}
	}
	return nil
}

// refreshOffer rejects obsolete work, leaving any changed policy or key
// generation to a new pass. This does not authorize a transfer: IssuePlannedOffer
// verifies the source again, and the provider must independently consent.
func (r *replicaOfferReconciler) refreshOffer(ctx context.Context, owner authority.AuthoritySnapshot, snapshot archivesnapshot.Snapshot,
	epoch uint64, source authority.IdentityState, localID, providerID string, chain []authority.SignedGrant, now time.Time) ([]authority.SignedGrant, error) {
	archiveID := snapshot.Content.ArchiveID
	head, err := r.catalog.Head(ctx, archiveID)
	if err != nil || head.SnapshotID != snapshot.SnapshotID || archivesnapshot.Verify(head) != nil {
		return nil, authority.ErrDenied
	}
	latest, err := r.ciphertext.LatestBundleEpoch(head)
	if err != nil || latest != epoch {
		return nil, authority.ErrDenied
	}
	current, err := r.resolve(source.IdentityID, "", now)
	if err != nil || !replicacoordinator.IdentityUsable(current, source.IdentityID, now) || current.HeadHash != source.HeadHash {
		return nil, authority.ErrDenied
	}
	connected := automaticReplicaProviders(localID, current, r.resolve, r.peers.List(), now)
	if !slices.Contains(connected, providerID) {
		return nil, nil
	}
	fresh, err := r.authority.Snapshot(owner.Subject.ID, r.resolve, now)
	if err != nil || fresh.Frozen || fresh.HeadHash == "" || fresh.HeadHash != owner.HeadHash || fresh.Subject.ID != owner.Subject.ID ||
		fresh.ReplicationPolicy != owner.ReplicationPolicy || fresh.Subject.Controller != owner.Subject.Controller || !containsArchiveID(fresh.ArchiveIDs, archiveID) {
		return nil, authority.ErrDenied
	}
	if _, pending := fresh.RekeyRequiredArchives[archiveID]; pending {
		return nil, authority.ErrDenied
	}
	if err := r.authority.AuthorizeChain(owner.Subject.ID, chain, r.resolve, now, authority.Principal{Kind: authority.PrincipalNode, ID: localID}, archiveID, snapshot.SnapshotID, "archive.replicate"); err != nil {
		return nil, authority.ErrDenied
	}
	return r.authorizedReplicaOfferChain(fresh, now, providerID, archiveID, snapshot.SnapshotID), nil
}

func (r *replicaOfferReconciler) authorizedReplicaOfferChain(owner authority.AuthoritySnapshot, now time.Time, localNodeID, archiveID, snapshotID string) []authority.SignedGrant {
	hashes := make([]string, 0, len(owner.Grants))
	for hash := range owner.Grants {
		hashes = append(hashes, hash)
	}
	sort.Strings(hashes)
	for _, hash := range hashes {
		chain := owner.Grants[hash]
		if !replicacoordinator.GrantTargets(chain, authority.Principal{Kind: authority.PrincipalNode, ID: localNodeID}, archiveID, snapshotID) {
			continue
		}
		if r.authority.AuthorizeChain(owner.Subject.ID, chain, r.resolve, now,
			authority.Principal{Kind: authority.PrincipalNode, ID: localNodeID}, archiveID, snapshotID, "archive.replicate") == nil {
			return chain
		}
	}
	return nil
}

func (r *replicaOfferReconciler) authorizedReplicaProviders(owner authority.AuthoritySnapshot, now time.Time,
	archiveID, snapshotID string, candidates []string) []string {
	hashes := make([]string, 0, len(owner.Grants))
	for hash := range owner.Grants {
		hashes = append(hashes, hash)
	}
	sort.Strings(hashes)
	result := make([]string, 0, len(candidates))
	for _, providerID := range candidates {
		if providerID == "" {
			continue
		}
		principal := authority.Principal{Kind: authority.PrincipalNode, ID: providerID}
		for _, hash := range hashes {
			chain := owner.Grants[hash]
			if !replicacoordinator.GrantTargets(chain, principal, archiveID, snapshotID) {
				continue
			}
			if r.authority.AuthorizeChain(owner.Subject.ID, chain, r.resolve, now, principal,
				archiveID, snapshotID, "archive.replicate") == nil {
				result = append(result, providerID)
				break
			}
		}
	}
	sort.Strings(result)
	return result
}

func (r *replicaOfferReconciler) preparedRecoveryEnvelope(snapshot archivesnapshot.Snapshot, state authority.IdentityState,
	identity globalidentity.Snapshot, leases []lease.Lease, ownerSubjectID string) (uint64, cryptoarchive.KeyEnvelope, bool) {
	recipientPublic, err := base64.RawURLEncoding.DecodeString(identity.RecoveryEncryptionPublicKey)
	rootPublic := state.CurrentKeys[authority.PrincipalIdentity+":"+identity.IdentityID]
	rootKeyID, keyErr := identityprotocol.KeyID(rootPublic)
	if err != nil || len(recipientPublic) != 32 || keyErr != nil {
		return 0, cryptoarchive.KeyEnvelope{}, false
	}
	// A new envelope can disappear independently of its lease or bundle.
	// Never choose an older DEK just because it can still be opened.
	epoch, err := r.ciphertext.LatestBundleEpoch(snapshot)
	if err != nil {
		return 0, cryptoarchive.KeyEnvelope{}, false
	}
	for _, item := range leases {
		offer := item.Offer.Offer
		if offer.OwnerSubjectID != ownerSubjectID || offer.ArchiveID != snapshot.Content.ArchiveID {
			continue
		}
		candidate, parseErr := strconv.ParseUint(offer.KeyEpoch, 10, 64)
		if parseErr != nil || candidate == 0 || strconv.FormatUint(candidate, 10) != offer.KeyEpoch {
			return 0, cryptoarchive.KeyEnvelope{}, false
		}
		epoch = max(epoch, candidate)
	}
	if epoch == 0 {
		return 0, cryptoarchive.KeyEnvelope{}, false
	}
	envelope, loadErr := r.ciphertext.LoadKeyEnvelope(snapshot, epoch, cryptoarchive.RecipientKeyID(recipientPublic))
	if loadErr != nil || envelope.ArchiveID != snapshot.Content.ArchiveID || envelope.KeyEpoch != strconv.FormatUint(epoch, 10) ||
		envelope.RecipientPublicKeySHA256 != cryptoarchive.RecipientPublicKeyHash(recipientPublic) ||
		envelope.SignerKeyID != rootKeyID || cryptoarchive.VerifyKeyEnvelopeSignature(envelope, rootPublic) != nil {
		return 0, cryptoarchive.KeyEnvelope{}, false
	}
	return epoch, envelope, true
}

func automaticReplicaProviders(localNodeID string, sourceState authority.IdentityState, resolve authority.AuthorityIdentityResolver,
	sessions []peerapi.SessionInfo, now time.Time) []string {
	set := make(map[string]struct{})
	for _, session := range sessions {
		if session.NodeID == "" || session.NodeID == localNodeID || session.IdentityID == "" {
			continue
		}
		state := sourceState
		if session.IdentityID != sourceState.IdentityID {
			resolved, err := resolve(session.IdentityID, "", now)
			if err != nil || !replicacoordinator.IdentityUsable(resolved, session.IdentityID, now) {
				continue
			}
			state = resolved
		}
		publicKey := state.CurrentKeys[authority.PrincipalNode+":"+session.NodeID]
		if derived, err := identityprotocol.NodeID(publicKey); err == nil && derived == session.NodeID {
			set[session.NodeID] = struct{}{}
		}
	}
	result := make([]string, 0, len(set))
	for id := range set {
		result = append(result, id)
	}
	sort.Strings(result)
	return result
}

// Under r.mu, bound per-archive grant checks without permanently excluding
// later Node IDs. Refresh checks membership in the full current session set,
// independent of the scheduling cursor. Restarting only resets scan order.
func (r *replicaOfferReconciler) providerPage(sorted []string) []string {
	if len(sorted) <= maxAutomaticReplicaProviders {
		r.providerCursor = ""
		return sorted
	}
	start := sort.Search(len(sorted), func(i int) bool { return sorted[i] > r.providerCursor })
	if start == len(sorted) {
		start = 0
	}
	page := sorted[start:min(start+maxAutomaticReplicaProviders, len(sorted))]
	r.providerCursor = page[len(page)-1]
	return page
}

func replicaManifestReservedBytes(manifest replication.ReplicaManifest) (uint64, error) {
	if manifest.Version != replication.ReplicaManifestVersion || len(manifest.Objects) == 0 {
		return 0, replication.ErrInvalid
	}
	var total uint64
	for _, object := range manifest.Objects {
		size, err := strconv.ParseUint(object.CiphertextSize, 10, 64)
		if err != nil || size == 0 || strconv.FormatUint(size, 10) != object.CiphertextSize || size > math.MaxUint64-total {
			return 0, replication.ErrInvalid
		}
		total += size
	}
	return total, nil
}

func newAutomaticReplicaLeaseID() (string, error) {
	var entropy [16]byte
	if _, err := rand.Read(entropy[:]); err != nil {
		return "", err
	}
	return "rl_" + base64.RawURLEncoding.EncodeToString(entropy[:]), nil
}
