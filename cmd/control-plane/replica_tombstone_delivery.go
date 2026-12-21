package main

import (
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"errors"
	"reflect"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/integrated-recorder/core/internal/authority"
	"github.com/integrated-recorder/core/internal/discovery"
	"github.com/integrated-recorder/core/internal/globalidentity"
	"github.com/integrated-recorder/core/internal/identityprotocol"
	"github.com/integrated-recorder/core/internal/identitywitness"
	"github.com/integrated-recorder/core/internal/lease"
	"github.com/integrated-recorder/core/internal/nodeidentity"
	"github.com/integrated-recorder/core/internal/peerapi"
	"github.com/integrated-recorder/core/internal/peerprotocol"
)

const (
	maxTombstoneDeliveryAttemptsPerPass = 16
	tombstoneDeliveryTimeout            = 20 * time.Second
)

type replicaTombstoneDeliveryReconciler struct {
	leases    replicaTombstoneLeaseStore
	identity  *globalidentity.Store
	registry  *globalidentity.HistoryRegistry
	federated *discovery.FederationClient
	witness   identitywitness.FreshnessVerifier
	authority *authority.Store
	node      *nodeidentity.Store
	peers     replicaTombstonePeerSessions
	resolve   authority.AuthorityIdentityResolver
	clock     func() time.Time

	mu sync.Mutex
}

// These narrow boundaries keep the durable lease and authenticated peer
// behaviors replaceable in lifecycle tests without changing reconciliation
// policy or introducing a generic transport abstraction.
type replicaTombstoneLeaseStore interface {
	Snapshot(context.Context) ([]lease.Lease, []lease.TombstoneRecord, error)
	GetTombstoneDeliveryCursor(context.Context) (lease.TombstoneDeliveryCursor, error)
	SetTombstoneDeliveryCursor(context.Context, lease.TombstoneDeliveryCursor) error
	ReportDeletion(context.Context, lease.SignedDeletionReport) (lease.Lease, error)
	MarkTombstoneDelivered(context.Context, string, string, string, time.Time) error
}

type replicaTombstonePeerSessions interface {
	List() []peerapi.SessionInfo
	Connect(context.Context, string, string) error
	SubmitTombstoneWithReceipt(context.Context, string, peerapi.RequestScope, lease.SignedTombstone) (peerapi.TombstoneReceipt, error)
}

type replicaTombstoneDeliveryTarget struct {
	key          string
	tombstone    lease.TombstoneRecord
	identityID   string
	targetNodeID string
	grantChain   []authority.SignedGrant
}

// Reconcile retries the exact persisted tombstone to Nodes with a durable
// replica lease. It never broadcasts archive metadata to unrelated identity
// members and never changes archive bytes. A failed attempt leaves no receipt
// checkpoint, so the next joined maintenance pass can safely retry it.
func (r *replicaTombstoneDeliveryReconciler) Reconcile(ctx context.Context, now time.Time) error {
	if r == nil || ctx == nil || now.IsZero() || r.leases == nil {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	leases, tombstones, err := r.leases.Snapshot(ctx)
	if err != nil {
		return errors.New("replica tombstone state is unavailable")
	}
	cursor, err := r.leases.GetTombstoneDeliveryCursor(ctx)
	if err != nil {
		return errors.New("replica tombstone delivery cursor is unavailable")
	}
	if len(tombstones) == 0 {
		return nil
	}
	if r.identity == nil || r.registry == nil || r.authority == nil || r.node == nil || r.peers == nil {
		return errors.New("replica tombstone delivery dependencies are unavailable")
	}
	local, initialized, err := r.identity.Snapshot()
	if err != nil || !initialized || local.IdentityID == "" || local.Frozen {
		return errors.New("replica tombstone identity is unavailable")
	}
	resolve := r.resolve
	if resolve == nil {
		if r.federated == nil || r.witness == nil {
			return errors.New("replica tombstone authority freshness is unavailable")
		}
		remote := authority.NewFederatedIdentityResolver(r.registry, r.federated, r.witness)
		resolve = authority.IdentityStateResolverFromFederated(r.identity, remote)
	}
	identityState, err := resolve(local.IdentityID, "", now)
	if err != nil || identityState.Frozen || identityState.IdentityID != local.IdentityID || identityState.HeadHash == "" || !identityState.FreshUntil.After(now) {
		return errors.New("replica tombstone identity is stale or frozen")
	}
	nodeInfo, err := r.node.Info()
	if err != nil || nodeInfo.NodeID == "" {
		return errors.New("replica tombstone signer is unavailable")
	}
	localPublicBytes, err := base64.RawURLEncoding.DecodeString(nodeInfo.PublicKey)
	localPublic := ed25519.PublicKey(localPublicBytes)
	if err != nil || len(localPublic) != ed25519.PublicKeySize || !equalPublicKey(identityState.CurrentKeys[authority.PrincipalNode+":"+nodeInfo.NodeID], localPublic) {
		return errors.New("replica tombstone signer is not currently delegated")
	}
	registered, err := r.registry.List()
	if err != nil {
		return errors.New("replica tombstone identity registry is unavailable")
	}
	providersByArchive, unresolvedProviders := replicaTombstoneProviderTargets(
		leases, local.IdentityID, nodeInfo.NodeID, identityState, registered, resolve, now,
	)
	acknowledged := make(map[string]map[string]struct{}, len(tombstones))
	hashByArchive := make(map[string]string, len(tombstones))
	for _, tombstone := range tombstones {
		hashByArchive[tombstone.Signed.Tombstone.ArchiveID] = tombstone.Hash
		for _, delivery := range tombstone.Deliveries {
			if acknowledged[tombstone.Hash] == nil {
				acknowledged[tombstone.Hash] = make(map[string]struct{})
			}
			acknowledged[tombstone.Hash][delivery.NodeID] = struct{}{}
		}
	}
	// Earlier HTTP delivery could persist an ACK without saving the
	// provider report. Retry that decision if any local lease still needs one.
	for _, item := range leases {
		if !peerapi.NeedsDeletionReport(item) {
			continue
		}
		o := item.Offer.Offer
		delete(acknowledged[hashByArchive[o.ArchiveID]], o.ProviderNodeID)
	}
	clock := r.clock
	if clock == nil {
		clock = time.Now
	}
	authorized := func(signed lease.SignedTombstone, now time.Time) bool {
		decision := signed.Tombstone
		owner, err := r.authority.Snapshot(decision.OwnerSubjectID, resolve, now)
		if err != nil || owner.Frozen || owner.Subject.Controller != (authority.Principal{Kind: authority.PrincipalIdentity, ID: local.IdentityID}) || !containsArchiveID(owner.ArchiveIDs, decision.ArchiveID) {
			return false
		}
		chain := signed.GrantChain
		audience := authority.Principal{Kind: authority.PrincipalNode, ID: nodeInfo.NodeID}
		if r.authority.AuthorizeChain(decision.OwnerSubjectID, chain, resolve, now, audience, decision.ArchiveID, "", "archive.delete") != nil ||
			r.authority.AuthorizeChain(decision.OwnerSubjectID, chain, resolve, now, audience, decision.ArchiveID, "", "archive.replicate") != nil {
			return false
		}
		return true
	}
	pending := false
	work := make([]replicaTombstoneDeliveryTarget, 0)
	for _, tombstone := range tombstones {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if tombstone.Frozen {
			continue
		}
		decision := tombstone.Signed.Tombstone
		if !authorized(tombstone.Signed, now) {
			pending = true
			continue
		}
		chain := tombstone.Signed.GrantChain
		providerSet := providersByArchive[decision.ArchiveID]
		if unresolvedProviders[decision.ArchiveID] {
			pending = true
		}
		targets := make([]string, 0, len(providerSet))
		for target := range providerSet {
			targets = append(targets, target)
		}
		sort.Strings(targets)
		for _, target := range targets {
			if _, done := acknowledged[tombstone.Hash][target]; done {
				continue
			}
			work = append(work, replicaTombstoneDeliveryTarget{
				key: tombstone.Hash + "\x00" + target, tombstone: tombstone,
				identityID: providerSet[target], targetNodeID: target,
				grantChain: append([]authority.SignedGrant(nil), chain...),
			})
		}
	}
	workCount := len(work)
	work = tombstoneDeliveryBatch(work, tombstoneDeliveryCursorKey(cursor), maxTombstoneDeliveryAttemptsPerPass)
	if len(work) > 0 {
		if workCount > len(work) {
			// Remaining targets are retried in the next maintenance pass.
			pending = true
		}
		// Persist the batch's final position before any provider call. If the
		// process stops mid-batch, the next pass starts after this batch, then
		// wraps around because unacknowledged deliveries remain in durable state.
		lastPlanned := work[len(work)-1]
		if err := r.leases.SetTombstoneDeliveryCursor(ctx, lease.TombstoneDeliveryCursor{
			TombstoneHash: lastPlanned.tombstone.Hash,
			NodeID:        lastPlanned.targetNodeID,
		}); err != nil {
			return errors.New("replica tombstone delivery cursor could not be persisted")
		}
		for _, target := range work {
			if err := ctx.Err(); err != nil {
				return err
			}
			tombstone := target.tombstone
			decision := tombstone.Signed.Tombstone
			passCtx, cancel := context.WithTimeout(ctx, tombstoneDeliveryTimeout)
			if !peerSessionConnected(r.peers.List(), target.identityID, target.targetNodeID) {
				connectErr := r.peers.Connect(passCtx, target.identityID, target.targetNodeID)
				if connectErr != nil && !peerSessionConnected(r.peers.List(), target.identityID, target.targetNodeID) {
					cancel()
					pending = true
					continue
				}
			}
			head, ok := r.currentDeliveryHead(passCtx, target, resolve, local.IdentityID, nodeInfo.NodeID, localPublic, now, clock, authorized)
			if !ok {
				cancel()
				pending = true
				continue
			}
			scope := peerapi.RequestScope{
				IdentityID: local.IdentityID, IdentityHead: head, NodeID: nodeInfo.NodeID,
				TargetIdentityID: target.identityID, TargetNodeID: target.targetNodeID,
				OwnerSubjectID: decision.OwnerSubjectID, ArchiveID: decision.ArchiveID,
				Action: "archive.replicate", GrantChain: target.grantChain,
				Resolve: peerprotocol.IdentityResolver(resolve), Signer: r.node,
			}
			receipt, deliveryErr := r.peers.SubmitTombstoneWithReceipt(passCtx, target.targetNodeID, scope, tombstone.Signed)
			cancel()
			if deliveryErr != nil || peerapi.RecordTombstoneReceipt(ctx, r.leases, tombstone, target.targetNodeID, receipt, clock().UTC()) != nil {
				pending = true
				continue
			}
			if acknowledged[tombstone.Hash] == nil {
				acknowledged[tombstone.Hash] = make(map[string]struct{})
			}
			acknowledged[tombstone.Hash][target.targetNodeID] = struct{}{}
		}
	}
	if pending {
		return errors.New("one or more replica tombstone deliveries remain pending")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return nil
}

// Dialing and earlier batch entries can outlive a delegation, a grant, or
// the deletion decision itself. Read durable state after blocking resolution.
func (r *replicaTombstoneDeliveryReconciler) currentDeliveryHead(ctx context.Context, target replicaTombstoneDeliveryTarget, resolve authority.AuthorityIdentityResolver, identityID, nodeID string, public ed25519.PublicKey, started time.Time, clock func() time.Time, authorized func(lease.SignedTombstone, time.Time) bool) (string, bool) {
	now := clock().UTC()
	if now.Before(started) || ctx.Err() != nil {
		return "", false
	}
	provider, err := resolve(target.identityID, "", now)
	if err != nil || !replicaTransferIdentityUsable(provider, target.identityID, now) {
		return "", false
	}
	derived, err := identityprotocol.NodeID(provider.CurrentKeys[authority.PrincipalNode+":"+target.targetNodeID])
	authAt := clock().UTC()
	if err != nil || derived != target.targetNodeID || authAt.Before(now) || !authorized(target.tombstone.Signed, authAt) {
		return "", false
	}
	at := clock().UTC()
	if at.Before(authAt) || ctx.Err() != nil {
		return "", false
	}
	source, err := resolve(identityID, "", at)
	if err != nil || !replicaTransferIdentityUsable(source, identityID, at) || !equalPublicKey(source.CurrentKeys[authority.PrincipalNode+":"+nodeID], public) {
		return "", false
	}
	if target.identityID == identityID && provider.HeadHash != source.HeadHash {
		return "", false
	}
	_, records, err := r.leases.Snapshot(ctx)
	if err != nil {
		return "", false
	}
	for _, record := range records {
		if record.Hash != target.tombstone.Hash {
			continue
		}
		if record.Frozen || !reflect.DeepEqual(record.Signed, target.tombstone.Signed) {
			return "", false
		}
		checked := clock().UTC()
		if ctx.Err() != nil || checked.Before(at) || !source.FreshUntil.After(checked) || !provider.FreshUntil.After(checked) {
			return "", false
		}
		for _, grant := range target.grantChain {
			if !parseReplicaExpiry(grant.Grant.ExpiresAt).After(checked) {
				return "", false
			}
		}
		return source.HeadHash, true
	}
	return "", false
}

func tombstoneDeliveryCursorKey(cursor lease.TombstoneDeliveryCursor) string {
	if cursor.TombstoneHash == "" && cursor.NodeID == "" {
		return ""
	}
	return cursor.TombstoneHash + "\x00" + cursor.NodeID
}

// tombstoneDeliveryBatch sorts pending target work and rotates the bounded
// batch after the previous planned batch. The caller persists the batch's
// final target before any network attempt, including attempts that may fail.
func tombstoneDeliveryBatch(work []replicaTombstoneDeliveryTarget, cursor string, limit int) []replicaTombstoneDeliveryTarget {
	if len(work) == 0 || limit <= 0 {
		return nil
	}
	sort.Slice(work, func(i, j int) bool { return work[i].key < work[j].key })
	start := sort.Search(len(work), func(i int) bool { return work[i].key > cursor })
	if start == len(work) {
		start = 0
	}
	if limit > len(work) {
		limit = len(work)
	}
	batch := make([]replicaTombstoneDeliveryTarget, limit)
	for i := range batch {
		batch[i] = work[(start+i)%len(work)]
	}
	return batch
}

// replicaTombstoneProviderTargets resolves each durable provider Node to one
// current, verified identity. Registry projections are only candidate indexes:
// every remote identity is refreshed through the federated resolver before it
// can be used as a peer target. Ambiguous, stale, revoked, or unavailable
// identities remain pending instead of receiving a deletion decision.
func replicaTombstoneProviderTargets(
	leases []lease.Lease,
	localIdentityID, localNodeID string,
	localState authority.IdentityState,
	registered []globalidentity.RegisteredIdentity,
	resolve authority.AuthorityIdentityResolver,
	now time.Time,
) (map[string]map[string]string, map[string]bool) {
	providers := make(map[string]map[string]struct{})
	wantedNodes := make(map[string]struct{})
	for _, item := range leases {
		offer := item.Offer.Offer
		if offer.ArchiveID == "" || offer.ProviderNodeID == "" || offer.ProviderNodeID == localNodeID {
			continue
		}
		if providers[offer.ArchiveID] == nil {
			providers[offer.ArchiveID] = make(map[string]struct{})
		}
		providers[offer.ArchiveID][offer.ProviderNodeID] = struct{}{}
		wantedNodes[offer.ProviderNodeID] = struct{}{}
	}

	identityByNode := make(map[string]string)
	ambiguous := make(map[string]struct{})
	addCurrentNodes := func(identityID string, state authority.IdentityState) {
		if !replicaTransferIdentityUsable(state, identityID, now) {
			return
		}
		for keyID, publicKey := range state.CurrentKeys {
			const prefix = authority.PrincipalNode + ":"
			if !strings.HasPrefix(keyID, prefix) {
				continue
			}
			nodeID := strings.TrimPrefix(keyID, prefix)
			if _, wanted := wantedNodes[nodeID]; !wanted {
				continue
			}
			derived, err := identityprotocol.NodeID(publicKey)
			if err != nil || derived != nodeID {
				continue
			}
			if existing := identityByNode[nodeID]; existing != "" && existing != identityID {
				delete(identityByNode, nodeID)
				ambiguous[nodeID] = struct{}{}
				continue
			}
			if _, conflict := ambiguous[nodeID]; !conflict {
				identityByNode[nodeID] = identityID
			}
		}
	}
	addCurrentNodes(localIdentityID, localState)
	for _, item := range registered {
		if item.IdentityID == "" || item.IdentityID == localIdentityID || item.Frozen {
			continue
		}
		candidate := false
		for _, nodeID := range item.NodeIDs {
			if _, wanted := wantedNodes[nodeID]; wanted {
				candidate = true
				break
			}
		}
		if !candidate || resolve == nil {
			continue
		}
		state, err := resolve(item.IdentityID, "", now)
		if err == nil {
			addCurrentNodes(item.IdentityID, state)
		}
	}

	byArchive := make(map[string]map[string]string, len(providers))
	unresolved := make(map[string]bool)
	for archiveID, nodes := range providers {
		for nodeID := range nodes {
			identityID := identityByNode[nodeID]
			if identityID == "" {
				unresolved[archiveID] = true
				continue
			}
			if byArchive[archiveID] == nil {
				byArchive[archiveID] = make(map[string]string)
			}
			byArchive[archiveID][nodeID] = identityID
		}
	}
	return byArchive, unresolved
}

func peerSessionConnected(sessions []peerapi.SessionInfo, identityID, nodeID string) bool {
	for _, session := range sessions {
		if session.IdentityID == identityID && session.NodeID == nodeID {
			return true
		}
	}
	return false
}

func containsArchiveID(archives []string, archiveID string) bool {
	for _, current := range archives {
		if current == archiveID {
			return true
		}
	}
	return false
}
