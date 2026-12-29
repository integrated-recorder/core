package server

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"math"
	"net/http"
	"os"
	"runtime"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/integrated-recorder/core/internal/acquire"
	"github.com/integrated-recorder/core/internal/adapterhost"
	"github.com/integrated-recorder/core/internal/adapterproto"
	"github.com/integrated-recorder/core/internal/archivecatalog"
	"github.com/integrated-recorder/core/internal/archiveindex"
	"github.com/integrated-recorder/core/internal/archivesnapshot"
	"github.com/integrated-recorder/core/internal/authn"
	"github.com/integrated-recorder/core/internal/authority"
	"github.com/integrated-recorder/core/internal/cryptoarchive"
	"github.com/integrated-recorder/core/internal/derivative"
	"github.com/integrated-recorder/core/internal/domain"
	"github.com/integrated-recorder/core/internal/identityprotocol"
	"github.com/integrated-recorder/core/internal/integrity"
	"github.com/integrated-recorder/core/internal/lease"
	"github.com/integrated-recorder/core/internal/management"
	"github.com/integrated-recorder/core/internal/recorderengine"
	"github.com/integrated-recorder/core/internal/recordquery"
	"github.com/integrated-recorder/core/internal/replication"
	"github.com/integrated-recorder/core/internal/sourceinfo"
	"github.com/integrated-recorder/core/internal/storage"
)

const (
	maxSearchQuery           = 128
	maxSearchResults         = 50
	defaultSearchResults     = 20
	maxGlobalSearchScan      = 10000
	metadataTimelineAPILimit = 256
	globalSearchTimeout      = 2 * time.Second
)

var (
	errInvalidRecordingReadModel  = errors.New("recording read-model metadata is invalid")
	errRecordingReadModelOverflow = errors.New("recording read-model value overflow")
)

func (s *Server) registerProductRoutes() {
	s.registerDerivativeRoutes()
	s.mux.HandleFunc("GET /api/v2/recordings", s.recordingsQuery)
	s.mux.HandleFunc("GET /api/v2/channels", s.channelsQuery)
	s.mux.HandleFunc("GET /api/dashboard", s.dashboard)
	s.mux.HandleFunc("GET /api/system/storage", s.systemStorage)
	s.mux.HandleFunc("GET /api/storage/pools", s.storagePools)
	s.mux.HandleFunc("GET /api/storage/pools/{pool_id}/metrics", s.storagePoolMetrics)
	s.mux.HandleFunc("GET /api/system/info", s.systemInfo)
	s.mux.HandleFunc("GET /api/recordings/{id}/tags", s.recordingTagsGet)
	s.mux.HandleFunc("PUT /api/recordings/{id}/tags", s.recordingTagsPut)
	s.mux.HandleFunc("DELETE /api/recordings/{id}", s.recordingDelete)
	s.mux.HandleFunc("GET /api/recordings/{id}/archive/index", s.archiveIndex)
	s.mux.HandleFunc("GET /api/recordings/{id}/archive/snapshot", s.archiveSnapshotIdentity)
	s.mux.HandleFunc("POST /api/recordings/{id}/replicas/encrypt", s.archiveReplicaEncrypt)
	s.mux.HandleFunc("POST /api/recordings/{id}/replicas/offers", s.archiveReplicaOffer)
	s.mux.HandleFunc("POST /api/recordings/{id}/replicas/rekey", s.archiveReplicaRekey)
	s.mux.HandleFunc("GET /api/recordings/{id}/integrity", s.integrityGet)
	s.mux.HandleFunc("POST /api/recordings/{id}/integrity/verify", s.integrityStart)
	s.mux.HandleFunc("GET /api/integrity/jobs/{job_id}", s.integrityJobGet)
	s.mux.HandleFunc("POST /api/integrity/jobs/{job_id}/cancel", s.integrityJobCancel)
	s.mux.HandleFunc("GET /api/resolve-workflows", s.workflowList)
	s.mux.HandleFunc("GET /api/workflow-history", s.workflowHistoryList)
	s.mux.HandleFunc("GET /api/workflow-history/{id}", s.workflowHistoryGet)
	s.mux.HandleFunc("GET /api/adapters/{id}/resources", s.resourceList)
	s.mux.HandleFunc("GET /api/adapters/{id}/resources/search", s.resourceSearch)
	s.mux.HandleFunc("GET /api/search", s.globalSearch)
	s.mux.HandleFunc("GET /api/recordings/{id}/events", s.recordingEvents)
	s.mux.HandleFunc("GET /api/recordings/{id}/timed-events", s.timedEventsGet)
	s.mux.HandleFunc("GET /api/recordings/{id}/timed-events/export", s.timedEventsExport)
	s.mux.HandleFunc("GET /api/recordings/{id}/metadata", s.recordingMetadataGet)
	s.mux.HandleFunc("GET /api/audit", s.auditList)
	s.mux.HandleFunc("GET /api/notifications", s.notificationList)
	s.mux.HandleFunc("POST /api/notifications/sync", s.notificationSync)
	s.mux.HandleFunc("POST /api/notifications/{id}/read", s.notificationRead)
	s.mux.HandleFunc("POST /api/notifications/read-all", s.notificationReadAll)
}

type archiveSnapshotIdentityView struct {
	RecordingID   string `json:"recording_id"`
	ArchiveID     string `json:"archive_id"`
	SnapshotID    string `json:"snapshot_id"`
	Sequence      uint64 `json:"sequence"`
	ObjectCount   int    `json:"object_count"`
	CoverageCount int    `json:"coverage_count"`
}

// archiveSnapshotIdentity exposes only the identifiers needed to create an
// owner-scoped capability. It never returns the snapshot, source provenance,
// local paths, or media digests.
func (s *Server) archiveSnapshotIdentity(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if !validRecordingPathID(id) {
		writeCodedError(w, http.StatusNotFound, "recording_not_found", "recording not found")
		return
	}
	if s.manager == nil {
		writeCodedError(w, http.StatusServiceUnavailable, "recording_manager_unavailable", "recording state is unavailable")
		return
	}
	recording, err := s.manager.Get(id)
	if err != nil {
		writeCodedError(w, http.StatusNotFound, "recording_not_found", "recording not found")
		return
	}
	if s.archiveCatalog == nil {
		writeCodedError(w, http.StatusServiceUnavailable, "archive_snapshot_unavailable", "archive snapshot catalog is unavailable")
		return
	}
	archiveID := recording.ArchiveID
	if archiveID == "" {
		archiveID, err = archivesnapshot.ArchiveIDForRecording(id)
		if err != nil {
			writeCodedError(w, http.StatusNotFound, "recording_not_found", "recording not found")
			return
		}
	}
	snapshot, err := s.archiveCatalog.Head(r.Context(), archiveID)
	if errors.Is(err, archivecatalog.ErrNotFound) {
		writeCodedError(w, http.StatusConflict, "archive_snapshot_pending", "seal the completed archive to publish its immutable snapshot")
		return
	}
	if err != nil {
		writeCodedError(w, http.StatusServiceUnavailable, "archive_snapshot_unavailable", "archive snapshot catalog could not be read safely")
		return
	}
	writeJSON(w, http.StatusOK, archiveSnapshotIdentityView{
		RecordingID: id, ArchiveID: snapshot.Content.ArchiveID, SnapshotID: snapshot.SnapshotID,
		Sequence: snapshot.Sequence, ObjectCount: len(snapshot.Content.Objects), CoverageCount: len(snapshot.Content.Coverage),
	})
}

// archiveRequestKey keeps one-shot encryption and rotation keys in mutable
// storage. Omission explicitly requests the stored key. A malformed or
// repeated field must never silently select that path.
type archiveRequestKey []byte

func (k *archiveRequestKey) UnmarshalJSON(raw []byte) error {
	invalid := errors.New("invalid archive key")
	if *k != nil || len(raw) != 46 || raw[0] != '"' || raw[44] != '=' || raw[45] != '"' {
		return invalid
	}
	decoded := make([]byte, 32)
	n, err := base64.StdEncoding.Strict().Decode(decoded, raw[1:45])
	if err != nil || n != len(decoded) {
		clear(decoded)
		return invalid
	}
	*k = decoded
	return nil
}

type archiveReplicaEncryptRequest struct {
	OwnerSubjectID string                    `json:"owner_subject_id"`
	GrantHash      string                    `json:"grant_hash"`
	KeyEpoch       uint64                    `json:"key_epoch"`
	DataKey        archiveRequestKey         `json:"data_key,omitempty"`
	KeyEnvelope    cryptoarchive.KeyEnvelope `json:"key_envelope"`
	LeaseID        string                    `json:"lease_id,omitempty"`
	ProviderNodeID string                    `json:"provider_node_id,omitempty"`
}

type archiveReplicaEncryptResponse struct {
	Manifest *replication.ReplicaManifest `json:"manifest,omitempty"`
	Lease    *replicaLeaseSummary         `json:"lease,omitempty"`
	Reused   bool                         `json:"reused,omitempty"`
}

type archiveSnapshotEncryptor interface {
	EncryptArchiveSnapshot(context.Context, recorderengine.EncryptArchiveSnapshotRequest) (replication.ReplicaManifest, error)
}

type archiveHistoryRekeyer interface {
	RekeyArchiveHistory(context.Context, recorderengine.RekeyArchiveHistoryRequest) (recorderengine.RekeyArchiveHistoryResult, error)
}

// archiveReplicaEncrypt encrypts a sealed canonical snapshot into private
// ciphertext storage. The DEK is accepted only over HTTPS and is forwarded
// over authenticated local Engine IPC; it is never logged or sent to a peer.
// The Engine retains only a locally wrapped copy for source-node recovery.
func (s *Server) archiveReplicaEncrypt(w http.ResponseWriter, r *http.Request) {
	s.archiveReplicaEncryptMode(w, r, false)
}

func (s *Server) archiveReplicaOffer(w http.ResponseWriter, r *http.Request) {
	s.archiveReplicaEncryptMode(w, r, true)
}

type replicaLeaseIssuer interface {
	Get(context.Context, string) (lease.Lease, error)
	IssueSourceOffer(context.Context, lease.SignedOffer, string) (lease.Lease, error)
}

func (s *Server) archiveReplicaEncryptMode(w http.ResponseWriter, r *http.Request, createOffer bool) {
	principal, authenticated := authn.PrincipalFromContext(r.Context())
	if !authenticated || s.auth == nil {
		writeCodedError(w, http.StatusUnauthorized, "authentication_required", "Authentication required.")
		return
	}
	if !authn.HasPermission(principal, authn.PermissionRecordingExport) {
		writeCodedError(w, http.StatusForbidden, "permission_denied", "Permission denied.")
		return
	}
	if !secureBrowserRequest(r) {
		writeCodedError(w, http.StatusUpgradeRequired, "https_required", "Encrypted archive preparation requires HTTPS.")
		return
	}
	id := r.PathValue("id")
	if !validRecordingPathID(id) || s.manager == nil || s.archiveCatalog == nil {
		writeCodedError(w, http.StatusNotFound, "recording_not_found", "Recording not found.")
		return
	}
	if _, ok := s.manager.(archiveSnapshotEncryptor); !ok {
		writeCodedError(w, http.StatusServiceUnavailable, "archive_replication_unavailable", "Encrypted archive replication is unavailable.")
		return
	}
	recording, err := s.manager.Get(id)
	if err != nil || recording == nil || !recording.ArchiveSealed ||
		(recording.State != domain.StateStopped && recording.State != domain.StateCompleted && recording.State != domain.StateInterrupted) {
		writeCodedError(w, http.StatusConflict, "archive_not_sealed", "Only a sealed, stopped archive can be prepared for replication.")
		return
	}
	archiveID := recording.ArchiveID
	if archiveID == "" {
		archiveID, err = archivesnapshot.ArchiveIDForRecording(id)
		if err != nil {
			writeCodedError(w, http.StatusConflict, "archive_snapshot_unavailable", "Archive identity is unavailable.")
			return
		}
	}
	snapshot, err := s.archiveCatalog.Head(r.Context(), archiveID)
	if err != nil || archivesnapshot.Verify(snapshot) != nil || snapshot.Content.Archive != archiveindex.ArchiveSealed {
		writeCodedError(w, http.StatusConflict, "archive_snapshot_unavailable", "A verified sealed archive snapshot is required.")
		return
	}
	var request archiveReplicaEncryptRequest
	defer func() { clear(request.DataKey) }()
	if err := decodeJSONBody(w, r, 64<<10, &request); err != nil || request.OwnerSubjectID == "" || request.GrantHash == "" || request.KeyEpoch == 0 ||
		createOffer && (!validReplicaLeaseID(request.LeaseID) || request.ProviderNodeID == "") {
		writeCodedError(w, http.StatusBadRequest, "archive_replication_request_invalid", "The encrypted archive request is invalid.")
		return
	}
	var issuer replicaLeaseIssuer
	if createOffer {
		var ok bool
		issuer, ok = s.replicaLeases.(replicaLeaseIssuer)
		if !ok {
			writeCodedError(w, http.StatusServiceUnavailable, "replica_leases_unavailable", "Replica lease creation is unavailable.")
			return
		}
	}
	if s.ownerAuthority == nil || s.globalIdentity == nil || s.nodeIdentity == nil {
		writeCodedError(w, http.StatusServiceUnavailable, "owner_authority_unavailable", "Current archive authority is unavailable.")
		return
	}
	localIdentity, initialized, err := s.globalIdentity.Snapshot()
	if err != nil || !initialized || localIdentity.Frozen || localIdentity.IdentityID == "" {
		writeCodedError(w, http.StatusServiceUnavailable, "global_identity_unavailable", "Current identity history is unavailable.")
		return
	}
	node, err := s.nodeIdentity.Info()
	if err != nil || node.NodeID == "" {
		writeCodedError(w, http.StatusServiceUnavailable, "node_identity_unavailable", "The local Node identity is unavailable.")
		return
	}
	resolve := authority.IdentityStateResolverFromLocalAndRegistry(s.globalIdentity, s.globalIdentityRegistry)
	if s.federatedIdentityResolver != nil {
		resolve = authority.IdentityStateResolverFromFederated(s.globalIdentity, s.federatedIdentityResolver)
	}
	now := time.Now().UTC()
	identityState, err := resolve(localIdentity.IdentityID, "", now)
	nodePublic, nodeDecodeErr := base64.RawURLEncoding.DecodeString(node.PublicKey)
	if err != nil || nodeDecodeErr != nil || identityState.Frozen || identityState.HeadHash == "" ||
		!equalPeerPublicKey(identityState.CurrentKeys[authority.PrincipalNode+":"+node.NodeID], nodePublic) {
		writeCodedError(w, http.StatusForbidden, "node_not_delegated", "The local Node is not currently delegated by this identity.")
		return
	}
	authoritySnapshot, err := s.ownerAuthority.Snapshot(request.OwnerSubjectID, resolve, now)
	if err != nil || authoritySnapshot.Frozen || authoritySnapshot.Subject.Controller != (authority.Principal{Kind: authority.PrincipalIdentity, ID: localIdentity.IdentityID}) {
		writeCodedError(w, http.StatusForbidden, "archive_replication_denied", "The current OwnerSubject authority does not authorize this operation.")
		return
	}
	chain, exists := authoritySnapshot.Grants[request.GrantHash]
	if !exists || len(chain) == 0 {
		writeCodedError(w, http.StatusForbidden, "archive_replication_denied", "The current OwnerSubject authority does not authorize this operation.")
		return
	}
	if err := s.ownerAuthority.AuthorizeChain(request.OwnerSubjectID, chain, resolve, now,
		authority.Principal{Kind: authority.PrincipalNode, ID: node.NodeID}, archiveID, snapshot.SnapshotID, "archive.replicate"); err != nil {
		writeCodedError(w, http.StatusForbidden, "archive_replication_denied", "The current OwnerSubject authority does not authorize this operation.")
		return
	}
	if createOffer {
		providerKey := identityState.CurrentKeys[authority.PrincipalNode+":"+request.ProviderNodeID]
		providerID, providerErr := identityprotocol.NodeID(providerKey)
		if providerErr != nil || providerID != request.ProviderNodeID || providerID == node.NodeID {
			writeCodedError(w, http.StatusForbidden, "replica_provider_not_delegated", "The replica provider must be another currently delegated Node.")
			return
		}
		// A client-supplied lease ID is the idempotency key. On a lost response,
		// revalidate the original signed offer against current authority and
		// return its projection without re-encrypting the archive.
		if existing, getErr := issuer.Get(r.Context(), request.LeaseID); getErr == nil {
			offer := existing.Offer.Offer
			if !replicaOfferMatchesRetry(offer, existing.Offer.Actor, request, archiveID, snapshot.SnapshotID, node.NodeID) {
				writeCodedError(w, http.StatusConflict, "replica_lease_id_conflict", "This lease request ID is already bound to a different replication operation.")
				return
			}
			confirmed, issueErr := issuer.IssueSourceOffer(r.Context(), existing.Offer, authoritySnapshot.HeadHash)
			if issueErr != nil {
				writeCodedError(w, http.StatusForbidden, "archive_replication_denied", "The existing replica offer is no longer authorized.")
				return
			}
			if !s.auditMutation(w, r, "replica_offer_retried", offer.LeaseID) {
				return
			}
			view := summarizeReplicaLease(confirmed)
			writeJSON(w, http.StatusOK, archiveReplicaEncryptResponse{Lease: &view, Reused: true})
			return
		} else if !errors.Is(getErr, lease.ErrNotFound) {
			writeCodedError(w, http.StatusServiceUnavailable, "replica_leases_unavailable", "Replica lease state could not be read safely.")
			return
		}
	}
	recipientPublic, recipientErr := base64.RawURLEncoding.DecodeString(localIdentity.RecoveryEncryptionPublicKey)
	rootPublic := identityState.CurrentKeys[authority.PrincipalIdentity+":"+localIdentity.IdentityID]
	_, signerErr := identityprotocol.KeyID(rootPublic)
	if recipientErr != nil || len(recipientPublic) != 32 || signerErr != nil {
		writeCodedError(w, http.StatusForbidden, "archive_key_envelope_invalid", "The recovery key envelope is not valid for the current identity.")
		return
	}
	useStoredKey := request.DataKey == nil
	request.KeyEnvelope, err = resolveArchiveReplicaKeyEnvelope(
		s.replicaCiphertexts, snapshot, request.KeyEpoch, recipientPublic, rootPublic, request.KeyEnvelope,
	)
	if err != nil {
		if useStoredKey && errors.Is(err, replication.ErrObjectUnavailable) {
			writeCodedError(w, http.StatusConflict, "archive_replication_key_unavailable", "The previously prepared archive key is unavailable.")
			return
		}
		writeCodedError(w, http.StatusForbidden, "archive_key_envelope_invalid", "The recovery key envelope is not valid for the current identity.")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Minute)
	defer cancel()
	manager := s.manager.(archiveSnapshotEncryptor)
	manifest, err := manager.EncryptArchiveSnapshot(ctx, recorderengine.EncryptArchiveSnapshotRequest{
		RecordingID: id, SnapshotID: snapshot.SnapshotID, SubjectID: request.OwnerSubjectID,
		GrantChain: chain, KeyEpoch: request.KeyEpoch, DataKey: request.DataKey, UseStoredKey: useStoredKey, KeyEnvelope: request.KeyEnvelope,
	})
	if err != nil {
		writeCodedError(w, http.StatusConflict, "archive_replication_failed", "The sealed archive could not be encrypted for replication.")
		return
	}
	response := archiveReplicaEncryptResponse{Manifest: &manifest}
	if createOffer {
		issuedAt := time.Now().UTC().Truncate(time.Second)
		term := 7 * 24 * time.Hour
		if s.initialReplicaTerm > 0 && s.initialReplicaTerm < term {
			term = s.initialReplicaTerm
		}
		offer, offerErr := replication.BuildLeaseOffer(snapshot, manifest, replication.LeaseOfferSpec{
			LeaseID: request.LeaseID, ProviderNodeID: request.ProviderNodeID, OwnerSubjectID: request.OwnerSubjectID,
			KeyEpoch: request.KeyEpoch, IssuedAt: issuedAt, ExpiresAt: issuedAt.Add(term),
		})
		if offerErr != nil {
			writeCodedError(w, http.StatusConflict, "archive_replication_failed", "The encrypted archive could not be bound to a replica lease.")
			return
		}
		signed, signErr := s.nodeIdentity.SignReplicaOffer(offer, chain)
		if signErr != nil {
			writeCodedError(w, http.StatusServiceUnavailable, "node_identity_unavailable", "The local Node could not sign the replica offer.")
			return
		}
		created, issueErr := issuer.IssueSourceOffer(r.Context(), signed, authoritySnapshot.HeadHash)
		if issueErr != nil {
			if errors.Is(issueErr, lease.ErrDenied) || errors.Is(issueErr, lease.ErrFrozen) {
				writeCodedError(w, http.StatusForbidden, "archive_replication_denied", "The current OwnerSubject authority does not authorize this replica lease.")
			} else {
				writeCodedError(w, http.StatusConflict, "replica_lease_conflict", "The replica lease could not be committed safely.")
			}
			return
		}
		view := summarizeReplicaLease(created)
		response.Lease = &view
	}
	auditKind := "archive_encrypted_for_replication"
	if createOffer {
		auditKind = "replica_offer_created"
	}
	if !s.auditMutation(w, r, auditKind, archiveID) {
		return
	}
	writeJSON(w, http.StatusOK, response)
}

type archiveReplicaRekeyRequest struct {
	OwnerSubjectID      string                    `json:"owner_subject_id"`
	GrantHash           string                    `json:"grant_hash"`
	RecipientIdentityID string                    `json:"recipient_identity_id"`
	PreviousKeyEpoch    uint64                    `json:"previous_key_epoch"`
	KeyEpoch            uint64                    `json:"key_epoch"`
	DataKey             archiveRequestKey         `json:"data_key,omitempty"`
	KeyEnvelope         cryptoarchive.KeyEnvelope `json:"key_envelope"`
}

// archiveReplicaRekey prepares the complete immutable archive history for a
// recipient Global Identity while the current OwnerSubject controller still
// has authority. Ownership transfer remains a separate, dual-consent signed
// action. This route never accepts a caller-supplied recipient public key:
// Control Plane resolves the recipient through its verified identity source.
func (s *Server) archiveReplicaRekey(w http.ResponseWriter, r *http.Request) {
	principal, authenticated := authn.PrincipalFromContext(r.Context())
	if !authenticated || s.auth == nil {
		writeCodedError(w, http.StatusUnauthorized, "authentication_required", "Authentication required.")
		return
	}
	if !authn.HasPermission(principal, authn.PermissionRecordingExport) {
		writeCodedError(w, http.StatusForbidden, "permission_denied", "Permission denied.")
		return
	}
	if !secureBrowserRequest(r) {
		writeCodedError(w, http.StatusUpgradeRequired, "https_required", "Archive key rotation requires HTTPS.")
		return
	}
	id := r.PathValue("id")
	if !validRecordingPathID(id) || s.manager == nil || s.archiveCatalog == nil || s.ownerAuthority == nil || s.globalIdentity == nil || s.nodeIdentity == nil {
		writeCodedError(w, http.StatusServiceUnavailable, "archive_rekey_unavailable", "Archive key rotation is unavailable.")
		return
	}
	manager, ok := s.manager.(archiveHistoryRekeyer)
	if !ok {
		writeCodedError(w, http.StatusServiceUnavailable, "archive_rekey_unavailable", "Archive key rotation is unavailable.")
		return
	}
	recording, err := s.manager.Get(id)
	if err != nil || recording == nil || !recording.ArchiveSealed ||
		(recording.State != domain.StateStopped && recording.State != domain.StateCompleted && recording.State != domain.StateInterrupted) {
		writeCodedError(w, http.StatusConflict, "archive_not_sealed", "Only a sealed, stopped archive can be rotated.")
		return
	}
	archiveID := recording.ArchiveID
	if archiveID == "" {
		archiveID, err = archivesnapshot.ArchiveIDForRecording(id)
		if err != nil {
			writeCodedError(w, http.StatusConflict, "archive_snapshot_unavailable", "Archive identity is unavailable.")
			return
		}
	}
	snapshot, err := s.archiveCatalog.Head(r.Context(), archiveID)
	if err != nil || archivesnapshot.Verify(snapshot) != nil || snapshot.Content.Archive != archiveindex.ArchiveSealed {
		writeCodedError(w, http.StatusConflict, "archive_snapshot_unavailable", "A verified sealed archive snapshot is required.")
		return
	}
	var request archiveReplicaRekeyRequest
	defer func() { clear(request.DataKey) }()
	if err := decodeJSONBody(w, r, 64<<10, &request); err != nil || request.OwnerSubjectID == "" || request.GrantHash == "" ||
		request.RecipientIdentityID == "" || request.PreviousKeyEpoch == 0 || request.KeyEpoch <= request.PreviousKeyEpoch {
		writeCodedError(w, http.StatusBadRequest, "archive_rekey_request_invalid", "The archive key rotation request is invalid.")
		return
	}
	local, initialized, err := s.globalIdentity.Snapshot()
	if err != nil || !initialized || local.Frozen || local.IdentityID == "" || local.IdentityID == request.RecipientIdentityID {
		writeCodedError(w, http.StatusConflict, "global_identity_unavailable", "The current identity cannot prepare this archive transfer.")
		return
	}
	if s.federatedIdentityResolver == nil {
		writeCodedError(w, http.StatusServiceUnavailable, "recipient_identity_unavailable", "A verified current recipient identity is unavailable.")
		return
	}
	resolve := authority.IdentityStateResolverFromFederated(s.globalIdentity, s.federatedIdentityResolver)
	now := time.Now().UTC()
	localState, err := resolve(local.IdentityID, "", now)
	if err != nil || localState.Frozen {
		writeCodedError(w, http.StatusServiceUnavailable, "global_identity_unavailable", "The current signed identity history is unavailable.")
		return
	}
	recipientState, err := resolve(request.RecipientIdentityID, "", now)
	if err != nil || recipientState.Frozen || recipientState.IdentityID == local.IdentityID {
		writeCodedError(w, http.StatusConflict, "recipient_identity_unavailable", "A current, unforked recipient identity could not be verified.")
		return
	}
	node, err := s.nodeIdentity.Info()
	if err != nil || node.NodeID == "" {
		writeCodedError(w, http.StatusServiceUnavailable, "node_identity_unavailable", "The local Node identity is unavailable.")
		return
	}
	state, err := s.ownerAuthority.Snapshot(request.OwnerSubjectID, resolve, now)
	if err != nil || state.Frozen || state.Subject.Controller != (authority.Principal{Kind: authority.PrincipalIdentity, ID: local.IdentityID}) ||
		!containsArchiveString(state.ArchiveIDs, archiveID) {
		writeCodedError(w, http.StatusForbidden, "archive_rekey_denied", "The current OwnerSubject does not authorize this archive rotation.")
		return
	}
	if _, pending := state.RekeyRequiredArchives[archiveID]; pending {
		writeCodedError(w, http.StatusConflict, "archive_rekey_required", "This archive is already awaiting completion of an ownership transfer.")
		return
	}
	chain, exists := state.Grants[request.GrantHash]
	if !exists || len(chain) == 0 {
		writeCodedError(w, http.StatusForbidden, "archive_rekey_denied", "A current key rotation capability is required.")
		return
	}
	actor := authority.Principal{Kind: authority.PrincipalNode, ID: node.NodeID}
	for _, action := range []string{"key.rotate", "archive.replicate"} {
		if err := s.ownerAuthority.AuthorizeChain(request.OwnerSubjectID, chain, resolve, now, actor, archiveID, snapshot.SnapshotID, action); err != nil {
			writeOwnerAuthorityError(w, err)
			return
		}
	}
	useStoredKey := request.DataKey == nil
	ctx, cancel := context.WithTimeout(r.Context(), 30*time.Minute)
	defer cancel()
	result, err := manager.RekeyArchiveHistory(ctx, recorderengine.RekeyArchiveHistoryRequest{
		RecordingID: id, SnapshotID: snapshot.SnapshotID, SubjectID: request.OwnerSubjectID, GrantChain: chain,
		PreviousKeyEpoch: request.PreviousKeyEpoch, KeyEpoch: request.KeyEpoch, DataKey: request.DataKey,
		UseStoredKey: useStoredKey, KeyEnvelope: request.KeyEnvelope, Recipient: recipientState,
	})
	if err != nil {
		writeCodedError(w, http.StatusConflict, "archive_rekey_failed", "The archive history could not be safely re-encrypted for this recipient.")
		return
	}
	if !s.auditMutation(w, r, "archive_history_rekey_prepared", archiveID) {
		return
	}
	// Keep the Engine IPC representation private. The browser validates this
	// commitment against its selected snapshot and recipient before export.
	v := result.Verification
	writeJSON(w, http.StatusOK, map[string]any{
		"key_envelope": result.Envelope,
		"verification": map[string]string{
			"archive_id": v.ArchiveID, "previous_key_epoch": v.PreviousKeyEpoch,
			"new_key_epoch": v.NewKeyEpoch, "snapshot_count": v.SnapshotCount,
			"head_sequence": v.HeadSequence, "head_snapshot_id": v.HeadSnapshotID,
			"bundle_set_commitment": v.BundleSetCommitment, "envelope_sha256": v.EnvelopeSHA256,
			"recipient_key_id": v.RecipientKeyID,
		},
	})
}

func containsArchiveString(values []string, target string) bool {
	for _, value := range values {
		if value == target {
			return true
		}
	}
	return false
}

func replicaOfferMatchesRetry(offer lease.Offer, actor authority.Principal, request archiveReplicaEncryptRequest, archiveID, snapshotID, nodeID string) bool {
	return request.LeaseID == offer.LeaseID && offer.ProviderNodeID == request.ProviderNodeID && offer.OwnerSubjectID == request.OwnerSubjectID &&
		offer.ArchiveID == archiveID && offer.SnapshotID == snapshotID && offer.KeyEpoch == strconv.FormatUint(request.KeyEpoch, 10) &&
		actor == (authority.Principal{Kind: authority.PrincipalNode, ID: nodeID})
}

// resolveArchiveReplicaKeyEnvelope validates the signed public envelope on
// every request. When a retry omits it, only the exact durable envelope bound
// to this snapshot, epoch, and current recovery recipient is loaded. The
// source DEK is not handled here; Engine recovers that separately from its
// Node-Key-protected local slot.
func resolveArchiveReplicaKeyEnvelope(
	store *replication.Store,
	snapshot archivesnapshot.Snapshot,
	keyEpoch uint64,
	recipientPublic, rootPublic []byte,
	requested cryptoarchive.KeyEnvelope,
) (cryptoarchive.KeyEnvelope, error) {
	if keyEpoch == 0 || len(recipientPublic) != 32 || len(rootPublic) != 32 {
		return cryptoarchive.KeyEnvelope{}, cryptoarchive.ErrEnvelopeUnauthorized
	}
	if requested == (cryptoarchive.KeyEnvelope{}) {
		if store == nil {
			return cryptoarchive.KeyEnvelope{}, replication.ErrObjectUnavailable
		}
		var err error
		requested, err = store.LoadKeyEnvelope(snapshot, keyEpoch, cryptoarchive.RecipientKeyID(recipientPublic))
		if err != nil {
			return cryptoarchive.KeyEnvelope{}, err
		}
	}
	signerKeyID, err := identityprotocol.KeyID(rootPublic)
	if err != nil || requested.ArchiveID != snapshot.Content.ArchiveID ||
		requested.KeyEpoch != strconv.FormatUint(keyEpoch, 10) ||
		requested.RecipientKeyID != cryptoarchive.RecipientKeyID(recipientPublic) ||
		requested.RecipientPublicKeySHA256 != cryptoarchive.RecipientPublicKeyHash(recipientPublic) ||
		requested.SignerKeyID != signerKeyID ||
		cryptoarchive.VerifyKeyEnvelopeSignature(requested, rootPublic) != nil {
		return cryptoarchive.KeyEnvelope{}, cryptoarchive.ErrEnvelopeUnauthorized
	}
	return requested, nil
}

func (s *Server) productLock(id string) *sync.RWMutex {
	return &s.productLocks[recordLockIndex(id)]
}

func recordLockIndex(id string) uint32 {
	h := fnv.New32a()
	_, _ = h.Write([]byte(id))
	return h.Sum32() % 64
}

// recordingQueryItem builds a page item. It does not enumerate provider
// objects; physical archive size stays unknown until a bounded projection
// exists.
func (s *Server) recordingQueryItem(ctx context.Context, recording *domain.Recording) (recordquery.Item, error) {
	return s.recordingQueryBaseItem(ctx, recording, true)
}

func (s *Server) recordingQueryBaseItem(ctx context.Context, recording *domain.Recording, includeSearchMetadata bool) (recordquery.Item, error) {
	statistics, err := s.deriveRecordingStatistics(ctx, recording, false)
	if err != nil {
		return recordquery.Item{}, err
	}
	item := recordquery.Item{
		UnitKind: recording.UnitKind, ID: recording.ID, Title: recordingDisplayTitle(recording, nil), AdapterID: recording.AdapterID,
		State: string(recording.State), StartedAt: recording.StartedAt, CreatedAt: recording.CreatedAt,
		DurationSeconds: statistics.DurationSeconds, ArchiveSizeBytes: statistics.ArchiveSizeBytes,
		MediaPayloadSizeBytes: statistics.MediaPayloadSizeBytes, ManifestSizeBytes: statistics.ManifestSizeBytes,
		InitPayloadSizeBytes: statistics.InitPayloadSizeBytes, SegmentCount: statistics.SegmentCount,
		InitSegmentCount: statistics.InitSegmentCount, ManifestSnapshotCount: statistics.ManifestSnapshotCount,
		GapCount: statistics.GapCount, GapSegmentCount: statistics.GapSegmentCount,
		GapDurationSeconds: statistics.GapDurationSeconds, Integrity: string(statistics.Integrity),
		StatisticsStatus: statistics.Status, UnavailableFields: append([]string{}, statistics.UnavailableFields...),
		Tags: []string{},
	}
	if recording.Resource != nil {
		item.ResourceType, item.ResourceID = recording.Resource.Type, recording.Resource.ID
	}
	if recording.Adapter != nil {
		item.AdapterName = recording.Adapter.Name
	}
	if includeSearchMetadata && item.AdapterName == "" && s.adapters != nil && recording.AdapterID != "" {
		if adapter, err := s.adapters.Get(recording.AdapterID); err == nil && adapter.Descriptor != nil {
			item.AdapterName = adapter.Descriptor.Name
		}
	}
	if includeSearchMetadata && s.products != nil {
		tags, err := s.products.Tags(recording.ID)
		if err != nil {
			item.StatisticsStatus = "partial"
			item.UnavailableFields = append(item.UnavailableFields, "tags")
			s.reportReadModelFailure(recording.ID, "tags", "management_unavailable")
		} else {
			item.Tags = tags
		}
	}
	return item, nil
}

func (s *Server) enrichRecordingQueryItem(recording *domain.Recording, item *recordquery.Item, includeSearchMetadata bool) {
	if recording == nil || item == nil {
		return
	}
	if !includeSearchMetadata && s.products != nil {
		tags, err := s.products.Tags(recording.ID)
		if err != nil {
			item.StatisticsStatus = "partial"
			item.UnavailableFields = appendUnique(item.UnavailableFields, "tags")
			s.reportReadModelFailure(recording.ID, "tags", "management_unavailable")
		} else {
			item.Tags = tags
		}
	}
	if item.AdapterName == "" && recording.Adapter != nil {
		item.AdapterName = recording.Adapter.Name
	}
	if item.AdapterName == "" && s.adapters != nil && recording.AdapterID != "" {
		if adapter, err := s.adapters.Get(recording.AdapterID); err == nil && adapter.Descriptor != nil {
			item.AdapterName = adapter.Descriptor.Name
		}
	}
	if s.previews != nil {
		previewSummary := s.previews.Summary(recording)
		item.Preview = &previewSummary
	}
}

func appendUnique(values []string, value string) []string {
	for _, current := range values {
		if current == value {
			return values
		}
	}
	return append(values, value)
}

func addInt64(target *int64, amount int64) bool {
	if amount < 0 || *target > math.MaxInt64-amount {
		return false
	}
	*target += amount
	return true
}

func (s *Server) deriveRecordingStatistics(ctx context.Context, recording *domain.Recording, includePhysicalArchiveSize bool) (recordingStatistics, error) {
	statistics, err := s.projectRecordingStatistics(ctx, recording, includePhysicalArchiveSize)
	if err != nil {
		category := "invalid_metadata"
		if errors.Is(err, errRecordingReadModelOverflow) {
			category = "overflow"
		}
		recordingID := ""
		if recording != nil {
			recordingID = recording.ID
		}
		s.reportReadModelFailure(recordingID, "statistics_projection", category)
	}
	return statistics, err
}

func (s *Server) projectRecordingStatistics(ctx context.Context, recording *domain.Recording, includePhysicalArchiveSize bool) (recordingStatistics, error) {
	if recording == nil {
		return recordingStatistics{}, errInvalidRecordingReadModel
	}
	if recording.FormatVersion == storage.ShardedArchiveFormatVersion {
		return s.projectShardedRecordingStatistics(recording)
	}
	statistics := recordingStatistics{
		MediaPayloadSizeBytes: 0, ManifestSizeBytes: 0, InitPayloadSizeBytes: 0,
		SegmentCount: 0, InitSegmentCount: 0,
		ManifestSnapshotCount: len(recording.Snapshots), DurationSeconds: 0,
		GapCount: len(recording.Gaps), GapDurationSeconds: nil, Integrity: storage.IntegrityUnknown,
		Status: "complete", UnavailableFields: []string{},
	}
	for _, track := range recording.Tracks {
		if track == nil {
			return recordingStatistics{}, errInvalidRecordingReadModel
		}
		if len(track.Segments) > int(^uint(0)>>1)-statistics.SegmentCount {
			return recordingStatistics{}, errRecordingReadModelOverflow
		}
		statistics.SegmentCount += len(track.Segments)
		for _, segment := range track.Segments {
			if math.IsNaN(segment.Duration) || math.IsInf(segment.Duration, 0) || segment.Duration < 0 {
				return recordingStatistics{}, errInvalidRecordingReadModel
			}
			statistics.DurationSeconds += segment.Duration
			if math.IsInf(statistics.DurationSeconds, 0) {
				return recordingStatistics{}, errRecordingReadModelOverflow
			}
			if segment.PayloadSize < 0 || !addInt64(&statistics.MediaPayloadSizeBytes, segment.PayloadSize) {
				if segment.PayloadSize < 0 {
					return recordingStatistics{}, errInvalidRecordingReadModel
				}
				return recordingStatistics{}, errRecordingReadModelOverflow
			}
		}
		for _, segment := range track.InitSegments {
			if segment.PayloadSize < 0 {
				return recordingStatistics{}, errInvalidRecordingReadModel
			}
			if !addInt64(&statistics.InitPayloadSizeBytes, segment.PayloadSize) {
				return recordingStatistics{}, errRecordingReadModelOverflow
			}
		}
		if len(track.InitSegments) > int(^uint(0)>>1)-statistics.InitSegmentCount {
			return recordingStatistics{}, errRecordingReadModelOverflow
		}
		statistics.InitSegmentCount += len(track.InitSegments)
	}
	for _, snapshot := range recording.Snapshots {
		if snapshot.Size < 0 {
			return recordingStatistics{}, errInvalidRecordingReadModel
		}
		if !addInt64(&statistics.ManifestSizeBytes, snapshot.Size) {
			return recordingStatistics{}, errRecordingReadModelOverflow
		}
	}
	for _, gap := range recording.Gaps {
		if gap.ToSequence < gap.FromSequence {
			return recordingStatistics{}, errInvalidRecordingReadModel
		}
		n := gap.ToSequence - gap.FromSequence + 1
		maxInt := int(^uint(0) >> 1)
		if n == 0 || statistics.GapSegmentCount < 0 || n > uint64(maxInt-statistics.GapSegmentCount) {
			return recordingStatistics{}, errRecordingReadModelOverflow
		}
		statistics.GapSegmentCount += int(n)
	}
	statistics.Integrity = s.integrityStatusFor(recording)
	if !includePhysicalArchiveSize {
		statistics.Status = "partial"
		statistics.UnavailableFields = append(statistics.UnavailableFields, "archive_size_bytes")
		return statistics, nil
	}
	var archiveBytes int64
	var archiveErr error
	if s.storage == nil {
		archiveErr = errors.New("storage backend is unavailable")
	} else {
		archiveBytes, archiveErr = s.storage.RecordingDirectoryBytesContext(ctx, recording.ID)
	}
	if archiveErr != nil {
		statistics.Status = "partial"
		statistics.UnavailableFields = append(statistics.UnavailableFields, "archive_size_bytes")
		category := "provider_list_unavailable"
		if errors.Is(archiveErr, storage.ErrArchiveSizeOverflow) {
			category = "overflow"
		}
		if ctx != nil && ctx.Err() != nil {
			archiveErr = ctx.Err()
		}
		if !errors.Is(archiveErr, context.Canceled) && !errors.Is(archiveErr, context.DeadlineExceeded) {
			s.reportReadModelFailure(recording.ID, "archive_size", category)
		}
	} else {
		statistics.ArchiveSizeBytes = &archiveBytes
	}
	return statistics, nil
}

func (s *Server) projectShardedRecordingStatistics(recording *domain.Recording) (recordingStatistics, error) {
	if recording.ShardedArchive == nil {
		return recordingStatistics{}, errInvalidRecordingReadModel
	}
	maxInt := uint64(^uint(0) >> 1)
	counts := []uint64{recording.ShardedArchive.InitCount, recording.ShardedArchive.ManifestSnapshotCount, recording.ShardedArchive.GapCount}
	for _, count := range counts {
		if count > maxInt {
			return recordingStatistics{}, errRecordingReadModelOverflow
		}
	}
	if recording.ShardedArchive.PayloadBytes > math.MaxInt64 {
		return recordingStatistics{}, errRecordingReadModelOverflow
	}
	statistics := recordingStatistics{
		MediaPayloadSizeBytes: int64(recording.ShardedArchive.PayloadBytes),
		SegmentCount:          recording.SegmentCount(),
		InitSegmentCount:      int(recording.ShardedArchive.InitCount),
		ManifestSnapshotCount: int(recording.ShardedArchive.ManifestSnapshotCount),
		GapCount:              int(recording.ShardedArchive.GapCount),
		DurationSeconds:       recording.Duration(),
		Integrity:             s.integrityStatusFor(recording),
		Status:                "partial",
		UnavailableFields: []string{
			"archive_size_bytes", "init_payload_size_bytes",
			"manifest_size_bytes", "gap_segment_count", "gap_duration_seconds",
		},
	}
	if math.IsNaN(statistics.DurationSeconds) || math.IsInf(statistics.DurationSeconds, 0) || statistics.DurationSeconds < 0 {
		return recordingStatistics{}, errInvalidRecordingReadModel
	}
	return statistics, nil
}

// integrityStatusFor projects a saved integrity result against the current
// canonical recording snapshot. Stale or revision-unknown results are not
// current archive health; an active verifier remains visible as verifying.
func (s *Server) integrityStatusFor(recording *domain.Recording) storage.IntegrityStatus {
	if s.integrity == nil || recording == nil {
		return storage.IntegrityUnknown
	}
	projection, ok := s.integrity.StatusFor(recording)
	if !ok {
		return storage.IntegrityUnknown
	}
	if projection.Status == storage.IntegrityVerifying {
		return storage.IntegrityVerifying
	}
	if projection.Freshness != integrity.FreshnessCurrent {
		return storage.IntegrityUnknown
	}
	return projection.Status
}

func (s *Server) reportReadModelFailure(recordingID, component, category string) {
	if s.logs == nil {
		return
	}
	if len(recordingID) != 32 {
		recordingID = "invalid"
	} else {
		for _, character := range recordingID {
			if character < '0' || character > '9' {
				if character < 'a' || character > 'f' {
					recordingID = "invalid"
					break
				}
			}
		}
	}
	switch component {
	case "archive_size", "tags", "source", "statistics_projection":
	default:
		component = "other"
	}
	switch category {
	case "provider_list_unavailable", "invalid_metadata", "overflow", "management_unavailable":
	default:
		category = "other"
	}
	s.logs.Add("warn", "recording-read-model", fmt.Sprintf("recording=%s component=%s category=%s", recordingID, component, category))
}

func (s *Server) recordingDetail(ctx context.Context, recording *domain.Recording) (recordingDetail, error) {
	statistics, err := s.deriveRecordingStatistics(ctx, recording, recording == nil || recording.FormatVersion != storage.ShardedArchiveFormatVersion)
	if err != nil {
		return recordingDetail{}, err
	}
	response := detail(recording)
	var source recordquery.Item
	s.recordingSource(recording, &source)
	response.Recording.Title = recordingDisplayTitle(recording, source.Source)
	response.Statistics = &statistics
	if recording.FormatVersion == storage.ShardedArchiveFormatVersion {
		gapCoverage := s.projectShardedGapCoverage(ctx, recording.ID, recording)
		response.GapCoverage = &gapCoverage
		response.GapHistoryStatus = "unavailable"
		if gaps, truncated, historyErr := s.storage.LatestShardedGaps(ctx, recording.ID); historyErr == nil {
			response.GapHistory = gaps
			response.GapHistoryTruncated = truncated
			response.GapHistoryStatus = "available"
		}
	} else {
		gapViews, gapCoverage := projectGapCoverage(recording)
		response.Gaps = gapViews
		response.GapCoverage = &gapCoverage
	}
	if s.previews != nil {
		previewSummary := s.previews.Summary(recording)
		response.Preview = &previewSummary
	}
	return response, nil
}

func recordingPartialErrors(tags, source bool) []string {
	var partial []string
	if tags {
		partial = append(partial, "tags")
	}
	if source {
		partial = append(partial, "source")
	}
	return partial
}

func (s *Server) recordingsQuery(w http.ResponseWriter, r *http.Request) {
	query, err := recordquery.ParseQuery(r.URL.Query())
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid recording query")
		return
	}
	if s.manager == nil {
		writeError(w, http.StatusServiceUnavailable, "recording manager is unavailable")
		return
	}
	_, increasingIDs := s.manager.(recordingManagementPager)
	selection, err := recordquery.NewSelection(query, increasingIDs)
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid recording query")
		return
	}
	byID := make(map[string]*domain.Recording, query.Limit+1)
	includeSearchMetadata := query.Q != "" || query.Tag != ""
	sourceFilter := query.Q != "" || query.Channel != "" || query.Broadcast != ""
	var tagsPartial, sourcePartial bool
	var scanErr error
	err = visitManagementSummaries(r.Context(), s.manager, func(listed *domain.Recording) {
		if scanErr != nil {
			return
		}
		if listed == nil || listed.ID == "" {
			scanErr = errInvalidRecordingReadModel
			return
		}
		item, itemErr := s.recordingQueryBaseItem(r.Context(), listed, includeSearchMetadata)
		if itemErr != nil {
			scanErr = itemErr
			return
		}
		if (sourceFilter || strings.TrimSpace(listed.Title) == "") && !s.recordingSource(listed, &item) {
			sourcePartial = true
		}
		if includeSearchMetadata {
			for _, unavailable := range item.UnavailableFields {
				if unavailable == "tags" {
					tagsPartial = true
					break
				}
			}
		}
		kept, evicted, offerErr := selection.Offer(&item)
		if offerErr != nil {
			scanErr = offerErr
			return
		}
		if evicted != "" {
			delete(byID, evicted)
		}
		if kept {
			byID[item.ID] = listed
		}
	})
	if errors.Is(err, acquire.ErrListLimit) {
		writeError(w, http.StatusServiceUnavailable, "recording summary index exceeds supported bounds")
		return
	}
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, "recording summaries are temporarily unavailable")
		return
	}
	if scanErr != nil {
		writeError(w, http.StatusServiceUnavailable, "recording summary metadata is invalid")
		return
	}
	page, err := selection.Finish()
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid recording query")
		return
	}
	principal, authenticated := authn.PrincipalFromContext(r.Context())
	allowWatchLinks := authenticated && s.watches != nil && authn.HasPermission(principal, authn.PermissionWatchRead)
	for index := range page.Items {
		if allowWatchLinks {
			page.Items[index].WatchID = s.watches.OriginID(page.Items[index].ID)
		}
		if recording := byID[page.Items[index].ID]; recording != nil {
			s.enrichRecordingQueryItem(recording, &page.Items[index], includeSearchMetadata)
			if !sourceFilter {
				s.recordingSource(recording, &page.Items[index])
			}
		}
	}
	if tagsPartial || sourcePartial {
		partial := recordingPartialErrors(tagsPartial, sourcePartial)
		writeJSON(w, http.StatusOK, map[string]any{
			"items": page.Items, "next_cursor": page.NextCursor, "total": page.Total,
			"partial_errors": partial, "total_is_partial": true,
		})
		return
	}
	writeJSON(w, http.StatusOK, page)
}

func (s *Server) systemStorage(w http.ResponseWriter, r *http.Request) {
	if s.manager == nil {
		writeError(w, http.StatusServiceUnavailable, "storage statistics are unavailable")
		return
	}
	statsAccumulator := s.newManagementStorageStatsAccumulator()
	err := visitManagementSummaries(r.Context(), s.manager, statsAccumulator.Add)
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, "recording summaries are temporarily unavailable")
		return
	}
	stats, unavailable := statsAccumulator.Result()
	writeJSON(w, http.StatusOK, map[string]any{
		"archive_root":               "recordings/",
		"filesystem_total_bytes":     stats.FilesystemTotalBytes,
		"filesystem_used_bytes":      stats.FilesystemUsedBytes,
		"filesystem_available_bytes": stats.FilesystemAvailableBytes,
		"recordings_bytes":           stats.RecordingBytes,
		"recordings_bytes_known":     stats.RecordingBytesKnown,
		"recording_count":            stats.RecordingCount,
		"segment_count":              stats.SegmentCount,
		"init_segment_count":         stats.InitSegmentCount,
		"manifest_count":             stats.ManifestCount,
		"gap_count":                  stats.GapCount,
		"canonical_payload_bytes":    stats.CanonicalPayloadBytes,
		"capacity_known":             stats.CapacityKnown,
		"statistics_status":          stats.Status,
		"unavailable_fields":         unavailable,
	})
}

func (s *Server) systemInfo(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{
		"version": s.version, "commit": s.commit, "build_time": s.buildInfo.BuildTime,
		"release_channel": s.buildInfo.ReleaseChannel, "runtime_protocol_version": s.buildInfo.RuntimeProtocolVersion,
		"go_version": runtime.Version(),
		"goos":       runtime.GOOS, "goarch": runtime.GOARCH, "started_at": s.startedAt,
		"uptime_seconds":   int64(time.Since(s.startedAt).Seconds()),
		"export_available": s.derivatives != nil && s.derivatives.Available(),
	})
}

type dashboardResponse struct {
	CapacityKnown         bool               `json:"capacity_known"`
	ActiveRecordingsCount int                `json:"active_recordings_count"`
	CompletedLast24Hours  int                `json:"completed_last_24h"`
	InterruptedLast24H    int                `json:"interrupted_last_24h"`
	RecordingsTotal       int                `json:"recordings_total"`
	SegmentsTotal         int                `json:"segments_total"`
	GapsTotal             int                `json:"gaps_total"`
	ArchiveBytes          uint64             `json:"archive_bytes"`
	ArchiveBytesKnown     bool               `json:"archive_bytes_known"`
	CanonicalPayloadBytes uint64             `json:"canonical_payload_bytes"`
	StatisticsStatus      string             `json:"statistics_status"`
	UnavailableFields     []string           `json:"unavailable_fields"`
	FilesystemTotalBytes  uint64             `json:"filesystem_total_bytes"`
	FilesystemFreeBytes   uint64             `json:"filesystem_free_bytes"`
	FilesystemUsedBytes   uint64             `json:"filesystem_used_bytes"`
	Integrity             map[string]int     `json:"integrity"`
	Adapters              map[string]int     `json:"adapters"`
	ExportAvailable       bool               `json:"export_available"`
	RecentRecordings      []recordingSummary `json:"recent_recordings"`
	ActiveRecordingItems  []recordingSummary `json:"active_recordings"`
	Watches               map[string]int     `json:"watches,omitempty"`
}

func (s *Server) dashboard(w http.ResponseWriter, r *http.Request) {
	if s.manager == nil {
		writeError(w, http.StatusServiceUnavailable, "dashboard data is unavailable")
		return
	}
	now := time.Now().UTC()
	cutoff := now.Add(-24 * time.Hour)
	result := dashboardResponse{
		ArchiveBytesKnown: false,
		Integrity:         map[string]int{"verified": 0, "degraded": 0, "failed": 0, "unknown": 0, "verifying": 0},
		Adapters:          map[string]int{"total": 0, "ready": 0, "unavailable": 0, "failed": 0, "rejected": 0},
		ExportAvailable:   s.derivatives != nil && s.derivatives.Available(),
		RecentRecordings:  []recordingSummary{}, ActiveRecordingItems: []recordingSummary{},
	}
	principal, authenticated := authn.PrincipalFromContext(r.Context())
	if s.watches != nil && authenticated && authn.HasPermission(principal, authn.PermissionWatchRead) {
		result.Watches = s.watches.Summary()
	}
	statsAccumulator := s.newManagementStorageStatsAccumulator()
	var recent, active []*domain.Recording
	err := visitManagementSummaries(r.Context(), s.manager, func(item *domain.Recording) {
		statsAccumulator.Add(item)
		if item.State == domain.StateRecording {
			result.ActiveRecordingsCount++
			active = retainNewestRecording(active, item, 10)
		}
		if item.StoppedAt != nil && !item.StoppedAt.Before(cutoff) {
			if item.State == domain.StateCompleted {
				result.CompletedLast24Hours++
			}
			if item.State == domain.StateInterrupted {
				result.InterruptedLast24H++
			}
		}
		status := string(s.integrityStatusFor(item))
		if _, ok := result.Integrity[status]; !ok {
			status = string(storage.IntegrityUnknown)
		}
		result.Integrity[status]++
		recent = retainNewestRecording(recent, item, 10)
	})
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, "recording summaries are temporarily unavailable")
		return
	}
	stats, unavailable := statsAccumulator.Result()
	result.CapacityKnown = stats.CapacityKnown
	result.RecordingsTotal = stats.RecordingCount
	result.SegmentsTotal = stats.SegmentCount
	result.GapsTotal = stats.GapCount
	result.ArchiveBytes = stats.RecordingBytes
	result.CanonicalPayloadBytes = stats.CanonicalPayloadBytes
	result.StatisticsStatus = stats.Status
	result.UnavailableFields = unavailable
	result.FilesystemTotalBytes = stats.FilesystemTotalBytes
	result.FilesystemFreeBytes = stats.FilesystemAvailableBytes
	result.FilesystemUsedBytes = stats.FilesystemUsedBytes
	// Resolve only the two bounded sets shown to recording readers. Watch-only
	// summaries and unclassified recordings keep their previous representation.
	dashboardItem := func(recording *domain.Recording) recordingSummary {
		item := s.recordingSummary(recording)
		if s.watches != nil && authenticated && authn.HasPermission(principal, authn.PermissionWatchRead) {
			item.WatchID = s.watches.OriginID(recording.ID)
		}
		return item
	}
	for _, recording := range recent {
		result.RecentRecordings = append(result.RecentRecordings, dashboardItem(recording))
	}
	for _, recording := range active {
		result.ActiveRecordingItems = append(result.ActiveRecordingItems, dashboardItem(recording))
	}
	if s.adapters != nil {
		for _, adapter := range s.adapters.List() {
			result.Adapters["total"]++
			if _, ok := result.Adapters[adapter.Status.State]; ok {
				result.Adapters[adapter.Status.State]++
			}
		}
	}
	writeJSON(w, http.StatusOK, result)
}

type managementStorageStats struct {
	storage.StorageStats
	CanonicalPayloadBytes uint64 `json:"canonical_payload_bytes"`
	GapCount              int    `json:"gap_count"`
	Status                string `json:"statistics_status"`
	RecordingBytesKnown   bool   `json:"recordings_bytes_known"`
}

type managementStorageStatsAccumulator struct {
	server  *Server
	result  managementStorageStats
	missing []string
}

func (s *Server) newManagementStorageStatsAccumulator() *managementStorageStatsAccumulator {
	return &managementStorageStatsAccumulator{
		server:  s,
		result:  managementStorageStats{Status: "partial"},
		missing: []string{"recording_archive_bytes"},
	}
}

func (a *managementStorageStatsAccumulator) Add(recording *domain.Recording) {
	if recording == nil {
		a.result.Status = "partial"
		return
	}
	addInt := func(value *int, amount int, field string) {
		if amount < 0 || *value > int(^uint(0)>>1)-amount {
			a.result.Status = "partial"
			a.missing = appendUnique(a.missing, field)
			return
		}
		*value += amount
	}
	addUintFromSummary := func(value *int, amount uint64, field string) {
		maxInt := uint64(^uint(0) >> 1)
		if amount > maxInt-uint64(*value) {
			a.result.Status = "partial"
			a.missing = appendUnique(a.missing, field)
			return
		}
		*value += int(amount)
	}
	addInt(&a.result.RecordingCount, 1, "recording_count")
	addInt(&a.result.SegmentCount, recording.SegmentCount(), "segment_count")
	if recording.FormatVersion == storage.ShardedArchiveFormatVersion && recording.ShardedArchive != nil {
		addUintFromSummary(&a.result.InitSegmentCount, recording.ShardedArchive.InitCount, "init_segment_count")
		addUintFromSummary(&a.result.ManifestCount, recording.ShardedArchive.ManifestSnapshotCount, "manifest_count")
		if recording.ShardedArchive.PayloadBytes <= ^uint64(0)-a.result.CanonicalPayloadBytes {
			a.result.CanonicalPayloadBytes += recording.ShardedArchive.PayloadBytes
		} else {
			a.result.Status = "partial"
			a.missing = appendUnique(a.missing, "canonical_payload_bytes")
		}
		addUintFromSummary(&a.result.GapCount, recording.ShardedArchive.GapCount, "gap_count")
		return
	}
	for _, track := range recording.Tracks {
		if track == nil {
			a.result.Status = "partial"
			a.missing = appendUnique(a.missing, "recording_counts")
			continue
		}
		addInt(&a.result.InitSegmentCount, len(track.InitSegments), "init_segment_count")
	}
	addInt(&a.result.ManifestCount, len(recording.Snapshots), "manifest_count")
	addInt(&a.result.GapCount, len(recording.Gaps), "gap_count")
}

func (a *managementStorageStatsAccumulator) Result() (managementStorageStats, []string) {
	if a.server.storage != nil {
		capacity, err := a.server.storage.StorageCapacityStats()
		if err == nil && capacity.CapacityKnown {
			a.result.CapacityKnown = true
			a.result.FilesystemTotalBytes = capacity.FilesystemTotalBytes
			a.result.FilesystemUsedBytes = capacity.FilesystemUsedBytes
			a.result.FilesystemAvailableBytes = capacity.FilesystemAvailableBytes
		}
	}
	if !a.result.CapacityKnown {
		a.missing = appendUnique(a.missing, "filesystem_capacity")
	}
	return a.result, a.missing
}

// The two dashboard lists are capped at ten items. Keep them sorted while
// streaming pages in ID order instead of retaining every recording summary.
func retainNewestRecording(current []*domain.Recording, recording *domain.Recording, limit int) []*domain.Recording {
	position := 0
	for position < len(current) && !recordingNewer(recording, current[position]) {
		position++
	}
	if position >= limit {
		return current
	}
	if len(current) < limit {
		current = append(current, nil)
	}
	copy(current[position+1:], current[position:])
	current[position] = recording
	return current
}

func recordingNewer(a, b *domain.Recording) bool {
	if !a.StartedAt.Equal(b.StartedAt) {
		return a.StartedAt.After(b.StartedAt)
	}
	return a.ID < b.ID
}

func recordingGapCount(recording *domain.Recording) int {
	if recording == nil {
		return 0
	}
	if recording.FormatVersion == storage.ShardedArchiveFormatVersion && recording.ShardedArchive != nil {
		maxInt := uint64(^uint(0) >> 1)
		if recording.ShardedArchive.GapCount > maxInt {
			return int(maxInt)
		}
		return int(recording.ShardedArchive.GapCount)
	}
	return len(recording.Gaps)
}

func (s *Server) recordingTagsGet(w http.ResponseWriter, r *http.Request) {
	if s.products == nil {
		writeError(w, http.StatusServiceUnavailable, "management storage is unavailable")
		return
	}
	lock := s.productLock(r.PathValue("id"))
	lock.RLock()
	defer lock.RUnlock()
	if _, err := s.recordingSnapshot(r.Context(), r.PathValue("id")); err != nil {
		writeStorageError(w, err)
		return
	}
	tags, err := s.products.Tags(r.PathValue("id"))
	if err != nil {
		writeError(w, http.StatusInternalServerError, "recording tags are unavailable")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"tags": tags})
}

func (s *Server) recordingTagsPut(w http.ResponseWriter, r *http.Request) {
	var request struct {
		Tags []string `json:"tags"`
	}
	if err := decodeJSONBody(w, r, 8<<10, &request); err != nil {
		writeError(w, http.StatusBadRequest, "invalid tags request")
		return
	}
	if s.products == nil {
		writeError(w, http.StatusServiceUnavailable, "management storage is unavailable")
		return
	}
	lock := s.productLock(r.PathValue("id"))
	lock.RLock()
	defer lock.RUnlock()
	if _, err := s.recordingSnapshot(r.Context(), r.PathValue("id")); err != nil {
		writeStorageError(w, err)
		return
	}
	if err := s.products.SetTags(r.PathValue("id"), request.Tags); err != nil {
		writeError(w, http.StatusBadRequest, "tags update was rejected")
		return
	}
	auditRecorded := s.auditMutation(w, r, "recording_tags_updated", r.PathValue("id"))
	tags, _ := s.products.Tags(r.PathValue("id"))
	writeJSON(w, http.StatusOK, map[string]any{"tags": tags, "audit_recorded": auditRecorded})
}

func (s *Server) recordingDelete(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if !validRecordingPathID(id) {
		writeError(w, http.StatusNotFound, "recording not found")
		return
	}
	lock := s.productLock(id)
	lock.Lock()
	defer lock.Unlock()
	if s.integrity != nil && s.integrity.InProgress(id) {
		writeError(w, http.StatusConflict, "recording integrity verification is active")
		return
	}
	if s.derivatives != nil && s.derivatives.InProgress(id) {
		writeError(w, http.StatusConflict, "recording export is active")
		return
	}
	err := s.manager.Delete(id)
	if errors.Is(err, acquire.ErrActiveRecording) {
		writeError(w, http.StatusConflict, "active recordings must be stopped before deletion")
		return
	}
	if err != nil {
		writeStorageError(w, err)
		return
	}
	// Canonical deletion succeeded. Audit it before secondary bookkeeping so a
	// projection cleanup failure cannot erase the primary mutation's audit.
	s.auditMutation(w, r, "recording_deleted", id)
	s.cleanupPreviewProjection(id)
	if s.products != nil {
		if err = s.products.ForgetRecording(id); err != nil {
			writeError(w, http.StatusInternalServerError, "recording was deleted but management metadata cleanup is pending")
			return
		}
	}
	w.WriteHeader(http.StatusNoContent)
}

func validRecordingPathID(id string) bool {
	if len(id) != 32 {
		return false
	}
	for _, character := range id {
		if character < '0' || character > '9' {
			if character < 'a' || character > 'f' {
				return false
			}
		}
	}
	return true
}

func (s *Server) archiveIndex(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if !validRecordingPathID(id) {
		writeCodedError(w, http.StatusNotFound, "recording_not_found", "recording not found")
		return
	}
	if s.storage == nil {
		writeCodedError(w, http.StatusServiceUnavailable, "archive_index_unavailable", "archive index is unavailable")
		return
	}
	limit := 50
	if values, exists := r.URL.Query()["limit"]; exists {
		if len(values) != 1 {
			writeCodedError(w, http.StatusBadRequest, "archive_index_invalid_pagination", "archive index pagination is invalid")
			return
		}
		parsed, err := strconv.Atoi(values[0])
		if err != nil || parsed < 1 || parsed > storage.ArchiveIndexPageMax {
			writeCodedError(w, http.StatusBadRequest, "archive_index_invalid_pagination", "archive index pagination is invalid")
			return
		}
		limit = parsed
	}
	cursor := ""
	if values, exists := r.URL.Query()["cursor"]; exists {
		if len(values) != 1 {
			writeCodedError(w, http.StatusBadRequest, "archive_index_invalid_cursor", "archive index cursor is invalid")
			return
		}
		cursor = values[0]
	}
	lock := s.productLock(id)
	lock.RLock()
	defer lock.RUnlock()
	if r.Context().Err() != nil {
		return
	}
	version, err := s.storage.RecordingFormatVersion(r.Context(), id)
	if err != nil {
		if errors.Is(err, storage.ErrNotFound) || errors.Is(err, storage.ErrObjectNotFound) || errors.Is(err, os.ErrNotExist) {
			writeCodedError(w, http.StatusNotFound, "recording_not_found", "recording not found")
			return
		}
		writeCodedError(w, http.StatusServiceUnavailable, "archive_index_unavailable", "archive index is unavailable")
		return
	}
	if version != storage.ShardedArchiveFormatVersion {
		// V1 roots have no bounded seekable object index. Do not call Manager.Get
		// and materialize an unbounded legacy recording for this browse endpoint.
		writeCodedError(w, http.StatusConflict, "archive_index_unsupported_format", "archive index is unavailable for this archive format")
		return
	}
	page, err := s.storage.ShardedArchiveIndexPage(r.Context(), id, cursor, limit)
	if err != nil {
		switch {
		case errors.Is(err, storage.ErrNotFound) || errors.Is(err, storage.ErrObjectNotFound) || errors.Is(err, os.ErrNotExist):
			writeCodedError(w, http.StatusNotFound, "recording_not_found", "recording not found")
		case errors.Is(err, storage.ErrArchiveIndexInvalidCursor):
			writeCodedError(w, http.StatusBadRequest, "archive_index_invalid_cursor", "archive index cursor is invalid")
		case errors.Is(err, storage.ErrArchiveIndexStaleCursor):
			writeCodedError(w, http.StatusConflict, "archive_index_stale_cursor", "archive changed; restart archive index pagination")
		default:
			writeCodedError(w, http.StatusServiceUnavailable, "archive_index_unavailable", "archive index is unavailable")
		}
		return
	}
	response := struct {
		RecordingID string                 `json:"recording_id"`
		Entries     []storage.ArchiveEntry `json:"entries"`
		NextCursor  string                 `json:"next_cursor,omitempty"`
		HasMore     bool                   `json:"has_more"`
	}{RecordingID: id, Entries: page.Entries, NextCursor: page.NextCursor, HasMore: page.HasMore}
	writeJSON(w, http.StatusOK, response)
}

func (s *Server) integrityGet(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	recording, err := s.recordingSnapshot(r.Context(), id)
	if err != nil {
		writeStorageError(w, err)
		return
	}
	if s.integrity == nil {
		writeCodedError(w, http.StatusServiceUnavailable, "integrity_unavailable", "Integrity verification is unavailable.")
		return
	}
	result, ok := s.integrity.StatusFor(recording)
	if !ok {
		result = integrity.ResultProjection{
			IntegrityResult: storage.IntegrityResult{Status: storage.IntegrityUnknown, Issues: []storage.IntegrityIssue{}},
			Freshness:       integrity.FreshnessUnknown,
		}
	}
	response := struct {
		integrity.ResultProjection
		ActiveJob *integrity.JobProjection `json:"active_job,omitempty"`
	}{ResultProjection: result}
	if job, active := s.integrity.ActiveForRecording(id); active {
		projection := integrity.ProjectJob(job, recording)
		response.ActiveJob = &projection
	}
	writeJSON(w, http.StatusOK, response)
}

func (s *Server) integrityStart(w http.ResponseWriter, r *http.Request) {
	if s.integrity == nil {
		writeCodedError(w, http.StatusServiceUnavailable, "integrity_unavailable", "Integrity verification is unavailable.")
		return
	}
	id := r.PathValue("id")
	lock := s.productLock(id)
	lock.RLock()
	recording, err := s.recordingSnapshot(r.Context(), id)
	if err == nil && recording.State == domain.StateRecording {
		err = acquire.ErrActiveRecording
	}
	if err == nil {
		var job integrity.Job
		job, err = s.integrity.Start(context.Background(), recording)
		lock.RUnlock()
		if err != nil {
			if errors.Is(err, integrity.ErrCapacity) {
				writeCodedError(w, http.StatusTooManyRequests, "integrity_capacity", "Integrity verification capacity is full.")
			} else {
				writeCodedError(w, http.StatusConflict, "integrity_job_conflict", "Integrity verification could not be started in the current state.")
			}
			return
		}
		if s.products != nil {
			s.auditMutation(w, r, "integrity_requested", id)
		}
		s.appendRecordingEvent(id, "integrity_started", job.CreatedAt, 0, "integrity verification started")
		writeJSON(w, http.StatusAccepted, job)
		return
	}
	lock.RUnlock()
	if errors.Is(err, acquire.ErrActiveRecording) {
		writeCodedError(w, http.StatusConflict, "integrity_active_recording", "Active recordings cannot be verified.")
		return
	}
	writeStorageError(w, err)
}

func (s *Server) integrityJobGet(w http.ResponseWriter, r *http.Request) {
	if s.integrity == nil {
		writeCodedError(w, http.StatusServiceUnavailable, "integrity_unavailable", "Integrity jobs are unavailable.")
		return
	}
	job, err := s.integrity.Get(r.PathValue("job_id"))
	if err != nil {
		writeCodedError(w, http.StatusNotFound, "integrity_job_not_found", "Integrity job not found.")
		return
	}
	recording, err := s.recordingSnapshot(r.Context(), job.RecordingID)
	if err != nil {
		writeStorageError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, integrity.ProjectJob(job, recording))
}

func (s *Server) integrityJobCancel(w http.ResponseWriter, r *http.Request) {
	if s.integrity == nil {
		writeCodedError(w, http.StatusServiceUnavailable, "integrity_unavailable", "Integrity jobs are unavailable.")
		return
	}
	var request struct{}
	if err := decodeJSONBody(w, r, 1024, &request); err != nil {
		writeCodedError(w, http.StatusBadRequest, "integrity_cancel_invalid_request", "Integrity cancellation request is invalid.")
		return
	}
	job, err := s.integrity.Cancel(r.PathValue("job_id"))
	if err != nil {
		if errors.Is(err, integrity.ErrNotFound) {
			writeCodedError(w, http.StatusNotFound, "integrity_job_not_found", "Integrity job not found.")
		} else {
			writeCodedError(w, http.StatusServiceUnavailable, "integrity_cancel_failed", "Integrity job cancellation could not be saved.")
		}
		return
	}
	writeJSON(w, http.StatusOK, job)
}

func (s *Server) workflowList(w http.ResponseWriter, r *http.Request) {
	if s.adapters == nil {
		writeJSON(w, http.StatusOK, []adapterhost.WorkflowSummary{})
		return
	}
	state, adapterID := r.URL.Query().Get("state"), r.URL.Query().Get("adapter")
	if len(state) > 64 || len(adapterID) > 128 {
		writeError(w, http.StatusBadRequest, "invalid workflow filter")
		return
	}
	items := s.adapters.ListWorkflows()
	filtered := make([]adapterhost.WorkflowSummary, 0, len(items))
	for _, item := range items {
		if state != "" && item.State != state || adapterID != "" && item.AdapterID != adapterID {
			continue
		}
		filtered = append(filtered, item)
	}
	writeJSON(w, http.StatusOK, filtered)
}

func (s *Server) workflowHistoryList(w http.ResponseWriter, r *http.Request) {
	if s.products == nil {
		writeError(w, http.StatusServiceUnavailable, "workflow history is unavailable")
		return
	}
	limit, err := boundedLimit(r, 100, 500)
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid workflow history limit")
		return
	}
	items := s.products.WorkflowHistory("", r.URL.Query().Get("adapter"), r.URL.Query().Get("state"), limit)
	writeJSON(w, http.StatusOK, map[string]any{"items": items})
}

func (s *Server) workflowHistoryGet(w http.ResponseWriter, r *http.Request) {
	if s.products == nil {
		writeError(w, http.StatusServiceUnavailable, "workflow history is unavailable")
		return
	}
	items := s.products.WorkflowHistory(r.PathValue("id"), "", "", 5000)
	if len(items) == 0 {
		writeError(w, http.StatusNotFound, "workflow history not found")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"workflow_id": r.PathValue("id"), "events": items})
}

func (s *Server) resourceList(w http.ResponseWriter, r *http.Request)   { s.resourceBrowse(w, r, false) }
func (s *Server) resourceSearch(w http.ResponseWriter, r *http.Request) { s.resourceBrowse(w, r, true) }
func (s *Server) resourceBrowse(w http.ResponseWriter, r *http.Request, search bool) {
	if s.adapters == nil {
		writeError(w, http.StatusServiceUnavailable, "adapter resource browsing is unavailable")
		return
	}
	parent, err := resourceParentQuery(r)
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid parent resource")
		return
	}
	query := ""
	if search {
		query = strings.TrimSpace(r.URL.Query().Get("q"))
		if query == "" {
			writeError(w, http.StatusBadRequest, "q is required")
			return
		}
	}
	limit, err := boundedLimit(r, 20, 50)
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid resource page limit")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()
	page, err := s.adapters.BrowseResources(ctx, r.PathValue("id"), parent, r.URL.Query().Get("resource_type"), query, r.URL.Query().Get("cursor"), limit)
	if errors.Is(err, adapterhost.ErrUnsupportedResourceBrowse) {
		writeError(w, http.StatusNotImplemented, "adapter resource browsing is not supported")
		return
	}
	if err != nil {
		writeError(w, http.StatusBadRequest, "adapter resource query failed")
		return
	}
	writeJSON(w, http.StatusOK, page)
}

func resourceParentQuery(r *http.Request) (*adapterproto.ResourceRef, error) {
	raw := r.URL.Query().Get("parent")
	if raw == "" {
		return nil, nil
	}
	if len(raw) > 8192 {
		return nil, errors.New("resource parent is too large")
	}
	data, err := base64.RawURLEncoding.DecodeString(raw)
	if err != nil {
		return nil, err
	}
	var ref adapterproto.ResourceRef
	decoder := json.NewDecoder(strings.NewReader(string(data)))
	decoder.DisallowUnknownFields()
	if err = decoder.Decode(&ref); err != nil {
		return nil, err
	}
	var trailing any
	if err = decoder.Decode(&trailing); !errors.Is(err, io.EOF) {
		return nil, errors.New("resource parent must contain one JSON object")
	}
	if err = adapterproto.ValidateResourceRef(&ref); err != nil {
		return nil, err
	}
	return &ref, nil
}

func (s *Server) globalSearch(w http.ResponseWriter, r *http.Request) {
	values := r.URL.Query()
	for key := range values {
		if key != "q" && key != "limit" {
			writeError(w, http.StatusBadRequest, "unknown search query parameter")
			return
		}
	}
	if len(values["q"]) > 1 {
		writeError(w, http.StatusBadRequest, "search query must occur once")
		return
	}
	query := ""
	if len(values["q"]) == 1 {
		if len(values["q"][0]) > maxSearchQuery {
			writeError(w, http.StatusBadRequest, "search query exceeds limit")
			return
		}
		query = strings.TrimSpace(values["q"][0])
	}
	if len(query) > maxSearchQuery {
		writeError(w, http.StatusBadRequest, "search query exceeds limit")
		return
	}
	limit, err := boundedLimit(r, defaultSearchResults, maxSearchResults)
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid search limit")
		return
	}
	if query == "" {
		writeJSON(w, http.StatusOK, map[string]any{"results": []any{}})
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), globalSearchTimeout)
	defer cancel()
	searchFailure := func(err error) {
		switch {
		case errors.Is(err, context.Canceled):
			// The client has gone away; there is no useful response to send.
			return
		case errors.Is(err, context.DeadlineExceeded):
			writeError(w, http.StatusGatewayTimeout, "global search timed out")
		case errors.Is(err, acquire.ErrListLimit):
			writeError(w, http.StatusServiceUnavailable, "global search recording scan exceeds its limit")
		default:
			writeError(w, http.StatusServiceUnavailable, "global search is temporarily unavailable")
		}
	}
	recordings, err := listManagementSummaries(ctx, s.manager)
	if err != nil {
		searchFailure(err)
		return
	}
	lower := strings.ToLower(query)
	results := make([]map[string]any, 0, limit)
	resources := make(map[string]map[string]any)
	tagsPartial, sourcePartial := false, false
	add := func(item map[string]any) bool {
		if len(results) >= limit {
			return false
		}
		results = append(results, item)
		return true
	}
	for _, recording := range recordings {
		if err = ctx.Err(); err != nil {
			searchFailure(err)
			return
		}
		tags := []string{}
		if s.products != nil {
			tags, err = s.products.Tags(recording.ID)
			if err != nil {
				tagsPartial = true
				s.reportReadModelFailure(recording.ID, "tags", "management_unavailable")
				tags = []string{}
			}
		}
		resourceID, resourceType := "", ""
		if recording.Resource != nil {
			resourceID, resourceType = recording.Resource.ID, recording.Resource.Type
		}
		adapterName := ""
		if recording.Adapter != nil {
			adapterName = recording.Adapter.Name
		}
		var public recordquery.Item
		if !s.recordingSource(recording, &public) {
			sourcePartial = true
		}
		fields := []string{recording.ID, public.Title, recording.AdapterID, adapterName, resourceID}
		if src := public.Source; src != nil {
			fields = append(fields, src.ChannelID, src.ChannelName, src.Title, src.Category)
		}
		blob := strings.ToLower(strings.Join(append(fields, tags...), " "))
		if strings.Contains(blob, lower) {
			result := map[string]any{"type": "recording", "id": recording.ID, "title": public.Title, "started_at": recording.StartedAt, "state": recording.State, "adapter_id": recording.AdapterID, "resource_type": resourceType, "resource_id": resourceID}
			if public.Source != nil && public.Source.ChannelName != "" {
				result["channel_name"] = public.Source.ChannelName
			}
			if !add(result) {
				break
			}
		}
		for resource := recording.Resource; resource != nil; resource = resource.Parent {
			if err = ctx.Err(); err != nil {
				searchFailure(err)
				return
			}
			resourceBlob := strings.ToLower(recording.AdapterID + " " + resource.Type + " " + resource.ID)
			if !strings.Contains(resourceBlob, lower) {
				continue
			}
			key := recording.AdapterID + "\x00" + resource.Type + "\x00" + resource.ID
			if _, exists := resources[key]; !exists && len(resources) < maxSearchResults {
				resources[key] = map[string]any{"type": "resource", "adapter_id": recording.AdapterID, "resource_type": resource.Type, "resource_id": resource.ID, "display_name": resource.ID}
			}
		}
	}
	if err = ctx.Err(); err != nil {
		searchFailure(err)
		return
	}
	resourceKeys := make([]string, 0, len(resources))
	for key := range resources {
		resourceKeys = append(resourceKeys, key)
	}
	sort.Strings(resourceKeys)
	for _, key := range resourceKeys {
		if err = ctx.Err(); err != nil {
			searchFailure(err)
			return
		}
		if !add(resources[key]) {
			break
		}
	}
	if len(results) < limit && s.adapters != nil {
		for _, adapter := range s.adapters.List() {
			if err = ctx.Err(); err != nil {
				searchFailure(err)
				return
			}
			d := adapter.Descriptor
			if d == nil {
				continue
			}
			if strings.Contains(strings.ToLower(d.ID+" "+d.Name), lower) {
				if !add(map[string]any{"type": "adapter", "id": d.ID, "name": d.Name, "state": adapter.Status.State}) {
					break
				}
			}
		}
	}
	if len(results) < limit && s.adapters != nil {
		for _, workflow := range s.adapters.ListWorkflows() {
			if err = ctx.Err(); err != nil {
				searchFailure(err)
				return
			}
			if strings.Contains(strings.ToLower(workflow.WorkflowID+" "+workflow.AdapterID), lower) {
				if !add(map[string]any{"type": "workflow", "id": workflow.WorkflowID, "adapter_id": workflow.AdapterID, "state": workflow.State}) {
					break
				}
			}
		}
	}
	if err = ctx.Err(); err != nil {
		searchFailure(err)
		return
	}
	response := map[string]any{"results": results}
	if tagsPartial || sourcePartial {
		response["partial_errors"] = recordingPartialErrors(tagsPartial, sourcePartial)
	}
	writeJSON(w, http.StatusOK, response)
}

func (s *Server) recordingEvents(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	lock := s.productLock(id)
	lock.RLock()
	defer lock.RUnlock()
	recording, err := s.recordingSnapshot(r.Context(), id)
	if err != nil {
		writeStorageError(w, err)
		return
	}
	events := make([]management.RecordingEvent, 0)
	add := func(kind string, at time.Time, count int, message string) {
		events = append(events, management.RecordingEvent{ID: stableRecordingEventID(id, kind, at, count), RecordingID: id, Type: kind, At: at, Count: count, Message: message})
	}
	add("recording_started", recording.StartedAt, 0, "")
	var firstManifestAt time.Time
	manifestCount := 0
	if recording.FormatVersion == storage.ShardedArchiveFormatVersion {
		if s.storage == nil {
			writeError(w, http.StatusServiceUnavailable, "recording history is unavailable")
			return
		}
		err = s.storage.IterateShardedManifests(r.Context(), id, func(snapshot domain.ManifestSnapshot) error {
			if manifestCount == 0 || snapshot.FetchedAt.Before(firstManifestAt) {
				firstManifestAt = snapshot.FetchedAt
			}
			if manifestCount < int(^uint(0)>>1) {
				manifestCount++
			}
			return nil
		})
	} else if len(recording.Snapshots) > 0 {
		first := recording.Snapshots[0]
		for _, snapshot := range recording.Snapshots[1:] {
			if snapshot.FetchedAt.Before(first.FetchedAt) {
				first = snapshot
			}
		}
		firstManifestAt = first.FetchedAt
		manifestCount = len(recording.Snapshots)
	}
	if err != nil {
		writeStorageError(w, err)
		return
	}
	if manifestCount > 0 {
		add("manifest_observed", firstManifestAt, manifestCount, "manifest observed")
	}
	var firstGapAt time.Time
	gapCount := 0
	if recording.FormatVersion == storage.ShardedArchiveFormatVersion {
		if s.storage == nil {
			writeError(w, http.StatusServiceUnavailable, "recording history is unavailable")
			return
		}
		err = s.storage.IterateShardedGaps(r.Context(), id, func(gap domain.Gap) error {
			if gapCount == 0 || gap.DetectedAt.Before(firstGapAt) {
				firstGapAt = gap.DetectedAt
			}
			if gapCount < int(^uint(0)>>1) {
				gapCount++
			}
			return nil
		})
	} else if len(recording.Gaps) > 0 {
		firstGapAt = recording.Gaps[0].DetectedAt
		gapCount = len(recording.Gaps)
	}
	if err != nil {
		writeStorageError(w, err)
		return
	}
	if gapCount > 0 {
		add("gap_detected", firstGapAt, gapCount, "gap detected")
	}
	if recording.StoppedAt != nil {
		kind, message := "recording_stopped", "recording stopped"
		if recording.State == domain.StateCompleted {
			kind, message = "recording_completed", "recording completed"
		}
		if recording.State == domain.StateInterrupted {
			kind, message = "recording_interrupted", "recording interrupted"
		}
		add(kind, *recording.StoppedAt, 0, message)
	}
	if s.products != nil {
		projected, projectionErr := s.products.RecordingEvents(id, 2000)
		if projectionErr == nil {
			events = append(events, projected...)
		}
	}
	if s.integrity != nil {
		// Completion is a historical event. Keep it visible after an archive
		// mutation, but derive the event from the revision-aware projection.
		if result, ok := s.integrity.StatusFor(recording); ok && !result.LastVerifiedAt.IsZero() {
			add("integrity_completed", result.LastVerifiedAt, result.ObjectsVerified, "integrity verification completed")
		}
	}
	if s.derivatives != nil {
		for _, job := range s.derivatives.List(id) {
			if job.StartedAt != nil {
				events = append(events, management.RecordingEvent{ID: "export-" + job.ID + "-started", RecordingID: id, Type: "export_started", At: job.StartedAt.UTC(), Message: "export started"})
			}
			if job.FinishedAt == nil {
				continue
			}
			switch job.State {
			case derivative.StateCompleted:
				events = append(events, management.RecordingEvent{ID: "export-" + job.ID + "-completed", RecordingID: id, Type: "export_completed", At: job.FinishedAt.UTC(), Message: "export completed"})
			case derivative.StateFailed:
				events = append(events, management.RecordingEvent{ID: "export-" + job.ID + "-failed", RecordingID: id, Type: "export_failed", At: job.FinishedAt.UTC(), Message: "export failed"})
			case derivative.StateCanceled:
				events = append(events, management.RecordingEvent{ID: "export-" + job.ID + "-canceled", RecordingID: id, Type: "export_canceled", At: job.FinishedAt.UTC(), Message: "export canceled"})
			}
		}
	}
	seen := make(map[string]struct{}, len(events))
	unique := events[:0]
	for _, event := range events {
		if _, ok := seen[event.ID]; ok {
			continue
		}
		seen[event.ID] = struct{}{}
		unique = append(unique, event)
	}
	events = unique
	sort.Slice(events, func(i, j int) bool {
		if events[i].At.Equal(events[j].At) {
			return events[i].ID < events[j].ID
		}
		return events[i].At.After(events[j].At)
	})
	limit, limitErr := boundedLimit(r, 100, 500)
	if limitErr != nil {
		writeError(w, http.StatusBadRequest, "invalid event limit")
		return
	}
	if len(events) > limit {
		events = events[:limit]
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": events})
}

type recordingMetadataResponse struct {
	Current           *domain.MetadataRevision  `json:"current,omitempty"`
	Items             []domain.MetadataRevision `json:"items"`
	Truncated         bool                      `json:"truncated"`
	Source            *sourceinfo.Source        `json:"source,omitempty"`
	SourceUnavailable bool                      `json:"source_unavailable,omitempty"`
}

// Keep validating the entire history, but only rotate the retained tail once.
// Shifting a full window on every observed change is costly on long broadcasts.
type metadataWindow struct {
	items     []domain.MetadataRevision
	next      int
	truncated bool
}

func (m *metadataWindow) add(revision domain.MetadataRevision) error {
	if len(m.items) < metadataTimelineAPILimit {
		m.items = append(m.items, revision)
	} else {
		m.items[m.next] = revision
		m.next = (m.next + 1) % metadataTimelineAPILimit
		m.truncated = true
	}
	return nil
}

func (m *metadataWindow) ordered() []domain.MetadataRevision {
	if m.next == 0 {
		return m.items
	}
	return slices.Concat(m.items[m.next:], m.items[:m.next])
}

func (s *Server) recordingMetadataGet(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	lock := s.productLock(id)
	lock.RLock()
	defer lock.RUnlock()
	recording, err := s.recordingSnapshot(r.Context(), id)
	if err != nil {
		writeStorageError(w, err)
		return
	}
	response := recordingMetadataResponse{Truncated: recording.MetadataTimelineTruncated}
	if recording.FormatVersion == storage.ShardedArchiveFormatVersion {
		if s.storage == nil {
			writeError(w, http.StatusServiceUnavailable, "recording metadata history is unavailable")
			return
		}
		tail := metadataWindow{items: []domain.MetadataRevision{}}
		if err := s.storage.IterateShardedMetadata(r.Context(), id, tail.add); err != nil {
			writeStorageError(w, err)
			return
		}
		response.Items = tail.ordered()
		response.Truncated = response.Truncated || tail.truncated
	} else {
		start := max(0, len(recording.MetadataTimeline)-metadataTimelineAPILimit)
		response.Items = append([]domain.MetadataRevision{}, recording.MetadataTimeline[start:]...)
		response.Truncated = response.Truncated || start > 0
	}
	if n := len(response.Items); n != 0 {
		response.Current = &response.Items[n-1]
	}
	if s.products != nil && recording.AdapterID != "" {
		response.Source, err = s.products.RecordingSource(id, recording.AdapterID)
		response.SourceUnavailable = err != nil
	}
	writeJSON(w, http.StatusOK, response)
}

func (s *Server) notificationList(w http.ResponseWriter, r *http.Request) {
	if s.products == nil {
		writeError(w, http.StatusServiceUnavailable, "notifications are unavailable")
		return
	}
	unread := r.URL.Query().Get("unread") == "true"
	limit, err := boundedLimit(r, 100, 500)
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid notification limit")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": s.products.Notifications(unread, limit)})
}

func (s *Server) notificationSync(w http.ResponseWriter, r *http.Request) {
	if s.products == nil {
		writeError(w, http.StatusServiceUnavailable, "notifications are unavailable")
		return
	}
	var request struct{}
	if err := decodeJSONBody(w, r, 1024, &request); err != nil {
		writeError(w, http.StatusBadRequest, "invalid notification sync request")
		return
	}
	if err := s.syncRecordingNotifications(); err != nil {
		writeError(w, http.StatusServiceUnavailable, "notifications could not be synchronized")
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// syncRecordingNotifications projects recent terminal recording states into
// the bounded notification store. Stable IDs make polling idempotent, and old
// archives do not create an initial flood when the UI is first opened.
func (s *Server) syncRecordingNotifications() error {
	if s.products == nil || s.manager == nil {
		return nil
	}
	add := func(notification management.Notification) error {
		err := s.products.AddNotification(notification)
		if errors.Is(err, management.ErrDuplicateNotification) {
			return nil
		}
		return err
	}
	recordings, err := listManagementSummaries(context.Background(), s.manager)
	if err != nil {
		return err
	}
	cutoff := time.Now().UTC().Add(-24 * time.Hour)
	for _, recording := range recordings {
		if recording.StoppedAt == nil || recording.StoppedAt.Before(cutoff) {
			continue
		}
		kind := ""
		switch recording.State {
		case domain.StateCompleted:
			kind = "recording_completed"
		case domain.StateInterrupted:
			kind = "recording_interrupted"
		}
		if kind == "" {
			continue
		}
		id := "recording-" + recording.ID + "-" + string(recording.State)
		if err := add(management.Notification{ID: id, Type: kind, At: recording.StoppedAt.UTC(), ObjectID: recording.ID}); err != nil {
			return err
		}
	}
	if s.adapters != nil {
		for _, item := range s.adapters.List() {
			if item.Status.State != "unavailable" && item.Status.State != "rejected" && item.Status.State != "failed" {
				continue
			}
			id := "adapter-" + item.Status.ID + "-" + item.Status.State
			if err := add(management.Notification{ID: id, Type: "adapter_unavailable", At: time.Now().UTC()}); err != nil {
				return err
			}
		}
	}
	if s.integrity != nil {
		for _, recording := range recordings {
			result, ok := s.integrity.StatusFor(recording)
			if !ok || result.Freshness != integrity.FreshnessCurrent || result.Status != storage.IntegrityFailed || result.LastVerifiedAt.IsZero() {
				continue
			}
			id := "integrity-" + recording.ID + "-" + strconv.FormatInt(result.LastVerifiedAt.UnixNano(), 10)
			if err := add(management.Notification{ID: id, Type: "integrity_failure", At: result.LastVerifiedAt.UTC(), ObjectID: recording.ID}); err != nil {
				return err
			}
		}
	}
	if s.derivatives != nil {
		for _, job := range s.derivatives.List("") {
			if job.State != derivative.StateFailed || job.FinishedAt == nil || job.FinishedAt.Before(cutoff) {
				continue
			}
			id := "export-" + job.ID + "-failed"
			if err := add(management.Notification{ID: id, Type: "export_failed", At: job.FinishedAt.UTC(), ObjectID: job.RecordingID}); err != nil {
				return err
			}
		}
	}
	return nil
}

func (s *Server) notificationRead(w http.ResponseWriter, r *http.Request) {
	if s.products == nil {
		writeError(w, http.StatusServiceUnavailable, "notifications are unavailable")
		return
	}
	if err := s.products.MarkNotificationRead(r.PathValue("id")); err != nil {
		writeError(w, http.StatusNotFound, "notification not found")
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) notificationReadAll(w http.ResponseWriter, r *http.Request) {
	if s.products == nil {
		writeError(w, http.StatusServiceUnavailable, "notifications are unavailable")
		return
	}
	if err := s.products.MarkAllNotificationsRead(); err != nil {
		writeError(w, http.StatusInternalServerError, "notification state could not be saved")
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) appendAudit(kind, objectID string) error {
	return s.appendAuditAs(kind, objectID, nil)
}

func (s *Server) appendAuditAs(kind, objectID string, actor *management.AuditActor) error {
	if s.products == nil {
		return nil
	}
	if actor == nil {
		actor = &management.AuditActor{Type: management.AuditActorSystem}
	}
	err := s.products.AppendAudit(management.AuditEvent{ID: randomProductID(), Type: kind, At: time.Now().UTC(), ObjectID: objectID, Actor: actor})
	if err != nil && s.logs != nil {
		s.logs.Add("error", "audit", "audit append failed after primary mutation")
	}
	return err
}

func (s *Server) appendWorkflowHistory(progress adapterhost.WorkflowProgress, state string) {
	if s.products == nil || progress.WorkflowID == "" || progress.AdapterID == "" {
		return
	}
	var resource *management.ResourceRef
	if progress.Resource != nil {
		resource = managementResource(progress.Resource)
	}
	var challenge *management.ChallengeSummary
	if progress.Challenge != nil {
		fieldCount := len(progress.Challenge.Schema.Fields)
		hasSecret := false
		for _, field := range progress.Challenge.Schema.Fields {
			if field.Control == "secret" {
				hasSecret = true
			}
		}
		if fieldCount == 0 && progress.Challenge.Prompt != nil {
			fieldCount = len(progress.Challenge.Prompt.Fields)
			for _, field := range progress.Challenge.Prompt.Fields {
				if field.Control == "secret" {
					hasSecret = true
				}
			}
		}
		summary := &management.ChallengeSummary{FieldCount: fieldCount, HasSecretFields: hasSecret}
		if progress.Challenge.Prompt != nil {
			summary.Title = safeWorkflowPromptType(progress.Challenge.Prompt.Type)
		}
		challenge = summary
	}
	event := management.WorkflowHistoryEvent{ID: randomProductID(), WorkflowID: progress.WorkflowID, AdapterID: progress.AdapterID, State: state, At: time.Now().UTC(), Resource: resource, Challenge: challenge}
	_ = s.products.AppendWorkflowHistory(event)
}

func safeWorkflowPromptType(value string) string {
	switch value {
	case "action", "prompt", "secret_prompt", "navigate", "display", "status", "complete", "error":
		return value
	default:
		return ""
	}
}

func (s *Server) flushWorkflowLifecycleEvents() {
	if s.adapters == nil {
		return
	}
	if s.products == nil {
		s.adapters.DiscardWorkflowLifecycleEvents()
		return
	}
	for _, event := range s.adapters.PendingWorkflowLifecycleEvents() {
		var resource *management.ResourceRef
		if event.Resource != nil {
			resource = managementResource(event.Resource)
		}
		var challenge *management.ChallengeSummary
		if event.Challenge != nil {
			challenge = &management.ChallengeSummary{
				// The existing history projection has a title slot but no prompt
				// type field. Store only the protocol's bounded prompt type enum in
				// that slot; never persist adapter-provided title/message text.
				Title:           safeWorkflowPromptType(event.Challenge.PromptType),
				FieldCount:      event.Challenge.FieldCount,
				HasSecretFields: event.Challenge.HasSecretFields,
			}
		}
		persisted := management.WorkflowHistoryEvent{
			ID: event.ID, WorkflowID: event.WorkflowID, AdapterID: event.AdapterID,
			State: event.State, At: event.At, Resource: resource, Challenge: challenge,
		}
		err := s.products.AppendWorkflowHistory(persisted)
		if err == nil || err.Error() == "duplicate workflow history event identifier" {
			s.adapters.AckWorkflowLifecycleEvent(event.ID)
			continue
		}
		// Keep the failed event and all following events queued. A later HTTP
		// request retries persistence using the same stable event IDs.
		return
	}
}

func managementResource(ref *adapterproto.ResourceRef) *management.ResourceRef {
	if ref == nil {
		return nil
	}
	return &management.ResourceRef{Type: ref.Type, ID: ref.ID, Parent: managementResource(ref.Parent)}
}

func (s *Server) appendRecordingEvent(recordingID, kind string, at time.Time, count int, message string) {
	if s.products == nil || recordingID == "" || at.IsZero() {
		return
	}
	event := management.RecordingEvent{ID: stableRecordingEventID(recordingID, kind, at, count), RecordingID: recordingID, Type: kind, At: at.UTC(), Count: count, Message: message}
	_ = s.products.AppendRecordingEvent(event)
}

func randomProductID() string {
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return strconv.FormatInt(time.Now().UnixNano(), 16)
	}
	return hex.EncodeToString(raw[:])
}

func stableRecordingEventID(recordingID, kind string, at time.Time, count int) string {
	digest := sha256.Sum256([]byte(recordingID + "\x00" + kind + "\x00" + at.UTC().Format(time.RFC3339Nano) + "\x00" + strconv.Itoa(count)))
	return hex.EncodeToString(digest[:16])
}

func boundedLimit(r *http.Request, defaultValue, max int) (int, error) {
	values := r.URL.Query()["limit"]
	if len(values) == 0 || len(values) == 1 && values[0] == "" {
		return defaultValue, nil
	}
	if len(values) != 1 {
		return 0, fmt.Errorf("limit must occur once")
	}
	value, err := strconv.Atoi(values[0])
	if err != nil || value < 0 {
		return 0, fmt.Errorf("invalid limit")
	}
	if value == 0 {
		return defaultValue, nil
	}
	if value > max {
		return max, nil
	}
	return value, nil
}
