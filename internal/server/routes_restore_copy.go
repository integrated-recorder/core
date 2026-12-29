package server

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"path"
	"strconv"
	"strings"
	"time"

	"github.com/integrated-recorder/core/internal/authn"
	"github.com/integrated-recorder/core/internal/authority"
	"github.com/integrated-recorder/core/internal/cryptoarchive"
	"github.com/integrated-recorder/core/internal/domain"
	"github.com/integrated-recorder/core/internal/lease"
	"github.com/integrated-recorder/core/internal/replication"
)

type replicaRestoreRequest struct {
	OwnerSubjectID          string          `json:"owner_subject_id"`
	GrantHash               string          `json:"grant_hash"`
	ArchiveID               string          `json:"archive_id"`
	SnapshotID              string          `json:"snapshot_id"`
	KeyEpoch                string          `json:"key_epoch"`
	DataKey                 json.RawMessage `json:"data_key"`
	ConfirmPlaintextRestore bool            `json:"confirm_plaintext_restore"`
}

type replicaRestoreResponse struct {
	RecordingID string `json:"recording_id"`
	ArchiveID   string `json:"archive_id"`
	SnapshotID  string `json:"snapshot_id"`
	ReadOnly    bool   `json:"read_only"`
	PlaylistURL string `json:"playlist_url,omitempty"`
	OriginalURL string `json:"original_url,omitempty"`
}

type restoredCopyView struct {
	RecordingID      string `json:"recording_id"`
	ArchiveID        string `json:"archive_id"`
	SnapshotID       string `json:"snapshot_id"`
	Sequence         uint64 `json:"sequence"`
	PreviousSnapshot string `json:"previous_snapshot_id,omitempty"`
	ReadOnly         bool   `json:"read_only"`
	PlaylistURL      string `json:"playlist_url,omitempty"`
	OriginalURL      string `json:"original_url,omitempty"`
}

func (s *Server) registerRestoreCopyRoutes() {
	s.mux.HandleFunc("POST /api/replica-restores", s.replicaRestore)
	s.mux.HandleFunc("POST /api/replica-restores/preflight", func(w http.ResponseWriter, r *http.Request) { s.handleReplicaRestore(w, r, true) })
	s.mux.HandleFunc("GET /api/restored-archives", s.restoredCopiesList)
	s.mux.HandleFunc("GET /api/restored-archives/{recordingID}/original", s.restoredCopyOriginal)
	s.mux.HandleFunc("GET /api/restored-archives/{recordingID}/play/index.m3u8", s.restoredCopyMasterPlaylist)
	s.mux.HandleFunc("GET /api/restored-archives/{recordingID}/play/playlists/{playlistID}", s.restoredCopyTrackPlaylist)
	s.mux.HandleFunc("GET /api/restored-archives/{recordingID}/play/objects/{objectID}", s.restoredCopyObject)
}

// replicaRestore is an explicit user-authorized decryption boundary. The DEK
// is accepted only over HTTPS, used once against ciphertext already held by
// this Node, and never returned, persisted, or included in audit data.
func (s *Server) replicaRestore(w http.ResponseWriter, r *http.Request) {
	s.handleReplicaRestore(w, r, false)
}

func (s *Server) handleReplicaRestore(w http.ResponseWriter, r *http.Request, preflight bool) {
	w.Header().Set("Cache-Control", "private, no-store")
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
		writeCodedError(w, http.StatusUpgradeRequired, "https_required", "Restoring archive plaintext requires HTTPS.")
		return
	}
	var request replicaRestoreRequest
	decodeErr := decodeRestoreRequest(http.MaxBytesReader(w, r.Body, 8<<10), &request, preflight)
	defer clear(request.DataKey)
	if decodeErr != nil ||
		request.OwnerSubjectID == "" || !validReplicaGrantHash(request.GrantHash) ||
		!replicaArchiveIDPattern.MatchString(request.ArchiveID) || !replicaSnapshotIDPattern.MatchString(request.SnapshotID) ||
		!positiveRestoreEpoch(request.KeyEpoch) || !request.ConfirmPlaintextRestore || (!preflight && len(request.DataKey) == 0) {
		writeCodedError(w, http.StatusBadRequest, "replica_restore_invalid", "A current restore capability, exact snapshot and key epoch, and explicit plaintext confirmation are required.")
		return
	}
	if s.restoreCopies == nil || s.replicaCiphertexts == nil {
		writeCodedError(w, http.StatusServiceUnavailable, "replica_restore_unavailable", "Local immutable restore storage is unavailable.")
		return
	}
	chain, actor, refreshTarget, verifier, ok := s.replicaRestoreAuthority(w, r.Context(), request)
	if !ok {
		return
	}
	deleted, err := replicaArchiveRestoreBlockedByTombstone(r.Context(), s.replicaLeases, request.ArchiveID)
	if err != nil {
		writeCodedError(w, http.StatusServiceUnavailable, "replica_restore_authority_unavailable", "Current replica deletion state could not be verified.")
		return
	}
	if deleted {
		writeCodedError(w, http.StatusConflict, "replica_restore_tombstoned", "This archive has a durable deletion decision and cannot be restored from the replica.")
		return
	}
	var dek *cryptoarchive.DEK
	if !preflight {
		rawKey, err := decodeRestoreDataKey(request.DataKey)
		clear(request.DataKey)
		request.DataKey = nil
		if err != nil {
			clear(rawKey)
			writeCodedError(w, http.StatusBadRequest, "replica_restore_invalid", "The one-time archive key is invalid.")
			return
		}
		dek, err = cryptoarchive.DEKFromBytes(rawKey)
		clear(rawKey)
		if err != nil {
			writeCodedError(w, http.StatusBadRequest, "replica_restore_invalid", "The one-time archive key is invalid.")
			return
		}
		defer dek.Destroy()
	}
	epoch, err := strconv.ParseUint(request.KeyEpoch, 10, 64)
	if err != nil || epoch == 0 {
		writeCodedError(w, http.StatusBadRequest, "replica_restore_invalid", "The snapshot key epoch is invalid.")
		return
	}
	snapshot, err := s.replicaCiphertexts.LoadSnapshot(request.ArchiveID, request.SnapshotID)
	if err != nil {
		writeCodedError(w, http.StatusConflict, "replica_restore_snapshot_unavailable", "The exact encrypted snapshot is not available on this Node.")
		return
	}
	bundle, err := s.replicaCiphertexts.LoadBundle(snapshot, epoch)
	if err != nil || bundle.KeyEpoch != request.KeyEpoch {
		writeCodedError(w, http.StatusConflict, "replica_restore_ciphertext_unavailable", "The verified encrypted objects for this snapshot are not available on this Node.")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 30*time.Minute)
	defer cancel()
	authorizePublication := func(ctx context.Context, publish func() error) error {
		// Decryption may outlast the initial witness observation. Refresh
		// before taking any publication locks, including for a foreign owner.
		target, err := refreshTarget()
		if err != nil {
			return replication.ErrUnauthorized
		}
		guard := func(check func() error) error {
			// Tombstone -> OwnerSubject -> local identity -> local session.
			return s.globalIdentity.WithDelegatedNode(target.IdentityID, target.HeadHash, actor.ID, func() error {
				return s.auth.WithSessionPermission(authn.SessionToken(r), principal.UserID, authn.PermissionRecordingExport, func() error {
					now := time.Now().UTC()
					if now.Before(target.VerifiedAt) || !now.Before(target.FreshUntil) || ctx.Err() != nil {
						return replication.ErrUnauthorized
					}
					return check()
				})
			})
		}
		return replicaRestorePublisher(s.replicaLeases, request.ArchiveID, request.OwnerSubjectID, request.SnapshotID, actor, chain, verifier, guard)(ctx, publish)
	}
	// No authorization token is issued. The key-bearing POST repeats all
	// checks and revalidates the live authority again at atomic publication.
	if preflight {
		if err := authorizePublication(ctx, func() error { return nil }); err != nil {
			writeCodedError(w, http.StatusForbidden, "replica_restore_denied", "Current restore authority could not be confirmed.")
			return
		}
		writeJSON(w, http.StatusOK, map[string]string{"local_node_id": actor.ID, "snapshot_id": snapshot.SnapshotID, "key_epoch": bundle.KeyEpoch})
		return
	}
	copy, err := s.restoreCopies.Restore(ctx, s.replicaCiphertexts, snapshot, bundle, dek, replication.Authorization{
		SubjectID: request.OwnerSubjectID, Actor: actor, Chain: chain, Verifier: verifier,
		PublishIfAllowed: authorizePublication,
	})
	if err != nil {
		switch {
		case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
			writeCodedError(w, http.StatusGatewayTimeout, "replica_restore_interrupted", "Restore did not complete; retry the same snapshot to resume safely.")
		case errors.Is(err, replication.ErrUnauthorized):
			writeCodedError(w, http.StatusForbidden, "replica_restore_denied", "The current archive.restore capability is no longer valid.")
		case errors.Is(err, replication.ErrRestoreConflict):
			writeCodedError(w, http.StatusConflict, "replica_restore_conflict", "A different or damaged immutable restore copy already exists for this snapshot.")
		case errors.Is(err, replication.ErrRestoreTombstoned):
			writeCodedError(w, http.StatusConflict, "replica_restore_tombstoned", "This archive received a deletion decision before the restore copy was published.")
		case errors.Is(err, replication.ErrInvalid):
			writeCodedError(w, http.StatusUnprocessableEntity, "replica_restore_invalid", "The encrypted snapshot or one-time key failed integrity validation.")
		default:
			writeCodedError(w, http.StatusServiceUnavailable, "replica_restore_failed", "The immutable plaintext copy could not be safely published.")
		}
		return
	}
	if !s.auditMutation(w, r, "archive_snapshot_restored", copy.RecordingID) {
		// Restore is durable and idempotent. A retry records the audit event
		// without producing or overwriting another copy.
		writeCodedError(w, http.StatusServiceUnavailable, "audit_unavailable", "The verified restore copy is durable, but audit recording failed; retry the same request.")
		return
	}
	playlistURL := ""
	if copy.PlaybackPlaylist != "" {
		playlistURL = "/api/restored-archives/" + copy.RecordingID + "/play/index.m3u8"
	}
	originalURL := restoredOriginalURL(copy)
	writeJSON(w, http.StatusOK, replicaRestoreResponse{
		RecordingID: copy.RecordingID, ArchiveID: copy.ArchiveID, SnapshotID: copy.SnapshotID,
		ReadOnly: true, PlaylistURL: playlistURL, OriginalURL: originalURL,
	})
}

// Require each field exactly once. A struct decode alone accepts case aliases
// and lets a later value silently replace the user's plaintext confirmation.
// The caller clears DataKey even when a subsequent field is rejected.
func decodeRestoreRequest(body io.Reader, request *replicaRestoreRequest, preflight bool) error {
	invalid := errors.New("invalid restore request")
	fields := map[string]any{
		"owner_subject_id":          &request.OwnerSubjectID,
		"grant_hash":                &request.GrantHash,
		"archive_id":                &request.ArchiveID,
		"snapshot_id":               &request.SnapshotID,
		"key_epoch":                 &request.KeyEpoch,
		"data_key":                  &request.DataKey,
		"confirm_plaintext_restore": &request.ConfirmPlaintextRestore,
	}
	if preflight {
		delete(fields, "data_key")
	}
	decoder := json.NewDecoder(body)
	if start, err := decoder.Token(); err != nil || start != json.Delim('{') {
		return invalid
	}
	for decoder.More() {
		token, err := decoder.Token()
		name, ok := token.(string)
		if err != nil || !ok || fields[name] == nil {
			return invalid
		}
		if err := decoder.Decode(fields[name]); err != nil {
			return invalid
		}
		delete(fields, name)
	}
	if end, err := decoder.Token(); err != nil || end != json.Delim('}') || len(fields) != 0 {
		return invalid
	}
	if _, err := decoder.Token(); err != io.EOF {
		return invalid
	}
	return nil
}

// decodeRestoreDataKey decodes directly from the JSON token so the request
// does not create an additional immutable Go string containing the DEK. The
// caller clears both this decoded buffer and the RawMessage afterward. Go's
// JSON/network/runtime internals may still make copies; this is best-effort
// lifetime reduction, not a guarantee of physical-memory erasure.
func decodeRestoreDataKey(raw json.RawMessage) ([]byte, error) {
	if len(raw) != 45 || raw[0] != '"' || raw[len(raw)-1] != '"' {
		return nil, errors.New("invalid archive key")
	}
	encoded := raw[1 : len(raw)-1]
	decoded := make([]byte, 32)
	n, err := base64.RawURLEncoding.Strict().Decode(decoded, encoded)
	if err != nil || n != len(decoded) {
		clear(decoded)
		return nil, errors.New("invalid archive key")
	}
	return decoded, nil
}

type replicaRestorePublicationStore interface {
	PublishRestoreIfNotTombstoned(context.Context, string, func() error) error
}

type replicaRestorePublicationAuthorizer interface {
	AuthorizeAndRun(context.Context, string, string, string, string, authority.Principal, []authority.SignedGrant, func() time.Time, authority.PublicationGuard, func() error) error
}

func replicaRestorePublisher(store replicaLeaseStore, archiveID, subjectID, snapshotID string, actor authority.Principal, chain []authority.SignedGrant, verifier lease.Authorizer, guard authority.PublicationGuard) func(context.Context, func() error) error {
	return func(ctx context.Context, publish func() error) error {
		publisher, ok := store.(replicaRestorePublicationStore)
		if !ok {
			return replication.ErrObjectUnavailable
		}
		authorizer, err := prepareReplicaRestorePublicationAuthorizer(ctx, subjectID, verifier)
		if err != nil {
			return replication.ErrUnauthorized
		}
		err = publisher.PublishRestoreIfNotTombstoned(ctx, archiveID, func() error {
			publicationStarted := false
			err := authorizer.AuthorizeAndRun(ctx, subjectID, archiveID, snapshotID, "archive.restore", actor, chain, time.Now, guard, func() error {
				publicationStarted = true
				return publish()
			})
			if err != nil && !publicationStarted {
				return replication.ErrUnauthorized
			}
			return err
		})
		if errors.Is(err, lease.ErrDenied) {
			return replication.ErrRestoreTombstoned
		}
		return err
	}
}

func prepareReplicaRestorePublicationAuthorizer(ctx context.Context, subjectID string, verifier lease.Authorizer) (replicaRestorePublicationAuthorizer, error) {
	switch current := verifier.(type) {
	case lease.DurableAuthority:
		return current, nil
	case *lease.DurableAuthority:
		if current != nil {
			return current, nil
		}
	case lease.FederatedAuthority:
		return current.PreparePublication(ctx, subjectID, time.Now().UTC())
	case *lease.FederatedAuthority:
		if current != nil {
			return current.PreparePublication(ctx, subjectID, time.Now().UTC())
		}
	case replicaRestorePublicationAuthorizer:
		return current, nil
	}
	return nil, replication.ErrUnauthorized
}

// A durable archive tombstone is an Owner-authorized deletion decision. A
// still-present ciphertext bundle or previously disclosed DEK must not let a
// replica recreate plaintext after that decision. Missing/unreadable lease
// state is not evidence that no tombstone exists, so restore fails closed.
func replicaArchiveRestoreBlockedByTombstone(ctx context.Context, store replicaLeaseStore, archiveID string) (bool, error) {
	if ctx == nil || store == nil || !replicaArchiveIDPattern.MatchString(archiveID) {
		return false, errors.New("replica deletion state unavailable")
	}
	_, tombstones, err := store.Snapshot(ctx)
	if err != nil {
		return false, err
	}
	for _, tombstone := range tombstones {
		if tombstone.Signed.Tombstone.ArchiveID == archiveID {
			return true, nil
		}
	}
	return false, nil
}

func (s *Server) replicaRestoreAuthority(w http.ResponseWriter, ctx context.Context, request replicaRestoreRequest) ([]authority.SignedGrant, authority.Principal, func() (authority.IdentityState, error), lease.Authorizer, bool) {
	if ctx == nil || s.globalIdentity == nil || s.nodeIdentity == nil || s.ownerAuthority == nil {
		writeCodedError(w, http.StatusServiceUnavailable, "replica_restore_authority_unavailable", "Current Node and archive authority are not configured.")
		return nil, authority.Principal{}, nil, nil, false
	}
	identity, initialized, err := s.globalIdentity.Snapshot()
	if err != nil || !initialized || identity.Frozen || identity.IdentityID == "" {
		writeCodedError(w, http.StatusServiceUnavailable, "replica_restore_authority_unavailable", "Current identity authority is unavailable or frozen.")
		return nil, authority.Principal{}, nil, nil, false
	}
	// A locally cached replica may outlive a grant or even the enrollment
	// of this Node. Missing trust configuration is never an offline restore grant.
	if s.identityFederation == nil || s.identityWitness == nil || s.federatedIdentityResolver == nil {
		writeCodedError(w, http.StatusServiceUnavailable, "replica_restore_authority_unavailable", "Distributed archive authority is unavailable.")
		return nil, authority.Principal{}, nil, nil, false
	}
	resolve := authority.IdentityStateResolverFromFederated(s.globalIdentity, s.federatedIdentityResolver)
	now := time.Now().UTC()
	identityState, err := resolve(identity.IdentityID, "", now)
	if err != nil || identityState.IdentityID != identity.IdentityID || identityState.Frozen || identityState.HeadHash == "" || !identityState.FreshUntil.After(now) {
		writeCodedError(w, http.StatusForbidden, "replica_restore_identity_stale", "Current identity authority is not fresh enough to restore this archive.")
		return nil, authority.Principal{}, nil, nil, false
	}
	node, err := s.nodeIdentity.Info()
	publicKey, decodeErr := base64.RawURLEncoding.DecodeString(node.PublicKey)
	if err != nil || decodeErr != nil || len(publicKey) != 32 || node.NodeID == "" ||
		!equalPeerPublicKey(identityState.CurrentKeys[authority.PrincipalNode+":"+node.NodeID], publicKey) {
		writeCodedError(w, http.StatusForbidden, "replica_restore_node_unauthorized", "This Node is not a current member of the identity.")
		return nil, authority.Principal{}, nil, nil, false
	}
	actor := authority.Principal{Kind: authority.PrincipalNode, ID: node.NodeID}
	subject, err := s.ownerAuthority.Snapshot(request.OwnerSubjectID, resolve, now)
	if err != nil || subject.Frozen || subject.Subject.Controller.Kind != authority.PrincipalIdentity ||
		!archiveClaimed(subject.ArchiveIDs, request.ArchiveID) {
		writeCodedError(w, http.StatusForbidden, "replica_restore_subject_unavailable", "The archive is not currently controlled by this active OwnerSubject.")
		return nil, authority.Principal{}, nil, nil, false
	}
	if _, rekeyRequired := subject.RekeyRequiredArchives[request.ArchiveID]; rekeyRequired {
		writeCodedError(w, http.StatusConflict, "replica_restore_rekey_required", "This archive requires key rotation before it can be restored.")
		return nil, authority.Principal{}, nil, nil, false
	}
	chain, exists := subject.Grants[request.GrantHash]
	if !exists || len(chain) == 0 {
		writeCodedError(w, http.StatusForbidden, "replica_restore_capability_invalid", "The archive.restore capability is absent from current authority history.")
		return nil, authority.Principal{}, nil, nil, false
	}
	grant := chain[len(chain)-1].Grant
	if grant.SubjectID != request.OwnerSubjectID || grant.Audience != actor || grant.ArchiveID != request.ArchiveID ||
		(grant.SnapshotID != "" && grant.SnapshotID != request.SnapshotID) || !containsPeerAction(grant.Actions, "archive.restore") {
		writeCodedError(w, http.StatusForbidden, "replica_restore_capability_invalid", "The capability does not authorize this exact snapshot on this Node.")
		return nil, authority.Principal{}, nil, nil, false
	}
	computed, err := authority.GrantHash(grant)
	if err != nil || computed != request.GrantHash || s.ownerAuthority.AuthorizeChain(request.OwnerSubjectID, chain, resolve, now, actor, request.ArchiveID, request.SnapshotID, "archive.restore") != nil {
		writeCodedError(w, http.StatusForbidden, "replica_restore_capability_invalid", "The archive.restore capability is expired, revoked, stale, or invalid.")
		return nil, authority.Principal{}, nil, nil, false
	}
	verifier := lease.FederatedAuthority{Store: s.ownerAuthority, Federation: s.identityFederation, Witness: s.identityWitness, Resolve: resolve}
	refreshTarget := func() (authority.IdentityState, error) {
		fresh, err := resolve(identity.IdentityID, "", time.Now().UTC())
		if err != nil || fresh.Frozen || fresh.IdentityID != identity.IdentityID || fresh.HeadHash != identityState.HeadHash ||
			!equalPeerPublicKey(fresh.CurrentKeys[authority.PrincipalNode+":"+node.NodeID], publicKey) {
			return authority.IdentityState{}, replication.ErrUnauthorized
		}
		return fresh, nil
	}
	return chain, actor, refreshTarget, verifier, true
}

func (s *Server) restoredCopiesList(w http.ResponseWriter, r *http.Request) {
	if s.restoreCopies == nil {
		writeCodedError(w, http.StatusServiceUnavailable, "replica_restore_unavailable", "Local restored archive storage is unavailable.")
		return
	}
	query, parseErr := url.ParseQuery(r.URL.RawQuery)
	after := query.Get("after")
	if parseErr != nil || len(query["after"]) > 1 || query.Has("after") && !replication.ValidRestoreCursor(after) {
		writeCodedError(w, http.StatusBadRequest, "invalid_cursor", "Invalid restored archive cursor.")
		return
	}
	copies, next, err := s.restoreCopies.ListPage(r.Context(), after, 32)
	if err != nil {
		writeCodedError(w, http.StatusServiceUnavailable, "restored_archives_unavailable", "Restored archive metadata could not be verified.")
		return
	}
	views := make([]restoredCopyView, 0, len(copies))
	for _, copy := range copies {
		view := restoredCopyView{
			RecordingID: copy.RecordingID, ArchiveID: copy.ArchiveID, SnapshotID: copy.SnapshotID,
			Sequence: copy.Sequence, PreviousSnapshot: copy.PreviousSnapshot, ReadOnly: true,
		}
		if copy.PlaybackPlaylist != "" {
			view.PlaylistURL = "/api/restored-archives/" + copy.RecordingID + "/play/index.m3u8"
		}
		view.OriginalURL = restoredOriginalURL(copy)
		views = append(views, view)
	}
	writeJSON(w, http.StatusOK, map[string]any{"restored_archives": views, "next_cursor": next})
}

func restoredOriginalURL(copy replication.RestoreCopy) string {
	if copy.OriginalSize == 0 || copy.OriginalKind == domain.UnitSegment || !copy.OriginalKind.Valid() {
		return ""
	}
	return "/api/restored-archives/" + copy.RecordingID + "/original"
}

func (s *Server) restoredCopyOriginal(w http.ResponseWriter, r *http.Request) {
	if s.restoreCopies == nil {
		writeCodedError(w, http.StatusServiceUnavailable, "replica_restore_unavailable", "Local restored archive storage is unavailable.")
		return
	}
	id := r.PathValue("recordingID")
	copy, err := s.restoreCopies.Get(r.Context(), id)
	if err != nil || restoredOriginalURL(copy) == "" {
		writeCodedError(w, http.StatusNotFound, "restored_archive_not_found", "Restored archive original was not found.")
		return
	}
	bundle := len(copy.OriginalTracks) > 1 || (len(copy.OriginalTracks) == 1 && copy.OriginalTracks[0] != "main")
	serveOriginal(w, r, copy.RecordingID, copy.OriginalKind, copy.OriginalSize, bundle, func(visit func(string, []byte) error) error {
		return s.restoreCopies.VisitOriginalTracks(r.Context(), id, visit)
	})
}

func (s *Server) restoredCopyMasterPlaylist(w http.ResponseWriter, r *http.Request) {
	s.serveRestoredPlaylist(w, r, "index.m3u8")
}

func (s *Server) restoredCopyTrackPlaylist(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("playlistID")
	if name == "" || path.Base(name) != name || strings.Contains(name, "..") {
		writeCodedError(w, http.StatusNotFound, "restored_archive_not_found", "Restored archive playback asset was not found.")
		return
	}
	s.serveRestoredPlaylist(w, r, "playlists/"+name)
}

func (s *Server) serveRestoredPlaylist(w http.ResponseWriter, r *http.Request, relative string) {
	if s.restoreCopies == nil {
		writeCodedError(w, http.StatusServiceUnavailable, "replica_restore_unavailable", "Local restored archive storage is unavailable.")
		return
	}
	body, err := s.restoreCopies.ReadPlaylist(r.Context(), r.PathValue("recordingID"), relative)
	if err != nil {
		writeCodedError(w, http.StatusNotFound, "restored_archive_not_found", "Restored archive playback asset was not found.")
		return
	}
	w.Header().Set("Content-Type", "application/vnd.apple.mpegurl")
	w.Header().Set("Cache-Control", "private, no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(body)
}

func (s *Server) restoredCopyObject(w http.ResponseWriter, r *http.Request) {
	if s.restoreCopies == nil {
		writeCodedError(w, http.StatusServiceUnavailable, "replica_restore_unavailable", "Local restored archive storage is unavailable.")
		return
	}
	name := r.PathValue("objectID")
	if !strings.HasSuffix(name, ".payload") {
		writeCodedError(w, http.StatusNotFound, "restored_archive_not_found", "Restored archive playback asset was not found.")
		return
	}
	objectID := strings.TrimSuffix(name, ".payload")
	reader, object, err := s.restoreCopies.OpenObject(r.Context(), r.PathValue("recordingID"), objectID)
	if err != nil {
		writeCodedError(w, http.StatusNotFound, "restored_archive_not_found", "Restored archive playback asset was not found.")
		return
	}
	defer reader.Close()
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Cache-Control", "private, no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("Accept-Ranges", "bytes")
	// OpenObject verified the complete payload. Seek on that same descriptor,
	// never reopen the path or verify only the requested slice.
	status, length := http.StatusOK, object.Size
	if ranges := r.Header.Values("Range"); len(ranges) != 0 && r.Header.Get("If-Range") == "" {
		offset, count, valid := parseSingleByteRange(ranges[0], object.Size)
		if len(ranges) != 1 || !valid {
			w.Header().Set("Content-Range", fmt.Sprintf("bytes */%d", object.Size))
			w.Header().Set("Content-Length", "0")
			w.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
			return
		}
		if _, err := reader.Seek(offset, io.SeekStart); err != nil {
			writeCodedError(w, http.StatusNotFound, "restored_archive_not_found", "Restored archive playback asset was not found.")
			return
		}
		status, length = http.StatusPartialContent, count
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", offset, offset+count-1, object.Size))
	}
	w.Header().Set("Content-Length", strconv.FormatInt(length, 10))
	w.WriteHeader(status)
	if r.Method != http.MethodHead {
		_, _ = io.CopyN(w, reader, length)
	}
}

func positiveRestoreEpoch(value string) bool {
	if value == "" || len(value) > 20 || strings.TrimSpace(value) != value {
		return false
	}
	epoch, err := strconv.ParseUint(value, 10, 64)
	return err == nil && epoch > 0 && strconv.FormatUint(epoch, 10) == value
}
