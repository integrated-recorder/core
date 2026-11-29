// Package witnessservice serves nonce-bound freshness checkpoints backed
// directly by the existing atomic Global Identity and OwnerSubject stores.
// The service never signs caller-provided heads: each head is derived again
// from a fully validated durable history before a receipt is issued.
package witnessservice

import (
	"bytes"
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/integrated-recorder/core/internal/authority"
	"github.com/integrated-recorder/core/internal/discovery"
	"github.com/integrated-recorder/core/internal/globalidentity"
	"github.com/integrated-recorder/core/internal/identityprotocol"
	"github.com/integrated-recorder/core/internal/identitywitness"
)

const (
	maxIdentityHistoryBody = 4 << 20
	maxOwnerHistoryBody    = 16 << 20
	maxReceiptBody         = 16 << 10
	maxIdentityFreshness   = 5 * time.Minute
)

var (
	ErrInvalid           = errors.New("witness request is invalid")
	ErrNotFound          = errors.New("witnessed history was not found")
	ErrFrozen            = errors.New("witnessed history is frozen")
	ErrStale             = errors.New("witnessed history is stale")
	ErrBootstrapRequired = errors.New("identity must be enrolled from its verified genesis")
	ErrStateUnavailable  = errors.New("witness state is unavailable")
	identityIDPattern    = regexp.MustCompile(`^gi_[A-Za-z0-9_-]{22}$`)
	subjectIDPattern     = regexp.MustCompile(`^os_[A-Za-z0-9_-]{22}$`)
)

type Service struct {
	dataRoot    string
	private     ed25519.PrivateKey
	witnessID   string
	identities  *globalidentity.HistoryRegistry
	authorities *authority.Store
}

type acceptedResponse struct {
	Accepted bool   `json:"accepted"`
	Sequence string `json:"sequence"`
	HeadHash string `json:"head_hash"`
}

// Open opens the durable public-history stores used as the witness's source
// of truth. The private signing key is supplied by the deployment boundary;
// this package never reads, persists, logs, or returns private key material.
func Open(dataRoot string, privateKey ed25519.PrivateKey) (*Service, error) {
	if strings.TrimSpace(dataRoot) == "" || !filepath.IsAbs(dataRoot) || filepath.Clean(dataRoot) != dataRoot || len(privateKey) != ed25519.PrivateKeySize {
		return nil, ErrInvalid
	}
	// An Ed25519 private key is seed || public key. Public derives its witness
	// ID from the stored public half, while Sign uses the seed; reject a
	// mismatched pair now instead of serving receipts that cannot verify.
	derivedKey := ed25519.NewKeyFromSeed(privateKey[:ed25519.SeedSize])
	if !bytes.Equal(derivedKey, privateKey) {
		return nil, ErrInvalid
	}
	if err := os.MkdirAll(dataRoot, 0700); err != nil {
		return nil, ErrStateUnavailable
	}
	info, err := os.Lstat(dataRoot)
	if err != nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 || info.Mode().Perm()&0077 != 0 {
		return nil, ErrStateUnavailable
	}
	identityRoot := filepath.Join(dataRoot, "identity-history")
	ownerRoot := filepath.Join(dataRoot, "owner-history")
	identities, err := globalidentity.OpenHistoryRegistry(identityRoot)
	if err != nil {
		return nil, fmt.Errorf("%w: global identity history store", ErrStateUnavailable)
	}
	authorities, err := authority.Open(ownerRoot)
	if err != nil {
		return nil, fmt.Errorf("%w: OwnerSubject history store", ErrStateUnavailable)
	}
	witnessID, err := identitywitness.KeyID(privateKey.Public().(ed25519.PublicKey))
	if err != nil {
		return nil, ErrInvalid
	}
	service := &Service{
		dataRoot:    dataRoot,
		private:     append(ed25519.PrivateKey(nil), privateKey...),
		witnessID:   witnessID,
		identities:  identities,
		authorities: authorities,
	}
	if err := service.validateDurableState(time.Now().UTC()); err != nil {
		return nil, fmt.Errorf("%w: durable histories", ErrStateUnavailable)
	}
	return service, nil
}

// WitnessID is the public stable identifier derived from the configured key.
func (s *Service) WitnessID() string {
	if s == nil {
		return ""
	}
	return s.witnessID
}

// Handler exposes only signed-history publication and nonce-bound checkpoint
// reads. It has no CORS behavior and does not forward request details to logs.
func (s *Service) Handler() http.Handler {
	return http.HandlerFunc(s.serveHTTP)
}

func (s *Service) serveHTTP(w http.ResponseWriter, r *http.Request) {
	if s == nil || r == nil {
		writeError(w, http.StatusServiceUnavailable, "state_unavailable")
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	if r.URL.Path == "/v1/checkpoints/" || strings.HasPrefix(r.URL.Path, "/v1/checkpoints/") {
		s.serveCheckpoint(w, r)
		return
	}
	if strings.HasPrefix(r.URL.Path, "/v1/histories/") {
		s.serveHistory(w, r)
		return
	}
	http.NotFound(w, r)
}

func (s *Service) serveCheckpoint(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		writeError(w, http.StatusMethodNotAllowed, "method_not_allowed")
		return
	}
	parts := strings.Split(strings.TrimPrefix(r.URL.Path, "/v1/checkpoints/"), "/")
	if len(parts) != 2 {
		writeError(w, http.StatusBadRequest, "request_invalid")
		return
	}
	kind := identitywitness.SubjectKind(parts[0])
	identityID := parts[1]
	nonce := r.URL.Query().Get("nonce")
	now := time.Now().UTC().Truncate(time.Second)
	receipt, err := s.Checkpoint(kind, identityID, nonce, now)
	if err != nil {
		writeServiceError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, receipt, maxReceiptBody)
}

func (s *Service) serveHistory(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPut {
		w.Header().Set("Allow", http.MethodPut)
		writeError(w, http.StatusMethodNotAllowed, "method_not_allowed")
		return
	}
	parts := strings.Split(strings.TrimPrefix(r.URL.Path, "/v1/histories/"), "/")
	if len(parts) != 2 {
		writeError(w, http.StatusBadRequest, "request_invalid")
		return
	}
	kind := identitywitness.SubjectKind(parts[0])
	maxBytes := maxOwnerHistoryBody
	if kind == identitywitness.GlobalIdentity {
		maxBytes = maxIdentityHistoryBody
	} else if kind != identitywitness.OwnerSubject {
		writeError(w, http.StatusBadRequest, "request_invalid")
		return
	}
	body, err := readStrictBody(r, int64(maxBytes))
	if err != nil {
		writeError(w, http.StatusBadRequest, "request_invalid")
		return
	}
	var response acceptedResponse
	switch kind {
	case identitywitness.GlobalIdentity:
		var bundle globalidentity.HistoryBundle
		if decodeStrictJSON(body, &bundle) != nil || bundle.IdentityID != parts[1] {
			writeError(w, http.StatusBadRequest, "history_invalid")
			return
		}
		summary, publishErr := s.PublishIdentityHistory(bundle)
		if publishErr != nil {
			writeServiceError(w, publishErr)
			return
		}
		response = acceptedResponse{Accepted: true, Sequence: summary.Sequence, HeadHash: summary.HeadHash}
	case identitywitness.OwnerSubject:
		var bundle discovery.OwnerAuthorityHistoryBundle
		if decodeStrictJSON(body, &bundle) != nil || bundle.Subject != parts[1] {
			writeError(w, http.StatusBadRequest, "history_invalid")
			return
		}
		summary, publishErr := s.PublishOwnerAuthorityHistory(bundle, time.Now().UTC())
		if publishErr != nil {
			writeServiceError(w, publishErr)
			return
		}
		response = acceptedResponse{Accepted: true, Sequence: summary.Sequence, HeadHash: summary.HeadHash}
	}
	writeJSON(w, http.StatusOK, response, 1024)
}

// PublishIdentityHistory accepts a fully verified genesis to create the first
// witness record. Subsequent updates use HistoryRegistry.Import's atomic
// monotonic merge and fork-freeze behavior. Discovery is not consulted.
func (s *Service) PublishIdentityHistory(bundle globalidentity.HistoryBundle) (globalidentity.HistorySummary, error) {
	if s == nil || bundle.IdentityID == "" {
		return globalidentity.HistorySummary{}, ErrInvalid
	}
	summary, err := globalidentity.SummarizeHistoryBundle(bundle)
	if err != nil || summary.IdentityID != bundle.IdentityID {
		return globalidentity.HistorySummary{}, ErrInvalid
	}
	current, found, err := s.identities.Get(bundle.IdentityID)
	if err != nil {
		return globalidentity.HistorySummary{}, ErrStateUnavailable
	}
	if !found {
		if summary.Sequence != "0" || len(bundle.Events) != 1 || summary.Frozen || summary.ForkCount != 0 {
			return globalidentity.HistorySummary{}, ErrBootstrapRequired
		}
		if err := s.identities.Import(bundle); err != nil {
			return globalidentity.HistorySummary{}, classifyIdentityImport(err)
		}
	} else {
		currentSummary, currentErr := globalidentity.SummarizeHistoryBundle(current)
		if currentErr != nil {
			return globalidentity.HistorySummary{}, ErrFrozen
		}
		if currentSummary.Frozen {
			// A frozen identity can advance only through HistoryRegistry's
			// recovery-root-authenticated fork-resolution transition. Do not
			// preempt that verifier here; it checks the retained evidence and
			// rejects any ordinary successor or unauthorized resolution.
			if err := s.identities.Import(bundle); err != nil {
				return globalidentity.HistorySummary{}, classifyIdentityImport(err)
			}
		} else {
			if err := s.validateIdentityTransition(current, currentSummary, bundle, summary); err != nil {
				if errors.Is(err, ErrStale) {
					return globalidentity.HistorySummary{}, err
				}
				if importErr := s.identities.Import(bundle); errors.Is(importErr, globalidentity.ErrIdentityFork) {
					return globalidentity.HistorySummary{}, ErrFrozen
				}
				return globalidentity.HistorySummary{}, err
			}
			if err := s.identities.Import(bundle); err != nil {
				return globalidentity.HistorySummary{}, classifyIdentityImport(err)
			}
		}
	}
	stored, found, err := s.identities.Get(bundle.IdentityID)
	if err != nil || !found {
		return globalidentity.HistorySummary{}, ErrStateUnavailable
	}
	storedSummary, err := globalidentity.SummarizeHistoryBundle(stored)
	if err != nil || storedSummary.Frozen || storedSummary.Sequence != summary.Sequence || storedSummary.HeadHash != summary.HeadHash || storedSummary.ForkCount != summary.ForkCount {
		return globalidentity.HistorySummary{}, ErrFrozen
	}
	return storedSummary, nil
}

func (s *Service) validateIdentityTransition(current globalidentity.HistoryBundle, currentSummary globalidentity.HistorySummary, incoming globalidentity.HistoryBundle, incomingSummary globalidentity.HistorySummary) error {
	if incomingSummary.Frozen {
		return ErrFrozen
	}
	if incomingSummary.Sequence == currentSummary.Sequence && incomingSummary.HeadHash == currentSummary.HeadHash {
		return nil
	}
	if decimalLess(incomingSummary.Sequence, currentSummary.Sequence) {
		return ErrStale
	}
	prefix, err := identityHistoryPrefix(incoming, currentSummary.Sequence)
	if err != nil {
		return ErrStale
	}
	prefixSummary, err := globalidentity.SummarizeHistoryBundle(prefix)
	if err != nil {
		return ErrStale
	}
	if prefixSummary.HeadHash != currentSummary.HeadHash {
		return errors.New("history does not extend the witnessed head")
	}
	if len(current.Events) == 0 || len(incoming.Events) < len(current.Events) {
		return ErrStale
	}
	return nil
}

func classifyIdentityImport(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, globalidentity.ErrIdentityFork), errors.Is(err, globalidentity.ErrIdentityFrozen):
		return ErrFrozen
	case errors.Is(err, globalidentity.ErrHistoryStale):
		return ErrStale
	default:
		return ErrInvalid
	}
}

// PublishOwnerAuthorityHistory validates and merges OwnerSubject history only
// when its controlling Global Identity has already been enrolled and remains
// non-frozen in the witness's durable identity registry.
func (s *Service) PublishOwnerAuthorityHistory(bundle discovery.OwnerAuthorityHistoryBundle, now time.Time) (authority.AuthoritySnapshot, error) {
	if s == nil || now.IsZero() || bundle.Version != 1 || !subjectIDPattern.MatchString(bundle.Subject) || !identityIDPattern.MatchString(bundle.Identity) {
		return authority.AuthoritySnapshot{}, ErrInvalid
	}
	identityBundle, found, err := s.identities.Get(bundle.Identity)
	if err != nil || !found {
		return authority.AuthoritySnapshot{}, ErrNotFound
	}
	identitySummary, err := globalidentity.SummarizeHistoryBundle(identityBundle)
	if err != nil || identitySummary.Frozen {
		return authority.AuthoritySnapshot{}, ErrFrozen
	}
	currentIdentity, err := s.identities.AuthorityProjection(bundle.Identity)
	if err != nil || currentIdentity.Frozen || currentIdentity.HeadHash != identitySummary.HeadHash {
		return authority.AuthoritySnapshot{}, ErrFrozen
	}
	resolve := s.identityResolver(now)
	knownSubjects, err := s.authorities.List(resolve, now)
	if err != nil {
		return authority.AuthoritySnapshot{}, ErrStateUnavailable
	}
	knownSubject := false
	for _, existing := range knownSubjects {
		if existing.Subject.ID == bundle.Subject {
			knownSubject = true
			break
		}
	}
	if !knownSubject {
		if len(bundle.Events) != 1 || len(bundle.ForkEvents) != 0 {
			return authority.AuthoritySnapshot{}, ErrBootstrapRequired
		}
		first, parseErr := decodeOwnerEvent(bundle.Events[0])
		if parseErr != nil || first.Event.Operation != authority.AuthorityCreateSubject || first.Event.Sequence != "1" || first.Event.PreviousHash != "" {
			return authority.AuthoritySnapshot{}, ErrBootstrapRequired
		}
	}
	if _, err := s.preflightOwner(bundle, resolve, now); err != nil {
		if errors.Is(err, authority.ErrAuthorityFork) {
			// The authoritative importer persists the verified fork evidence.
			if importErr := s.authorities.ImportFederatedHistory(bundle, resolve, now); errors.Is(importErr, authority.ErrAuthorityFork) {
				return authority.AuthoritySnapshot{}, ErrFrozen
			} else if importErr != nil {
				return authority.AuthoritySnapshot{}, ErrStateUnavailable
			}
			return authority.AuthoritySnapshot{}, ErrInvalid
		}
		return authority.AuthoritySnapshot{}, ErrInvalid
	}
	if err := s.authorities.ImportFederatedHistory(bundle, resolve, now); err != nil {
		if errors.Is(err, authority.ErrAuthorityFork) {
			return authority.AuthoritySnapshot{}, ErrFrozen
		}
		return authority.AuthoritySnapshot{}, classifyAuthorityImport(err)
	}
	snapshot, err := s.authorities.Snapshot(bundle.Subject, resolve, now)
	if err != nil {
		return authority.AuthoritySnapshot{}, ErrStateUnavailable
	}
	if snapshot.Frozen || snapshot.ForkCount != 0 || snapshot.Subject.Controller.ID != bundle.Identity {
		return authority.AuthoritySnapshot{}, ErrFrozen
	}
	return snapshot, nil
}

// decodeOwnerEvent matches the federated history wire format used by the
// authoritative importer (JSON []byte signatures use standard base64). The
// import path performs canonical event and signature validation immediately
// afterward; this helper only inspects the enrollment boundary.
func decodeOwnerEvent(raw []byte) (authority.SignedAuthorityEvent, error) {
	var event authority.SignedAuthorityEvent
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if decoder.Decode(&event) != nil || decoder.Decode(&struct{}{}) != io.EOF || len(event.Signature) != ed25519.SignatureSize {
		return authority.SignedAuthorityEvent{}, ErrInvalid
	}
	return event, nil
}

func (s *Service) preflightOwner(bundle discovery.OwnerAuthorityHistoryBundle, resolve authority.AuthorityIdentityResolver, now time.Time) (authority.AuthoritySnapshot, error) {
	root, err := os.MkdirTemp("", "ir-witness-owner-validate-")
	if err != nil {
		return authority.AuthoritySnapshot{}, ErrStateUnavailable
	}
	defer os.RemoveAll(root)
	store, err := authority.Open(root)
	if err != nil {
		return authority.AuthoritySnapshot{}, err
	}
	if err := store.ImportFederatedHistory(bundle, resolve, now); err != nil {
		return authority.AuthoritySnapshot{}, err
	}
	return store.Snapshot(bundle.Subject, resolve, now)
}

func classifyAuthorityImport(err error) error {
	switch {
	case errors.Is(err, authority.ErrAuthorityStale):
		return ErrStale
	case errors.Is(err, authority.ErrAuthorityFork):
		return ErrFrozen
	default:
		return ErrInvalid
	}
}

func (s *Service) identityResolver(now time.Time) authority.AuthorityIdentityResolver {
	return func(identityID, headHash string, requestedAt time.Time) (authority.IdentityState, error) {
		if requestedAt.IsZero() || identityID == "" {
			return authority.IdentityState{}, authority.ErrStaleIdentity
		}
		current, err := s.identities.AuthorityProjection(identityID)
		if err != nil || current.Frozen {
			return authority.IdentityState{}, authority.ErrStaleIdentity
		}
		projection := current
		if headHash != "" && headHash != current.HeadHash {
			projection, err = s.identities.AuthorityProjectionAt(identityID, headHash)
			if err != nil {
				return authority.IdentityState{}, authority.ErrStaleIdentity
			}
		}
		derivedID, idErr := identityprotocol.IdentityID(projection.RootPublicKey)
		if idErr != nil || derivedID != identityID || projection.Frozen || projection.HeadHash == "" {
			return authority.IdentityState{}, authority.ErrStaleIdentity
		}
		keys := map[string]ed25519.PublicKey{"identity:" + identityID: append(ed25519.PublicKey(nil), projection.RootPublicKey...)}
		for _, node := range projection.ActiveNodes {
			nodeID, nodeErr := identityprotocol.NodeID(node.PublicKey)
			if nodeErr != nil || nodeID != node.NodeID {
				return authority.IdentityState{}, authority.ErrStaleIdentity
			}
			keys["node:"+node.NodeID] = append(ed25519.PublicKey(nil), node.PublicKey...)
		}
		verifiedAt := now
		if !requestedAt.Equal(now) {
			verifiedAt = requestedAt
		}
		return authority.IdentityState{
			IdentityID: identityID, HeadHash: projection.HeadHash,
			VerifiedAt: verifiedAt, FreshUntil: verifiedAt.Add(maxIdentityFreshness),
			Frozen: projection.Frozen, CurrentKeys: keys,
			RecoveryEncryptionPublicKey: append([]byte(nil), projection.RecoveryEncryptionPublicKey...),
		}, nil
	}
}

// Checkpoint derives its head from the existing durable stores on each read;
// there is no separately writable head database to fall out of sync.
func (s *Service) Checkpoint(kind identitywitness.SubjectKind, subjectID, nonce string, now time.Time) (identitywitness.Receipt, error) {
	if s == nil || now.IsZero() {
		return identitywitness.Receipt{}, ErrInvalid
	}
	var sequence, headHash string
	switch kind {
	case identitywitness.GlobalIdentity:
		if !identityIDPattern.MatchString(subjectID) {
			return identitywitness.Receipt{}, ErrInvalid
		}
		bundle, found, err := s.identities.Get(subjectID)
		if err != nil {
			return identitywitness.Receipt{}, ErrStateUnavailable
		}
		if !found {
			return identitywitness.Receipt{}, ErrNotFound
		}
		summary, err := globalidentity.SummarizeHistoryBundle(bundle)
		if err != nil {
			return identitywitness.Receipt{}, ErrStateUnavailable
		}
		if summary.Frozen {
			return identitywitness.Receipt{}, ErrFrozen
		}
		sequence, headHash = summary.Sequence, summary.HeadHash
	case identitywitness.OwnerSubject:
		if !subjectIDPattern.MatchString(subjectID) {
			return identitywitness.Receipt{}, ErrInvalid
		}
		subjects, err := s.authorities.List(s.identityResolver(now), now)
		if err != nil {
			return identitywitness.Receipt{}, ErrStateUnavailable
		}
		found := false
		for _, subject := range subjects {
			if subject.Subject.ID == subjectID {
				found = true
				break
			}
		}
		if !found {
			return identitywitness.Receipt{}, ErrNotFound
		}
		snapshot, err := s.authorities.Snapshot(subjectID, s.identityResolver(now), now)
		if err != nil {
			return identitywitness.Receipt{}, ErrStateUnavailable
		}
		if snapshot.Frozen || snapshot.ForkCount > 0 {
			return identitywitness.Receipt{}, ErrFrozen
		}
		current, err := s.identities.AuthorityProjection(snapshot.Subject.Controller.ID)
		if err != nil || current.Frozen {
			return identitywitness.Receipt{}, ErrFrozen
		}
		sequence, headHash = snapshot.Sequence, snapshot.HeadHash
	default:
		return identitywitness.Receipt{}, ErrInvalid
	}
	issued := now.UTC().Truncate(time.Second)
	checkpoint := identitywitness.Checkpoint{
		SubjectKind: kind, SubjectID: subjectID, Sequence: sequence, HeadHash: headHash,
		Nonce: nonce, IssuedAt: issued.Format(time.RFC3339), ExpiresAt: issued.Add(time.Minute).Format(time.RFC3339),
	}
	receipt, err := identitywitness.SignReceipt(checkpoint, s.private)
	if err != nil {
		return identitywitness.Receipt{}, ErrInvalid
	}
	return receipt, nil
}

func identityHistoryPrefix(bundle globalidentity.HistoryBundle, sequence string) (globalidentity.HistoryBundle, error) {
	count, err := parseSequence(sequence)
	if err != nil || count >= uint64(len(bundle.Events)) {
		return globalidentity.HistoryBundle{}, ErrInvalid
	}
	prefix := bundle
	prefix.Events = append([]globalidentity.HistoryEvent(nil), bundle.Events[:count+1]...)
	prefix.ForkEvidence = nil
	return prefix, nil
}

func parseSequence(value string) (uint64, error) {
	var result uint64
	if value == "" || len(value) > 20 || value[0] == '0' && value != "0" {
		return 0, ErrInvalid
	}
	for _, char := range value {
		if char < '0' || char > '9' {
			return 0, ErrInvalid
		}
		digit := uint64(char - '0')
		if result > (^uint64(0)-digit)/10 {
			return 0, ErrInvalid
		}
		result = result*10 + digit
	}
	return result, nil
}

func decimalLess(left, right string) bool {
	leftValue, leftErr := parseSequence(left)
	rightValue, rightErr := parseSequence(right)
	return leftErr == nil && rightErr == nil && leftValue < rightValue
}

func readStrictBody(r *http.Request, limit int64) ([]byte, error) {
	if r == nil || r.Body == nil || limit <= 0 || r.ContentLength > limit {
		return nil, ErrInvalid
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, limit+1))
	if err != nil || len(body) == 0 || int64(len(body)) > limit || !strictJSON(body) {
		return nil, ErrInvalid
	}
	return body, nil
}

func decodeStrictJSON(data []byte, target any) error {
	if !strictJSON(data) {
		return ErrInvalid
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if decoder.Decode(target) != nil || decoder.Decode(&struct{}{}) != io.EOF {
		return ErrInvalid
	}
	return nil
}

func strictJSON(data []byte) bool {
	if !utf8.Valid(data) {
		return false
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	var walk func(int) error
	walk = func(depth int) error {
		if depth > 64 {
			return ErrInvalid
		}
		token, err := decoder.Token()
		if err != nil {
			return err
		}
		delim, ok := token.(json.Delim)
		if !ok {
			return nil
		}
		switch delim {
		case '{':
			seen := map[string]struct{}{}
			for decoder.More() {
				keyToken, err := decoder.Token()
				if err != nil {
					return err
				}
				key, ok := keyToken.(string)
				if !ok {
					return ErrInvalid
				}
				if _, found := seen[key]; found {
					return ErrInvalid
				}
				seen[key] = struct{}{}
				if err := walk(depth + 1); err != nil {
					return err
				}
			}
			_, err = decoder.Token()
			return err
		case '[':
			for decoder.More() {
				if err := walk(depth + 1); err != nil {
					return err
				}
			}
			_, err = decoder.Token()
			return err
		default:
			return ErrInvalid
		}
	}
	if walk(0) != nil {
		return false
	}
	_, err := decoder.Token()
	return errors.Is(err, io.EOF)
}

func writeServiceError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, ErrInvalid), errors.Is(err, ErrBootstrapRequired):
		writeError(w, http.StatusBadRequest, "history_invalid")
	case errors.Is(err, ErrNotFound):
		writeError(w, http.StatusNotFound, "history_not_found")
	case errors.Is(err, ErrFrozen):
		writeError(w, http.StatusConflict, "history_frozen")
	case errors.Is(err, ErrStale):
		writeError(w, http.StatusConflict, "history_stale")
	default:
		writeError(w, http.StatusServiceUnavailable, "state_unavailable")
	}
}

type errorResponse struct {
	Error string `json:"error"`
}

func writeError(w http.ResponseWriter, status int, code string) {
	writeJSON(w, status, errorResponse{Error: code}, 1024)
}

func writeJSON(w http.ResponseWriter, status int, value any, max int) {
	encoded, err := json.Marshal(value)
	if err != nil || len(encoded) > max {
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_, _ = w.Write(encoded)
}

func (s *Service) validateDurableState(now time.Time) error {
	identities, err := s.identities.List()
	if err != nil {
		return fmt.Errorf("identity registry is invalid")
	}
	for _, item := range identities {
		if item.IdentityID == "" || item.Sequence == "" || item.HeadHash == "" {
			return ErrStateUnavailable
		}
	}
	if _, err := s.authorities.List(s.identityResolver(now), now); err != nil {
		return ErrStateUnavailable
	}
	return nil
}
