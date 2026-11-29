package witnessservice

import (
	"bytes"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"time"

	"github.com/integrated-recorder/core/internal/authority"
	"github.com/integrated-recorder/core/internal/discovery"
	"github.com/integrated-recorder/core/internal/globalidentity"
	"github.com/integrated-recorder/core/internal/identityprotocol"
	"github.com/integrated-recorder/core/internal/identitywitness"
)

const legacyApprovalSchema = "ir.identity.witness.legacy-approval/1"

var (
	legacyIdentitySubjectID = regexp.MustCompile(`^gi_[A-Za-z0-9_-]{22}$`)
	legacyOwnerSubjectID    = regexp.MustCompile(`^os_[A-Za-z0-9_-]{22}$`)
	legacyWitnessID         = regexp.MustCompile(`^iw_[A-Za-z0-9_-]{43}$`)
)

var ErrLegacyApproval = errors.New("legacy witness history approval is invalid")

type legacyApprovalRecord struct {
	Schema      string                           `json:"schema"`
	WitnessID   string                           `json:"witness_id"`
	SubjectKind identitywitness.SubjectKind      `json:"subject_kind"`
	SubjectID   string                           `json:"subject_id"`
	HistoryHash string                           `json:"history_sha256"`
	Transition  identitywitness.LegacyTransition `json:"transition"`
	ApprovedAt  string                           `json:"approved_at"`
	OperatorUID string                           `json:"operator_uid"`
	State       string                           `json:"state"`
}

// ApproveLegacyIdentityTransition is deliberately a local-call-only
// administrative boundary. It must be invoked only after an operator has
// reviewed the exact transition and bundle. It anchors this exact current
// history and makes no claim about unseen events before the anchor.
func (s *Service) ApproveLegacyIdentityTransition(bundle globalidentity.HistoryBundle, transition identitywitness.LegacyTransition, now time.Time) (globalidentity.HistorySummary, error) {
	if s == nil || now.IsZero() || transition.SubjectKind != identitywitness.GlobalIdentity || transition.SubjectID != bundle.IdentityID {
		return globalidentity.HistorySummary{}, ErrLegacyApproval
	}
	summary, err := globalidentity.SummarizeHistoryBundle(bundle)
	if err != nil || summary.IdentityID != bundle.IdentityID || summary.Frozen || summary.Sequence != transition.Sequence || summary.HeadHash != transition.HeadHash {
		return globalidentity.HistorySummary{}, ErrLegacyApproval
	}
	root, err := recoveryRoot(bundle)
	if err != nil || identitywitness.VerifyLegacyTransition(transition, root) != nil || transitionIssuedAfter(transition, now) {
		return globalidentity.HistorySummary{}, ErrLegacyApproval
	}
	digest, err := digestJSON(bundle)
	if err != nil || digest != transition.HistoryHash {
		return globalidentity.HistorySummary{}, ErrLegacyApproval
	}
	current, found, err := s.identities.Get(bundle.IdentityID)
	if err != nil {
		return globalidentity.HistorySummary{}, ErrStateUnavailable
	}
	if found {
		currentSummary, summarizeErr := globalidentity.SummarizeHistoryBundle(current)
		currentDigest, digestErr := digestJSON(current)
		if summarizeErr != nil || currentSummary.Frozen || currentSummary.Sequence != summary.Sequence || currentSummary.HeadHash != summary.HeadHash || currentSummary.ForkCount != summary.ForkCount || digestErr != nil || currentDigest != digest {
			return globalidentity.HistorySummary{}, ErrLegacyApproval
		}
	}
	record, err := s.beginLegacyApproval(transition, now, digest)
	if err != nil {
		return globalidentity.HistorySummary{}, err
	}
	if !found {
		if record.State == "committed" {
			return globalidentity.HistorySummary{}, ErrStateUnavailable
		}
		if err := s.identities.Import(bundle); err != nil {
			return globalidentity.HistorySummary{}, classifyIdentityImport(err)
		}
	}
	current, found, err = s.identities.Get(bundle.IdentityID)
	if err != nil || !found {
		return globalidentity.HistorySummary{}, ErrStateUnavailable
	}
	currentSummary, err := globalidentity.SummarizeHistoryBundle(current)
	if err != nil || currentSummary.Frozen || currentSummary.Sequence != summary.Sequence || currentSummary.HeadHash != summary.HeadHash || currentSummary.ForkCount != summary.ForkCount {
		return globalidentity.HistorySummary{}, ErrLegacyApproval
	}
	if err := s.finishLegacyApproval(record); err != nil {
		return globalidentity.HistorySummary{}, ErrStateUnavailable
	}
	return currentSummary, nil
}

// ApproveLegacyOwnerSubjectTransition is local-call-only and requires the
// controlling Global Identity to have been witnessed first. The recovery
// root bound by that identity signs the exact OwnerSubject bundle; operator
// approval establishes the witness's initial freshness anchor only.
func (s *Service) ApproveLegacyOwnerSubjectTransition(bundle discovery.OwnerAuthorityHistoryBundle, transition identitywitness.LegacyTransition, now time.Time) (authority.AuthoritySnapshot, error) {
	if s == nil || now.IsZero() || transition.SubjectKind != identitywitness.OwnerSubject || transition.SubjectID != bundle.Subject || bundle.Version != 1 || !identityIDPattern.MatchString(bundle.Identity) || !subjectIDPattern.MatchString(bundle.Subject) {
		return authority.AuthoritySnapshot{}, ErrLegacyApproval
	}
	identityBundle, found, err := s.identities.Get(bundle.Identity)
	if err != nil || !found {
		return authority.AuthoritySnapshot{}, ErrNotFound
	}
	identitySummary, err := globalidentity.SummarizeHistoryBundle(identityBundle)
	if err != nil || identitySummary.Frozen {
		return authority.AuthoritySnapshot{}, ErrFrozen
	}
	projection, err := s.identities.AuthorityProjection(bundle.Identity)
	if err != nil || projection.Frozen || projection.HeadHash != identitySummary.HeadHash {
		return authority.AuthoritySnapshot{}, ErrFrozen
	}
	root, err := recoveryRoot(identityBundle)
	if err != nil || identitywitness.VerifyLegacyTransition(transition, root) != nil || transitionIssuedAfter(transition, now) {
		return authority.AuthoritySnapshot{}, ErrLegacyApproval
	}
	digest, err := digestJSON(bundle)
	if err != nil || digest != transition.HistoryHash {
		return authority.AuthoritySnapshot{}, ErrLegacyApproval
	}
	resolve := s.identityResolver(now)
	snapshot, err := s.preflightOwner(bundle, resolve, now)
	if err != nil || snapshot.Frozen || snapshot.ForkCount != 0 || snapshot.Subject.ID != bundle.Subject || snapshot.Subject.Controller.ID != bundle.Identity || snapshot.Sequence != transition.Sequence || snapshot.HeadHash != transition.HeadHash {
		return authority.AuthoritySnapshot{}, ErrLegacyApproval
	}
	currentOwner, listErr := s.authorities.List(resolve, now)
	if listErr != nil {
		return authority.AuthoritySnapshot{}, ErrStateUnavailable
	}
	ownerFound := false
	for _, existing := range currentOwner {
		if existing.Subject.ID == bundle.Subject {
			ownerFound = true
			currentBundle, exportErr := s.authorities.ExportFederatedHistory(bundle.Subject, resolve, now)
			currentDigest, digestErr := digestJSON(currentBundle)
			if exportErr != nil || digestErr != nil || currentDigest != digest || existing.Sequence != snapshot.Sequence || existing.HeadHash != snapshot.HeadHash {
				return authority.AuthoritySnapshot{}, ErrLegacyApproval
			}
		}
	}
	record, err := s.beginLegacyApproval(transition, now, digest)
	if err != nil {
		return authority.AuthoritySnapshot{}, err
	}
	if !ownerFound && record.State == "committed" {
		return authority.AuthoritySnapshot{}, ErrStateUnavailable
	}
	if record.State == "committed" {
		current, exportErr := s.authorities.ExportFederatedHistory(bundle.Subject, resolve, now)
		currentDigest, digestErr := digestJSON(current)
		if exportErr != nil || digestErr != nil || currentDigest != digest {
			return authority.AuthoritySnapshot{}, ErrLegacyApproval
		}
		return snapshot, nil
	}
	if err := s.authorities.ImportFederatedHistory(bundle, resolve, now); err != nil {
		return authority.AuthoritySnapshot{}, classifyAuthorityImport(err)
	}
	current, err := s.authorities.ExportFederatedHistory(bundle.Subject, resolve, now)
	currentDigest, digestErr := digestJSON(current)
	if err != nil || digestErr != nil || currentDigest != digest {
		return authority.AuthoritySnapshot{}, ErrLegacyApproval
	}
	if err := s.finishLegacyApproval(record); err != nil {
		return authority.AuthoritySnapshot{}, ErrStateUnavailable
	}
	return snapshot, nil
}

func recoveryRoot(bundle globalidentity.HistoryBundle) (ed25519.PublicKey, error) {
	if bundle.Format != globalidentity.HistoryBundleVersion || bundle.IdentityID == "" || len(bundle.Events) == 0 {
		return nil, ErrLegacyApproval
	}
	canonical, err := base64.RawURLEncoding.DecodeString(bundle.Events[0].CanonicalEvent)
	if err != nil || base64.RawURLEncoding.EncodeToString(canonical) != bundle.Events[0].CanonicalEvent {
		return nil, ErrLegacyApproval
	}
	signature, err := base64.RawURLEncoding.DecodeString(bundle.Events[0].Signature)
	if err != nil || base64.RawURLEncoding.EncodeToString(signature) != bundle.Events[0].Signature {
		return nil, ErrLegacyApproval
	}
	event, err := identityprotocol.VerifyEvent(canonical, signature)
	if err != nil || event.Operation != "genesis" || event.Sequence != "0" || event.PreviousHash != nil || event.IdentityID != bundle.IdentityID {
		return nil, ErrLegacyApproval
	}
	derivedID, err := identityprotocol.IdentityID(event.SignerPublicKey)
	if err != nil || derivedID != bundle.IdentityID {
		return nil, ErrLegacyApproval
	}
	return append(ed25519.PublicKey(nil), event.SignerPublicKey...), nil
}

func digestJSON(value any) (string, error) {
	return DigestLegacyHistory(value)
}

// DigestLegacyHistory returns the canonical digest that recovery-root
// transition signing and the local approval command must use. OwnerSubject's
// transport envelope uses a numeric schema_version, which is represented as
// its fixed decimal string in the canonical digest profile because the
// identityprotocol canonicalizer intentionally forbids JSON numbers.
func DigestLegacyHistory(value any) (string, error) {
	var encoded []byte
	switch bundle := value.(type) {
	case globalidentity.HistoryBundle:
		var err error
		encoded, err = json.Marshal(bundle)
		if err != nil {
			return "", ErrLegacyApproval
		}
	case discovery.OwnerAuthorityHistoryBundle:
		events := bundle.Events
		if events == nil {
			events = []json.RawMessage{}
		}
		forkEvents := bundle.ForkEvents
		if forkEvents == nil {
			forkEvents = []json.RawMessage{}
		}
		canonicalEnvelope := struct {
			SchemaVersion string            `json:"schema_version"`
			Identity      string            `json:"identity_id"`
			Subject       string            `json:"subject_id"`
			Events        []json.RawMessage `json:"events"`
			ForkEvents    []json.RawMessage `json:"fork_events"`
		}{SchemaVersion: "1", Identity: bundle.Identity, Subject: bundle.Subject, Events: events, ForkEvents: forkEvents}
		var err error
		encoded, err = json.Marshal(canonicalEnvelope)
		if err != nil {
			return "", ErrLegacyApproval
		}
	default:
		return "", ErrLegacyApproval
	}
	return identitywitness.LegacyHistoryDigest(encoded)
}

func transitionIssuedAfter(transition identitywitness.LegacyTransition, now time.Time) bool {
	issued, err := time.Parse(time.RFC3339, transition.IssuedAt)
	return err != nil || issued.After(now.UTC())
}

func (s *Service) beginLegacyApproval(transition identitywitness.LegacyTransition, now time.Time, digest string) (legacyApprovalRecord, error) {
	dir := filepath.Join(s.dataRoot, "legacy-transition-approvals")
	if err := os.MkdirAll(dir, 0700); err != nil {
		return legacyApprovalRecord{}, ErrStateUnavailable
	}
	info, err := os.Lstat(dir)
	if err != nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 || info.Mode().Perm()&0077 != 0 {
		return legacyApprovalRecord{}, ErrStateUnavailable
	}
	path := filepath.Join(dir, string(transition.SubjectKind)+"-"+transition.SubjectID+".json")
	record := legacyApprovalRecord{Schema: legacyApprovalSchema, WitnessID: s.witnessID, SubjectKind: transition.SubjectKind, SubjectID: transition.SubjectID, HistoryHash: digest, Transition: transition, ApprovedAt: now.UTC().Format(time.RFC3339), OperatorUID: strconv.Itoa(os.Geteuid()), State: "pending"}
	if existing, err := readLegacyApproval(path); err == nil {
		if existing.Schema != legacyApprovalSchema || existing.WitnessID != record.WitnessID || existing.SubjectKind != record.SubjectKind || existing.SubjectID != record.SubjectID || existing.HistoryHash != digest || existing.Transition != transition {
			return legacyApprovalRecord{}, ErrLegacyApproval
		}
		return existing, nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return legacyApprovalRecord{}, ErrStateUnavailable
	}
	encoded, err := json.Marshal(record)
	if err != nil {
		return legacyApprovalRecord{}, ErrStateUnavailable
	}
	if err := atomicLegacyCreate(path, encoded); err != nil {
		if errors.Is(err, os.ErrExist) {
			return s.beginLegacyApproval(transition, now, digest)
		}
		return legacyApprovalRecord{}, ErrStateUnavailable
	}
	return record, nil
}

func (s *Service) finishLegacyApproval(record legacyApprovalRecord) error {
	path := filepath.Join(s.dataRoot, "legacy-transition-approvals", string(record.SubjectKind)+"-"+record.SubjectID+".json")
	current, err := readLegacyApproval(path)
	if err != nil || current.Schema != legacyApprovalSchema || current.WitnessID != record.WitnessID || current.SubjectKind != record.SubjectKind || current.SubjectID != record.SubjectID || current.HistoryHash != record.HistoryHash || current.Transition != record.Transition {
		return ErrStateUnavailable
	}
	current.State = "committed"
	encoded, err := json.Marshal(current)
	if err != nil {
		return ErrStateUnavailable
	}
	return atomicLegacyReplace(path, encoded)
}

func readLegacyApproval(path string) (legacyApprovalRecord, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return legacyApprovalRecord{}, err
	}
	if !info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0 || info.Size() > 64<<10 || info.Mode().Perm()&0077 != 0 {
		return legacyApprovalRecord{}, ErrStateUnavailable
	}
	encoded, err := os.ReadFile(path)
	if err != nil {
		return legacyApprovalRecord{}, ErrStateUnavailable
	}
	var record legacyApprovalRecord
	decoder := json.NewDecoder(bytes.NewReader(encoded))
	decoder.DisallowUnknownFields()
	if decoder.Decode(&record) != nil || decoder.Decode(&struct{}{}) != io.EOF {
		return legacyApprovalRecord{}, ErrStateUnavailable
	}
	approvedAt, timeErr := time.Parse(time.RFC3339, record.ApprovedAt)
	operatorUID, uidErr := strconv.ParseUint(record.OperatorUID, 10, 32)
	if record.Schema != legacyApprovalSchema ||
		!legacyWitnessID.MatchString(record.WitnessID) ||
		(record.SubjectKind != identitywitness.GlobalIdentity && record.SubjectKind != identitywitness.OwnerSubject) ||
		!validLegacyApprovalSubject(record.SubjectKind, record.SubjectID) ||
		record.HistoryHash != record.Transition.HistoryHash ||
		record.SubjectKind != record.Transition.SubjectKind || record.SubjectID != record.Transition.SubjectID ||
		(timeErr != nil || approvedAt.Location() != time.UTC || approvedAt.UTC().Format(time.RFC3339) != record.ApprovedAt) ||
		(uidErr != nil || strconv.FormatUint(operatorUID, 10) != record.OperatorUID) ||
		(record.State != "pending" && record.State != "committed") {
		return legacyApprovalRecord{}, ErrStateUnavailable
	}
	return record, nil
}

func validLegacyApprovalSubject(kind identitywitness.SubjectKind, subjectID string) bool {
	switch kind {
	case identitywitness.GlobalIdentity:
		return legacyIdentitySubjectID.MatchString(subjectID)
	case identitywitness.OwnerSubject:
		return legacyOwnerSubjectID.MatchString(subjectID)
	default:
		return false
	}
}

func atomicLegacyCreate(path string, encoded []byte) error {
	return atomicLegacyWrite(path, encoded, false)
}

func atomicLegacyReplace(path string, encoded []byte) error {
	return atomicLegacyWrite(path, encoded, true)
}

func atomicLegacyWrite(path string, encoded []byte, replace bool) (retErr error) {
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, ".legacy-transition-*.tmp")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer func() { _ = os.Remove(tmpName) }()
	if err := tmp.Chmod(0600); err != nil {
		_ = tmp.Close()
		return err
	}
	if _, err := tmp.Write(encoded); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if replace {
		if err := os.Rename(tmpName, path); err != nil {
			return err
		}
	} else {
		// Hard-link publication is atomic and cannot replace a conflicting approval.
		if err := os.Link(tmpName, path); err != nil {
			return err
		}
		if err := os.Remove(tmpName); err != nil {
			return err
		}
	}
	directory, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer directory.Close()
	if err := directory.Sync(); err != nil {
		return err
	}
	return nil
}
