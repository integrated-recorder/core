package identitywitness

import (
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"regexp"
	"time"

	"github.com/integrated-recorder/core/internal/identityprotocol"
)

const (
	LegacyTransitionVersion = "ir.identity.witness.legacy-transition/1"
	legacyTransitionDomain  = "IR/identity-witness-legacy-transition/v1/sign\x00"
)

var (
	errLegacyTransition = errors.New("identity witness legacy transition is invalid")
	legacyDigestPattern = regexp.MustCompile(`^sha256:[0-9a-f]{64}$`)
)

// LegacyTransition is an offline recovery-root assertion that an operator
// explicitly approved one exact pre-witness history head as the initial
// checkpoint. It proves control of the recovery root, not that no later
// unwitnessed event ever existed. Witnesses establish freshness only after
// this approved anchor.
type LegacyTransition struct {
	Version     string      `json:"transition_version"`
	SubjectKind SubjectKind `json:"subject_kind"`
	SubjectID   string      `json:"subject_id"`
	Sequence    string      `json:"sequence"`
	HeadHash    string      `json:"head_hash"`
	HistoryHash string      `json:"history_sha256"`
	IssuedAt    string      `json:"issued_at"`
	Signature   string      `json:"signature"`
}

type legacyTransitionPayload struct {
	Version     string      `json:"transition_version"`
	SubjectKind SubjectKind `json:"subject_kind"`
	SubjectID   string      `json:"subject_id"`
	Sequence    string      `json:"sequence"`
	HeadHash    string      `json:"head_hash"`
	HistoryHash string      `json:"history_sha256"`
	IssuedAt    string      `json:"issued_at"`
}

// LegacyHistoryDigest computes the domain-neutral digest of a history JSON
// document after the same strict canonicalization profile used for identity
// signatures. The caller must pass the exact exported history bundle.
func LegacyHistoryDigest(document []byte) (string, error) {
	canonical, err := identityprotocol.Canonicalize(document)
	if err != nil {
		return "", errLegacyTransition
	}
	digest := sha256.Sum256(canonical)
	return "sha256:" + hex.EncodeToString(digest[:]), nil
}

// SignLegacyTransition creates an offline recovery-root signature for one
// exact history head. The caller must not send the private key to a witness.
func SignLegacyTransition(kind SubjectKind, subjectID, sequence, headHash, historyHash string, issuedAt time.Time, recoveryKey ed25519.PrivateKey) (LegacyTransition, error) {
	transition := LegacyTransition{
		Version: LegacyTransitionVersion, SubjectKind: kind, SubjectID: subjectID,
		Sequence: sequence, HeadHash: headHash, HistoryHash: historyHash,
		IssuedAt: issuedAt.UTC().Truncate(time.Second).Format(time.RFC3339),
	}
	if len(recoveryKey) != ed25519.PrivateKeySize {
		return LegacyTransition{}, errLegacyTransition
	}
	canonical, err := canonicalLegacyTransition(transition)
	if err != nil {
		return LegacyTransition{}, err
	}
	transition.Signature = base64.RawURLEncoding.EncodeToString(ed25519.Sign(recoveryKey, append([]byte(legacyTransitionDomain), canonical...)))
	return transition, nil
}

// VerifyLegacyTransition validates the signed claim against the recovery root
// already committed by the identity genesis event.
func VerifyLegacyTransition(transition LegacyTransition, recoveryRoot ed25519.PublicKey) error {
	if len(recoveryRoot) != ed25519.PublicKeySize {
		return errLegacyTransition
	}
	canonical, err := canonicalLegacyTransition(transition)
	if err != nil {
		return err
	}
	signature, err := base64.RawURLEncoding.DecodeString(transition.Signature)
	if err != nil || len(signature) != ed25519.SignatureSize || base64.RawURLEncoding.EncodeToString(signature) != transition.Signature || !ed25519.Verify(recoveryRoot, append([]byte(legacyTransitionDomain), canonical...), signature) {
		return errLegacyTransition
	}
	return nil
}

func canonicalLegacyTransition(transition LegacyTransition) ([]byte, error) {
	if transition.Version != LegacyTransitionVersion || !validSubject(transition.SubjectKind, transition.SubjectID) ||
		!validSequence(transition.Sequence) || !headPattern.MatchString(transition.HeadHash) || !legacyDigestPattern.MatchString(transition.HistoryHash) {
		return nil, errLegacyTransition
	}
	issuedAt, err := time.Parse(time.RFC3339, transition.IssuedAt)
	if err != nil || issuedAt.Location() != time.UTC || issuedAt.UTC().Format(time.RFC3339) != transition.IssuedAt {
		return nil, errLegacyTransition
	}
	payload := legacyTransitionPayload{
		Version: transition.Version, SubjectKind: transition.SubjectKind,
		SubjectID: transition.SubjectID, Sequence: transition.Sequence,
		HeadHash: transition.HeadHash, HistoryHash: transition.HistoryHash,
		IssuedAt: transition.IssuedAt,
	}
	encoded, err := json.Marshal(payload)
	if err != nil {
		return nil, errLegacyTransition
	}
	canonical, err := identityprotocol.Canonicalize(encoded)
	if err != nil {
		return nil, errLegacyTransition
	}
	return canonical, nil
}
