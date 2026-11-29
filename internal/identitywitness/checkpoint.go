// Package identitywitness defines the signed, nonce-bound checkpoint profile
// used to obtain freshness evidence from independently operated witnesses.
// It deliberately does not implement transport, persistence, or trust-root
// provisioning; callers must pin witness keys out of band.
package identitywitness

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"regexp"
	"sort"
	"strings"
	"time"
)

const (
	ProtocolVersion  = "ir.identity.witness.checkpoint/1"
	maxCheckpointTTL = 2 * time.Minute
	maxFutureSkew    = 30 * time.Second
	signDomain       = "IR/identity-witness-checkpoint/v1/sign\x00"
	keyDomain        = "IR/identity-witness-key/v1\x00"
)

type SubjectKind string

const (
	GlobalIdentity SubjectKind = "global_identity"
	OwnerSubject   SubjectKind = "owner_subject"
)

var (
	ErrInvalid            = errors.New("identity witness checkpoint is invalid")
	ErrTrustSet           = errors.New("identity witness trust set is invalid")
	ErrQuorum             = errors.New("identity witness quorum was not met")
	ErrConflict           = errors.New("identity witnesses returned conflicting checkpoints")
	ErrReplay             = errors.New("identity witness challenge does not match")
	ErrExpired            = errors.New("identity witness checkpoint is stale or expired")
	sequencePattern       = regexp.MustCompile(`^(0|[1-9][0-9]{0,19})$`)
	globalIdentityPattern = regexp.MustCompile(`^gi_[A-Za-z0-9_-]{22}$`)
	ownerSubjectPattern   = regexp.MustCompile(`^os_[A-Za-z0-9_-]{22}$`)
	headPattern           = regexp.MustCompile(`^sha256:[0-9a-f]{64}$`)
	witnessIDPattern      = regexp.MustCompile(`^iw_[A-Za-z0-9_-]{43}$`)
)

// Checkpoint is an assertion about the latest durable event head known to one
// witness. The nonce makes a returned assertion specific to a live query.
type Checkpoint struct {
	Protocol    string      `json:"protocol"`
	SubjectKind SubjectKind `json:"subject_kind"`
	SubjectID   string      `json:"subject_id"`
	Sequence    string      `json:"sequence"`
	HeadHash    string      `json:"head_hash"`
	Nonce       string      `json:"nonce"`
	IssuedAt    string      `json:"issued_at"`
	ExpiresAt   string      `json:"expires_at"`
	WitnessID   string      `json:"witness_id"`
}

// Receipt is a checkpoint and its witness signature. Signature is unpadded
// base64url Ed25519 over the domain-separated canonical checkpoint bytes.
type Receipt struct {
	Checkpoint Checkpoint `json:"checkpoint"`
	Signature  string     `json:"signature"`
}

// WitnessKey is an out-of-band trust anchor. ID must match the public key.
type WitnessKey struct {
	ID        string
	PublicKey ed25519.PublicKey
}

// TrustSet contains defensive copies of configured public keys and the
// minimum number of distinct witnesses required for acceptance.
type TrustSet struct {
	keys      map[string]ed25519.PublicKey
	threshold int
}

// KeyID derives the stable witness identifier from its Ed25519 public key.
func KeyID(publicKey ed25519.PublicKey) (string, error) {
	if len(publicKey) != ed25519.PublicKeySize {
		return "", ErrInvalid
	}
	digest := sha256.Sum256(append([]byte(keyDomain), publicKey...))
	return "iw_" + base64.RawURLEncoding.EncodeToString(digest[:]), nil
}

// NewTrustSet rejects duplicate keys/IDs and requires an explicit threshold.
// It does not claim that distinct keys have distinct operators or infrastructure.
func NewTrustSet(keys []WitnessKey, threshold int) (*TrustSet, error) {
	if len(keys) < 2 || len(keys) > 16 || threshold < 2 || threshold > len(keys) {
		return nil, ErrTrustSet
	}
	copyKeys := make(map[string]ed25519.PublicKey, len(keys))
	seenBytes := make(map[string]struct{}, len(keys))
	for _, key := range keys {
		if len(key.PublicKey) != ed25519.PublicKeySize || !witnessIDPattern.MatchString(key.ID) {
			return nil, ErrTrustSet
		}
		derived, err := KeyID(key.PublicKey)
		if err != nil || derived != key.ID {
			return nil, ErrTrustSet
		}
		if _, exists := copyKeys[key.ID]; exists {
			return nil, ErrTrustSet
		}
		fingerprint := string(key.PublicKey)
		if _, exists := seenBytes[fingerprint]; exists {
			return nil, ErrTrustSet
		}
		seenBytes[fingerprint] = struct{}{}
		copyKeys[key.ID] = append(ed25519.PublicKey(nil), key.PublicKey...)
	}
	return &TrustSet{keys: copyKeys, threshold: threshold}, nil
}

// NewNonce returns a cryptographically random 256-bit base64url challenge.
func NewNonce() (string, error) {
	var nonce [32]byte
	if _, err := io.ReadFull(rand.Reader, nonce[:]); err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(nonce[:]), nil
}

// SignReceipt creates a witness receipt whose validity interval is bounded by
// the protocol maximum. The witness service must separately enforce monotonic
// durable state before calling this function.
func SignReceipt(checkpoint Checkpoint, privateKey ed25519.PrivateKey) (Receipt, error) {
	if len(privateKey) != ed25519.PrivateKeySize {
		return Receipt{}, ErrInvalid
	}
	checkpoint.Protocol = ProtocolVersion
	keyID, err := KeyID(privateKey.Public().(ed25519.PublicKey))
	if err != nil {
		return Receipt{}, err
	}
	checkpoint.WitnessID = keyID
	if err := validateCheckpoint(checkpoint, time.Time{}, false); err != nil {
		return Receipt{}, err
	}
	canonical, err := CanonicalCheckpoint(checkpoint)
	if err != nil {
		return Receipt{}, err
	}
	signature := ed25519.Sign(privateKey, append([]byte(signDomain), canonical...))
	return Receipt{Checkpoint: checkpoint, Signature: base64.RawURLEncoding.EncodeToString(signature)}, nil
}

// VerifyQuorum verifies distinct pinned witness receipts for the exact
// expected subject, head, and challenge. Individual witness time windows may
// differ, but every signed authority statement must agree. Any valid
// conflicting checkpoint for the same subject and nonce freezes this lookup
// instead of selecting a winner. Returned checkpoint values are copied from
// verified wire data.
func VerifyQuorum(trust *TrustSet, receipts []Receipt, kind SubjectKind, subjectID, sequence, headHash, nonce string, now time.Time) (Checkpoint, error) {
	if trust == nil || len(trust.keys) < 2 || now.IsZero() || !validSubject(kind, subjectID) || !validSequence(sequence) || !headPattern.MatchString(headHash) || !validNonce(nonce) {
		return Checkpoint{}, ErrInvalid
	}
	seen := make(map[string]struct{}, len(receipts))
	var accepted *Checkpoint
	sawReplay := false
	for _, receipt := range receipts {
		checkpoint := receipt.Checkpoint
		publicKey, trusted := trust.keys[checkpoint.WitnessID]
		if !trusted {
			continue
		}
		if _, duplicate := seen[checkpoint.WitnessID]; duplicate {
			return Checkpoint{}, ErrQuorum
		}
		seen[checkpoint.WitnessID] = struct{}{}
		if err := validateCheckpoint(checkpoint, now, true); err != nil {
			if errors.Is(err, ErrExpired) {
				return Checkpoint{}, err
			}
			continue
		}
		signature, err := base64.RawURLEncoding.DecodeString(receipt.Signature)
		if err != nil || len(signature) != ed25519.SignatureSize || base64.RawURLEncoding.EncodeToString(signature) != receipt.Signature {
			continue
		}
		canonical, err := CanonicalCheckpoint(checkpoint)
		if err != nil || !ed25519.Verify(publicKey, append([]byte(signDomain), canonical...), signature) {
			continue
		}
		if checkpoint.SubjectKind != kind || checkpoint.SubjectID != subjectID {
			continue
		}
		if checkpoint.Nonce != nonce {
			sawReplay = true
			continue
		}
		if checkpoint.Sequence != sequence || checkpoint.HeadHash != headHash {
			return Checkpoint{}, ErrConflict
		}
		if accepted == nil {
			copy := checkpoint
			accepted = &copy
		} else if !sameCheckpoint(*accepted, checkpoint) {
			return Checkpoint{}, ErrConflict
		}
	}
	if accepted == nil {
		if sawReplay {
			return Checkpoint{}, ErrReplay
		}
		return Checkpoint{}, ErrQuorum
	}
	// Duplicate IDs were rejected above; count signatures which actually
	// verified and matched the common checkpoint, not merely configured IDs.
	matching := 0
	for _, receipt := range receipts {
		checkpoint := receipt.Checkpoint
		publicKey, ok := trust.keys[checkpoint.WitnessID]
		if !ok || !sameCheckpoint(*accepted, checkpoint) {
			continue
		}
		signature, err := base64.RawURLEncoding.DecodeString(receipt.Signature)
		canonical, canonicalErr := CanonicalCheckpoint(checkpoint)
		if err == nil && canonicalErr == nil && len(signature) == ed25519.SignatureSize && ed25519.Verify(publicKey, append([]byte(signDomain), canonical...), signature) {
			matching++
		}
	}
	if matching < trust.threshold {
		if sawReplay {
			return Checkpoint{}, ErrReplay
		}
		return Checkpoint{}, ErrQuorum
	}
	return *accepted, nil
}

// CanonicalCheckpoint returns the stable RFC 8785-compatible JSON bytes that
// are signed by witnesses. The profile contains only ASCII strings and has no
// numeric or extension fields, so sorted string-field encoding is unambiguous.
func CanonicalCheckpoint(checkpoint Checkpoint) ([]byte, error) {
	if err := validateCheckpoint(checkpoint, time.Time{}, false); err != nil {
		return nil, err
	}
	fields := map[string]string{
		"expires_at":   checkpoint.ExpiresAt,
		"head_hash":    checkpoint.HeadHash,
		"issued_at":    checkpoint.IssuedAt,
		"nonce":        checkpoint.Nonce,
		"protocol":     checkpoint.Protocol,
		"sequence":     checkpoint.Sequence,
		"subject_id":   checkpoint.SubjectID,
		"subject_kind": string(checkpoint.SubjectKind),
		"witness_id":   checkpoint.WitnessID,
	}
	keys := make([]string, 0, len(fields))
	for key := range fields {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	var out strings.Builder
	out.WriteByte('{')
	for i, key := range keys {
		if i != 0 {
			out.WriteByte(',')
		}
		encodedKey, _ := json.Marshal(key)
		encodedValue, _ := json.Marshal(fields[key])
		out.Write(encodedKey)
		out.WriteByte(':')
		out.Write(encodedValue)
	}
	out.WriteByte('}')
	return []byte(out.String()), nil
}

func validateCheckpoint(checkpoint Checkpoint, now time.Time, checkFreshness bool) error {
	if checkpoint.Protocol != ProtocolVersion || !validSubject(checkpoint.SubjectKind, checkpoint.SubjectID) || !validSequence(checkpoint.Sequence) || !headPattern.MatchString(checkpoint.HeadHash) || !validNonce(checkpoint.Nonce) || !witnessIDPattern.MatchString(checkpoint.WitnessID) {
		return ErrInvalid
	}
	issued, err := parseCanonicalTime(checkpoint.IssuedAt)
	if err != nil {
		return ErrInvalid
	}
	expires, err := parseCanonicalTime(checkpoint.ExpiresAt)
	if err != nil || !expires.After(issued) || expires.Sub(issued) > maxCheckpointTTL {
		return ErrInvalid
	}
	if checkFreshness {
		if now.Before(issued.Add(-maxFutureSkew)) || !now.Before(expires) {
			return ErrExpired
		}
	}
	return nil
}

func validSequence(value string) bool {
	if !sequencePattern.MatchString(value) {
		return false
	}
	const maxUint64 = "18446744073709551615"
	return len(value) < len(maxUint64) || len(value) == len(maxUint64) && value <= maxUint64
}

func parseCanonicalTime(value string) (time.Time, error) {
	parsed, err := time.Parse(time.RFC3339, value)
	if err != nil || parsed.Location() != time.UTC || parsed.Nanosecond() != 0 || parsed.Format(time.RFC3339) != value || !strings.HasSuffix(value, "Z") {
		return time.Time{}, ErrInvalid
	}
	return parsed, nil
}

func validSubject(kind SubjectKind, subjectID string) bool {
	switch kind {
	case GlobalIdentity:
		return globalIdentityPattern.MatchString(subjectID)
	case OwnerSubject:
		return ownerSubjectPattern.MatchString(subjectID)
	default:
		return false
	}
}

func validNonce(value string) bool {
	decoded, err := base64.RawURLEncoding.DecodeString(value)
	return err == nil && len(decoded) == 32 && base64.RawURLEncoding.EncodeToString(decoded) == value
}

func sameCheckpoint(a, b Checkpoint) bool {
	// Each independent witness has its own clock and key identity. Agreement
	// is therefore defined over the nonce-bound authority statement, while
	// every receipt's individual validity window is checked separately.
	return a.Protocol == b.Protocol && a.SubjectKind == b.SubjectKind && a.SubjectID == b.SubjectID && a.Sequence == b.Sequence && a.HeadHash == b.HeadHash && a.Nonce == b.Nonce
}

// ValidateWireJSON strictly rejects unknown fields, duplicate properties,
// and trailing values before decoding a receipt.
func ValidateWireJSON(data []byte) (Receipt, error) {
	if len(data) == 0 || len(data) > 16<<10 {
		return Receipt{}, ErrInvalid
	}
	if err := rejectDuplicateJSONKeys(data); err != nil {
		return Receipt{}, ErrInvalid
	}
	var receipt Receipt
	decoder := json.NewDecoder(strings.NewReader(string(data)))
	decoder.DisallowUnknownFields()
	if decoder.Decode(&receipt) != nil || decoder.Decode(&struct{}{}) != io.EOF {
		return Receipt{}, ErrInvalid
	}
	if _, err := CanonicalCheckpoint(receipt.Checkpoint); err != nil {
		return Receipt{}, err
	}
	return receipt, nil
}

func rejectDuplicateJSONKeys(data []byte) error {
	decoder := json.NewDecoder(strings.NewReader(string(data)))
	decoder.UseNumber()
	var parse func() error
	parse = func() error {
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
				if err := parse(); err != nil {
					return err
				}
			}
			_, err = decoder.Token()
			return err
		case '[':
			for decoder.More() {
				if err := parse(); err != nil {
					return err
				}
			}
			_, err = decoder.Token()
			return err
		default:
			return ErrInvalid
		}
	}
	if err := parse(); err != nil {
		return err
	}
	if _, err := decoder.Token(); !errors.Is(err, io.EOF) {
		return fmt.Errorf("%w: trailing JSON", ErrInvalid)
	}
	return nil
}

// DecodeNonce validates and returns the raw 32-byte challenge value.
func DecodeNonce(value string) ([]byte, error) {
	decoded, err := base64.RawURLEncoding.DecodeString(value)
	if err != nil || len(decoded) != 32 || base64.RawURLEncoding.EncodeToString(decoded) != value {
		return nil, ErrInvalid
	}
	return decoded, nil
}

// Digest formats a checkpoint hash from canonical event/history bytes.
func Digest(canonical []byte) string {
	digest := sha256.Sum256(canonical)
	return "sha256:" + hex.EncodeToString(digest[:])
}
