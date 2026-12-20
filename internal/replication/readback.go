package replication

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"hash"
	"io"
	"strconv"
	"strings"

	"github.com/integrated-recorder/core/internal/lease"
)

// ConfirmCiphertextReadback checks one object from an authenticated lease.
// Only (false, nil) establishes two complete mismatches. A failed, short,
// or canceled read cannot establish damage, even after a first mismatch.
func ConfirmCiphertextReadback(ctx context.Context, object lease.EncryptedObject, open func(offset, length int64) (io.ReadCloser, error)) (bool, error) {
	return new(CiphertextReadback).Confirm(ctx, object, open)
}

// CiphertextReadback checkpoints complete ranges in memory only. The caller
// must scope this state to a single lease revision and reauthorize each pass.
// The zero value starts an independent scan. Not safe for concurrent use.
type CiphertextReadback struct {
	object lease.EncryptedObject
	digest hash.Hash
	offset int64
}

// Confirm resumes an interrupted read. No partial range contributes to the
// digest, and neither a failed read nor an incomplete scan establishes damage.
func (scan *CiphertextReadback) Confirm(ctx context.Context, object lease.EncryptedObject, open func(offset, length int64) (io.ReadCloser, error)) (bool, error) {
	if scan == nil {
		return false, ErrInvalid
	}
	if object != scan.object {
		*scan = CiphertextReadback{object: object}
	}
	if ctx == nil || open == nil {
		return false, ErrInvalid
	}
	size, parseErr := strconv.ParseInt(object.CiphertextSize, 10, 64)
	if parseErr != nil || size <= 0 || size > lease.MaxCiphertextObjectBytes || !strings.HasPrefix(object.CiphertextSHA256, "sha256:") {
		return false, errors.New("replica object descriptor is invalid")
	}
	expectedDigest, decodeErr := hex.DecodeString(strings.TrimPrefix(object.CiphertextSHA256, "sha256:"))
	if decodeErr != nil || len(expectedDigest) != sha256.Size {
		return false, errors.New("replica object digest is invalid")
	}
	// A range scan can span an atomic replacement. Confirm the same
	// object twice, never two unrelated mismatches in separate scans.
	var buf []byte
	// A retry may resume a prefix but never inherits a mismatch verdict.
	// The confirming pass must read the whole object in this invocation.
	for attempt := 0; attempt < 2; attempt++ {
		if scan.digest == nil {
			scan.digest = sha256.New()
		}
		for scan.offset < size {
			if err := ctx.Err(); err != nil {
				return false, err
			}
			length := min(MaxCiphertextChunkBytes, size-scan.offset)
			reader, err := open(scan.offset, length)
			if err != nil {
				return false, err
			}
			if reader == nil {
				return false, ErrObjectUnavailable
			}
			if int64(cap(buf)) < length {
				buf = make([]byte, length)
			}
			_, readErr := io.ReadFull(reader, buf[:length])
			closeErr := reader.Close()
			if readErr != nil || closeErr != nil {
				return false, errors.New("replica object readback incomplete")
			}
			if err := ctx.Err(); err != nil {
				return false, err
			}
			scan.digest.Write(buf[:length])
			scan.offset += length
		}
		if err := ctx.Err(); err != nil {
			*scan = CiphertextReadback{}
			return false, err
		}
		if bytes.Equal(scan.digest.Sum(nil), expectedDigest) {
			*scan = CiphertextReadback{}
			return true, nil
		}
		scan.offset = 0
		scan.digest.Reset()
	}
	*scan = CiphertextReadback{}
	return false, nil
}
