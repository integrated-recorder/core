package replication

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"strconv"
	"strings"

	"github.com/integrated-recorder/core/internal/lease"
)

// ConfirmCiphertextReadback checks one object from an authenticated lease.
// Only (false, nil) establishes two complete mismatches. A failed, short,
// or canceled read cannot establish damage, even after a first mismatch.
func ConfirmCiphertextReadback(ctx context.Context, object lease.EncryptedObject, open func(offset, length int64) (io.ReadCloser, error)) (bool, error) {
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
	for attempt := 0; attempt < 2; attempt++ {
		hasher := sha256.New()
		for offset := int64(0); offset < size; {
			if err := ctx.Err(); err != nil {
				return false, err
			}
			length := int64(MaxCiphertextChunkBytes)
			if remaining := size - offset; remaining < length {
				length = remaining
			}
			reader, openErr := open(offset, length)
			if openErr != nil {
				return false, openErr
			}
			if reader == nil {
				return false, ErrObjectUnavailable
			}
			written, copyErr := io.CopyN(hasher, reader, length)
			closeErr := reader.Close()
			if copyErr != nil || closeErr != nil || written != length {
				return false, errors.New("replica object readback incomplete")
			}
			offset += length
		}
		if err := ctx.Err(); err != nil {
			return false, err
		}
		if bytes.Equal(hasher.Sum(nil), expectedDigest) {
			return true, nil
		}
	}
	return false, nil
}
