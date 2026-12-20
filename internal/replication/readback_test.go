package replication

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"testing"

	"github.com/integrated-recorder/core/internal/lease"
)

func TestConfirmCiphertextReadbackRequiresTwoCompleteFailures(t *testing.T) {
	object := lease.EncryptedObject{CiphertextSize: "4", CiphertextSHA256: fmt.Sprintf("sha256:%x", sha256.Sum256([]byte("good")))}
	for _, tc := range []struct {
		name, second         string
		cancel               bool
		wantMatch, wantError bool
	}{
		{"replaced during scan", "good", false, true, false},
		{"confirmed damage", "bad!", false, false, false},
		{"truncated", "bad", false, false, true},
		{"canceled on final close", "bad!", true, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			count := 0
			match, err := ConfirmCiphertextReadback(ctx, object, func(offset, length int64) (io.ReadCloser, error) {
				count++
				if offset != 0 || length != 4 {
					t.Fatal("incorrect read range")
				}
				if count == 1 {
					return io.NopCloser(bytes.NewBufferString("bad!")), nil
				}
				if tc.cancel {
					return cancelOnClose{bytes.NewBufferString(tc.second), cancel}, nil
				}
				return io.NopCloser(bytes.NewBufferString(tc.second)), nil
			})
			if count != 2 || match != tc.wantMatch || (err != nil) != tc.wantError || tc.cancel && !errors.Is(err, context.Canceled) {
				t.Fatalf("match=%v count=%d error=%v", match, count, err)
			}
		})
	}
}

type cancelOnClose struct {
	io.Reader
	cancel context.CancelFunc
}

func (r cancelOnClose) Close() error { r.cancel(); return nil }
