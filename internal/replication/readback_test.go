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

func TestCiphertextReadbackResumesOnlyCommittedRanges(t *testing.T) {
	data := make([]byte, MaxCiphertextChunkBytes+3)
	object := lease.EncryptedObject{ObjectID: "first", CiphertextSize: fmt.Sprint(len(data)), CiphertextSHA256: fmt.Sprintf("sha256:%x", sha256.Sum256(data))}
	for _, change := range []bool{false, true} {
		var scan CiphertextReadback
		ok, err := scan.Confirm(t.Context(), object, func(offset, length int64) (io.ReadCloser, error) {
			if offset != 0 {
				return io.NopCloser(bytes.NewBufferString("xx")), nil
			}
			return io.NopCloser(bytes.NewReader(data[:length])), nil
		})
		if ok || err == nil {
			t.Fatal("short read was conclusive")
		}
		target := object
		want := MaxCiphertextChunkBytes
		if change {
			target.ObjectID = "second"
			want = 0
		}
		ok, err = scan.Confirm(t.Context(), target, func(offset, length int64) (io.ReadCloser, error) {
			if offset != want {
				t.Fatalf("changed=%t offset=%d want=%d", change, offset, want)
			}
			want += length
			return io.NopCloser(bytes.NewReader(data[offset : offset+length])), nil
		})
		if !ok || err != nil || want != int64(len(data)) || scan.digest != nil {
			t.Fatalf("resume: %v %v", ok, err)
		}
	}
}

func TestCiphertextReadbackDoesNotCarryMismatchAcrossRetries(t *testing.T) {
	var scan CiphertextReadback
	object := lease.EncryptedObject{CiphertextSize: "4", CiphertextSHA256: fmt.Sprintf("sha256:%x", sha256.Sum256([]byte("good")))}
	for _, second := range []string{"x", "good"} {
		calls := 0
		ok, err := scan.Confirm(t.Context(), object, func(offset, length int64) (io.ReadCloser, error) {
			calls++
			if calls == 1 {
				return io.NopCloser(bytes.NewBufferString("bad!")), nil
			}
			return io.NopCloser(bytes.NewBufferString(second)), nil
		})
		if calls != 2 || ok != (second == "good") || (err != nil) != (second == "x") {
			t.Fatalf("calls=%d matched=%t err=%v", calls, ok, err)
		}
	}
}
