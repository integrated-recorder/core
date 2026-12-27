package storage

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"strings"
	"testing"
)

// Simulate a split mount with only one namespace backing the same files.
type splitArchive struct {
	PhysicalObjectStore
	private PhysicalObjectStore
}

func (s splitArchive) store(k string) PhysicalObjectStore {
	if strings.HasPrefix(k, providerProbePrefix) {
		return s.private
	}
	return s.PhysicalObjectStore
}
func (s splitArchive) Open(ctx context.Context, k string) (io.ReadCloser, PhysicalObjectInfo, error) {
	return s.store(k).Open(ctx, k)
}
func (s splitArchive) Put(ctx context.Context, k string, b io.Reader, size int64) (PhysicalObjectInfo, error) {
	return s.store(k).Put(ctx, k, b, size)
}
func (s splitArchive) Delete(ctx context.Context, k string) error { return s.store(k).Delete(ctx, k) }
func (s splitArchive) Stat(ctx context.Context, k string) (PhysicalObjectInfo, error) {
	return s.store(k).Stat(ctx, k)
}

func TestSharedArchiveProofRequiresBothLiveViewsAndPreservesObjects(t *testing.T) {
	const key = "recordings/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/recording.json"
	const marker = "recording-deletions/already-deleted.json"
	original := newMemoryPhysicalObjects()
	clone := newMemoryPhysicalObjects()
	for _, store := range []*memoryPhysicalObjects{original, clone} {
		store.replace(key, []byte("original"))
		store.replace(marker, []byte("deleted"))
	}
	for _, test := range []struct {
		name   string
		target PhysicalObjectStore
		accept bool
	}{
		{"same", original, true}, {"equal copy", clone, false}, {"different private tree", splitArchive{original, clone}, false}, {"different recording tree", splitArchive{clone, original}, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			err := VerifySharedArchive(t.Context(), original, test.target)
			if (err == nil) != test.accept {
				t.Fatalf("verification: %v", err)
			}
			for _, store := range []*memoryPhysicalObjects{original, clone} {
				if len(store.objects) != 2 || !bytes.Equal(store.get(key), []byte("original")) || !bytes.Equal(store.get(marker), []byte("deleted")) {
					t.Fatal("verification mutated existing data or left an object")
				}
			}
		})
	}
}

type overlayArchive struct {
	PhysicalObjectStore
	hide, replace string
}

func (s overlayArchive) List(ctx context.Context, prefix, cursor string, limit int) (PhysicalObjectPage, error) {
	page, err := s.PhysicalObjectStore.List(ctx, prefix, cursor, limit)
	for i, item := range page.Items {
		if item.Key == s.hide {
			page.Items = append(page.Items[:i], page.Items[i+1:]...)
			break
		}
	}
	return page, err
}

func (s overlayArchive) Stat(ctx context.Context, key string) (PhysicalObjectInfo, error) {
	info, err := s.PhysicalObjectStore.Stat(ctx, key)
	if key == s.replace {
		info.SHA256 = strings.Repeat("e", 64)
	}
	return info, err
}

func TestSharedArchiveRejectsMaskedOrDifferentIndexOnSharedRoot(t *testing.T) {
	objects := newMemoryPhysicalObjects()
	for _, key := range []string{"recordings/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/recording.json", "recording-deletions/original.json"} {
		objects.replace(key, []byte("original"))
		for _, overlay := range []overlayArchive{
			{PhysicalObjectStore: objects, hide: key},
			{PhysicalObjectStore: objects, replace: key},
		} {
			if VerifySharedArchive(t.Context(), objects, overlay) == nil || VerifySharedArchive(t.Context(), overlay, objects) == nil {
				t.Fatal("different index was adopted", key)
			}
			if !bytes.Equal(objects.get(key), []byte("original")) {
				t.Fatal("index was modified")
			}
		}
	}
}

func TestSharedArchiveRetryCleansOnlyIntactAbandonedChallenges(t *testing.T) {
	objects := newMemoryPhysicalObjects()
	value := append([]byte(adoptionMarker), make([]byte, 32)...)
	sum := sha256.Sum256(value)
	key := adoptionPrefix + hex.EncodeToString(sum[:])
	objects.replace(key, value)
	wrongName := adoptionPrefix + strings.Repeat("a", 64)
	objects.replace(wrongName, value)
	userValue := bytes.Repeat([]byte("x"), len(value))
	sum = sha256.Sum256(userValue)
	other := adoptionPrefix + hex.EncodeToString(sum[:])
	objects.replace(other, userValue)
	if err := VerifySharedArchive(t.Context(), objects, objects); err != nil {
		t.Fatal(err)
	}
	if len(objects.objects) != 2 || !bytes.Equal(objects.get(wrongName), value) || !bytes.Equal(objects.get(other), userValue) {
		t.Fatal("a non-challenge file changed or a previous challenge was not recovered")
	}
}
func TestSharedArchiveProofErrorsAreNotSuccess(t *testing.T) {
	for _, mode := range []string{"lost put response", "bad digest", "read-only", "cleanup", "cancel"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			o := newMemoryPhysicalObjects()
			switch mode {
			case "lost put response":
				o.failPutAfterCommit = true
			case "bad digest":
				o.wrongPutHash = true
			case "read-only":
				o.failPutBefore = true
			case "cleanup":
				o.failDeleteAfter = 1
			case "cancel":
				cancel()
			}
			if err := VerifySharedArchive(ctx, o, o); err == nil {
				t.Fatal("unexpected success")
			}
			if mode != "cleanup" && len(o.objects) != 0 {
				t.Fatal("challenge leaked")
			}
		})
	}
}
