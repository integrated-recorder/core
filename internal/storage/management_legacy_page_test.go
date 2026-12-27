package storage

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/integrated-recorder/core/internal/domain"
)

func TestManagementFormatDistinguishesAbsentAndUnavailable(t *testing.T) {
	store, err := New(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	id := "3523456789abcdef0123456789abcdef"
	ctx := context.Background()
	if _, err := store.RecordingFormatVersion(ctx, id); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing recording in accessible storage: %v", err)
	}
	dir := store.recordingDir(id)
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	if _, err := store.RecordingFormatVersion(ctx, id); err == nil || errors.Is(err, ErrNotFound) {
		t.Fatalf("missing header was treated as a missing recording: %v", err)
	}
	if err := os.Rename(filepath.Dir(dir), filepath.Dir(dir)+".offline"); err != nil {
		t.Fatal(err)
	}
	if _, err := store.RecordingFormatVersion(ctx, id); err == nil || errors.Is(err, ErrNotFound) {
		t.Fatalf("missing archive was treated as a missing recording: %v", err)
	}
}

func TestManagementPageMixedLegacyAndShardedRoots(t *testing.T) {
	for _, backend := range []string{"local", "object"} {
		t.Run(backend, func(t *testing.T) {
			ctx := context.Background()
			root := t.TempDir()
			var store *Store
			var err error
			if backend == "local" {
				store, err = New(root)
			} else {
				store, err = NewWithObjectStore(root, newMemoryPhysicalObjects())
			}
			if err != nil {
				t.Fatal(err)
			}
			ids := []string{"0123456789abcdef0123456789abcdef", "1123456789abcdef0123456789abcdef", "2123456789abcdef0123456789abcdef"}
			now := time.Now().UTC()
			for i, id := range ids[:2] {
				legacy := &domain.Recording{FormatVersion: i, ID: id, Title: "legacy", State: domain.StateCompleted, CreatedAt: now, StartedAt: now, Tracks: map[string]*domain.Track{"main": {ID: "main", Segments: []domain.Segment{{ID: "segment", ArchiveOrdinal: 1}}}}}
				if err := store.CreateRecording(legacy); err != nil {
					t.Fatal(err)
				}
			}
			sharded := &domain.Recording{FormatVersion: ShardedArchiveFormatVersion, ID: ids[2], CreatedAt: now, Tracks: map[string]*domain.Track{"main": {ID: "main", MediaCount: 100000, MediaHighWater: 100000}}, ShardedArchive: &domain.ShardedArchiveSummary{MediaCount: 100000, PayloadBytes: 1}}
			if err := store.CreateShardedRecording(sharded); err != nil {
				t.Fatal(err)
			}
			read := func(id string) []byte {
				t.Helper()
				switch b := store.StorageBackend.(type) {
				case *LocalFilesystemBackend:
					data, err := os.ReadFile(filepath.Join(root, "recordings", id, "recording.json"))
					if err != nil {
						t.Fatal(err)
					}
					return data
				case *ObjectStoreArchiveBackend:
					data, _, err := b.readObject(ctx, recordingObjectKey(id, "recording.json"), maxRecordingJSONBytes)
					if err != nil {
						t.Fatal(err)
					}
					return data
				default:
					t.Fatalf("unexpected backend %T", b)
					return nil
				}
			}
			before := map[string][]byte{ids[0]: read(ids[0]), ids[1]: read(ids[1])}
			first, err := store.LoadManagementPageContext(ctx, "", 2)
			if err != nil || len(first.Items) != 2 || first.NextCursor != ids[1] {
				t.Fatalf("first page: %#v %v", first, err)
			}
			for i, row := range first.Items {
				if row.ID != ids[i] || row.FormatVersion != i || len(row.Tracks["main"].Segments) != 1 {
					t.Fatalf("legacy row %d: %#v", i, row)
				}
			}
			last, err := store.LoadManagementPageContext(ctx, first.NextCursor, 2)
			if err != nil || len(last.Items) != 1 || last.NextCursor != "" || last.Items[0].ID != ids[2] || len(last.Items[0].Tracks["main"].Segments) != 0 || last.Items[0].Tracks["main"].MediaCount != 100000 {
				t.Fatalf("last page: %#v %v", last, err)
			}
			for id, data := range before {
				if !bytes.Equal(data, read(id)) {
					t.Fatalf("legacy root %s changed", id)
				}
			}
		})
	}
}

func TestManagementPageRejectsUnsupportedAndCorruptRoots(t *testing.T) {
	for _, backend := range []string{"local", "object"} {
		for _, data := range []string{`{"format_version":99,"id":"0123456789abcdef0123456789abcdef"}`, `{"format_version":2,"id":`, `{"format_version":2,"id":"0123456789abcdef0123456789abcdef"}`} {
			t.Run(backend+"/"+data, func(t *testing.T) {
				ctx := context.Background()
				root := t.TempDir()
				var store *Store
				var err error
				if backend == "local" {
					store, err = New(root)
				} else {
					store, err = NewWithObjectStore(root, newMemoryPhysicalObjects())
				}
				if err != nil {
					t.Fatal(err)
				}
				id := "0123456789abcdef0123456789abcdef"
				rec := &domain.Recording{FormatVersion: 1, ID: id, State: domain.StateStopped, CreatedAt: time.Now().UTC()}
				if err := store.CreateRecording(rec); err != nil {
					t.Fatal(err)
				}
				switch b := store.StorageBackend.(type) {
				case *LocalFilesystemBackend:
					err = os.WriteFile(filepath.Join(root, "recordings", id, "recording.json"), []byte(data), 0600)
				case *ObjectStoreArchiveBackend:
					err = b.putBytes(ctx, recordingObjectKey(id, "recording.json"), []byte(data), int64(len(data)+1))
				}
				if err != nil {
					t.Fatal(err)
				}
				if _, err := store.LoadManagementPageContext(ctx, "", 1); err == nil {
					t.Fatal("invalid root accepted")
				}
			})
		}
	}
}

func TestManagementPageSkipsDisappearedRoot(t *testing.T) {
	for _, backend := range []string{"local", "object"} {
		t.Run(backend, func(t *testing.T) {
			root := t.TempDir()
			ctx := context.Background()
			var store *Store
			var err error
			if backend == "local" {
				store, err = New(root)
			} else {
				store, err = NewWithObjectStore(root, newMemoryPhysicalObjects())
			}
			if err != nil {
				t.Fatal(err)
			}
			id := "0123456789abcdef0123456789abcdef"
			if err := store.CreateRecording(&domain.Recording{FormatVersion: 1, ID: id, State: domain.StateStopped}); err != nil {
				t.Fatal(err)
			}
			if _, err := store.LoadManagementPageContext(ctx, "", 1); err != nil {
				t.Fatal(err)
			}
			// Simulate a root disappearing after enumeration, leaving a stale ID cache.
			switch b := store.StorageBackend.(type) {
			case *LocalFilesystemBackend:
				err = os.Remove(filepath.Join(root, "recordings", id, "recording.json"))
			case *ObjectStoreArchiveBackend:
				err = b.delete(ctx, recordingObjectKey(id, "recording.json"))
			}
			if err != nil {
				t.Fatal(err)
			}
			page, err := store.LoadManagementPageContext(ctx, "", 1)
			if err != nil || len(page.Items) != 0 {
				t.Fatalf("disappeared root: %#v %v", page, err)
			}
		})
	}
}
