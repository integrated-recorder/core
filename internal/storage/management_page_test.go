package storage

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/integrated-recorder/core/internal/domain"
)

func TestLoadManagementPageUsesBoundedV2RootCursor(t *testing.T) {
	backends := []struct {
		name  string
		store func(*testing.T) *Store
	}{
		{
			name: "local",
			store: func(t *testing.T) *Store {
				store, err := New(t.TempDir())
				if err != nil {
					t.Fatal(err)
				}
				return store
			},
		},
		{
			name: "object",
			store: func(t *testing.T) *Store {
				store, err := NewWithObjectStore(t.TempDir(), newMemoryPhysicalObjects())
				if err != nil {
					t.Fatal(err)
				}
				return store
			},
		},
	}
	for _, backend := range backends {
		t.Run(backend.name, func(t *testing.T) {
			store := backend.store(t)
			ids := []string{
				"0123456789abcdef0123456789abcdef",
				"1123456789abcdef0123456789abcdef",
				"2123456789abcdef0123456789abcdef",
			}
			for index, id := range ids {
				root := &domain.Recording{
					FormatVersion: ShardedArchiveFormatVersion,
					ID:            id,
					CreatedAt:     time.Unix(int64(index), 0).UTC(),
					Tracks: map[string]*domain.Track{
						"main": {ID: "main", MediaCount: 100_000, MediaHighWater: 100_000},
					},
					ShardedArchive: &domain.ShardedArchiveSummary{MediaCount: 100_000, PayloadBytes: 1},
				}
				if err := store.CreateShardedRecording(root); err != nil {
					t.Fatalf("create root %s: %v", id, err)
				}
			}

			first, err := store.LoadManagementPageContext(context.Background(), "", 2)
			if err != nil {
				t.Fatal(err)
			}
			if len(first.Items) != 2 || first.NextCursor != ids[1] {
				t.Fatalf("first page = (%d rows, cursor %q), want (2, %q)", len(first.Items), first.NextCursor, ids[1])
			}
			for index, row := range first.Items {
				if row.ID != ids[index] || row.SegmentCount() != 100_000 || len(row.Tracks["main"].Segments) != 0 {
					t.Fatalf("first page row %d is not bounded V2 summary: %#v", index, row)
				}
			}
			last, err := store.LoadManagementPageContext(context.Background(), first.NextCursor, 2)
			if err != nil {
				t.Fatal(err)
			}
			if len(last.Items) != 1 || last.Items[0].ID != ids[2] || last.NextCursor != "" {
				t.Fatalf("last page = %#v, want final ID %q and no cursor", last, ids[2])
			}
		})
	}
}

// BenchmarkConcurrentColdManagementIndex measures duplicated work when many
// callers request the management index immediately after a cache invalidation.
func BenchmarkConcurrentColdManagementIndex(b *testing.B) {
	const roots, callers = 10_000, 8
	root := b.TempDir()
	recordings := filepath.Join(root, "recordings")
	if err := os.Mkdir(recordings, 0700); err != nil {
		b.Fatal(err)
	}
	for i := 0; i < roots; i++ {
		if err := os.Mkdir(filepath.Join(recordings, fmt.Sprintf("%032x", i)), 0700); err != nil {
			b.Fatal(err)
		}
	}
	store, err := New(root)
	if err != nil {
		b.Fatal(err)
	}
	backend := store.StorageBackend.(*LocalFilesystemBackend)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		backend.managementRootsMu.Lock()
		backend.managementRootIDsReady = false
		backend.managementRootIDs = nil
		backend.managementRootsMu.Unlock()
		var wg sync.WaitGroup
		wg.Add(callers)
		for j := 0; j < callers; j++ {
			go func() {
				defer wg.Done()
				if err := backend.ensureManagementRootIDs(context.Background()); err != nil {
					b.Error(err)
				}
			}()
		}
		wg.Wait()
	}
}

func TestLoadManagementPageRejectsUnboundedRequest(t *testing.T) {
	store, err := New(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.LoadManagementPageContext(context.Background(), "", ManagementPageLimit+1); err == nil {
		t.Fatal("management page accepted limit above fixed page bound")
	}
	if _, err := store.LoadManagementPageContext(context.Background(), fmt.Sprintf("%032x", 1), ManagementPageLimit); err != nil {
		t.Fatalf("valid ID cursor rejected: %v", err)
	}
}

func TestConcurrentColdManagementIndexBuild(t *testing.T) {
	store, err := New(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	backend := store.StorageBackend.(*LocalFilesystemBackend)
	const callers = 16
	start := make(chan struct{})
	results := make(chan error, callers)
	for i := 0; i < callers; i++ {
		go func() {
			<-start
			results <- backend.ensureManagementRootIDs(context.Background())
		}()
	}
	close(start)
	for i := 0; i < callers; i++ {
		if err := <-results; err != nil {
			t.Fatal(err)
		}
	}
	backend.managementRootsMu.RLock()
	ready, count := backend.managementRootIDsReady, len(backend.managementRootIDs)
	backend.managementRootsMu.RUnlock()
	if !ready || count != 0 {
		t.Fatalf("cold index state = ready %v with %d IDs, want ready empty index", ready, count)
	}
}

func TestObjectManagementPageWarmCacheCopiesOnlyBoundedPage(t *testing.T) {
	const recordingCount = 10_025
	backend := &ObjectStoreArchiveBackend{
		objects:       newMemoryPhysicalObjects(),
		rootIDsLoaded: true,
		rootIDList:    make([]string, recordingCount),
	}
	for index := range backend.rootIDList {
		backend.rootIDList[index] = fmt.Sprintf("%032x", index+1)
	}
	var fullSnapshotCopied int
	backend.onRootIDSnapshotClone = func(copied int) { fullSnapshotCopied += copied }

	first, next, err := backend.managementRootIDsPageContext(context.Background(), "", ManagementPageLimit)
	if err != nil {
		t.Fatal(err)
	}
	if len(first) != ManagementPageLimit || next != backend.rootIDList[ManagementPageLimit-1] {
		t.Fatalf("first page len=%d next=%q", len(first), next)
	}
	if fullSnapshotCopied != 0 {
		t.Fatalf("warm page copied %d full-index IDs, want 0", fullSnapshotCopied)
	}

	second, _, err := backend.managementRootIDsPageContext(context.Background(), next, ManagementPageLimit)
	if err != nil {
		t.Fatal(err)
	}
	if len(second) != ManagementPageLimit || second[0] != backend.rootIDList[ManagementPageLimit] {
		t.Fatalf("second page did not continue from cursor: len=%d first=%q", len(second), second[0])
	}
	if fullSnapshotCopied != 0 {
		t.Fatalf("warm page traversal copied %d full-index IDs, want 0", fullSnapshotCopied)
	}
}

// The next generation must rebuild from its view of the archive, even if
// the previous one recorded private deltas before its first successful scan.
func TestInvalidationDropsEarlierRootChanges(t *testing.T) {
	const staleID = "4123456789abcdef0123456789abcdef"
	const actualID = "5123456789abcdef0123456789abcdef"
	ctx := context.Background()
	t.Run("local", func(t *testing.T) {
		root := t.TempDir()
		store, err := New(root)
		if err != nil {
			t.Fatal(err)
		}
		b := store.StorageBackend.(*LocalFilesystemBackend)
		b.noteManagementRoot(staleID, true)
		b.noteManagementRoot(actualID, false)
		if err := os.MkdirAll(filepath.Join(root, "recordings", actualID), 0700); err != nil {
			t.Fatal(err)
		}
		b.InvalidateManagementRootCache()
		ids, _, err := b.managementRootIDsPageContext(ctx, "", 5)
		if err != nil || len(ids) != 1 || ids[0] != actualID {
			t.Fatalf("new root snapshot %v, want only the current root, err=%v", ids, err)
		}
	})
	t.Run("object", func(t *testing.T) {
		objects := newMemoryPhysicalObjects()
		w, err := NewWithObjectStore(t.TempDir(), objects)
		if err != nil {
			t.Fatal(err)
		}
		b := &ObjectStoreArchiveBackend{objects: objects}
		b.noteRecordingRoot(staleID, true)
		b.noteRecordingRoot(actualID, false)
		if err := w.CreateRecording(stoppedRecording(actualID)); err != nil {
			t.Fatal(err)
		}
		b.InvalidateManagementRootCache()
		ids, err := b.recordingRootIDsSnapshotContext(ctx)
		if err != nil || len(ids) != 1 || ids[0] != actualID {
			t.Fatalf("new root snapshot %v, want only the current root, err=%v", ids, err)
		}
	})
}
