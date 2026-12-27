package storageprocess

import (
	"bytes"
	"context"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/integrated-recorder/core/internal/domain"
	"github.com/integrated-recorder/core/internal/storage"
)

// TestNFSAdoptionWriteFixture creates a second archive through the active
// provider and reopens it after restart and reverse adoption on the CI runner.
func TestNFSAdoptionWriteFixture(t *testing.T) {
	action := os.Getenv("IR_DOCKER_ARCHIVE_FIXTURE_ACTION")
	if action == "" {
		t.Skip("requires the isolated NFS adoption container")
	}
	if action != "create" && action != "verify" {
		t.Fatal("invalid fixture action")
	}
	dataDir := os.Getenv("IR_DOCKER_ARCHIVE_FIXTURE_DATA_DIR")
	setID := os.Getenv("IR_DOCKER_ARCHIVE_FIXTURE_SET_ID")
	if dataDir != "/data" || setID == "" {
		t.Fatal("requires the active provider set and /data")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	store, provider, err := OpenStore(ctx, dataDir, filepath.Join(dataDir, "runtime", "storage-providers"), setID)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := provider.Close(); err != nil {
			t.Error(err)
		}
	}()

	const id = "a51c1a50b20040008000000000000002"
	const relative = "tracks/main/objects/nfs-adoption-write.m4s"
	payload := []byte("NFS adoption new recording payload")
	if action == "create" {
		now := time.Date(2026, 10, 20, 12, 0, 0, 0, time.UTC)
		header := &domain.Recording{
			FormatVersion:  storage.ShardedArchiveFormatVersion,
			ShardedArchive: &domain.ShardedArchiveSummary{},
			ID:             id, SourceSessionID: "session-bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
			Title: "NFS adoption write fixture", AdapterID: "fixture",
			State: domain.StateStopped, CreatedAt: now, StartedAt: now,
			Tracks: map[string]*domain.Track{"main": {ID: "main", NextArchiveOrdinal: 1, LivePresentation: &domain.LivePresentationState{NextOrdinal: 1}}},
		}
		if err := store.CreateShardedRecordingWithSidecar(header, "archive/acquisition/context", "nfs-adoption-write"); err != nil {
			t.Fatal(err)
		}
		if _, err := store.SavePayloadExact(id, relative, bytes.NewReader(payload), int64(len(payload)), int64(len(payload))); err != nil {
			t.Fatal(err)
		}
		if err := store.SaveSidecar(id, relative, "nfs-adoption-write"); err != nil {
			t.Fatal(err)
		}
	}
	header, err := store.LoadRecordingHeader(ctx, id)
	if err != nil || header.Title != "NFS adoption write fixture" {
		t.Fatalf("new recording header: %v", err)
	}
	var sidecar string
	if err := store.LoadSidecar(id, relative, 1024, &sidecar); err != nil || sidecar != "nfs-adoption-write" {
		t.Fatalf("new recording sidecar: %v", err)
	}
	reader, err := store.OpenPayloadReader(id, relative)
	if err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(reader)
	closeErr := reader.Close()
	if err != nil || closeErr != nil || !bytes.Equal(got, payload) {
		t.Fatalf("new recording payload changed: read=%v close=%v", err, closeErr)
	}
}
