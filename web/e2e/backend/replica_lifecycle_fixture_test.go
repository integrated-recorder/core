package main

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/integrated-recorder/core/internal/archivecatalog"
	"github.com/integrated-recorder/core/internal/storage"
)

func TestReplicaSourceCapture(t *testing.T) {
	root := t.TempDir()
	store, err := storage.New(filepath.Join(root, "recordings"))
	if err != nil {
		t.Fatal(err)
	}
	catalog, err := archivecatalog.Open(filepath.Join(root, "catalog"))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_, snapshot, err := captureReplicaSource(ctx, store, catalog)
	if err != nil {
		t.Fatal(err)
	}
	head, err := catalog.Head(ctx, snapshot.Content.ArchiveID)
	if err != nil || head.SnapshotID != snapshot.SnapshotID || snapshot.Content.ArchiveID == e2eCrossArchiveID {
		t.Fatal("expected durable captured snapshot", err)
	}
}
