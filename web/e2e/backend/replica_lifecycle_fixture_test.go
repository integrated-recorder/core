package main

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/integrated-recorder/core/internal/acquire"
	"github.com/integrated-recorder/core/internal/archivecatalog"
	"github.com/integrated-recorder/core/internal/domain"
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

type finishingReplicaCapture struct {
	calls int
	first error
}

func (f *finishingReplicaCapture) Get(string) (*domain.Recording, error) {
	return &domain.Recording{State: domain.StateCompleted}, nil
}

func (f *finishingReplicaCapture) SealArchiveContext(context.Context, string) error {
	f.calls++
	if f.calls == 1 {
		return f.first
	}
	return nil
}

func TestReplicaCaptureSealRequiresWorkerExit(t *testing.T) {
	ticks := make(chan time.Time, 1)
	ticks <- time.Now()
	f := &finishingReplicaCapture{first: acquire.ErrLifecycleConflict}
	if err := waitForReplicaSeal(t.Context(), f, ticks); err != nil || f.calls != 2 {
		t.Fatalf("seal before worker exit: calls=%d err=%v", f.calls, err)
	}
	// A storage error must not become retryable even when joined with a conflict.
	f = &finishingReplicaCapture{first: errors.Join(acquire.ErrLifecycleConflict, errors.New("storage failed"))}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := waitForReplicaSeal(ctx, f, ticks); err != f.first || f.calls != 1 {
		t.Fatalf("storage error hidden: calls=%d err=%v", f.calls, err)
	}
	f = &finishingReplicaCapture{first: acquire.ErrLifecycleConflict}
	if err := waitForReplicaSeal(ctx, f, ticks); err != context.Canceled || f.calls != 1 {
		t.Fatalf("cancellation ignored: calls=%d err=%v", f.calls, err)
	}
}
