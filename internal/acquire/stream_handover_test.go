//go:build linux || darwin

package acquire

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/integrated-recorder/core/internal/adapterproto"
	"github.com/integrated-recorder/core/internal/domain"
	"github.com/integrated-recorder/core/internal/storage"
)

// A and B have no common memory or producer handle other than what is
// transferred through the private socket. Repeat on C and prove that B can
// terminate without closing A's original, non-reopenable upstream session.
func TestNativeRepeatedHandoverAndAbort(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 18*time.Second)
	defer cancel()
	store, owners, root := newHandoverStores(t)
	feed := make(chan []byte)
	var opens atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		opens.Add(1)
		w.Header().Set("Content-Type", "application/octet-stream")
		w.(http.Flusher).Flush()
		for {
			select {
			case data, ok := <-feed:
				if !ok {
					return
				}
				if _, err := w.Write(data); err != nil {
					return
				}
				w.(http.Flusher).Flush()
			case <-r.Context().Done():
				return
			case <-ctx.Done():
				return
			}
		}
	}))
	defer upstream.Close()
	defer cancel()
	manager := func() *Manager {
		// Independent Engines have independent ingest queues. Closing B must
		// not shut down C's queue through a test-only shared Store pointer.
		backend, err := storage.New(root)
		if err != nil {
			t.Fatal(err)
		}
		m, err := NewManagerWithMode(backend, upstream.Client(), emptyResolver{}, func(context.Context, string) error { return nil }, FreshGeneration)
		if err != nil {
			t.Fatal(err)
		}
		if err = m.ConfigureCanonicalCommitFence(owners); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			stopCtx, stop := context.WithTimeout(context.Background(), 4*time.Second)
			defer stop()
			if err := m.Close(stopCtx); err != nil {
				t.Error(err)
			}
		})
		return m
	}
	a, b, c := manager(), manager(), manager()
	const id = handoverRecordingID
	owner := claimHandoverOwner(t, owners, handoverGenA, handoverWorkerA)
	if _, err := a.StartResolvedWithIDOwned(ctx, owner, id, "fixture", adapterproto.MediaSource{
		Type: "stream", ManifestURL: upstream.URL + "/input",
	}, nil, "Live", nil); err != nil {
		t.Fatal(err)
	}
	var want bytes.Buffer
	push := func(size int) {
		t.Helper()
		data := bytes.Repeat([]byte{byte(1 + want.Len()/(1<<20))}, size)
		want.Write(data)
		select {
		case feed <- data:
		case <-ctx.Done():
			t.Fatal("upstream stopped")
		}
	}
	waitBytes := func(m *Manager) {
		t.Helper()
		for ctx.Err() == nil {
			r, err := m.Get(id)
			if err == nil && r.Tracks["main"].PayloadBytes == uint64(want.Len()) {
				return
			}
			time.Sleep(3 * time.Millisecond)
		}
		t.Fatal("committed byte prefix failed to advance")
	}
	push(1 << 20)
	waitBytes(a)
	pause := func(m *Manager) HandoverSnapshot {
		t.Helper()
		if err := m.RequestHandoverCutoff(ctx, id, owner); err != nil {
			t.Fatal(err)
		}
		push(1 << 20)
		s, err := m.PauseForHandover(ctx, id, owner)
		if err != nil {
			t.Fatal(err)
		}
		if s.Streams["main"].Offset != uint64(want.Len()) {
			t.Fatal("unexpected cursor")
		}
		return s
	}
	destB := HandoverTargetIdentity{EngineGeneration: handoverGenB, WorkerInstance: handoverWorkerB}
	s := pause(a)
	proof, err := a.HandoverSnapshot(id)
	if err != nil || len(proof.SourceRoot) != 64 {
		t.Fatal("missing source root")
	}
	bad := cloneHandoverSnapshot(proof)
	bad.SourceRoot = strings.Repeat("0", 64)
	if err := b.PrepareHandoverTargetAfterSourceDrain(ctx, bad, destB); !errors.Is(err, ErrHandoverUnavailable) {
		t.Fatalf("different provider root accepted: %v", err)
	}
	bad = cloneHandoverSnapshot(proof)
	cursor := bad.Streams["main"]
	cursor.Offset--
	bad.Streams["main"] = cursor
	if err := b.PrepareHandoverTargetAfterSourceDrain(ctx, bad, destB); !errors.Is(err, ErrHandoverUnavailable) {
		t.Fatalf("wrong offset accepted: %v", err)
	}
	if err := b.PrepareHandoverTargetAfterSourceDrain(ctx, proof, destB); err != nil {
		t.Fatal(err)
	}
	if err := b.DiscardPreparedHandover(id); err != nil {
		t.Fatal(err)
	}
	if err := a.ResumeHandover(id, owner, s); err != nil {
		t.Fatal(err)
	}
	// The resumed source must actually store new bytes before another move.
	push(1 << 20)
	waitBytes(a)
	// Simulate the Host losing the pause response. A source with an unchanged
	// epoch can unpark after the transfer deadline, never before.
	s = pause(a)
	entryA, _ := a.entry(id)
	entryA.mu.Lock()
	orphan := entryA.handover
	entryA.mu.Unlock()
	a.resumeExpiredStreamCutoff(entryA, orphan, time.UnixMilli(s.StreamCommitBy-1))
	select {
	case <-orphan.resume:
		t.Fatal("source resumed while the handover grant was still valid")
	default:
	}
	a.resumeExpiredStreamCutoff(entryA, orphan, time.UnixMilli(s.StreamCommitBy))
	select {
	case <-orphan.resumed:
	case <-ctx.Done():
		t.Fatal("orphaned cutoff did not release the original reader")
	}
	push(1 << 20)
	waitBytes(a)

	// An ambiguous activation can leave a target waiting on the old worker.
	// It must never read, close the original socket, or leave stale inventory
	// behind after a higher epoch restores the source.
	s = pause(a)
	if err := b.PrepareHandoverTargetAfterSourceDrain(ctx, s, destB); err != nil {
		t.Fatal(err)
	}
	uncertain, err := owners.Transfer(owner, destB.EngineGeneration, destB.WorkerInstance)
	if err != nil {
		t.Fatal(err)
	}
	if err := b.ActivatePreparedHandover(uncertain); err != nil {
		t.Fatal(err)
	}
	if err := b.CompleteHandover(id, uncertain); !errors.Is(err, ErrHandoverOwnerNotTransferred) {
		t.Fatalf("unfenced target discarded: %v", err)
	}
	entryA.mu.Lock()
	transferred := entryA.handover
	entryA.mu.Unlock()
	a.resumeExpiredStreamCutoff(entryA, transferred, time.UnixMilli(s.StreamCommitBy))
	select {
	case <-transferred.resume:
		t.Fatal("stale source resumed on expiry")
	default:
	}
	owner, err = owners.Transfer(uncertain, handoverGenA, handoverWorkerA)
	if err != nil {
		t.Fatal(err)
	}
	if err := b.CompleteHandover(id, uncertain); err != nil {
		t.Fatal(err)
	}
	if _, exists := b.entry(id); exists {
		t.Fatal("abandoned target retained its recording")
	}
	if err := a.ResumeHandover(id, owner, s); err != nil {
		t.Fatal(err)
	}
	push(1 << 20)
	waitBytes(a)
	move := func(source, target *Manager, dest HandoverTargetIdentity) {
		t.Helper()
		s = pause(source)
		if err := target.PrepareHandoverTargetAfterSourceDrain(ctx, s, dest); err != nil {
			t.Fatal(err)
		}
		old := owner
		owner, err = owners.Transfer(old, dest.EngineGeneration, dest.WorkerInstance)
		if err != nil {
			t.Fatal(err)
		}
		if err := target.ActivatePreparedHandover(owner); err != nil {
			t.Fatal(err)
		}
		if err := source.CompleteHandover(id, old); err != nil {
			t.Fatal(err)
		}
		if a.LiveInputCount() != 1 || b.LiveInputCount() != 0 {
			t.Fatal("origin not uniquely retained")
		}
		if _, err := source.HandoverSnapshot(id); err == nil {
			t.Fatal("previous writer still active")
		}
		push(1 << 20)
		waitBytes(target)
	}
	move(a, b, destB)
	move(b, c, HandoverTargetIdentity{EngineGeneration: strings.Repeat("c", 32), WorkerInstance: strings.Repeat("3", 32)})
	if err := b.Close(ctx); err != nil {
		t.Fatal(err)
	}
	push(17361)
	close(feed)
	waitForRecordingState(t, c, id, domain.StateCompleted)
	var got bytes.Buffer
	if err := store.IterateShardedMedia(ctx, id, "main", func(record storage.V2MediaRecord) error {
		s := record.Segment
		if s.StreamOffset != uint64(got.Len()) || s.Sequence != s.ArchiveOrdinal {
			return errors.New("non-contiguous recording")
		}
		r, err := store.OpenPayloadReader(id, s.StoragePath)
		if err != nil {
			return err
		}
		defer r.Close()
		_, err = io.Copy(&got, r)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if opens.Load() != 1 || !bytes.Equal(got.Bytes(), want.Bytes()) {
		t.Fatalf("opens=%d got=%d want=%d", opens.Load(), got.Len(), want.Len())
	}
	for a.LiveInputCount() > 0 && ctx.Err() == nil {
		time.Sleep(time.Millisecond)
	}
	if a.LiveInputCount() != 0 {
		t.Fatal("relay retained after EOF")
	}
}

func TestStreamReadAheadReplayAndTransportFailure(t *testing.T) {
	producer, consumer, err := streamSocketPair()
	if err != nil {
		t.Fatal(err)
	}
	defer consumer.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	data := bytes.Repeat([]byte("12345678901"), 17000)
	go serveStreamInput(ctx, cancel, producer, bytes.NewReader(data), 1234)
	first := &streamReceiver{conn: consumer, offset: 1234}
	buf := make([]byte, 75429)
	if _, err := io.ReadFull(first, buf); err != nil || !bytes.Equal(buf, data[:len(buf)]) {
		t.Fatal("initial input failed")
	}
	second := &streamReceiver{conn: consumer, offset: 1234 + 12000}
	rest, err := io.ReadAll(second)
	if err != nil || !bytes.Equal(rest, data[12000:]) {
		t.Fatalf("read-ahead lost: %v", err)
	}
	stale := &streamReceiver{conn: consumer, offset: 1234}
	if _, err := stale.Read(buf); !errors.Is(err, errStreamTransport) {
		t.Fatalf("broken transport returned a clean EOF: %v", err)
	}
}
