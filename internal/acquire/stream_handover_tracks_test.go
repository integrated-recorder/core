//go:build linux || darwin

package acquire

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"sync/atomic"
	"testing"
	"time"

	"github.com/integrated-recorder/core/internal/adapterproto"
	"github.com/integrated-recorder/core/internal/domain"
)

type trackHandoverFixture struct {
	readers map[string]*io.PipeReader
	writers map[string]*io.PipeWriter
	opens   map[string]*atomic.Int32
}

func (f *trackHandoverFixture) Resolve(context.Context, string, json.RawMessage, *adapterproto.ResourceRef) (adapterproto.MediaSource, error) {
	return adapterproto.MediaSource{Type: "stream", StreamRef: "video", SessionRef: "broadcast",
		AdditionalStreams: []adapterproto.StreamTrack{{TrackID: "audio", StreamRef: "audio"}}}, nil
}

func (f *trackHandoverFixture) Provenance(id string) (adapterproto.AdapterProvenance, error) {
	return adapterproto.AdapterProvenance{ID: id, Version: "1.0.0", ProtocolVersion: 1, Fingerprint: "fixture"}, nil
}

func (f *trackHandoverFixture) Descriptor(id string) (adapterproto.Descriptor, error) {
	return adapterproto.Descriptor{ID: id, Version: "2.0.0", ProtocolVersion: 1, MediaTypes: []string{"stream"}}, nil
}

func (f *trackHandoverFixture) OpenMediaStream(ctx context.Context, _ string, _ *adapterproto.ResourceRef, media adapterproto.MediaSource) (io.ReadCloser, error) {
	r := f.readers[media.StreamRef]
	if r == nil {
		return nil, io.ErrUnexpectedEOF
	}
	f.opens[media.StreamRef].Add(1)
	context.AfterFunc(ctx, func() { _ = r.CloseWithError(ctx.Err()) })
	return r, nil
}

func TestStreamHandoverIndependentTracks(t *testing.T) {
	store, owners, _ := newHandoverStores(t)
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()
	f := &trackHandoverFixture{readers: map[string]*io.PipeReader{}, writers: map[string]*io.PipeWriter{}, opens: map[string]*atomic.Int32{}}
	for _, id := range []string{"video", "audio"} {
		r, w := io.Pipe()
		f.readers[id], f.writers[id], f.opens[id] = r, w, new(atomic.Int32)
	}
	defer func() {
		for id, r := range f.readers {
			_ = r.CloseWithError(context.Canceled)
			_ = f.writers[id].CloseWithError(context.Canceled)
		}
	}()
	manager := func() *Manager {
		m, err := NewManagerWithMode(store, nil, f, func(context.Context, string) error { return nil }, FreshGeneration)
		if err != nil {
			t.Fatal(err)
		}
		if err = m.ConfigureCanonicalCommitFence(owners); err != nil {
			t.Fatal(err)
		}
		return m
	}
	source, target := manager(), manager()
	defer source.Close(context.Background())
	defer target.Close(context.Background())
	owner := claimHandoverOwner(t, owners, handoverGenA, handoverWorkerA)
	media, err := f.Resolve(ctx, "producer", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	rec, err := source.StartResolvedWithIDOwned(ctx, owner, handoverRecordingID, "producer", media, nil, "tracks", nil)
	if err != nil {
		t.Fatal(err)
	}
	waitHandover(t, func() bool { return f.opens["video"].Load() == 1 && f.opens["audio"].Load() == 1 }, "both producers open")
	var video, audio bytes.Buffer
	// Each write completes only when the corresponding input reader consumes
	// the bytes. Distinct patterns and sizes expose cross-track swaps.
	push := func(id string, n int, marker byte) {
		t.Helper()
		data := bytes.Repeat([]byte{marker, marker ^ 0x5a}, n/2)
		if n%2 != 0 {
			data = append(data, marker)
		}
		if id == "video" {
			_, _ = video.Write(data)
		} else {
			_, _ = audio.Write(data)
		}
		if _, err := f.writers[id].Write(data); err != nil {
			t.Fatal(err)
		}
	}
	waitCommitted := func() {
		t.Helper()
		waitHandover(t, func() bool {
			e, ok := source.entry(rec.ID)
			if !ok {
				return false
			}
			e.mu.Lock()
			defer e.mu.Unlock()
			return e.recording != nil && e.recording.Tracks["main"] != nil && e.recording.Tracks["audio"] != nil &&
				e.recording.Tracks["main"].PayloadBytes == uint64(video.Len()) &&
				e.recording.Tracks["audio"].PayloadBytes == uint64(audio.Len())
		}, "both committed prefixes")
	}
	push("video", 1<<20, 1)
	push("audio", 2<<20, 2)
	waitCommitted()

	pause := func(marker byte) HandoverSnapshot {
		t.Helper()
		// Put both readers inside an uncommitted unit before requesting the
		// cutoff. Only the video is allowed to reach its boundary first.
		push("video", 1, marker)
		push("audio", 1, marker+1)
		if err := source.RequestHandoverCutoff(ctx, rec.ID, owner); err != nil {
			t.Fatal(err)
		}
		type result struct {
			snapshot HandoverSnapshot
			err      error
		}
		resultCh := make(chan result, 1)
		go func() {
			s, err := source.PauseForHandover(ctx, rec.ID, owner)
			resultCh <- result{s, err}
		}()
		push("video", (1<<20)-1, marker+2)
		waitHandover(t, func() bool {
			e, ok := source.entry(rec.ID)
			if !ok {
				return false
			}
			e.mu.Lock()
			defer e.mu.Unlock()
			return e.handover != nil && e.handover.stream != nil && e.handover.stream.inputs["main"] != nil
		}, "video parked while audio remains mid-unit")
		select {
		case r := <-resultCh:
			t.Fatalf("cutoff completed with audio mid-unit: %+v %v", r.snapshot.Streams, r.err)
		default:
		}
		push("audio", (1<<20)-1, marker+3)
		select {
		case r := <-resultCh:
			if r.err != nil {
				t.Fatal(r.err)
			}
			if r.snapshot.Streams["main"].Offset != uint64(video.Len()) || r.snapshot.Streams["audio"].Offset != uint64(audio.Len()) ||
				r.snapshot.Streams["main"].Offset == r.snapshot.Streams["audio"].Offset {
				t.Fatalf("incorrect independent cursors: %+v", r.snapshot.Streams)
			}
			return r.snapshot
		case <-ctx.Done():
			t.Fatal(ctx.Err())
			return HandoverSnapshot{}
		}
	}
	first := pause(3)
	// Aborting the transfer must release both original readers.
	if err := source.ResumeHandover(rec.ID, owner, first); err != nil {
		t.Fatal(err)
	}
	// A resumed reader can be waiting at its next boundary. Supply a full
	// unit, then wait for both writers before initiating another cutoff.
	push("video", 1<<20, 7)
	push("audio", 1<<20, 8)
	waitCommitted()
	snapshot := pause(9)
	snapshot.AdapterChanged = true
	dest := HandoverTargetIdentity{EngineGeneration: handoverGenB, WorkerInstance: handoverWorkerB}
	if err := target.PrepareHandoverTargetAfterSourceDrain(ctx, snapshot, dest); err != nil {
		t.Fatal(err)
	}
	next, err := owners.Transfer(owner, dest.EngineGeneration, dest.WorkerInstance)
	if err != nil {
		t.Fatal(err)
	}
	if err = target.ActivatePreparedHandover(next); err != nil {
		t.Fatal(err)
	}
	if err = source.CompleteHandover(rec.ID, owner); err != nil {
		t.Fatal(err)
	}
	if source.LiveInputCount() != 1 {
		t.Fatal("source did not retain both original inputs")
	}
	push("video", 37, 13)
	push("audio", 93, 14)
	_ = f.writers["video"].Close()
	_ = f.writers["audio"].Close()
	waitHandover(t, func() bool {
		r, err := target.GetManagementHeader(ctx, rec.ID)
		return err == nil && r.State == domain.StateCompleted
	}, "target completed both tracks")
	waitHandover(t, func() bool { return source.LiveInputCount() == 0 }, "producer gates released")
	if f.opens["video"].Load() != 1 || f.opens["audio"].Load() != 1 {
		t.Fatal("an input reopened")
	}
	r, err := target.GetManagementHeader(ctx, rec.ID)
	if err != nil || len(r.Gaps) != 0 {
		t.Fatalf("recording: %+v %v", r, err)
	}
	for id, want := range map[string]*bytes.Buffer{"main": &video, "audio": &audio} {
		var got bytes.Buffer
		err := store.VisitOriginal(ctx, r, id, func(b []byte) error { _, err := got.Write(b); return err })
		if err != nil || !bytes.Equal(got.Bytes(), want.Bytes()) {
			t.Fatalf("%s original mismatch: got=%d want=%d err=%v", id, got.Len(), want.Len(), err)
		}
	}
}
