package acquire

import (
	"context"
	"errors"
	"io"
	"net"
	"time"

	"github.com/integrated-recorder/core/internal/adapterproto"
	"github.com/integrated-recorder/core/internal/capture"
	"github.com/integrated-recorder/core/internal/domain"
	"github.com/integrated-recorder/core/internal/runtimehost/recordingowner"
)

// StreamBoundary exists only in the private Engine handover protocol. The
// one-use ticket must never become part of an archive, log or public response.
type StreamBoundary struct {
	Sequence      uint64 `json:"sequence"`
	Offset        uint64 `json:"offset"`
	Discontinuity uint64 `json:"discontinuity"`
	Ticket        string `json:"ticket"`
}

type streamCapture struct {
	ctx             context.Context
	start, stop     func()
	tracks          int
	ended, detached bool // guarded by entry.mu
}

type streamBarrier struct {
	inputs   map[string]*streamInput
	ready    chan struct{}
	released chan struct{}
	err      error
}

type streamInput struct {
	cursor           StreamBoundary
	input            io.Reader
	existing         *net.UnixConn
	producer, reader *net.UnixConn
	offer            *streamFDOffer
}

func (s *streamInput) prepare() (err error) {
	if s.existing == nil {
		s.producer, s.reader, err = streamSocketPair()
		if err != nil {
			return err
		}
	} else {
		s.reader = s.existing
	}
	s.offer, s.cursor.Ticket, err = offerStreamFD(s.reader)
	return err
}

func (s *streamInput) finish(commit bool) error {
	var err error
	if s.offer != nil {
		if commit {
			err = s.offer.Commit()
		}
		_ = s.offer.Close()
	}
	if s.producer != nil {
		_ = s.reader.Close()
		if !commit {
			_ = s.producer.Close()
		}
	}
	return err
}

// Called under entry.mu. No source read is canceled. Each track finishes the
// current unit, waits for durable persistence and joins the same barrier.
func (m *Manager) startStreamCutoff(e *entry, op *handoverOperation) {
	op.stream = &streamBarrier{inputs: make(map[string]*streamInput), ready: make(chan struct{}), released: make(chan struct{})}
	go m.coordinateStreamCutoff(e, e.stream, op)
}

func (m *Manager) coordinateStreamCutoff(e *entry, stream *streamCapture, op *handoverOperation) {
	b := op.stream
	defer close(b.released)
	select {
	case <-b.ready:
	case <-op.ctx.Done():
	case <-stream.ctx.Done():
	case <-e.done:
	}
	e.mu.Lock()
	op.state = handoverDraining
	ready := e.handover == op && len(b.inputs) == stream.tracks && !stream.ended && stream.ctx.Err() == nil && op.ctx.Err() == nil
	e.mu.Unlock()
	// The draining state prevents any further arrivals or map mutations.
	stopped := false
	resume := func() {
		for _, input := range b.inputs {
			_ = input.finish(false)
		}
		e.mu.Lock()
		if e.handover == op {
			e.handover = nil
		}
		op.state = handoverAborted
		op.cancel()
		canRestart := stopped && stream.ctx.Err() == nil && !stream.ended
		e.mu.Unlock()
		m.releaseHandoverRecoveryGate(e, op)
		if canRestart {
			stream.start()
		}
		completeHandoverResume(e, op, nil)
	}
	if !ready {
		resume()
		return
	}
	stream.stop()
	stopped = true
	if err := acquireArchiveRecoveryGate(op.ctx, e); err != nil {
		resume()
		return
	}
	e.mu.Lock()
	op.recoveryGateHeld = true
	snapshot, err := makeHandoverSnapshot(e.recording.ID, op.expected, e.adapterID, e.media, e.resource)
	e.mu.Unlock()
	if err != nil {
		resume()
		return
	}
	snapshot.Streams = make(map[string]StreamBoundary, len(b.inputs))
	deadline, _ := op.ctx.Deadline()
	snapshot.StreamCommitBy = deadline.UnixMilli()
	for id, input := range b.inputs {
		if err := input.prepare(); err != nil {
			resume()
			return
		}
		snapshot.Streams[id] = input.cursor
	}
	snapshot, err = validateHandoverSnapshot(snapshot)
	e.mu.Lock()
	if err != nil || stream.ctx.Err() != nil || op.ctx.Err() != nil || e.handover != op || !sameOwner(e.ownership, op.expected) {
		e.mu.Unlock()
		resume()
		return
	}
	op.snapshot, op.state = snapshot, handoverPaused
	op.pausedOnce.Do(func() { close(op.paused) })
	e.mu.Unlock()
	expiry := op.ctx.Done()
	for {
		select {
		case <-expiry:
			expiry = nil
			if errors.Is(op.ctx.Err(), context.DeadlineExceeded) {
				m.resumeExpiredStreamCutoff(e, op, time.Now())
			}
			continue
		case <-op.resume:
			resume()
			return
		case <-op.complete:
		case <-stream.ctx.Done():
			e.mu.Lock()
			detached := stream.detached
			e.mu.Unlock()
			if !detached {
				resume()
				return
			}
		}
		// Every target descriptor is already open. Permission to pull is
		// sent only after the Host confirmed both CAS and target activation.
		for _, input := range b.inputs {
			b.err = errors.Join(b.err, input.finish(true))
		}
		return
	}
}

// A lost pre-transfer response must not leave a live source parked. The
// matching deadline is checked under the owner lock by TransferBefore. If
// ownership has changed or is uncertain only explicit Host recovery is safe.
func (m *Manager) resumeExpiredStreamCutoff(e *entry, op *handoverOperation, now time.Time) {
	_ = m.withOwnershipCommit(&op.expected, func() error {
		e.mu.Lock()
		defer e.mu.Unlock()
		if e.handover == op && op.state == handoverPaused && op.snapshot.StreamCommitBy > 0 &&
			now.UnixMilli() >= op.snapshot.StreamCommitBy && sameOwner(e.ownership, op.expected) {
			op.state = handoverResuming
			op.resumeOnce.Do(func() { close(op.resume) })
		}
		return nil
	})
}

// Activation may have succeeded even though its IPC acknowledgment was lost.
// After an epoch rollback the dormant target must release its duplicate
// without interrupting the original socket or writing a terminal header.
func (m *Manager) discardFencedStreamTarget(e *entry, expected OwnershipToken) error {
	err := m.withOwnershipCommit(&expected, func() error { return nil })
	if err == nil {
		return ErrHandoverOwnerNotTransferred
	}
	if !errors.Is(err, recordingowner.ErrStaleOwner) {
		return err
	}
	e.mu.Lock()
	if e.stream != nil || e.handover != nil || !sameOwner(e.ownership, expected) {
		e.mu.Unlock()
		return ErrHandoverConflict
	}
	e.streamDiscarded = true
	cancel := e.cancel
	e.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	<-e.done
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.entries[expected.RecordingID] != e {
		return ErrHandoverConflict
	}
	delete(m.entries, expected.RecordingID)
	m.managementEntryIDsValid = false
	return nil
}

// Returns true when this Engine is no longer the writer. On the first
// transfer only, its input goroutine lives on until the consumer closes.
func (m *Manager) atStreamBoundary(ctx context.Context, cancelInput context.CancelFunc, e *entry, trackID string, reader capture.Reader, existing *net.UnixConn, cursor StreamBoundary) bool {
	e.mu.Lock()
	op := e.handover
	if op == nil || op.stream == nil || op.state != handoverRequested || op.ctx.Err() != nil {
		e.mu.Unlock()
		return false
	}
	remainder, ok := capture.Remaining(reader)
	if !ok {
		op.cancel()
		e.mu.Unlock()
		return false
	}
	in := &streamInput{cursor: cursor, input: remainder, existing: existing}
	op.stream.inputs[trackID] = in
	if len(op.stream.inputs) == e.stream.tracks {
		close(op.stream.ready)
	}
	e.mu.Unlock()
	select {
	case <-op.resumed:
		return false
	case <-op.complete:
		if in.producer != nil {
			serveStreamInput(ctx, cancelInput, in.producer, in.input, cursor.Offset)
		}
		return true
	}
}

// A stream which finishes before the boundary cannot be reopened at a
// guessed byte position. Release sibling tracks and finish locally.
func (e *entry) streamEnded() {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.stream.ended = true
	if op := e.handover; op != nil && op.stream != nil && op.state == handoverRequested {
		op.cancel()
	}
}

// A target must see every canonical track, exactly the committed byte end
// and the same last packet/extent. Never infer offsets from elapsed time.
func (m *Manager) verifyStreamBoundary(ctx context.Context, r *domain.Recording, snapshot HandoverSnapshot) error {
	kind, err := sourceUnitKind(snapshot.Media)
	if err != nil || !isShardedRecording(r) || kind == domain.UnitSegment || r.UnitKind != kind || r.AdapterID != snapshot.AdapterID ||
		len(snapshot.Streams) != 1+len(snapshot.Media.AdditionalStreams) || len(r.Tracks) != len(snapshot.Streams) {
		return ErrHandoverTargetInvalid
	}
	for _, t := range snapshot.Media.AdditionalStreams {
		if r.Tracks[t.TrackID] == nil {
			return ErrHandoverTargetInvalid
		}
	}
	if r.Tracks["main"] == nil {
		return ErrHandoverTargetInvalid
	}
	for id, cursor := range snapshot.Streams {
		t := r.Tracks[id]
		if t == nil || t.ID != id || cursor.Ticket == "" || cursor.Sequence == 0 || t.MediaCount != cursor.Sequence ||
			t.PayloadBytes != cursor.Offset || t.NextArchiveOrdinal != cursor.Sequence+1 {
			return ErrHandoverUnavailable
		}
		record, err := m.store.LookupShardedMediaByArchiveOrdinal(ctx, r.ID, id, cursor.Sequence)
		u := record.Segment
		if err != nil || u.TrackID != id || u.Sequence != cursor.Sequence || u.UnitKind != kind ||
			u.PayloadSize <= 0 || u.StreamOffset >= cursor.Offset || uint64(u.PayloadSize) != cursor.Offset-u.StreamOffset ||
			u.DiscontinuitySequence != cursor.Discontinuity {
			return ErrHandoverUnavailable
		}
	}
	return nil
}

func (m *Manager) prepareStreamHandover(ctx context.Context, snapshot HandoverSnapshot, target HandoverTargetIdentity, r *domain.Recording, root [32]byte) error {
	if err := m.verifyStreamBoundary(ctx, r, snapshot); err != nil {
		return err
	}
	if snapshot.AdapterChanged {
		resolver, ok := m.resolver.(handoverDescriptorResolver)
		if !ok {
			return ErrHandoverUnavailable
		}
		d, err := resolver.Descriptor(snapshot.AdapterID)
		if err != nil || d.ID != snapshot.AdapterID || adapterproto.ValidateMediaSource(snapshot.Media, d.MediaTypes) != nil ||
			adapterproto.ValidateResourceRefForDescriptor(d, snapshot.Resource) != nil {
			return ErrHandoverUnavailable
		}
	}
	prepared := preparedHandover{snapshot: snapshot, target: target, media: cloneMediaSource(snapshot.Media), rootFingerprint: root,
		streams: make(map[string]*streamFDReceive, len(snapshot.Streams))}
	for id, cursor := range snapshot.Streams {
		receiver, err := receiveStreamFD(ctx, cursor.Ticket)
		if err != nil {
			releasePreparedHandover(prepared)
			return ErrHandoverUnavailable
		}
		prepared.streams[id] = receiver
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed || m.entries[r.ID] != nil || ctx.Err() != nil {
		releasePreparedHandover(prepared)
		return ErrHandoverConflict
	}
	m.prepared[r.ID] = prepared
	return nil
}

// LiveInputCount keeps the original producer process out of retirement.
// It is not a second Recording owner and never appears in owner inventory.
func (m *Manager) LiveInputCount() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return len(m.streamInputs)
}
