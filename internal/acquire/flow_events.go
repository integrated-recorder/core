package acquire

import (
	"context"
	"crypto/rand"
	"sync"
	"sync/atomic"
	"time"
)

// Only watched recordings have a signal. Never acquire recording or scheduler
// locks here: callers also publish from inside scheduler transitions.
type flowSignal struct {
	mu              sync.Mutex
	revision, state uint64
	changed         chan struct{}
	expires         time.Time
	owner           *Manager
	head            *AcquisitionFlowSnapshot
}

var flowSignals sync.Map

// Revisions are process-local. A replacement Engine may reuse the same numbers.
var flowEpoch = rand.Text()
var flowSerial atomic.Uint64

func watchedFlow(id string) *flowSignal {
	for {
		value, ok := flowSignals.Load(id)
		if !ok {
			rev := flowSerial.Add(1)
			fresh := &flowSignal{revision: rev, state: rev, changed: make(chan struct{})}
			value, ok = flowSignals.LoadOrStore(id, fresh)
			if !ok {
				time.AfterFunc(time.Minute, func() { fresh.expire(id) })
			}
		}
		s := value.(*flowSignal)
		s.mu.Lock()
		if current, _ := flowSignals.Load(id); current == s {
			s.expires = time.Now().Add(time.Minute)
			s.mu.Unlock()
			return s
		}
		s.mu.Unlock()
	}
}

func (s *flowSignal) expire(id string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if remaining := time.Until(s.expires); remaining > 0 {
		time.AfterFunc(remaining, func() { s.expire(id) })
		return
	}
	flowSignals.CompareAndDelete(id, s)
	close(s.changed)
}

func notifyAcquisitionFlow(id string)     { publishFlow(id, true) }
func notifyAcquisitionProgress(id string) { publishFlow(id, false) }
func publishFlow(id string, structural bool) {
	value, ok := flowSignals.Load(id)
	if !ok {
		return
	}
	s := value.(*flowSignal)
	s.mu.Lock()
	defer s.mu.Unlock()
	if current, _ := flowSignals.Load(id); current != s {
		return
	}
	s.revision = flowSerial.Add(1)
	if structural {
		s.state = s.revision
		s.head = nil
		s.owner = nil
	}
	close(s.changed)
	s.changed = make(chan struct{})
}

// WaitAcquisitionFlow uses a revision captured before projection. A transition
// during snapshot construction therefore cannot be lost between read and wait.
func (m *Manager) WaitAcquisitionFlow(ctx context.Context, id string, after uint64) (uint64, error) {
	for {
		s := watchedFlow(id)
		s.mu.Lock()
		rev, ch := s.revision, s.changed
		s.mu.Unlock()
		if rev != after {
			return rev, nil
		}
		select {
		case <-ctx.Done():
			return rev, ctx.Err()
		case <-ch:
		}
	}
}

// On byte-only updates reuse the immutable page and refresh just its actors.
// This avoids re-reading the archive index for each progress notification.
func (m *Manager) AcquisitionFlowSnapshot(ctx context.Context, id string, start uint64, limit int) (AcquisitionFlowSnapshot, error) {
	if ctx != nil && ctx.Err() != nil {
		return AcquisitionFlowSnapshot{}, ctx.Err()
	}
	if m == nil || id == "" || limit < 0 || limit > MaxAcquisitionFlowLimit {
		return m.projectAcquisitionFlow(ctx, id, start, limit)
	}
	s := watchedFlow(id)
	s.mu.Lock()
	rev, state, cached, owner := s.revision, s.state, s.head, s.owner
	s.mu.Unlock()
	if start != 0 || (limit != 0 && limit != DefaultAcquisitionFlowLimit) {
		view, err := m.projectAcquisitionFlow(ctx, id, start, limit)
		if err != nil {
			return AcquisitionFlowSnapshot{}, err
		}
		view.FlowEpoch, view.FlowRevision, view.StateRevision = flowEpoch, rev, state
		return withFlowProgress(view), nil
	}
	var view AcquisitionFlowSnapshot
	if cached != nil && owner == m && cached.FlowRevision != rev && cached.StateRevision == state {
		view = *cached
		view.Actors = append([]AcquisitionFlowActor{}, cached.Actors...)
	} else {
		var err error
		view, err = m.projectAcquisitionFlow(ctx, id, start, limit)
		if err != nil {
			return AcquisitionFlowSnapshot{}, err
		}
		view.FlowEpoch, view.FlowRevision, view.StateRevision = flowEpoch, rev, state
		s.mu.Lock()
		if s.state == state {
			s.head = &view
			s.owner = m
		}
		s.mu.Unlock()
		viewCopy := view
		viewCopy.Actors = append([]AcquisitionFlowActor{}, view.Actors...)
		return withFlowProgress(viewCopy), nil
	}
	view.FlowRevision = rev
	return withFlowProgress(view), nil
}

func withFlowProgress(view AcquisitionFlowSnapshot) AcquisitionFlowSnapshot {
	for i := range view.Actors {
		enrichAcquisitionActor(view.RecordingID, &view.Actors[i])
	}
	return view
}
