package acquire

import (
	"context"
	"crypto/rand"
	"sync"
	"sync/atomic"
	"time"
)

const (
	recentAcquisitionFlowWorkerLimit = 8
	recentAcquisitionFlowWorkerTTL   = 350 * time.Millisecond
)

type recentAcquisitionFlowWorker struct {
	worker  AcquisitionFlowRecentWorker
	expires time.Time
}

// Only watched recordings have a signal. Never acquire recording or scheduler
// locks here: callers also publish from inside scheduler transitions.
type flowSignal struct {
	mu              sync.Mutex
	revision, state uint64
	changed         chan struct{}
	expires         time.Time
	owner           *Manager
	head            *AcquisitionFlowSnapshot
	recentWorkers   []recentAcquisitionFlowWorker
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
	// Only the expiry that actually removed this signal owns the final wakeup.
	if flowSignals.CompareAndDelete(id, s) {
		close(s.changed)
	}
}

func notifyAcquisitionFlow(id string)     { publishFlow(id, true) }
func notifyAcquisitionProgress(id string) { publishFlow(id, false) }

// rememberRecentAcquisitionFlowWorker keeps only a small, in-memory trace of
// recently released workers for an already-watched recording. It never creates
// a watcher and never changes active actors or their counts.
func rememberRecentAcquisitionFlowWorker(id string, worker AcquisitionFlowRecentWorker) {
	if id == "" || worker.ActorID == "" || worker.WorkerID == "" || worker.TrackID == "" || worker.Sequence == 0 || worker.PresentationOrdinal == 0 ||
		(worker.AcquisitionClass != "live" && worker.AcquisitionClass != "historical") {
		return
	}
	value, ok := flowSignals.Load(id)
	if !ok {
		return
	}
	s := value.(*flowSignal)
	expires := time.Now().Add(recentAcquisitionFlowWorkerTTL)
	s.mu.Lock()
	if current, _ := flowSignals.Load(id); current != s {
		s.mu.Unlock()
		return
	}
	kept := s.recentWorkers[:0]
	for _, item := range s.recentWorkers {
		if item.expires.After(time.Now()) && item.worker.ActorID != worker.ActorID {
			kept = append(kept, item)
		}
	}
	s.recentWorkers = append(kept, recentAcquisitionFlowWorker{worker: worker, expires: expires})
	if len(s.recentWorkers) > recentAcquisitionFlowWorkerLimit {
		s.recentWorkers = append([]recentAcquisitionFlowWorker(nil), s.recentWorkers[len(s.recentWorkers)-recentAcquisitionFlowWorkerLimit:]...)
	}
	s.mu.Unlock()
	time.AfterFunc(recentAcquisitionFlowWorkerTTL, func() {
		if expireRecentAcquisitionFlowWorker(id, s, worker.ActorID, expires) {
			notifyAcquisitionFlow(id)
		}
	})
}

func recentAcquisitionFlowWorkers(id string) []AcquisitionFlowRecentWorker {
	value, ok := flowSignals.Load(id)
	if !ok {
		return nil
	}
	s := value.(*flowSignal)
	now := time.Now()
	s.mu.Lock()
	defer s.mu.Unlock()
	if current, _ := flowSignals.Load(id); current != s {
		return nil
	}
	workers := make([]AcquisitionFlowRecentWorker, 0, len(s.recentWorkers))
	for _, item := range s.recentWorkers {
		if item.expires.After(now) {
			workers = append(workers, item.worker)
		}
	}
	return workers
}

func expireRecentAcquisitionFlowWorker(id string, s *flowSignal, actorID string, expires time.Time) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if current, _ := flowSignals.Load(id); current != s {
		return false
	}
	kept := s.recentWorkers[:0]
	removed := false
	for _, item := range s.recentWorkers {
		if item.worker.ActorID == actorID && item.expires.Equal(expires) {
			removed = true
			continue
		}
		kept = append(kept, item)
	}
	s.recentWorkers = kept
	return removed
}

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
