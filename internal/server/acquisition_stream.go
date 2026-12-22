package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/integrated-recorder/core/internal/acquire"
)

type acquisitionFlowWaiter interface {
	WaitAcquisitionFlow(context.Context, string, uint64) (uint64, error)
}

type acquisitionStreamKey struct {
	id    string
	limit int
}

type acquisitionMessage struct {
	full  []byte
	delta []byte
	err   error
}

type acquisitionStream struct {
	cancel      context.CancelFunc
	subscribers map[chan acquisitionMessage]struct{}
	latest      []byte
}

// One upstream wait per recording and page size. Each subscriber has one
// pending message. A subscriber that falls behind receives a complete view.
type acquisitionStreamHub struct {
	mu      sync.Mutex
	streams map[acquisitionStreamKey]*acquisitionStream
}

func (h *acquisitionStreamHub) subscribe(key acquisitionStreamKey, manager acquisitionFlowManager, waiter acquisitionFlowWaiter) (<-chan acquisitionMessage, func()) {
	ch := make(chan acquisitionMessage, 1)
	h.mu.Lock()
	if h.streams == nil {
		h.streams = make(map[acquisitionStreamKey]*acquisitionStream)
	}
	stream := h.streams[key]
	if stream == nil {
		ctx, cancel := context.WithCancel(context.Background())
		stream = &acquisitionStream{cancel: cancel, subscribers: make(map[chan acquisitionMessage]struct{})}
		h.streams[key] = stream
		go h.run(ctx, key, stream, manager, waiter)
	}
	stream.subscribers[ch] = struct{}{}
	if stream.latest != nil {
		ch <- acquisitionMessage{full: stream.latest}
	}
	h.mu.Unlock()
	return ch, func() {
		h.mu.Lock()
		defer h.mu.Unlock()
		delete(stream.subscribers, ch)
		if len(stream.subscribers) == 0 {
			if h.streams[key] == stream {
				delete(h.streams, key)
			}
			stream.cancel()
		}
	}
}

func (h *acquisitionStreamHub) publish(stream *acquisitionStream, msg acquisitionMessage) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if msg.full != nil {
		stream.latest = msg.full
	}
	for ch := range stream.subscribers {
		select {
		case ch <- msg:
		default:
			// Discard the pending message and replace it with a full view.
			select {
			case <-ch:
			default:
			}
			replacement := msg
			replacement.delta = nil
			ch <- replacement
		}
	}
}

func (h *acquisitionStreamHub) run(ctx context.Context, key acquisitionStreamKey, stream *acquisitionStream, manager acquisitionFlowManager, waiter acquisitionFlowWaiter) {
	defer func() {
		h.mu.Lock()
		if h.streams[key] == stream {
			delete(h.streams, key)
		}
		h.mu.Unlock()
		stream.cancel()
	}()
	var epoch string
	var revision, state uint64
	for {
		view, err := manager.AcquisitionFlowSnapshot(ctx, key.id, 0, key.limit)
		if err != nil {
			if ctx.Err() == nil {
				h.publish(stream, acquisitionMessage{err: err})
			}
			return
		}
		full, err := json.Marshal(view)
		if err != nil {
			h.publish(stream, acquisitionMessage{err: err})
			return
		}
		msg := acquisitionMessage{full: full}
		if revision != 0 && epoch == view.FlowEpoch && state == view.StateRevision {
			msg.delta, err = json.Marshal(struct {
				RecordingID   string                         `json:"recording_id"`
				Actors        []acquire.AcquisitionFlowActor `json:"actors"`
				FlowRevision  uint64                         `json:"flow_revision"`
				StateRevision uint64                         `json:"state_revision"`
			}{view.RecordingID, view.Actors, view.FlowRevision, view.StateRevision})
			if err != nil {
				h.publish(stream, acquisitionMessage{err: err})
				return
			}
		}
		if revision == 0 || epoch != view.FlowEpoch || revision != view.FlowRevision {
			h.publish(stream, msg)
		}
		epoch, revision, state = view.FlowEpoch, view.FlowRevision, view.StateRevision
		if revision == 0 {
			h.publish(stream, acquisitionMessage{err: errors.New("invalid acquisition flow revision")})
			return
		}
		// Recheck the owner even on idle timeout: after handover a different
		// Engine can have exactly the revision we just waited on.
		_, err = waiter.WaitAcquisitionFlow(ctx, key.id, revision)
		if ctx.Err() != nil {
			return
		}
		if err != nil && !errors.Is(err, context.DeadlineExceeded) {
			h.publish(stream, acquisitionMessage{err: err})
			return
		}
	}
}

// Rotate before the HTTP write deadline so reconnects recheck permissions.
func (h *acquisitionStreamHub) serve(w http.ResponseWriter, r *http.Request, manager acquisitionFlowManager, limit int) {
	waiter, ok := manager.(acquisitionFlowWaiter)
	if !ok {
		writeError(w, http.StatusServiceUnavailable, "recording acquisition stream is unavailable")
		return
	}
	// Streams always use the current default head so all viewers share one feed.
	limit = acquire.DefaultAcquisitionFlowLimit
	ctx, cancel := context.WithTimeout(r.Context(), 20*time.Second)
	defer cancel()
	ch, unsubscribe := h.subscribe(acquisitionStreamKey{r.PathValue("id"), limit}, manager, waiter)
	defer unsubscribe()
	var sequence uint64
	for {
		select {
		case <-ctx.Done():
			return
		case msg := <-ch:
			if msg.err != nil {
				if sequence == 0 {
					writeStorageError(w, msg.err)
				}
				return
			}
			data := msg.full
			if sequence > 0 && msg.delta != nil {
				data = msg.delta
			}
			if sequence == 0 {
				w.Header().Set("Content-Type", "text/event-stream")
				w.Header().Set("Cache-Control", "no-store, no-transform")
				w.Header().Set("X-Accel-Buffering", "no")
				if _, err := fmt.Fprint(w, "retry: 500\n\n"); err != nil {
					return
				}
			}
			sequence++
			controller := http.NewResponseController(w)
			_ = controller.SetWriteDeadline(time.Now().Add(5 * time.Second))
			if _, err := fmt.Fprintf(w, "id: %s\ndata: %s\n\n", strconv.FormatUint(sequence, 10), data); err != nil {
				return
			}
			if controller.Flush() != nil {
				return
			}
			_ = controller.SetWriteDeadline(time.Time{})
		}
	}
}
