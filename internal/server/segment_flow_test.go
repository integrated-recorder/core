package server

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/integrated-recorder/core/internal/acquire"
	"github.com/integrated-recorder/core/internal/authn"
)

type acquisitionFlowRouteFixture struct {
	recordingManager
	view  acquire.AcquisitionFlowSnapshot
	calls int
}

func (m *acquisitionFlowRouteFixture) AcquisitionFlowSnapshot(_ context.Context, id string, start uint64, limit int) (acquire.AcquisitionFlowSnapshot, error) {
	m.calls++
	if id != m.view.RecordingID || start != 0 || limit != 96 {
		return acquire.AcquisitionFlowSnapshot{}, acquire.ErrAcquisitionFlowLimit
	}
	return m.view, nil
}

func TestRecordingAcquisitionFlowRouteIsReadOnlyBoundedAndSanitized(t *testing.T) {
	manager := &acquisitionFlowRouteFixture{view: acquire.AcquisitionFlowSnapshot{
		RecordingID: "0123456789abcdef0123456789abcdef", Live: true, FirstOrdinal: 1, TotalOrdinals: 1, StartOrdinal: 1,
		Segments: []acquire.AcquisitionFlowSegment{{TrackID: "main", Sequence: 10, PresentationOrdinal: 1, State: "pending", Observed: true}},
		Actors:   []acquire.AcquisitionFlowActor{},
	}}
	handler := NewWithOptions(manager, nil, nil, Options{})
	request := httptest.NewRequest(http.MethodGet, "/api/recordings/"+manager.view.RecordingID+"/acquisition-flow?limit=96", nil)
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	if response.Code != http.StatusOK || manager.calls != 1 || !strings.Contains(response.Body.String(), `"sequence":10`) || strings.Contains(response.Body.String(), "source_uri") {
		t.Fatalf("flow response status=%d calls=%d body=%s", response.Code, manager.calls, response.Body.String())
	}
	bad := httptest.NewRecorder()
	handler.ServeHTTP(bad, httptest.NewRequest(http.MethodGet, "/api/recordings/"+manager.view.RecordingID+"/acquisition-flow?limit=129", nil))
	if bad.Code != http.StatusBadRequest || manager.calls != 1 {
		t.Fatalf("unbounded request status=%d calls=%d body=%s", bad.Code, manager.calls, bad.Body.String())
	}
	permission, ok := recordingPermission(http.MethodGet, "/api/recordings/"+manager.view.RecordingID+"/acquisition-flow")
	if !ok || permission != authn.PermissionRecordingRead {
		t.Fatalf("acquisition flow permission=%q ok=%t", permission, ok)
	}
}

type streamingFlowFixture struct {
	acquisitionFlowRouteFixture
	changes chan struct{}
}

func (m *streamingFlowFixture) WaitAcquisitionFlow(ctx context.Context, _ string, after uint64) (uint64, error) {
	select {
	case <-ctx.Done():
		return 0, ctx.Err()
	case <-m.changes:
		return after + 1, nil
	}
}

func TestAcquisitionFlowStream(t *testing.T) {
	manager := &streamingFlowFixture{changes: make(chan struct{})}
	manager.view.RecordingID = "0123456789abcdef0123456789abcdef"
	manager.view.FlowRevision = 1
	manager.view.StateRevision = 1
	hub := &acquisitionStreamHub{}
	key := acquisitionStreamKey{manager.view.RecordingID, 96}
	first, closeFirst := hub.subscribe(key, manager, manager)
	defer closeFirst()
	select {
	case msg := <-first:
		if msg.err != nil || !strings.Contains(string(msg.full), `"flow_revision":1`) {
			t.Fatalf("initial: %+v", msg)
		}
	case <-time.After(time.Second):
		t.Fatal("initial snapshot timed out")
	}
	second, closeSecond := hub.subscribe(key, manager, manager)
	defer closeSecond()
	select {
	case msg := <-second:
		if len(msg.full) == 0 || msg.delta != nil {
			t.Fatal("subscriber did not receive full snapshot")
		}
	case <-time.After(time.Second):
		t.Fatal("second snapshot timed out")
	}
	hub.mu.Lock()
	count := len(hub.streams)
	hub.mu.Unlock()
	if count != 1 {
		t.Fatalf("expected one shared stream, got %d", count)
	}
}

func TestAcquisitionStreamRejectsHistoricalHead(t *testing.T) {
	manager := &streamingFlowFixture{changes: make(chan struct{})}
	manager.view.RecordingID = "0123456789abcdef0123456789abcdef"
	req := httptest.NewRequest(http.MethodGet, "/api/recordings/"+manager.view.RecordingID+"/acquisition-flow?start=1&stream=1", nil)
	response := httptest.NewRecorder()
	NewWithOptions(manager, nil, nil, Options{}).ServeHTTP(response, req)
	if response.Code != http.StatusBadRequest {
		t.Fatalf("status %d", response.Code)
	}
}

type eventFlowFixture struct {
	mu      sync.Mutex
	view    acquire.AcquisitionFlowSnapshot
	changed chan struct{}
	reads   int
}

func (m *eventFlowFixture) AcquisitionFlowSnapshot(_ context.Context, _ string, _ uint64, _ int) (acquire.AcquisitionFlowSnapshot, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.reads++
	return m.view, nil
}

func (m *eventFlowFixture) WaitAcquisitionFlow(ctx context.Context, _ string, after uint64) (uint64, error) {
	for {
		m.mu.Lock()
		rev, ch := m.view.FlowRevision, m.changed
		m.mu.Unlock()
		if rev != after {
			return rev, nil
		}
		select {
		case <-ctx.Done():
			return 0, ctx.Err()
		case <-ch:
		}
	}
}

func (m *eventFlowFixture) advance(structural bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.view.FlowRevision++
	if structural {
		m.view.StateRevision++
	}
	close(m.changed)
	m.changed = make(chan struct{})
}

func TestAcquisitionStreamProgressAndResync(t *testing.T) {
	manager := &eventFlowFixture{view: acquire.AcquisitionFlowSnapshot{RecordingID: "recording", FlowRevision: 1, StateRevision: 1}, changed: make(chan struct{})}
	hub := &acquisitionStreamHub{}
	ch, unsubscribe := hub.subscribe(acquisitionStreamKey{"recording", 96}, manager, manager)
	defer unsubscribe()
	receive := func() acquisitionMessage {
		t.Helper()
		select {
		case msg := <-ch:
			if msg.err != nil {
				t.Fatal(msg.err)
			}
			return msg
		case <-time.After(time.Second):
			t.Fatal("stream timed out")
		}
		return acquisitionMessage{}
	}
	if msg := receive(); msg.delta != nil {
		t.Fatal("initial message must be full")
	}
	manager.advance(false)
	if msg := receive(); msg.delta == nil || !strings.Contains(string(msg.delta), `"flow_revision":2`) {
		t.Fatalf("expected progress delta: %+v", msg)
	}
	manager.mu.Lock()
	manager.view.RecentWorkers = []acquire.AcquisitionFlowRecentWorker{{
		ActorID: "released-1", NodeID: "local", NodeLabel: "Local", WorkerID: "W1", AcquisitionClass: "live",
		TrackID: "main", SourceEpoch: 0, DiscontinuitySequence: 0, Sequence: 7, PresentationOrdinal: 7,
	}}
	manager.mu.Unlock()
	manager.advance(true)
	if msg := receive(); msg.delta != nil || !strings.Contains(string(msg.full), `"state_revision":2`) ||
		!strings.Contains(string(msg.full), `"recent_workers":[{"actor_id":"released-1"`) || strings.Contains(string(msg.full), `"actors":[{"actor_id":"released-1"`) {
		t.Fatalf("expected structural snapshot: %+v", msg)
	}
	manager.mu.Lock()
	reads := manager.reads
	manager.mu.Unlock()
	manager.mu.Lock()
	manager.view.FlowEpoch = "replacement"
	manager.view.FlowRevision = 2
	close(manager.changed)
	manager.changed = make(chan struct{})
	manager.mu.Unlock()
	if msg := receive(); msg.delta != nil || !strings.Contains(string(msg.full), `"flow_epoch":"replacement"`) {
		t.Fatal("replacement engine must send full page despite matching state revision")
	}
	if reads != 3 {
		t.Fatalf("expected 3 snapshot reads, got %d", reads)
	}
}

func TestAcquisitionStreamSlowSubscriberReceivesFullSnapshot(t *testing.T) {
	hub := &acquisitionStreamHub{}
	stream := &acquisitionStream{subscribers: map[chan acquisitionMessage]struct{}{}}
	ch := make(chan acquisitionMessage, 1)
	stream.subscribers[ch] = struct{}{}
	hub.publish(stream, acquisitionMessage{full: []byte("first")})
	hub.publish(stream, acquisitionMessage{full: []byte("latest"), delta: []byte("delta")})
	msg := <-ch
	if string(msg.full) != "latest" || msg.delta != nil {
		t.Fatalf("expected full resync, got %+v", msg)
	}
}

func TestFlowHTTPStreamFlushAndCancel(t *testing.T) {
	manager := &streamingFlowFixture{changes: make(chan struct{})}
	manager.view.RecordingID = "0123456789abcdef0123456789abcdef"
	manager.view.FlowRevision, manager.view.StateRevision = 1, 1
	handler := NewWithOptions(manager, nil, nil, Options{})
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	req := httptest.NewRequest(http.MethodGet, "/api/recordings/"+manager.view.RecordingID+"/acquisition-flow?limit=96&stream=1", nil).WithContext(ctx)
	writer := &flowCancelWriter{ResponseRecorder: httptest.NewRecorder(), cancel: cancel}
	handler.ServeHTTP(writer, req)
	if !writer.Flushed || writer.Header().Get("Content-Type") != "text/event-stream" || !strings.Contains(writer.Body.String(), "data: {") || ctx.Err() != context.Canceled {
		t.Fatalf("SSE did not flush and disconnect: %v %s", writer.Header(), writer.Body)
	}
}

type flowCancelWriter struct {
	*httptest.ResponseRecorder
	cancel context.CancelFunc
}

func (w *flowCancelWriter) Flush() { w.ResponseRecorder.Flush(); w.cancel() }
