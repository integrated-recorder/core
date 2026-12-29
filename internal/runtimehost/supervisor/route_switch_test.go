package supervisor

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// Hold the handoff after the admission gate closes so requests can be
// deterministically queued while the old event stream remains open.
type blockingRouteLifecycle struct {
	*fakeLifecycle
	entered chan struct{}
	release chan struct{}
}

func (l *blockingRouteLifecycle) PrepareHandoff(ctx context.Context, oldID, newID string) error {
	if newID == generationB {
		close(l.entered)
		select {
		case <-l.release:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return l.fakeLifecycle.PrepareHandoff(ctx, oldID, newID)
}

func waitRouteQueue(t *testing.T, s *Supervisor, n int) {
	t.Helper()
	deadline := time.NewTimer(3 * time.Second)
	defer deadline.Stop()
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for {
		s.mu.Lock()
		count := s.waiting
		s.mu.Unlock()
		if count == n {
			return
		}
		select {
		case <-deadline.C:
			t.Fatalf("queue size did not reach %d (last %d)", n, count)
		case <-tick.C:
		}
	}
}

func TestRouteSwitchQueuesWritesAndRotatesAcquisitionStream(t *testing.T) {
	for _, rollback := range []bool{false, true} {
		t.Run(fmt.Sprintf("rollback=%t", rollback), func(t *testing.T) {
			streamClosed := make(chan struct{})
			writes := make(chan string, 4)
			backend := func(id string) *httptest.Server {
				return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/acquisition-flow") && r.URL.Query().Get("stream") == "1" {
						w.Header().Set("Content-Type", "text/event-stream")
						_, _ = io.WriteString(w, "data: ready\n\n")
						w.(http.Flusher).Flush()
						<-r.Context().Done()
						close(streamClosed)
						return
					}
					if r.Method == http.MethodPost {
						writes <- id
						_, _ = io.WriteString(w, id)
						return
					}
					http.NotFound(w, r)
				}))
			}
			old, next := backend("old"), backend("new")
			defer old.Close()
			defer next.Close()
			lifecycle := &blockingRouteLifecycle{fakeLifecycle: &fakeLifecycle{}, entered: make(chan struct{}), release: make(chan struct{})}
			if rollback {
				lifecycle.failActivate = generationB
			}
			s := newTestSupervisor(t, &fakeLauncher{}, ReadinessFunc(func(context.Context, ProcessSpec, Child) error { return nil }), lifecycle)
			defer s.Close(context.Background())
			for _, spec := range []GenerationSpec{fakeGeneration(generationA, old.URL), fakeGeneration(generationB, next.URL)} {
				if err := s.StageGeneration(context.Background(), spec); err != nil {
					t.Fatal(err)
				}
			}
			if err := s.ActivateControl(context.Background(), generationA); err != nil {
				t.Fatal(err)
			}
			public := httptest.NewServer(s)
			defer public.Close()
			ctx, cancelStream := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancelStream()
			req, _ := http.NewRequestWithContext(ctx, http.MethodGet, public.URL+"/api/recordings/recording-id/acquisition-flow?stream=1", nil)
			res, err := public.Client().Do(req)
			if err != nil {
				t.Fatal(err)
			}
			defer res.Body.Close()
			if res.StatusCode != http.StatusOK || res.Header.Get("Content-Type") != "text/event-stream" {
				t.Fatalf("stream status=%d headers=%v", res.StatusCode, res.Header)
			}
			line, err := bufio.NewReader(res.Body).ReadString('\n')
			if err != nil || line != "data: ready\n" {
				t.Fatalf("stream data %q: %v", line, err)
			}

			activated := make(chan error, 1)
			go func() { activated <- s.ActivateControl(context.Background(), generationB) }()
			select {
			case <-lifecycle.entered:
			case <-time.After(3 * time.Second):
				t.Fatal("handoff did not start while stream was open")
			}
			post := func(ctx context.Context) <-chan *httptest.ResponseRecorder {
				done := make(chan *httptest.ResponseRecorder, 1)
				go func() {
					r := httptest.NewRequest(http.MethodPost, "/api/recordings", strings.NewReader("{}")).WithContext(ctx)
					rec := httptest.NewRecorder()
					s.ServeHTTP(rec, r)
					done <- rec
				}()
				return done
			}
			committed := post(context.Background())
			canceledCtx, cancelPost := context.WithCancel(context.Background())
			canceled := post(canceledCtx)
			waitRouteQueue(t, s, 2)
			cancelPost()
			select {
			case <-canceled:
			case <-time.After(3 * time.Second):
				t.Fatal("canceled request remained queued")
			}
			waitRouteQueue(t, s, 1)
			select {
			case id := <-writes:
				t.Fatalf("write reached %s before handoff completed", id)
			default:
			}
			close(lifecycle.release)
			select {
			case err := <-activated:
				if (err != nil) != rollback {
					t.Fatalf("activation error=%v rollback=%t", err, rollback)
				}
			case <-time.After(3 * time.Second):
				t.Fatal("activation blocked by event stream")
			}
			select {
			case <-streamClosed:
			case <-time.After(3 * time.Second):
				t.Fatal("old stream not rotated")
			}
			want := "new"
			if rollback {
				want = "old"
			}
			select {
			case rec := <-committed:
				if rec.Code != http.StatusOK || rec.Body.String() != want {
					t.Fatalf("queued POST: %d %q, want %s", rec.Code, rec.Body.String(), want)
				}
			case <-time.After(3 * time.Second):
				t.Fatal("queued request did not finish")
			}
			select {
			case got := <-writes:
				if got != want {
					t.Fatalf("POST reached %s, want %s", got, want)
				}
			default:
				t.Fatal("POST never reached backend")
			}
			select {
			case got := <-writes:
				t.Fatalf("unexpected replay or canceled POST reached %s", got)
			default:
			}
		})
	}
}
