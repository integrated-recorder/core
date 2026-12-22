package acquire

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/integrated-recorder/core/internal/archiveindex"
	"github.com/integrated-recorder/core/internal/hls"
)

func TestHistoricalActorEndsWhenItsDownloadFinishes(t *testing.T) {
	blocked := make(chan struct{})
	release := make(chan struct{}, 1)
	defer close(release)
	transport := testRoundTripper(func(req *http.Request) (*http.Response, error) {
		if strings.HasSuffix(req.URL.Path, "/slow.ts") {
			close(blocked)
			select {
			case <-release:
			case <-req.Context().Done():
				return nil, req.Context().Err()
			}
		}
		return &http.Response{StatusCode: 200, Header: make(http.Header), Body: io.NopCloser(strings.NewReader("data")), ContentLength: 4, Request: req}, nil
	})
	const id = "41414141414141414141414141414141"
	manager, e, _ := newManifestWindowTestManager(t, transport, id)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	work := []historicalRecoveryWork{
		{source: hls.MediaSegment{URI: "https://media.example/fast.ts"}, coordinate: archiveindex.Coordinate{Sequence: 1}},
		{source: hls.MediaSegment{URI: "https://media.example/slow.ts"}, coordinate: archiveindex.Coordinate{Sequence: 2}},
	}
	done := make(chan error, 1)
	go func() {
		_, cleanup, err := manager.fetchHistoricalWindow(ctx, id, e.media, e, 0, work)
		if cleanup != nil {
			_ = cleanup()
		}
		done <- err
	}()
	select {
	case <-blocked:
	case err := <-done:
		t.Fatalf("fetch ended before slow request: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for {
		e.mu.Lock()
		_, fast := e.historicalWorkers[segmentTaskKey{sequence: 1}]
		_, slow := e.historicalWorkers[segmentTaskKey{sequence: 2}]
		e.mu.Unlock()
		if !fast && slow {
			release <- struct{}{}
			if err := <-done; err != nil {
				t.Fatal(err)
			}
			return
		}
		select {
		case <-ticker.C:
		case <-ctx.Done():
			t.Fatal("completed download still owns a historical actor")
		}
	}
}
