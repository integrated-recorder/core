package acquire

import (
	"context"
	"io"
	"net/http"
	"time"

	"github.com/integrated-recorder/core/internal/adapterproto"
	"github.com/integrated-recorder/core/internal/hls"
	"strings"
	"testing"
)

func TestAcquisitionProgressTracksReadAndSeparatesAttempts(t *testing.T) {
	defer clearAcquisitionProgress("recording", "actor")
	ctx := withAcquisitionAttempt(context.Background(), "actor")
	first, finishFirst := trackAcquisitionBody(ctx, "recording", strings.NewReader("abcdef"), -1)
	buf := make([]byte, 2)
	if n, err := first.Read(buf); n != 2 || err != nil {
		t.Fatalf("read = %d, %v", n, err)
	}
	actor := AcquisitionFlowActor{ActorID: "actor"}
	enrichAcquisitionActor("recording", &actor)
	if actor.ReceivedBytes != 2 || actor.TotalBytes != 0 || actor.AttemptID == "" {
		t.Fatalf("first attempt: %+v", actor)
	}
	oldAttempt := actor.AttemptID
	second, finishSecond := trackAcquisitionBody(ctx, "recording", strings.NewReader("xyz"), 3)
	defer finishSecond()
	finishFirst()
	if _, err := io.ReadAll(second); err != nil {
		t.Fatal(err)
	}
	enrichAcquisitionActor("recording", &actor)
	if actor.ReceivedBytes != 3 || actor.TotalBytes != 3 || actor.AttemptID == oldAttempt {
		t.Fatalf("second attempt: %+v", actor)
	}
}

type progressTestBody struct {
	started chan struct{}
	release chan struct{}
	step    int
}

func (b *progressTestBody) Read(p []byte) (int, error) {
	switch b.step {
	case 0:
		b.step++
		return copy(p, "abc"), nil
	case 1:
		b.step++
		close(b.started)
		<-b.release
		return copy(p, "def"), nil
	default:
		return 0, io.EOF
	}
}
func (*progressTestBody) Close() error { return nil }

type progressTestTransport struct{ body *progressTestBody }

func (tr progressTestTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: tr.body, ContentLength: 6, Request: req}, nil
}

func TestAcquisitionProgressRealDownloads(t *testing.T) {
	for _, historical := range []bool{false, true} {
		name := "live"
		if historical {
			name = "historical"
		}
		t.Run(name, func(t *testing.T) {
			body := &progressTestBody{started: make(chan struct{}), release: make(chan struct{})}
			const id = "31313131313131313131313131313131"
			manager, e, _ := newManifestWindowTestManager(t, progressTestTransport{body}, id)
			ctx := withAcquisitionAttempt(context.Background(), "worker")
			defer clearAcquisitionProgress(id, "worker")
			done := make(chan error, 1)
			var spool *historicalPayloadSpool
			if historical {
				var err error
				spool, err = newHistoricalPayloadSpool(t.TempDir())
				if err != nil {
					t.Fatal(err)
				}
				defer spool.close()
			}
			go func() {
				if historical {
					done <- manager.downloadHistoricalToSpool(ctx, hls.MediaSegment{URI: "https://media.example/archive/segment.ts"}, e.media, e, 0, spool)
					return
				}
				payload, err := manager.downloadObjectBufferedOnceAtGenerationScope(ctx, "https://media.example/archive/segment.ts", nil, id, e.media, e, 0, adapterproto.RequestScopeMedia)
				if payload != nil {
					payload.Release()
				}
				done <- err
			}()
			select {
			case <-body.started:
			case err := <-done:
				t.Fatalf("download ended before reading: %v", err)
			case <-time.After(5 * time.Second):
				close(body.release)
				t.Fatal("download did not start")
			}
			actor := AcquisitionFlowActor{ActorID: "worker"}
			enrichAcquisitionActor(id, &actor)
			close(body.release)
			if err := <-done; err != nil {
				t.Fatal(err)
			}
			if actor.ReceivedBytes != 3 || actor.TotalBytes != 6 || actor.AttemptID == "" {
				t.Fatalf("in-flight progress: %+v", actor)
			}
			enrichAcquisitionActor(id, &actor)
			if actor.ReceivedBytes != 6 {
				t.Fatalf("completed progress: %+v", actor)
			}
		})
	}
}
