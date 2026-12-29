package acquire_test

import (
	"archive/zip"
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/integrated-recorder/core/internal/acquire"
	"github.com/integrated-recorder/core/internal/adapterproto"
	"github.com/integrated-recorder/core/internal/domain"
	"github.com/integrated-recorder/core/internal/server"
	"github.com/integrated-recorder/core/internal/storage"
)

// Fixture for a source plugin exposing the original bytes of two independent
// DASH representations. No Core code needs to understand manifest selection.
func dashTrackBytes(t *testing.T) map[string][]byte {
	t.Helper()
	dir := t.TempDir()
	cmd := exec.Command("ffmpeg", "-nostdin", "-v", "error",
		"-f", "lavfi", "-i", "testsrc2=size=320x180:rate=30",
		"-f", "lavfi", "-i", "anullsrc=r=48000:cl=stereo",
		"-t", "3.6", "-map", "0:v:0", "-map", "1:a:0", "-c:v", "libx264", "-preset", "ultrafast", "-g", "30", "-c:a", "aac",
		"-f", "dash", "-seg_duration", "1", "-adaptation_sets", "id=0,streams=v id=1,streams=a", "index.mpd")
	cmd.Dir = dir
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("DASH fixture: %v %s", err, out)
	}
	tracks := map[string][]byte{}
	for i, name := range []string{"main", "audio"} {
		init, err := os.ReadFile(filepath.Join(dir, fmt.Sprintf("init-stream%d.m4s", i)))
		if err != nil {
			t.Fatal(err)
		}
		parts, err := filepath.Glob(filepath.Join(dir, fmt.Sprintf("chunk-stream%d-*.m4s", i)))
		if err != nil || len(parts) < 2 {
			t.Fatal("missing DASH fragments")
		}
		tracks[name] = init
		for _, f := range parts {
			chunk, err := os.ReadFile(f)
			if err != nil {
				t.Fatal(err)
			}
			tracks[name] = append(tracks[name], chunk...)
		}
		t.Logf("%s: initialization + %d fragments = %d bytes", name, len(parts), len(tracks[name]))
	}
	return tracks
}

func TestIndependentStreamRepresentations(t *testing.T) {
	for _, scenario := range []string{"opaque", "dash", "disconnect"} {
		t.Run(scenario, func(t *testing.T) {
			tracks := map[string][]byte{"main": bytes.Repeat([]byte{0, 47, 1, 3}, 560001), "audio": bytes.Repeat([]byte{9, 0, 0xFE}, 390011)}
			expected := domain.StateCompleted
			if scenario == "dash" {
				if os.Getenv("IR_MPEGTS_FFMPEG_TEST") != "1" {
					t.Skip("requires FFmpeg")
				}
				tracks = dashTrackBytes(t)
			}
			if scenario == "disconnect" {
				expected = domain.StateInterrupted
			}
			sentMain := make(chan struct{})
			source := newIPv4TestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				name := strings.TrimPrefix(r.URL.Path, "/")
				w.Header().Set("Content-Type", "application/octet-stream")
				if name == "audio" && r.Header.Get("X-Main-Only") != "" {
					t.Error("header leaked between independently resolved tracks")
				}
				if name == "main" && r.Header.Get("X-Main-Only") != "true" {
					t.Error("main lost source header")
				}
				if scenario == "disconnect" && name == "audio" {
					select {
					case <-sentMain:
					case <-r.Context().Done():
						return
					}
					w.Header().Set("Content-Length", fmt.Sprint(len(tracks[name])+1))
				}
				_, _ = w.Write(tracks[name])
				if name == "main" {
					close(sentMain)
					if scenario == "disconnect" {
						w.(http.Flusher).Flush()
						<-r.Context().Done()
					}
				}
			}))
			defer source.Close()
			ctx := context.Background()
			root := t.TempDir()
			store, err := storage.New(root)
			if err != nil {
				t.Fatal(err)
			}
			m, err := acquire.NewManager(store, source.Client(), nil, func(context.Context, string) error { return nil })
			if err != nil {
				t.Fatal(err)
			}
			defer m.Close(ctx)
			media := adapterproto.MediaSource{Type: "stream", ManifestURL: source.URL + "/main?private-main", Headers: map[string]string{"X-Main-Only": "true"},
				AdditionalStreams: []adapterproto.StreamTrack{{TrackID: "audio", URL: source.URL + "/audio?private-audio"}}}
			started, err := m.StartResolved(ctx, "fixture", media, nil, "independent originals", nil)
			if err != nil {
				t.Fatal(err)
			}
			var header *domain.Recording
			for deadline := time.Now().Add(8 * time.Second); time.Now().Before(deadline); {
				header, err = m.GetManagementHeader(ctx, started.ID)
				if err != nil {
					t.Fatal(err)
				}
				if header.State != domain.StateRecording {
					break
				}
				time.Sleep(10 * time.Millisecond)
			}
			if header.State != expected {
				t.Fatalf("state=%s: %s", header.State, header.LastError)
			}
			if err := m.Close(ctx); (err == nil) != (expected == domain.StateCompleted) {
				t.Fatalf("close: %v", err)
			}
			store, err = storage.New(root)
			if err != nil {
				t.Fatal(err)
			}
			restored, err := acquire.NewManager(store, nil, nil, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer restored.Close(ctx)
			record, err := restored.Get(started.ID)
			if err != nil || len(record.Tracks) != 2 {
				t.Fatalf("reload: %v", err)
			}
			for name, track := range record.Tracks {
				if track.SourcePlaylistURL != "" || len(track.Segments) == 0 {
					t.Fatal("missing track or retained locator")
				}
				var offset uint64
				for i, u := range track.Segments {
					if u.TrackID != name || u.StreamOffset != offset || u.Sequence != uint64(i+1) {
						t.Fatalf("wrong position for %s", name)
					}
					offset += uint64(u.PayloadSize)
				}
				if scenario == "disconnect" && name == "main" {
					// Cancellation can interrupt the last in-flight read.
					if offset > uint64(len(tracks[name])) {
						t.Fatal("impossible partial size")
					}
					tracks[name] = tracks[name][:offset]
				}
			}
			snapshot, err := restored.BuildArchiveSnapshot(ctx, started.ID, 1, "")
			if err != nil {
				t.Fatalf("snapshot: %v", err)
			}
			if len(snapshot.Content.Objects) != record.SegmentCount() {
				t.Fatal("lost original objects")
			}
			api := server.NewWithOptions(restored, nil, nil, server.Options{Storage: store})
			res := httptest.NewRecorder()
			api.ServeHTTP(res, httptest.NewRequest(http.MethodGet, "/api/recordings/"+started.ID+"/original", nil))
			if res.Code != http.StatusOK || res.Header().Get("Content-Type") != "application/zip" ||
				strings.Contains(res.Header().Get("Content-Disposition"), ".partial.") != (expected == domain.StateInterrupted) {
				t.Fatalf("export headers: %d %v", res.Code, res.Header())
			}
			bundle, err := zip.NewReader(bytes.NewReader(res.Body.Bytes()), int64(res.Body.Len()))
			if err != nil || len(bundle.File) != 2 {
				t.Fatalf("bad original bundle: %v", err)
			}
			for i, name := range []string{"audio", "main"} {
				f := bundle.File[i]
				if f.Name != name+".bin" || f.Method != zip.Store {
					t.Fatal("unexpected media entry")
				}
				input, err := f.Open()
				if err != nil {
					t.Fatal(err)
				}
				got, err := io.ReadAll(input)
				input.Close()
				if err != nil || !bytes.Equal(got, tracks[name]) {
					t.Fatalf("%s content mismatch (%d/%d bytes): %v", name, len(got), len(tracks[name]), err)
				}
				if scenario == "dash" {
					decoder := exec.Command("ffmpeg", "-v", "error", "-xerror", "-i", "pipe:0", "-f", "null", "-")
					decoder.Stdin = bytes.NewReader(got)
					if out, err := decoder.CombinedOutput(); err != nil {
						t.Fatalf("decode %s: %v %s", name, err, out)
					}
				}
			}
		})
	}
}
