package acquire_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/integrated-recorder/core/internal/acquire"
	"github.com/integrated-recorder/core/internal/adapterhost"
	"github.com/integrated-recorder/core/internal/domain"
	"github.com/integrated-recorder/core/internal/pluginconfig"
	"github.com/integrated-recorder/core/internal/server"
	"github.com/integrated-recorder/core/internal/storage"
)

func TestDirectStreamArchiveLifecycle(t *testing.T) {
	_, file, _, _ := runtime.Caller(0)
	dir := t.TempDir()
	binaryPath := filepath.Join(dir, "integrated-recorder-adapter-hls")
	build := exec.Command("go", "build", "-o", binaryPath, "./cmd/adapters/hls")
	build.Dir = filepath.Clean(filepath.Join(filepath.Dir(file), "..", ".."))
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("adapter build: %v %s", err, out)
	}
	// Deliberately neither video nor a known container. Packet framing also
	// includes a null record and multiple interleaved RTP SSRCs.
	raw := bytes.Repeat([]byte{0, 1, 0, 3, 4, 0xfe, 0x47, 0x1a, 0xa3, 11, 13}, 201111)
	var packets []byte
	for i := 0; i < 1300; i++ {
		frame := make([]byte, 700)
		frame[0], frame[1] = 0x80, 0x60
		binary.BigEndian.PutUint16(frame[2:], uint16(i/2))
		binary.BigEndian.PutUint32(frame[4:], uint32(i/2*3000))
		binary.BigEndian.PutUint32(frame[8:], uint32(1+i%2))
		packets = binary.BigEndian.AppendUint16(packets, uint16(len(frame)))
		packets = append(packets, frame...)
	}
	packets = append(packets, 0, 0)
	cases := []struct {
		format       string
		kind         domain.UnitKind
		source, want []byte
		state        domain.RecordingState
		container    string
	}{
		{"stream", domain.UnitBytes, raw, raw, domain.StateCompleted, ""},
		{"packet_stream", domain.UnitPackets, packets, packets, domain.StateCompleted, ""},
		{"packet_stream", domain.UnitPackets, append(bytes.Clone(packets), 0, 5, 1), packets, domain.StateInterrupted, ""},
		{"mpegts", domain.UnitMPEGTS, nil, nil, domain.StateCompleted, "mpegts"},
		{"stream", domain.UnitBytes, nil, nil, domain.StateCompleted, "mp4"},
		{"stream", domain.UnitBytes, nil, nil, domain.StateCompleted, "webm"},
	}
	for _, tc := range cases {
		t.Run(tc.format+"/"+string(tc.state)+"/"+tc.container, func(t *testing.T) {
			if tc.container != "" {
				if os.Getenv("IR_MPEGTS_FFMPEG_TEST") != "1" {
					t.Skip("enable with IR_MPEGTS_FFMPEG_TEST=1")
				}
				args := []string{"-nostdin", "-hide_banner", "-loglevel", "error", "-f", "lavfi", "-i", "testsrc2=size=320x180:rate=30", "-f", "lavfi", "-i", "anullsrc=r=48000:cl=stereo", "-t", "7.3", "-g", "60"}
				if tc.container == "webm" {
					args = append(args, "-c:v", "libvpx", "-deadline", "realtime", "-c:a", "libopus")
				} else {
					args = append(args, "-c:v", "libx264", "-preset", "ultrafast", "-c:a", "aac")
				}
				if tc.container == "mp4" {
					args = append(args, "-movflags", "frag_keyframe+empty_moov+default_base_moof")
				}
				cmd := exec.Command("ffmpeg", append(args, "-f", tc.container, "pipe:1")...)
				data, err := cmd.Output()
				if err != nil {
					t.Fatal(err)
				}
				tc.source, tc.want = data, data
			}
			source := newIPv4TestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get("Accept-Encoding") != "identity" {
					t.Error("wire bytes may change")
				}
				w.Header().Set("Content-Type", "application/octet-stream")
				w.(http.Flusher).Flush() // chunked, no Content-Length
				for b := tc.source; len(b) > 0; {
					n := min(1337, len(b))
					if _, err := w.Write(b[:n]); err != nil {
						return
					}
					b = b[n:]
				}
			}))
			defer source.Close()
			ctx := context.Background()
			root := t.TempDir()
			store, err := storage.New(root)
			if err != nil {
				t.Fatal(err)
			}
			c, sec, err := pluginconfig.NewTypedFileStores(root)
			if err != nil {
				t.Fatal(err)
			}
			configs, err := pluginconfig.NewService(c, sec)
			if err != nil {
				t.Fatal(err)
			}
			host, err := adapterhost.Discover(ctx, dir, configs)
			if err != nil {
				t.Fatal(err)
			}
			defer host.Close()
			m, err := acquire.NewManager(store, source.Client(), host, func(context.Context, string) error { return nil })
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = m.Close(ctx) })
			handler := server.NewWithOptions(m, host, configs, server.Options{Storage: store})
			body, _ := json.Marshal(map[string]any{"adapter_id": "hls", "input": map[string]any{"manifest_url": source.URL + "/opaque?signed=never-persist-this", "format": tc.format}})
			cr := httptest.NewRecorder()
			handler.ServeHTTP(cr, httptest.NewRequest(http.MethodPost, "/api/recordings", bytes.NewReader(body)))
			var started domain.Recording
			if cr.Code != http.StatusCreated || json.Unmarshal(cr.Body.Bytes(), &started) != nil || started.ID == "" || started.UnitKind != tc.kind || strings.Contains(cr.Body.String(), "never-persist-this") {
				t.Fatalf("creation status=%d kind=%q id=%q", cr.Code, started.UnitKind, started.ID)
			}
			id := started.ID
			var r *domain.Recording
			deadline := time.Now().Add(10 * time.Second)
			for time.Now().Before(deadline) {
				r, err = m.GetManagementHeader(ctx, id)
				if err != nil {
					t.Fatal(err)
				}
				if r.State != domain.StateRecording {
					break
				}
				time.Sleep(5 * time.Millisecond)
			}
			if r.State != tc.state || r.SegmentCount() == 0 || ((tc.container == "" || tc.kind == domain.UnitMPEGTS) && r.SegmentCount() < 2) {
				t.Fatalf("state=%s count=%d last_error=%s", r.State, r.SegmentCount(), r.LastError)
			}
			if r.Tracks["main"].PayloadBytes != uint64(len(tc.want)) || r.Tracks["main"].SourcePlaylistURL != "" || (r.Duration() > 0) != tc.kind.HLSPlayable() {
				t.Fatalf("incorrect stream summary bytes=%d duration=%.3f", r.Tracks["main"].PayloadBytes, r.Duration())
			}
			if tc.state == domain.StateCompleted {
				// The request observes the natural EOF, then joins cleanup. The
				// original must be sealable without restarting the process.
				if _, err := m.StopContext(ctx, id); err != nil {
					t.Fatal(err)
				}
				if err := m.SealArchiveContext(ctx, id); err != nil {
					t.Fatal(err)
				}
			}
			if err := m.Close(ctx); tc.state == domain.StateInterrupted {
				if err == nil || err.Error() != r.LastError || r.LastError == "" {
					t.Fatalf("missing terminal input error: %v", err)
				}
			} else if err != nil {
				t.Fatal(err)
			}
			store, err = storage.New(root)
			if err != nil {
				t.Fatal(err)
			}
			reloaded, err := acquire.NewManager(store, nil, nil, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer reloaded.Close(ctx)
			full, err := reloaded.Get(id)
			if err != nil {
				t.Fatal(err)
			}
			if tc.state == domain.StateCompleted && (!full.ArchiveSealed || full.State != domain.StateCompleted) {
				t.Fatal("natural EOF lost seal or changed state after restart")
			}
			if full.State != tc.state || full.UnitKind != tc.kind || full.SegmentCount() != r.SegmentCount() {
				t.Fatal("identity changed after reload")
			}
			var offset uint64
			for i, u := range full.Tracks["main"].Segments {
				if u.UnitKind != tc.kind || u.StreamOffset != offset || u.Sequence != uint64(i+1) || u.ArchiveOrdinal != u.Sequence || strings.Contains(u.SourceURI, "never-persist-this") {
					t.Fatalf("unit %d lost identity", i)
				}
				offset += uint64(u.PayloadSize)
			}
			if offset != uint64(len(tc.want)) {
				t.Fatalf("reloaded bytes %d != %d", offset, len(tc.want))
			}
			snap, err := reloaded.BuildArchiveSnapshot(ctx, id, 1, "")
			if err != nil {
				t.Fatal(err)
			}
			if len(snap.Content.Objects) != r.SegmentCount() || (r.SegmentCount() > 1 && snap.Content.Objects[1].Coordinate.StreamOffset == 0) || snap.Content.Objects[0].Coordinate.UnitKind != tc.kind {
				t.Fatal("snapshot dropped stream coordinates")
			}
			api := server.NewWithOptions(reloaded, host, configs, server.Options{Storage: store})
			get := func(suffix string) *httptest.ResponseRecorder {
				rec := httptest.NewRecorder()
				api.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/recordings/"+id+suffix, nil))
				return rec
			}
			original := get("/original")
			if original.Code != http.StatusOK || !bytes.Equal(original.Body.Bytes(), tc.want) || original.Header().Get("Content-Length") != fmt.Sprint(len(tc.want)) {
				t.Fatalf("original export status=%d bytes=%d/%d", original.Code, original.Body.Len(), len(tc.want))
			}
			if tc.container != "" {
				decoder := exec.Command("ffmpeg", "-v", "error", "-xerror", "-i", "pipe:0", "-map", "0:v:0", "-map", "0:a:0", "-f", "null", "-")
				decoder.Stdin = bytes.NewReader(original.Body.Bytes())
				if out, err := decoder.CombinedOutput(); err != nil {
					t.Fatalf("decode downloaded %s: %v: %.300s", tc.container, err, out)
				}
			}
			if tc.state == domain.StateInterrupted && !strings.Contains(original.Header().Get("Content-Disposition"), ".partial") {
				t.Fatal("interrupted original not labeled as a prefix")
			}
			for _, suffix := range []string{"/play/master.m3u8", "/play/tracks/main/playlist.m3u8", "/play/segments/" + full.Tracks["main"].Segments[0].ID} {
				res := get(suffix)
				if tc.kind.HLSPlayable() && res.Code != 200 || !tc.kind.HLSPlayable() && res.Code != http.StatusConflict {
					t.Fatalf("%s: HTTP %d", suffix, res.Code)
				}
			}
			// Same-length tampering must not be disclosed by original download.
			u := full.Tracks["main"].Segments[0]
			file, err := store.OpenPayload(id, u.StoragePath)
			if err != nil {
				t.Fatal(err)
			}
			filePath := file.Name()
			file.Close()
			if err := os.WriteFile(filePath, bytes.Repeat([]byte{31}, int(u.PayloadSize)), 0600); err != nil {
				t.Fatal(err)
			}
			if res := get("/original"); res.Code != http.StatusServiceUnavailable {
				t.Fatalf("corrupt unit returned %d", res.Code)
			}
			t.Logf("%d bytes in %d units, %.3fs, restart and snapshot verified", len(tc.want), r.SegmentCount(), r.Duration())
		})
	}
}
