package acquire

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/integrated-recorder/core/internal/adapterproto"
	"github.com/integrated-recorder/core/internal/domain"
	"github.com/integrated-recorder/core/internal/storage"
)

func streamTestManager(t *testing.T, client *http.Client, validator SourceValidator) (*Manager, *storage.Store) {
	t.Helper()
	store, err := storage.New(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	manager, err := NewManager(store, client, emptyResolver{}, validator)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = manager.Close(context.Background()) })
	return manager, store
}

func TestContinuousSourcesRetainNetworkAndMediaChecks(t *testing.T) {
	manager, _ := streamTestManager(t, nil, nil)
	for _, media := range []adapterproto.MediaSource{
		{Type: "stream", ManifestURL: "http://127.0.0.1/media"},
		{Type: "stream", ManifestURL: "https://8.8.8.8/video", AdditionalStreams: []adapterproto.StreamTrack{{TrackID: "audio", URL: "http://127.0.0.1/audio"}}},
		{Type: "mpegts", ManifestURL: "http://[::1]/ts"},
		{Type: "packet_stream", ManifestURL: "file:///private/input"},
		{Type: "stream", ManifestURL: "https://user:password@media.example/"},
		{Type: "stream", ManifestURL: "https://media.example/live", StreamRef: "locator"},
		{Type: "stream", StreamRef: "locator"},
		{Type: "stream", ManifestURL: "https://media.example/live", Refresh: []byte("{}")},
		{Type: "packet_stream", ManifestURL: "https://media.example/live", RefreshPolicy: &adapterproto.RefreshPolicy{}},
		{Type: "unknown", ManifestURL: "https://media.example/live"},
	} {
		if _, err := manager.StartResolved(context.Background(), "fixture", media, nil, "invalid", nil); err == nil {
			t.Fatal("accepted invalid media source")
		}
	}
	if len(manager.List()) != 0 {
		t.Fatal("invalid input created a recording")
	}
}

func TestContinuousHTTPRejectsErrorsAndKeepsValidInterruptedPrefix(t *testing.T) {
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Source-Key") != "" {
			t.Error("source header crossed origins")
		}
		w.Header().Set("Content-Type", "application/octet-stream")
		_, _ = w.Write([]byte("redirected"))
	}))
	defer target.Close()
	source := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Source-Key") != "fixture" {
			t.Error("missing source header")
		}
		w.Header().Set("Content-Type", "application/octet-stream")
		switch r.URL.Path {
		case "/redirect":
			http.Redirect(w, r, target.URL, http.StatusTemporaryRedirect)
			return
		case "/denied":
			w.WriteHeader(http.StatusForbidden)
		case "/range":
			w.Header().Set("Content-Range", "bytes 0-2/4")
		case "/encoded":
			w.Header().Set("Content-Encoding", "br")
		case "/playlist":
			w.Header().Set("Content-Type", "application/vnd.apple.mpegurl")
		case "/dash":
			w.Header().Set("Content-Type", "application/dash+xml")
		case "/login":
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
		case "/truncated":
			w.Header().Set("Content-Length", "30")
		case "/idle":
			_, _ = w.Write([]byte("safe"))
			w.(http.Flusher).Flush()
			<-r.Context().Done()
			return
		case "/chunked":
			// The complete response takes longer than one idle period.
			for i := 0; i < 5; i++ {
				_, _ = fmt.Fprint(w, "x")
				w.(http.Flusher).Flush()
				time.Sleep(120 * time.Millisecond)
			}
			return
		}
		_, _ = w.Write([]byte("xyz"))
	}))
	defer source.Close()
	client := source.Client()
	client.Timeout = 450 * time.Millisecond
	manager, store := streamTestManager(t, client, func(context.Context, string) error { return nil })
	for _, test := range []struct {
		path     string
		state    domain.RecordingState
		expected string
	}{
		{"redirect", domain.StateCompleted, "redirected"},
		{"chunked", domain.StateCompleted, "xxxxx"},
		{"idle", domain.StateInterrupted, "safe"},
		{"truncated", domain.StateInterrupted, "xyz"},
		{"range", domain.StateInterrupted, ""},
		{"encoded", domain.StateInterrupted, ""},
		{"playlist", domain.StateInterrupted, ""},
		{"dash", domain.StateInterrupted, ""},
		{"denied", domain.StateInterrupted, ""},
		{"login", domain.StateInterrupted, ""},
	} {
		t.Run(test.path, func(t *testing.T) {
			ctx := context.Background()
			m := adapterproto.MediaSource{Type: "stream", ManifestURL: source.URL + "/" + test.path + "?private-locator", Headers: map[string]string{"X-Source-Key": "fixture"}}
			r, err := manager.StartResolved(ctx, "fixture", m, nil, "source", nil)
			if err != nil {
				t.Fatal(err)
			}
			waitForRecordingState(t, manager, r.ID, test.state)
			header, err := manager.GetManagementHeader(ctx, r.ID)
			if err != nil {
				t.Fatal(err)
			}
			if strings.Contains(header.LastError, "private-locator") || header.Tracks["main"].SourcePlaylistURL != "" ||
				header.Tracks["main"].PayloadBytes != uint64(len(test.expected)) {
				t.Fatal("unexpected bytes or retained private source")
			}
			if test.expected != "" {
				var got bytes.Buffer
				err := store.VisitOriginal(ctx, header, "main", func(b []byte) error { _, e := got.Write(b); return e })
				if err != nil || got.String() != test.expected {
					t.Fatalf("original mismatch %v", err)
				}
			}
		})
	}
}
