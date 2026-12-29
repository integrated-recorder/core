package supervisor

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"
)

func TestUIAssetsFetchOnlyBoundedPublicStaticFiles(t *testing.T) {
	var requests []string
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests = append(requests, r.URL.Path)
		if r.Header.Get("Cookie") != "" || r.Header.Get("Authorization") != "" {
			t.Error("unexpected credentials")
		}
		switch r.URL.Path {
		case uiAssetIndexPath:
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode([]string{"page-abcdefgh.js", "style-12345678.css"})
		case uiAssetPrefix + "page-abcdefgh.js":
			w.Header().Set("Content-Type", "text/javascript")
			w.Header().Set("Set-Cookie", "secret=1")
			_, _ = io.WriteString(w, "export const x = 1")
		case uiAssetPrefix + "style-12345678.css":
			w.Header().Set("Content-Type", "text/css")
			_, _ = io.WriteString(w, "body {}")
		default:
			t.Errorf("unexpected request %s", r.URL.Path)
			http.NotFound(w, r)
		}
	}))
	defer backend.Close()
	target, _ := url.Parse(backend.URL)
	assets := fetchUIAssets(context.Background(), target)
	if len(assets) != 2 || len(requests) != 3 {
		t.Fatalf("assets=%d requests=%v", len(assets), requests)
	}
	cache := uiAssetCache{snapshots: []uiSnapshot{{id: "old", assets: assets}}}
	for _, method := range []string{http.MethodGet, http.MethodHead} {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(method, uiAssetPrefix+"page-abcdefgh.js", nil)
		if !cache.serve(rec, req, uiAssetRequestName(req)) || rec.Code != 200 {
			t.Fatalf("%s: status %d", method, rec.Code)
		}
		if rec.Header().Get("Set-Cookie") != "" || rec.Header().Get("Content-Type") != "text/javascript; charset=utf-8" {
			t.Fatalf("unexpected headers %v", rec.Header())
		}
		if (method == http.MethodHead) != (rec.Body.Len() == 0) {
			t.Fatalf("%s: unexpected body %q", method, rec.Body.String())
		}
	}
	for _, raw := range []string{"/api/secret", uiAssetPrefix + "index.html", uiAssetPrefix + "page-abcdefgh.js?x=1", uiAssetPrefix + "../page-abcdefgh.js", uiAssetPrefix + "page-abcdefgh.js%2fextra"} {
		req := httptest.NewRequest(http.MethodGet, raw, nil)
		if uiAssetRequestName(req) != "" {
			t.Errorf("accepted %s", raw)
		}
	}
	if uiAssetRequestName(httptest.NewRequest(http.MethodPost, uiAssetPrefix+"page-abcdefgh.js", nil)) != "" {
		t.Fatal("accepted POST")
	}
}

func TestUIAssetsRejectUnsafeIndexRedirectAndContent(t *testing.T) {
	for _, tc := range []struct {
		name     string
		index    []string
		response func(http.ResponseWriter, *http.Request)
	}{
		{"traversal", []string{"../secret.js"}, nil},
		{"duplicate", []string{"page-abcdefgh.js", "page-abcdefgh.js"}, nil},
		{"redirect", []string{"page-abcdefgh.js"}, func(w http.ResponseWriter, r *http.Request) { http.Redirect(w, r, "/api/secret", 302) }},
		{"html", []string{"page-abcdefgh.js"}, func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "text/html")
			_, _ = io.WriteString(w, "<html>secret</html>")
		}},
		{"oversized", []string{"page-abcdefgh.js"}, func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "text/javascript")
			_, _ = io.WriteString(w, strings.Repeat("x", maxUIAssetBytes+1))
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == uiAssetIndexPath {
					w.Header().Set("Content-Type", "application/json")
					_ = json.NewEncoder(w).Encode(tc.index)
					return
				}
				if r.URL.Path == "/api/secret" {
					t.Error("followed redirect")
				}
				if tc.response == nil {
					t.Error("requested invalid name")
					return
				}
				tc.response(w, r)
			}))
			defer backend.Close()
			target, _ := url.Parse(backend.URL)
			if got := fetchUIAssets(context.Background(), target); got != nil {
				t.Fatal("accepted unsafe snapshot")
			}
		})
	}
	if got := fetchUIAssets(context.Background(), &url.URL{Scheme: "http", Host: "example.com:80"}); got != nil {
		t.Fatal("accepted non-loopback target")
	}
}

func TestUIAssetFallbackPrefersActiveControl(t *testing.T) {
	old := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case uiAssetIndexPath:
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `["page-abcdefgh.js"]`)
		case uiAssetPrefix + "page-abcdefgh.js":
			w.Header().Set("Content-Type", "text/javascript")
			_, _ = io.WriteString(w, "old")
		default:
			http.NotFound(w, r)
		}
	}))
	defer old.Close()
	active := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == uiAssetPrefix+"active-12345678.js" {
			_, _ = io.WriteString(w, "active")
			return
		}
		http.NotFound(w, r)
	}))
	defer active.Close()
	s := newTestSupervisor(t, &fakeLauncher{}, ReadinessFunc(func(context.Context, ProcessSpec, Child) error { return nil }), &fakeLifecycle{})
	if err := s.StageGeneration(context.Background(), fakeGeneration(generationA, old.URL)); err != nil {
		t.Fatal(err)
	}
	if err := s.ActivateControl(context.Background(), generationA); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(3 * time.Second)
	for {
		s.uiAssets.mu.Lock()
		ready := len(s.uiAssets.snapshots) > 0
		s.uiAssets.mu.Unlock()
		if ready {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("snapshot not warmed")
		}
		time.Sleep(time.Millisecond)
	}
	if err := s.StageGeneration(context.Background(), fakeGeneration(generationB, active.URL)); err != nil {
		t.Fatal(err)
	}
	if err := s.ActivateControl(context.Background(), generationB); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		path, body string
		status     int
	}{
		{uiAssetPrefix + "page-abcdefgh.js", "old", 200},
		{uiAssetPrefix + "active-12345678.js", "active", 200},
		{uiAssetPrefix + "missing-12345678.js", "", 404},
		{"/api/private", "", 404},
	} {
		rec := httptest.NewRecorder()
		s.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, tc.path, nil))
		if rec.Code != tc.status || (tc.status == 200 && rec.Body.String() != tc.body) {
			t.Errorf("%s: status=%d body=%q", tc.path, rec.Code, rec.Body.String())
		}
	}
	if err := s.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func TestUIAssetPluginOnlyGenerationDoesNotEvictPreviousWebBuild(t *testing.T) {
	backend := func(name, body string) *httptest.Server {
		return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case uiAssetIndexPath:
				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode([]string{name})
			case uiAssetPrefix + name:
				w.Header().Set("Content-Type", "text/javascript")
				_, _ = io.WriteString(w, body)
			default:
				http.NotFound(w, r)
			}
		}))
	}
	a := backend("page-aaaaaaaa.js", "web A")
	b := backend("page-bbbbbbbb.js", "web B")
	pluginB := backend("page-bbbbbbbb.js", "web B")
	defer a.Close()
	defer b.Close()
	defer pluginB.Close()
	var cache uiAssetCache
	defer cache.close()
	warm := func(id, address string) {
		t.Helper()
		target, err := url.Parse(address)
		if err != nil {
			t.Fatal(err)
		}
		cache.warm(id, target)
		deadline := time.NewTimer(3 * time.Second)
		defer deadline.Stop()
		tick := time.NewTicker(time.Millisecond)
		defer tick.Stop()
		for {
			cache.mu.Lock()
			ready := len(cache.snapshots) > 0 && cache.snapshots[0].id == id
			cache.mu.Unlock()
			if ready {
				return
			}
			select {
			case <-deadline.C:
				t.Fatalf("snapshot %s did not warm", id)
			case <-tick.C:
			}
		}
	}
	warm("A", a.URL)
	warm("B", b.URL)
	warm("B-plugin-only", pluginB.URL)
	cache.mu.Lock()
	ids := make([]string, len(cache.snapshots))
	for i, snapshot := range cache.snapshots {
		ids[i] = snapshot.id
	}
	cache.mu.Unlock()
	if len(ids) != 2 || ids[0] != "B-plugin-only" || ids[1] != "A" {
		t.Fatalf("retained snapshots = %v, want [B-plugin-only A]", ids)
	}
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, uiAssetPrefix+"page-aaaaaaaa.js", nil)
	if !cache.serve(rec, req, uiAssetRequestName(req)) || rec.Body.String() != "web A" {
		t.Fatalf("previous web asset unavailable: status=%d body=%q", rec.Code, rec.Body.String())
	}
}
