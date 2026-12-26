package server

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/integrated-recorder/core/internal/acquire"
	"github.com/integrated-recorder/core/internal/adapterproto"
	"github.com/integrated-recorder/core/internal/authn"
	"github.com/integrated-recorder/core/internal/domain"
	"github.com/integrated-recorder/core/internal/management"
	"github.com/integrated-recorder/core/internal/recordquery"
	"github.com/integrated-recorder/core/internal/sourceinfo"
	"github.com/integrated-recorder/core/internal/storage"
	"github.com/integrated-recorder/core/internal/watch"
)

func TestChannelLibraryUsesStableIdentityAndRecordingCursors(t *testing.T) {
	root := t.TempDir()
	store, err := storage.New(root)
	if err != nil {
		t.Fatal(err)
	}
	products, err := management.Open(root)
	if err != nil {
		t.Fatal(err)
	}
	var first sourceinfo.Source
	for i, ch := range []string{"a", "b", "c", "d", "e"} {
		rec := writeProductRecording(t, store, strings.Repeat(ch, 32), domain.StateCompleted)
		rec.StartedAt = time.Date(2025, 1, 1, 0, i, 0, 0, time.UTC)
		rec.CreatedAt = rec.StartedAt
		end := rec.StartedAt.Add(4 * time.Second)
		rec.StoppedAt = &end
		if err := store.SaveRecording(rec); err != nil {
			t.Fatal(err)
		}
		if i == 4 {
			continue
		}
		p := sourceinfo.Public{ChannelID: "caster-1", ChannelName: "Old name", Title: "Original live title", Category: "게임"}
		session := "one"
		if i > 1 {
			session = "two"
			p.ChannelName = "Current name"
		}
		if i == 3 {
			p.ChannelID = "caster-2"
		}
		src := p.Source(rec.AdapterID, session)
		if i == 0 {
			first = src
		}
		if err := products.RecordSource(rec.ID, rec.AdapterID, src); err != nil {
			t.Fatal(err)
		}
	}
	manager, err := acquire.NewManager(store, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer manager.Close(context.Background())
	handler := NewWithOptions(manager, nil, nil, Options{Management: products})
	get := func(path string, status int, target any) {
		t.Helper()
		res := httptest.NewRecorder()
		handler.ServeHTTP(res, httptest.NewRequest(http.MethodGet, path, nil))
		if res.Code != status || strings.Contains(res.Body.String(), "private.invalid") {
			t.Fatalf("path %q got %d", path, res.Code)
		}
		if target != nil {
			if err := json.Unmarshal(res.Body.Bytes(), target); err != nil {
				t.Fatal(err)
			}
		}
	}
	var dashboard struct {
		Recent []struct {
			Source *sourceinfo.Source `json:"source"`
		} `json:"recent_recordings"`
	}
	get("/api/dashboard", 200, &dashboard)
	if len(dashboard.Recent) != 5 || dashboard.Recent[0].Source != nil ||
		dashboard.Recent[1].Source == nil || dashboard.Recent[1].Source.ChannelName != "Current name" ||
		dashboard.Recent[4].Source == nil || dashboard.Recent[4].Source.ChannelName != "Old name" {
		t.Fatal("dashboard lost per-record channel identity or attributed a legacy recording")
	}
	var global struct {
		Results []map[string]any `json:"results"`
	}
	get("/api/search?q="+url.QueryEscape("Current name"), 200, &global)
	if len(global.Results) != 2 {
		t.Fatalf("global name search returned %d results", len(global.Results))
	}
	var page channelPage
	get("/api/v2/channels?limit=1", 200, &page)
	if page.Total != 2 || len(page.Items) != 1 || page.Unclassified != 1 || page.NextCursor == "" || page.Items[0].ChannelID != "caster-2" {
		t.Fatalf("wrong channel counts %+v", page)
	}
	var next channelPage
	get("/api/v2/channels?cursor="+page.NextCursor, 200, &next)
	if len(next.Items) != 1 {
		t.Fatal("missing page")
	}
	g := next.Items[0]
	if g.ChannelName != "Current name" || g.ChannelID != "caster-1" || g.RecordingCount != 3 || g.BroadcastCount != 2 || g.MediaPayloadSizeBytes != int64(3*len("original-media-payload")) {
		t.Fatalf("wrong aggregation %+v", g)
	}
	get("/api/v2/channels?q=changed&cursor="+page.NextCursor, 400, nil)
	get("/api/v2/channels?unknown=1", 400, nil)
	get("/api/v2/recordings?channel=other", 400, nil)
	get("/api/v2/recordings?channel="+first.ChannelKey+"&channel="+first.ChannelKey, 400, nil)
	var result recordquery.Result
	get("/api/v2/recordings?channel="+first.ChannelKey+"&broadcast="+first.BroadcastKey+"&limit=1", 200, &result)
	if result.Total != 2 || result.NextCursor == "" || len(result.Items) != 1 || result.Items[0].Source == nil || result.Items[0].Source.ChannelID != "caster-1" {
		t.Fatalf("wrong group page %+v", result)
	}
	get("/api/v2/recordings?channel="+first.ChannelKey+"&cursor="+result.NextCursor, 400, nil)
	get("/api/v2/recordings?q="+url.QueryEscape("original live title"), 200, &result)
	if result.Total != 4 || result.Items[0].Source.Title != "Original live title" {
		t.Fatal("lost the separate broadcast title")
	}
	get("/api/v2/recordings?q="+url.QueryEscape("게임"), 200, &result)
	if result.Total != 4 {
		t.Fatal("category search missed records")
	}
	get("/api/v2/recordings?channel="+first.ChannelKey, 200, &result)
	if result.Total != 3 {
		t.Fatal("channel search missed parts")
	}
	var detail struct {
		Source *sourceinfo.Source `json:"source"`
	}
	get("/api/recordings/"+strings.Repeat("a", 32)+"/metadata", 200, &detail)
	if detail.Source == nil || detail.Source.ChannelKey != first.ChannelKey || detail.Source.BroadcastKey != first.BroadcastKey || detail.Source.Category != "게임" {
		t.Fatal("the recording detail lost its public channel or broadcast")
	}
	detail.Source = nil
	get("/api/recordings/"+strings.Repeat("e", 32)+"/metadata", 200, &detail)
	if detail.Source != nil {
		t.Fatal("legacy recordings must not inherit an unrelated channel")
	}
}

func TestPreviewProjectsOnlyVerifiedDisplayFields(t *testing.T) {
	watch := adapterproto.WatchCheckResult{State: "live", SessionRef: "private", Media: &adapterproto.MediaSource{
		ManifestURL: "https://private.invalid/token", Headers: map[string]string{"X-Key": "private"},
		Metadata: json.RawMessage(`{"title":"private","integrated_recorder_public_v1":{"channel_id":"channel","title":"live title","access":"age_restricted","extra":"private"}}`)}}
	result := previewView(watch)
	raw, _ := json.Marshal(result)
	if result.Access != "age_restricted" || result.Title != "live title" || strings.Contains(string(raw), "private") {
		t.Fatal("bad preview boundary")
	}
	watch.State = "offline"
	if got := previewView(watch); got.State != "offline" || got.Access != "" || got.Title != "" {
		t.Fatal("offline source disclosed stale data")
	}
}

// Reuse prepared summaries to isolate server-side paging allocations from
// storage or IPC. Historical records without a public source must remain visible
// in the unclassified count without loading their manifests.
type channelBenchmarkManager struct {
	recordingManager
	rows []*domain.Recording
}

type summarySequence struct {
	recordingManager
	pages []struct {
		values []*domain.Recording
		next   string
	}
}

func (m *summarySequence) ListForManagementPage(_ context.Context, _ string, _ int) ([]*domain.Recording, string, error) {
	if len(m.pages) == 0 {
		return nil, "", fmt.Errorf("unexpected summary page")
	}
	p := m.pages[0]
	m.pages = m.pages[1:]
	return p.values, p.next, nil
}

func TestVisitManagementSummariesChecksHighWaterAndCancellation(t *testing.T) {
	type page = struct {
		values []*domain.Recording
		next   string
	}
	a, b, c := &domain.Recording{ID: "a"}, &domain.Recording{ID: "b"}, &domain.Recording{ID: "c"}
	rows := func(rs ...*domain.Recording) []*domain.Recording { return rs }
	for _, tc := range []struct {
		name string
		seq  []page
	}{
		{"duplicate across pages", []page{{rows(a), "a"}, {rows(a, b), ""}}},
		{"behind deletion cursor", []page{{rows(a), "b"}, {rows(b), ""}}},
		{"descending", []page{{rows(c, b), ""}}},
		{"cursor behind row", []page{{rows(a, c), "b"}, {rows(c), ""}}},
		{"stalled", []page{{nil, "a"}, {nil, "a"}, {nil, ""}}},
		{"nil row", []page{{rows(nil), ""}}},
		{"provider stopped", []page{{rows(a), "a"}}},
		{"oversized", []page{{make([]*domain.Recording, storage.ManagementPageLimit+1), ""}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := visitManagementSummaries(context.Background(), &summarySequence{pages: tc.seq}, func(*domain.Recording) {}); err == nil {
				t.Fatal("invalid provider page accepted")
			}
		})
	}
	seq := &summarySequence{pages: []page{{rows(a), "a"}, {nil, "b"}, {rows(c), ""}}}
	var ids string
	if err := visitManagementSummaries(context.Background(), seq, func(r *domain.Recording) { ids += r.ID }); err != nil || ids != "ac" {
		t.Fatalf("deletion gap: %v %q", err, ids)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	seq = &summarySequence{pages: []page{{rows(a, b), ""}}}
	ids = ""
	err := visitManagementSummaries(ctx, seq, func(r *domain.Recording) { ids += r.ID; cancel() })
	if err != context.Canceled || ids != "a" {
		t.Fatalf("cancelled scan: %v %q", err, ids)
	}
}

func (m *channelBenchmarkManager) ListForManagementPage(_ context.Context, cursor string, limit int) ([]*domain.Recording, string, error) {
	start := sort.Search(len(m.rows), func(i int) bool { return m.rows[i].ID > cursor })
	end := min(start+limit, len(m.rows))
	next := ""
	if end < len(m.rows) {
		next = m.rows[end-1].ID
	}
	return m.rows[start:end], next, nil
}

func BenchmarkChannelsLegacy100k(b *testing.B) {
	products, err := management.Open(b.TempDir())
	if err != nil {
		b.Fatal(err)
	}
	mgr := &channelBenchmarkManager{rows: make([]*domain.Recording, 100_000)}
	for i := range mgr.rows {
		mgr.rows[i] = &domain.Recording{ID: fmt.Sprintf("%032x", i+1), AdapterID: "fixture"}
	}
	srv := &Server{manager: mgr, products: products}
	request := httptest.NewRequest(http.MethodGet, "/api/v2/channels?limit=20", nil)
	b.ReportAllocs()
	b.ResetTimer()
	for n := 0; n < b.N; n++ {
		w := httptest.NewRecorder()
		srv.channelsQuery(w, request)
		if w.Code != 200 || !strings.Contains(w.Body.String(), `"unclassified_count":100000`) {
			b.Fatal(w.Code)
		}
	}
}

// Measure the public query handler, including projection, sorting and encoding.
// The simulated engine returns a fixed window of preloaded headers per call.
func BenchmarkRecordingListHandler100k(b *testing.B) {
	mgr := &channelBenchmarkManager{rows: make([]*domain.Recording, 100_000)}
	for i := range mgr.rows {
		mgr.rows[i] = &domain.Recording{ID: fmt.Sprintf("%032x", i+1), AdapterID: "fixture", Title: "Public title",
			State: domain.StateCompleted, StartedAt: time.Unix(int64((i*65537)%100000), 0)}
	}
	srv := &Server{manager: mgr}
	request := httptest.NewRequest(http.MethodGet, "/api/v2/recordings?limit=25", nil)
	b.ReportAllocs()
	b.ResetTimer()
	for n := 0; n < b.N; n++ {
		w := httptest.NewRecorder()
		srv.recordingsQuery(w, request)
		if w.Code != 200 || !strings.Contains(w.Body.String(), `"total":100000`) {
			b.Fatal(w.Code)
		}
	}
}

func TestRecordingWatchLinksRequireWatchReadAndNeverIncludeInputs(t *testing.T) {
	root := t.TempDir()
	store, err := storage.New(root)
	if err != nil {
		t.Fatal(err)
	}
	recordingID, watchID := strings.Repeat("a", 32), strings.Repeat("c", 32)
	writeProductRecording(t, store, recordingID, domain.StateCompleted)
	monitors, err := watch.Open(root)
	if err != nil {
		t.Fatal(err)
	}
	if err := monitors.Create(watch.Definition{ID: watchID, AdapterID: "example", PreviewMode: "disabled", Input: json.RawMessage(`{"channel":"sensitive-input"}`), CheckIntervalSeconds: 60, CreatedAt: time.Now(), UpdatedAt: time.Now()}, nil, watch.Runtime{State: watch.StateDisabled}); err != nil {
		t.Fatal(err)
	}
	if err := monitors.SaveRelation(watch.RecordingRelation{RecordingID: recordingID, WatchID: watchID, PartIndex: 1, CreatedAt: time.Now(), SessionDigest: "sensitive-digest"}); err != nil {
		t.Fatal(err)
	}
	watches, err := watch.New(root, struct{ watch.AdapterRuntime }{}, struct{ watch.RecordingManager }{}, watch.Options{})
	if err != nil {
		t.Fatal(err)
	}
	manager, err := acquire.NewManager(store, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer manager.Close(context.Background())
	s := &Server{manager: manager, watches: watches}
	for _, permitted := range []bool{false, true} {
		p := serverTestPrincipal(authn.RoleOwner)
		if !permitted {
			p.Permissions = []authn.Permission{authn.PermissionRecordingRead}
		}
		r := httptest.NewRequest(http.MethodGet, "/api/v2/recordings", nil)
		w := httptest.NewRecorder()
		s.recordingsQuery(w, r.WithContext(authn.WithPrincipal(r.Context(), p)))
		if w.Code != 200 || !strings.Contains(w.Body.String(), recordingID) || strings.Contains(w.Body.String(), watchID) != permitted || strings.Contains(w.Body.String(), "sensitive-") {
			t.Fatalf("unexpected origin visibility for watch.read=%t: status %d", permitted, w.Code)
		}
		w = httptest.NewRecorder()
		s.dashboard(w, r.WithContext(authn.WithPrincipal(r.Context(), p)))
		var dash dashboardResponse
		if w.Code != http.StatusOK || json.Unmarshal(w.Body.Bytes(), &dash) != nil {
			t.Fatalf("dashboard unavailable for watch.read=%t: status %d", permitted, w.Code)
		}
		if (dash.Watches != nil) != permitted || (permitted && dash.Watches["total"] != 1) {
			t.Fatalf("unexpected dashboard watch visibility for watch.read=%t", permitted)
		}
	}
}

func TestChannelsRejectInvalidCursorBeforeVisitingSummaries(t *testing.T) {
	products, err := management.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	items := []recordquery.Item{
		{ID: "a", Title: "original", ResourceType: "channel-v1", StartedAt: time.Unix(2, 0)},
		{ID: "b", Title: "original", ResourceType: "channel-v1", StartedAt: time.Unix(1, 0)},
	}
	channelPage, err := recordquery.Page(items, recordquery.Query{ResourceType: "channel-v1", Limit: 1})
	if err != nil || channelPage.NextCursor == "" {
		t.Fatalf("channel cursor: %v", err)
	}
	recordingPage, err := recordquery.Page(items, recordquery.Query{Limit: 1})
	if err != nil || recordingPage.NextCursor == "" {
		t.Fatalf("recording cursor: %v", err)
	}
	raw, err := base64.RawURLEncoding.DecodeString(channelPage.NextCursor)
	if err != nil {
		t.Fatal(err)
	}
	var cursor map[string]any
	if err := json.Unmarshal(raw, &cursor); err != nil {
		t.Fatal(err)
	}
	cursor["x"] = "invalid timestamp"
	raw, err = json.Marshal(cursor)
	if err != nil {
		t.Fatal(err)
	}
	invalidValue := base64.RawURLEncoding.EncodeToString(raw)
	for _, tc := range []struct{ name, query string }{
		{"malformed", "cursor=" + url.QueryEscape("invalid!")},
		{"invalid sort value", "cursor=" + url.QueryEscape(invalidValue)},
		{"mismatched filter", "q=changed&cursor=" + url.QueryEscape(channelPage.NextCursor)},
		{"recording namespace", "cursor=" + url.QueryEscape(recordingPage.NextCursor)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			type page = struct {
				values []*domain.Recording
				next   string
			}
			seq := &summarySequence{pages: []page{{values: []*domain.Recording{{ID: "a"}}}}}
			srv := &Server{manager: seq, products: products}
			response := httptest.NewRecorder()
			srv.channelsQuery(response, httptest.NewRequest(http.MethodGet, "/api/v2/channels?"+tc.query, nil))
			if response.Code != http.StatusBadRequest || len(seq.pages) != 1 {
				t.Fatalf("status=%d remaining pages=%d, want 400 and no visits", response.Code, len(seq.pages))
			}
		})
	}
}

// Compare only the channel-group projection step, using the same in-memory
// groups for both paths so storage and source reads do not dominate the result.
func BenchmarkChannelGroupProjection100k(b *testing.B) {
	groups := make(map[string]*channelSummary, 100_000)
	for i := 0; i < 100_000; i++ {
		key := fmt.Sprintf("channel-%08d", i)
		groups[key] = &channelSummary{ChannelKey: key, ChannelID: key, AdapterID: "fixture", ChannelName: key, LastStartedAt: time.Unix(int64((i*65537)%100_000), 0)}
	}
	query := recordquery.Query{ResourceType: "channel-v1", Limit: 20}
	itemFor := func(g *channelSummary) recordquery.Item {
		return recordquery.Item{ID: g.ChannelKey, AdapterID: g.AdapterID, ResourceID: g.ChannelID, ResourceType: query.ResourceType, Title: g.ChannelName, StartedAt: g.LastStartedAt}
	}
	b.Run("materialized", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			items := make([]recordquery.Item, 0, len(groups))
			for _, g := range groups {
				items = append(items, itemFor(g))
			}
			result, err := recordquery.Page(items, query)
			if err != nil || result.Total != len(groups) {
				b.Fatalf("total=%d err=%v", result.Total, err)
			}
		}
	})
	b.Run("streamed", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			selection, err := recordquery.NewSelection(query, false)
			if err != nil {
				b.Fatal(err)
			}
			selection.ReserveIDs(len(groups))
			for _, g := range groups {
				item := itemFor(g)
				if _, _, err := selection.Offer(&item); err != nil {
					b.Fatal(err)
				}
			}
			result, err := selection.Finish()
			if err != nil || result.Total != len(groups) {
				b.Fatalf("total=%d err=%v", result.Total, err)
			}
		}
	})
}
