package server

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sort"
	"testing"
	"time"

	"github.com/integrated-recorder/core/internal/domain"
)

type dashboardPagedManager struct {
	recordingManager
	rows      []*domain.Recording
	failAfter int
	calls     int
}

func (m *dashboardPagedManager) ListForManagementPage(_ context.Context, after string, limit int) ([]*domain.Recording, string, error) {
	m.calls++
	if m.failAfter > 0 && m.calls >= m.failAfter {
		return nil, "", fmt.Errorf("summary page unavailable")
	}
	start := sort.Search(len(m.rows), func(i int) bool { return m.rows[i].ID > after })
	end := min(start+limit, len(m.rows))
	page := m.rows[start:end]
	if end == len(m.rows) || len(page) == 0 {
		return page, "", nil
	}
	return page, page[len(page)-1].ID, nil
}

func dashboardFixture(count int) *dashboardPagedManager {
	rows := make([]*domain.Recording, count)
	base := time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)
	for i := range rows {
		rows[i] = &domain.Recording{
			ID: fmt.Sprintf("%032x", i+1), Title: "fixture", AdapterID: "adapter", State: domain.StateCompleted,
			StartedAt: base.Add(time.Duration(i%1000) * time.Second), CreatedAt: base,
			Tracks: map[string]*domain.Track{"main": {ID: "main", MediaCount: 1}},
		}
		if i%97 == 0 {
			rows[i].State = domain.StateRecording
		}
	}
	return &dashboardPagedManager{rows: rows}
}

func BenchmarkDashboard100k(b *testing.B) {
	manager := dashboardFixture(100_000)
	handler := NewWithOptions(manager, nil, nil, Options{})
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api/dashboard", nil))
		if response.Code != http.StatusOK {
			b.Fatalf("status=%d body=%s", response.Code, response.Body.String())
		}
		manager.calls = 0
	}
}

func TestDashboardStorageStreamOrderingAndAggregateParity(t *testing.T) {
	base := time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)
	manager := &dashboardPagedManager{rows: make([]*domain.Recording, 260)}
	for i := range manager.rows {
		manager.rows[i] = &domain.Recording{
			ID: fmt.Sprintf("%032x", i+1), State: domain.StateCompleted,
			StartedAt: base.Add(time.Duration(i%7) * time.Hour),
			StoppedAt: timePtr(base.Add(time.Duration(i%7) * time.Hour)),
			Tracks:    map[string]*domain.Track{"main": {ID: "main", MediaCount: uint64(i + 1)}},
		}
		if i%3 == 0 {
			manager.rows[i].State = domain.StateRecording
			manager.rows[i].StoppedAt = nil
		}
		if i >= 128 {
			manager.rows[i].StartedAt = base.Add(100*time.Hour + time.Duration(i%7)*time.Hour)
			if manager.rows[i].StoppedAt != nil {
				manager.rows[i].StoppedAt = timePtr(manager.rows[i].StartedAt)
			}
		}
	}
	// Add an equal-time candidate late in ID order. ID is the deterministic
	// ascending tie-break after StartedAt descending.
	manager.rows[20].StartedAt = manager.rows[230].StartedAt
	manager.rows[20].StoppedAt = timePtr(manager.rows[20].StartedAt)
	handler := NewWithOptions(manager, nil, nil, Options{})
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api/dashboard", nil))
	if response.Code != http.StatusOK {
		t.Fatalf("dashboard status=%d body=%s", response.Code, response.Body.String())
	}
	var got dashboardResponse
	if err := json.Unmarshal(response.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	wantRecent, wantActive := newestTen(manager.rows, false), newestTen(manager.rows, true)
	assertSummaryIDs(t, "recent", got.RecentRecordings, wantRecent)
	assertSummaryIDs(t, "active", got.ActiveRecordingItems, wantActive)
	if got.RecordingsTotal != len(manager.rows) || got.ActiveRecordingsCount != len(wantActive)+activeBeyondTen(manager.rows) {
		t.Fatalf("totals=%d active=%d", got.RecordingsTotal, got.ActiveRecordingsCount)
	}
	var segmentTotal int
	for _, row := range manager.rows {
		segmentTotal += row.SegmentCount()
	}
	if got.SegmentsTotal != segmentTotal {
		t.Fatalf("segments=%d want=%d", got.SegmentsTotal, segmentTotal)
	}
	storageResponse := httptest.NewRecorder()
	handler.ServeHTTP(storageResponse, httptest.NewRequest(http.MethodGet, "/api/system/storage", nil))
	if storageResponse.Code != http.StatusOK {
		t.Fatalf("storage status=%d body=%s", storageResponse.Code, storageResponse.Body.String())
	}
	var storageStats struct {
		RecordingCount int `json:"recording_count"`
		SegmentCount   int `json:"segment_count"`
		GapCount       int `json:"gap_count"`
	}
	if err := json.Unmarshal(storageResponse.Body.Bytes(), &storageStats); err != nil {
		t.Fatal(err)
	}
	if storageStats.RecordingCount != len(manager.rows) || storageStats.SegmentCount != segmentTotal || storageStats.GapCount != 0 {
		t.Fatalf("storage aggregate=%+v rows=%d segments=%d", storageStats, len(manager.rows), segmentTotal)
	}
}

func TestDashboardAndStorageStreamingPropagateLaterPageFailure(t *testing.T) {
	for _, path := range []string{"/api/dashboard", "/api/system/storage"} {
		manager := dashboardFixture(600)
		manager.failAfter = 2
		handler := NewWithOptions(manager, nil, nil, Options{})
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, path, nil))
		if response.Code != http.StatusServiceUnavailable {
			t.Fatalf("%s status=%d body=%s", path, response.Code, response.Body.String())
		}
	}
}

func newestTen(rows []*domain.Recording, active bool) []*domain.Recording {
	selected := make([]*domain.Recording, 0, len(rows))
	for _, row := range rows {
		if active && row.State != domain.StateRecording {
			continue
		}
		selected = append(selected, row)
	}
	sort.Slice(selected, func(i, j int) bool { return newerRecording(selected[i], selected[j]) })
	if len(selected) > 10 {
		selected = selected[:10]
	}
	return selected
}

func newerRecording(a, b *domain.Recording) bool {
	if !a.StartedAt.Equal(b.StartedAt) {
		return a.StartedAt.After(b.StartedAt)
	}
	return a.ID < b.ID
}

func assertSummaryIDs(t *testing.T, label string, got []recordingSummary, want []*domain.Recording) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s count=%d want=%d", label, len(got), len(want))
	}
	for i := range want {
		if got[i].ID != want[i].ID {
			t.Fatalf("%s[%d]=%s want=%s", label, i, got[i].ID, want[i].ID)
		}
	}
}

func activeBeyondTen(rows []*domain.Recording) int {
	count := 0
	for _, row := range rows {
		if row.State == domain.StateRecording {
			count++
		}
	}
	return count - min(count, 10)
}

func timePtr(value time.Time) *time.Time { return &value }
