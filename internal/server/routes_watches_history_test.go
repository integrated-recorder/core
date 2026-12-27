package server

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/integrated-recorder/core/internal/domain"
	"github.com/integrated-recorder/core/internal/watch"
)

type watchHistoryHeaderManager struct {
	recordingManager
	calls   int
	failure error
}

func (m *watchHistoryHeaderManager) GetManagementHeader(ctx context.Context, id string) (*domain.Recording, error) {
	m.calls++
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if m.failure != nil && m.calls == 2 {
		return nil, m.failure
	}
	return &domain.Recording{ID: id, State: domain.StateCompleted}, nil
}
func TestWatchHistoryUsesBoundedHeadersAndRejectsPartialFailures(t *testing.T) {
	root := t.TempDir()
	store, err := watch.Open(root)
	if err != nil {
		t.Fatal(err)
	}
	watchID := strings.Repeat("a", 32)
	now := time.Now()
	if err := store.Create(watch.Definition{ID: watchID, AdapterID: "fixture", PreviewMode: "disabled", Input: json.RawMessage(`{}`), CheckIntervalSeconds: 60, CreatedAt: now, UpdatedAt: now}, nil, watch.Runtime{State: watch.StateDisabled}); err != nil {
		t.Fatal(err)
	}
	for i, id := range []string{strings.Repeat("b", 32), strings.Repeat("c", 32)} {
		if err := store.SaveRelation(watch.RecordingRelation{RecordingID: id, WatchID: watchID, PartIndex: i + 1, CreatedAt: now.Add(time.Duration(i) * time.Second), SessionDigest: strings.Repeat("d", 64)}); err != nil {
			t.Fatal(err)
		}
	}
	watches, err := watch.New(root, struct{ watch.AdapterRuntime }{}, struct{ watch.RecordingManager }{}, watch.Options{})
	if err != nil {
		t.Fatal(err)
	}
	manager := &watchHistoryHeaderManager{}
	s := &Server{manager: manager, watches: watches}
	request := httptest.NewRequest(http.MethodGet, "/api/watches/"+watchID+"/recordings", nil)
	request.SetPathValue("id", watchID)
	w := httptest.NewRecorder()
	s.watchRecordings(w, request)
	if w.Code != http.StatusOK || manager.calls != 2 || !strings.Contains(w.Body.String(), strings.Repeat("b", 32)) || !strings.Contains(w.Body.String(), strings.Repeat("c", 32)) {
		t.Fatalf("status=%d calls=%d body=%s", w.Code, manager.calls, w.Body.String())
	}
	manager.calls = 0
	manager.failure = errors.New("fixture read failed")
	w = httptest.NewRecorder()
	s.watchRecordings(w, request)
	if w.Code != http.StatusInternalServerError || strings.Contains(w.Body.String(), `"items"`) {
		t.Fatalf("partial response status=%d body=%s", w.Code, w.Body.String())
	}
	ctx, cancel := context.WithCancel(request.Context())
	cancel()
	manager.calls = 0
	w = httptest.NewRecorder()
	s.watchRecordings(w, request.WithContext(ctx))
	if w.Code == http.StatusOK {
		t.Fatalf("canceled request returned success: %s", w.Body.String())
	}
}
