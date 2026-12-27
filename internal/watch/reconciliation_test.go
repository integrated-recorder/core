package watch

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/integrated-recorder/core/internal/acquire"
	"github.com/integrated-recorder/core/internal/adapterhost"
	"github.com/integrated-recorder/core/internal/adapterproto"
	"github.com/integrated-recorder/core/internal/domain"
)

type watchStateReader struct {
	*fakeRecordingManager
	beforeRead               func()
	failure                  error
	full, snapshots, headers int
}

func (m *watchStateReader) Get(id string) (*domain.Recording, error) {
	m.full++
	if m.beforeRead != nil {
		m.beforeRead()
	}
	if m.failure != nil {
		return nil, m.failure
	}
	return m.fakeRecordingManager.Get(id)
}

func (m *watchStateReader) LifecycleSnapshot(ctx context.Context, id string) (acquire.LifecycleSnapshot, error) {
	m.snapshots++
	if m.beforeRead != nil {
		m.beforeRead()
	}
	if err := ctx.Err(); err != nil {
		return acquire.LifecycleSnapshot{}, err
	}
	if m.failure != nil {
		return acquire.LifecycleSnapshot{}, m.failure
	}
	r, err := m.fakeRecordingManager.Get(id)
	if err != nil {
		return acquire.LifecycleSnapshot{}, err
	}
	return acquire.LifecycleSnapshot{RecordingID: id, CaptureState: r.State}, nil
}

func (m *watchStateReader) GetManagementHeader(_ context.Context, id string) (*domain.Recording, error) {
	m.headers++
	if m.beforeRead != nil {
		m.beforeRead()
	}
	if m.failure != nil {
		return nil, m.failure
	}
	return m.fakeRecordingManager.Get(id)
}

func linkedWatch(t *testing.T) (*Service, View, *watchStateReader, Runtime) {
	t.Helper()
	m := &watchStateReader{fakeRecordingManager: newFakeRecordingManager()}
	s, w := newTestService(t, &fakeAdapterRuntime{}, m.fakeRecordingManager, Options{})
	s.manager = m
	id := strings.Repeat("5", 32)
	m.records[id] = &domain.Recording{ID: id, State: domain.StateRecording, StartedAt: time.Now().UTC()}
	r := Runtime{ActiveRecordingID: id, State: StateRecording}
	if err := s.store.SaveRuntime(w.ID, r); err != nil {
		t.Fatal(err)
	}
	return s, w, m, r
}

func TestActiveWatchReadAndReconciliationAvoidHistoryAndRewrites(t *testing.T) {
	s, w, m, _ := linkedWatch(t)
	before, err := os.Stat(s.store.runtimePath(w.ID))
	if err != nil {
		t.Fatal(err)
	}
	s.reconcileLinks(context.Background(), time.Now(), false)
	got := s.List()
	detail, err := s.Get(w.ID)
	if err != nil || len(got) != 1 || got[0].CurrentRecordingState != "recording" || detail.CurrentRecordingState != "recording" {
		t.Fatalf("incorrect watch views: %v %v", got, err)
	}
	after, err := os.Stat(s.store.runtimePath(w.ID))
	if err != nil {
		t.Fatal(err)
	}
	if !os.SameFile(before, after) || m.full != 0 || m.snapshots != 3 {
		t.Fatalf("runtime rewritten=%t full reads=%d lifecycle reads=%d", !os.SameFile(before, after), m.full, m.snapshots)
	}
}

func TestWatchClearsRecoveredStateReadFailure(t *testing.T) {
	s, w, m, r := linkedWatch(t)
	m.failure = errors.New("unavailable")
	s.reconcileLinks(context.Background(), time.Now(), false)
	failed := getRuntime(t, s, w.ID)
	if failed.ActiveRecordingID != r.ActiveRecordingID || failed.State != StateAttentionRequired || failed.LastErrorCode != "storage_failed" || len(s.store.DueIDs(time.Now())) != 0 {
		t.Fatalf("unsafe state on read failure: %+v", failed)
	}
	m.failure = nil
	s.reconcileLinks(context.Background(), time.Now(), false)
	recovered := getRuntime(t, s, w.ID)
	if recovered.State != StateRecording || recovered.LastErrorCode != "" || recovered.ActiveRecordingID != r.ActiveRecordingID {
		t.Fatalf("stale warning after recovery: %+v", recovered)
	}
}

func TestWatchCancelledProjectionKeepsDefinition(t *testing.T) {
	s, w, manager, r := linkedWatch(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	items := s.ListContext(ctx)
	if len(items) != 1 || items[0].ID != w.ID || items[0].CurrentRecordingID != r.ActiveRecordingID ||
		items[0].CurrentRecordingState != "" || items[0].Input != nil || manager.full != 0 || manager.snapshots != 0 {
		t.Fatal("cancelled projection lost definition or attempted an archive read")
	}
}

func TestWatchPendingInvalidStateCannotAuthorizeAnotherStart(t *testing.T) {
	s, w, manager, linked := linkedWatch(t)
	id := linked.ActiveRecordingID
	manager.records[id].State = "unknown"
	if err := s.store.SaveRuntime(w.ID, Runtime{State: StateStarting, PendingRecordingID: id}); err != nil {
		t.Fatal(err)
	}
	s.reconcileLinks(context.Background(), time.Now(), true)
	if r := getRuntime(t, s, w.ID); r.PendingRecordingID != id || r.LastErrorCode != "storage_failed" || len(s.store.DueIDs(time.Now().Add(time.Hour))) != 0 {
		t.Fatalf("invalid pending recording treated as terminal: %+v", r)
	}
}

func TestWatchHandoffIgnoresCancelledLinkResult(t *testing.T) {
	s, w, manager, r := linkedWatch(t)
	manager.beforeRead = func() {
		if err := s.Pause(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	manager.records[r.ActiveRecordingID].State = domain.StateCompleted
	s.reconcileLinks(context.Background(), time.Now(), true)
	if got := getRuntime(t, s, w.ID); got.ActiveRecordingID != r.ActiveRecordingID || got.State != StateRecording {
		t.Fatal("paused generation published a stale transition")
	}
	if err := s.Resume(); err != nil {
		t.Fatal(err)
	}
	manager.beforeRead = nil
	s.reconcileLinks(context.Background(), time.Now(), false)
	if got := getRuntime(t, s, w.ID); got.ActiveRecordingID != "" || got.TerminalOutcome != "completed" {
		t.Fatal("resumed generation missed a terminal recording")
	}
}

func TestWatchDelayedReadCannotUndoManualStop(t *testing.T) {
	s, w, m, r := linkedWatch(t)
	m.beforeRead = func() { s.NotifyRecordingStopped(r.ActiveRecordingID) }
	s.reconcileLinks(context.Background(), time.Now(), false)
	if got := getRuntime(t, s, w.ID); !got.Suppressed || got.ActiveRecordingID != "" || got.State != StateSuppressed {
		t.Fatalf("delayed read undid stop: %+v", got)
	}
}

func TestWatchBlockedLinkDoesNotDelayOtherChannels(t *testing.T) {
	s, _, reader, _ := linkedWatch(t)
	now := time.Now().UTC().Add(-time.Hour)
	s.options.Now = func() time.Time { return now }
	if _, err := s.Create(Update{AdapterID: "fixture", Input: json.RawMessage(`{}`)}); err != nil {
		t.Fatal(err)
	}
	blocked, release, checked := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var once, checkedOnce sync.Once
	reader.beforeRead = func() {
		once.Do(func() { close(blocked) })
		<-release
	}
	s.adapters.(*fakeAdapterRuntime).check = func(int) (adapterproto.WatchCheckResult, error) {
		checkedOnce.Do(func() { close(checked) })
		return adapterproto.WatchCheckResult{State: "offline"}, nil
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- s.Run(ctx) }()
	defer func() {
		cancel()
		close(release)
		<-done
	}()
	select {
	case <-blocked:
	case <-time.After(2 * time.Second):
		t.Fatal("active recording was not reconciled")
	}
	select {
	case <-checked:
	case <-time.After(4 * schedulerInterval):
		t.Fatal("one blocked recording lookup stalled another channel's due check")
	}
}

type lostStartReply struct{ *fakeRecordingManager }

func (m lostStartReply) StartResolvedWithID(ctx context.Context, id, adapterID string, media adapterproto.MediaSource, resource *adapterproto.ResourceRef, title string, provenance *adapterproto.AdapterProvenance) (*domain.Recording, error) {
	if _, err := m.fakeRecordingManager.StartResolvedWithID(ctx, id, adapterID, media, resource, title, provenance); err != nil {
		return nil, err
	}
	return nil, context.DeadlineExceeded
}

func TestWatchStartLostReplyPreservesExactLink(t *testing.T) {
	adapter := &fakeAdapterRuntime{check: func(int) (adapterproto.WatchCheckResult, error) {
		media := testMedia()
		return adapterproto.WatchCheckResult{State: "live", SessionRef: "same", Media: &media}, nil
	}}
	manager := newFakeRecordingManager()
	s, w := newTestService(t, adapter, manager, Options{})
	s.manager = lostStartReply{manager}
	if err := s.runCheck(context.Background(), w.ID); err != nil {
		t.Fatal(err)
	}
	ids := manager.startedIDs()
	if len(ids) != 1 {
		t.Fatalf("expected Engine to have started one recording, got %d", len(ids))
	}
	if r := getRuntime(t, s, w.ID); r.PendingRecordingID != ids[0] || s.OriginID(ids[0]) != w.ID {
		_ = s.runCheck(context.Background(), w.ID)
		t.Fatalf("lost start correlation after reply timeout, recordings after recheck=%d", len(manager.startedIDs()))
	}
	// Simulate delayed storage visibility before the exact ID is readable.
	recording := manager.records[ids[0]]
	delete(manager.records, ids[0])
	s.reconcileLinks(context.Background(), time.Now(), true)
	if r := getRuntime(t, s, w.ID); r.PendingRecordingID != ids[0] || r.LastErrorCode != "start_recovery_ambiguous" || len(s.store.DueIDs(time.Now().Add(time.Hour))) != 0 {
		t.Fatalf("unconfirmed start retried during recovery: %+v", r)
	}
	manager.records[recording.ID] = recording
	s.reconcileLinks(context.Background(), time.Now(), false)
	if r := getRuntime(t, s, w.ID); r.ActiveRecordingID != recording.ID || r.PendingRecordingID != "" || r.LastErrorCode != "" || r.State != StateRecording {
		t.Fatalf("late recording not recovered: %+v", r)
	}
	if err := s.runCheck(context.Background(), w.ID); err != nil || len(manager.startedIDs()) != 1 {
		t.Fatalf("duplicate after recovery: %v", err)
	}
}

func TestWatchExplicitResumeRechecksUnconfirmedID(t *testing.T) {
	for _, outcome := range []string{"missing", "unavailable", "running", "manually-stopped"} {
		t.Run(outcome, func(t *testing.T) {
			s, w, manager, linked := linkedWatch(t)
			id := linked.ActiveRecordingID
			if err := s.store.SaveRuntime(w.ID, Runtime{State: StateAttentionRequired, PendingRecordingID: id, LastErrorCode: "start_recovery_ambiguous"}); err != nil {
				t.Fatal(err)
			}
			if err := s.store.SaveRelation(RecordingRelation{WatchID: w.ID, RecordingID: id, PartIndex: 1, CreatedAt: time.Now().UTC()}); err != nil {
				t.Fatal(err)
			}
			if outcome == "manually-stopped" {
				s.NotifyRecordingStopped(id)
				r := getRuntime(t, s, w.ID)
				if !r.Suppressed || r.PendingRecordingID != "" || r.State != StateSuppressed {
					t.Fatalf("manual stop ignored while start unconfirmed: %+v", r)
				}
				return
			}
			if _, err := s.SetEnabled(w.ID, false); err != nil {
				t.Fatal(err)
			}
			switch outcome {
			case "missing":
				delete(manager.records, id)
			case "unavailable":
				manager.failure = errors.New("storage unavailable")
			}
			_, err := s.SetEnabled(w.ID, true)
			r := getRuntime(t, s, w.ID)
			switch outcome {
			case "missing":
				if err != nil || r.State != StateChecking || r.PendingRecordingID != "" || s.OriginID(id) != "" {
					t.Fatalf("explicit resume remained blocked: %v %+v", err, r)
				}
			case "unavailable":
				if !errors.Is(err, ErrConflict) || r.PendingRecordingID != id || s.OriginID(id) != w.ID || len(s.store.DueIDs(time.Now().Add(time.Hour))) != 0 {
					t.Fatalf("unavailable storage accepted as absent: %v %+v", err, r)
				}
			case "running":
				if err != nil || r.State != StateRecording || r.ActiveRecordingID != id || r.PendingRecordingID != "" || s.OriginID(id) != w.ID {
					t.Fatalf("existing recording lost: %v %+v", err, r)
				}
			}
			if manager.headers != 1 || manager.full != 0 {
				t.Fatalf("resume read %d headers and %d archives", manager.headers, manager.full)
			}
		})
	}
}

func TestWatchSetEnabledDoesNotHoldSchedulerDuringProjection(t *testing.T) {
	s, w, manager, _ := linkedWatch(t)
	blocked, release, finished := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	manager.beforeRead = func() { close(blocked); <-release }
	go func() { _, err := s.SetEnabled(w.ID, false); finished <- err }()
	defer func() {
		close(release)
		if err := <-finished; err != nil {
			t.Error(err)
		}
	}()
	select {
	case <-blocked:
	case <-time.After(2 * time.Second):
		t.Fatal("missing recording projection")
	}
	if !s.mu.TryLock() {
		t.Fatal("slow recording read blocks all scheduler jobs")
	}
	s.mu.Unlock()
}

func TestWatchAmbiguousRecoveryRequiresExplicitReset(t *testing.T) {
	s, w := newTestService(t, &fakeAdapterRuntime{}, newFakeRecordingManager(), Options{})
	if err := s.store.SaveRuntime(w.ID, Runtime{State: StateStarting}); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		s.prepareSchedule(context.Background())
		got := getRuntime(t, s, w.ID)
		if got.State != StateAttentionRequired || got.LastErrorCode != "start_recovery_ambiguous" || got.NextCheckAt != nil || len(s.store.DueIDs(time.Now().Add(time.Hour))) != 0 {
			t.Fatalf("ambiguous claim was automatically rescheduled: %+v", got)
		}
	}
	if err := s.runCheck(context.Background(), w.ID); !errors.Is(err, ErrConflict) {
		t.Fatalf("unresolved check: %v", err)
	}
	if _, err := s.SetEnabled(w.ID, false); err != nil {
		t.Fatal(err)
	}
	if _, err := s.SetEnabled(w.ID, true); err != nil {
		t.Fatal(err)
	}
	if got := getRuntime(t, s, w.ID); got.LastErrorCode != "" || len(s.store.DueIDs(time.Now().Add(time.Hour))) != 1 {
		t.Fatalf("explicit reset did not resume: %+v", got)
	}
}

func TestWatchDisabledCreationAndResolveAttention(t *testing.T) {
	a := &fakeAdapterRuntime{check: func(int) (adapterproto.WatchCheckResult, error) {
		return adapterproto.WatchCheckResult{State: "live"}, nil
	}}
	s, w := newTestService(t, a, newFakeRecordingManager(), Options{})
	enabled := false
	paused, err := s.Create(Update{AdapterID: w.AdapterID, Input: json.RawMessage(`{}`), Enabled: &enabled})
	if err != nil {
		t.Fatal(err)
	}
	if paused.Enabled || paused.State != StateDisabled || paused.NextCheckAt != nil {
		t.Errorf("disabled creation was scheduled: %+v", paused)
	}
	a.descriptor.Capabilities = []string{adapterproto.CapabilityWatch}
	if err := s.runCheck(context.Background(), w.ID); err != nil {
		t.Fatal(err)
	}
	if r := getRuntime(t, s, w.ID); r.State != StateAttentionRequired || r.LastErrorCode != "resolve_unavailable" {
		t.Errorf("missing safe reason for unresolved live: %+v", r)
	}
	a.descriptor.Capabilities = append(a.descriptor.Capabilities, adapterproto.CapabilityResolve)
	a.resolve = func() (adapterproto.MediaSource, error) {
		return adapterproto.MediaSource{}, &adapterhost.SafeProtocolError{Code: "configuration_required"}
	}
	if err := s.runCheck(context.Background(), w.ID); err != nil {
		t.Fatal(err)
	}
	if r := getRuntime(t, s, w.ID); r.State != StateAttentionRequired || r.LastErrorCode != "configuration_required" {
		t.Errorf("resolve auth reason discarded: %+v", r)
	}
}
