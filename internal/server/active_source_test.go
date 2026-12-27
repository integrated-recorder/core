package server

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/integrated-recorder/core/internal/adapterhost"
	"github.com/integrated-recorder/core/internal/adapterproto"
	"github.com/integrated-recorder/core/internal/authn"
	"github.com/integrated-recorder/core/internal/management"
)

type testActiveSources struct {
	recordingManager
	ids []string
	err error
}

func (s *testActiveSources) ActiveRecordingIDs(context.Context) ([]string, error) {
	return s.ids, s.err
}

func TestManualStartChecksOnlyThisBroadcastAndDoesNotExposePrivateState(t *testing.T) {
	products, err := management.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	id := strings.Repeat("e", 32)
	owners := &testActiveSources{ids: []string{id}}
	s := &Server{products: products, manager: owners}
	progress := adapterhost.WorkflowProgress{
		AdapterID: "example", Media: &adapterproto.MediaSource{SessionRef: "private-ref", ManifestURL: "https://private.invalid/hidden", Metadata: json.RawMessage(`{"integrated_recorder_public_v1":{"title":"Same title","channel_id":"same-channel"}}`)},
	}
	src, ok := sourceIdentity(progress.AdapterID, progress.Media, nil)
	if !ok || src.BroadcastKey == "" {
		t.Fatal("missing broadcast key")
	}
	if err := products.RecordSource(id, progress.AdapterID, src); err != nil {
		t.Fatal(err)
	}
	ctx := authn.WithPrincipal(context.Background(), serverTestPrincipal(authn.RoleOwner))
	check := func(prog adapterhost.WorkflowProgress, wantStatus int) {
		t.Helper()
		w := httptest.NewRecorder()
		release, accepted := s.checkManualStart(w, ctx, prog)
		if accepted {
			defer release()
		}
		if w.Code != wantStatus || accepted != (wantStatus == 200) || strings.Contains(w.Body.String(), "private") {
			t.Fatalf("got %d, allowed=%v", w.Code, accepted)
		}
		if wantStatus == 409 && (!strings.Contains(w.Body.String(), id) || !strings.Contains(w.Body.String(), "source_already_recording")) {
			t.Fatal("missing existing recording")
		}
	}
	check(progress, 409)
	// A workflow continuation must preserve the requested check even when
	// authentication is disabled and no principal is injected.
	s.workflowTitles = make(map[string]workflowTitle)
	if !s.storeWorkflowTitle("challenge", workflowTitle{title: "explicit", checkActive: true}) {
		t.Fatal("challenge settings not stored")
	}
	s.touchWorkflowTitle("challenge")
	options := s.takeWorkflowTitle("challenge")
	if !options.checkActive || options.title != "explicit" || !s.takeWorkflowTitle("challenge").updatedAt.IsZero() {
		t.Fatal("challenge options changed or reused")
	}
	reply := httptest.NewRecorder()
	s.startManualRecording(reply, httptest.NewRequest(http.MethodPost, "/", nil), progress, options)
	if reply.Code != http.StatusConflict || !strings.Contains(reply.Body.String(), id) {
		t.Fatal("challenge completion bypassed duplicate check")
	}
	owners.ids = []string{"invalid-id"}
	check(progress, 503)
	owners.ids = []string{id}
	// Create-only callers cannot learn which other recordings exist.
	p := serverTestPrincipal(authn.RoleOwner)
	p.Permissions = []authn.Permission{authn.PermissionRecordingCreate}
	w := httptest.NewRecorder()
	release, allowed := s.checkManualStart(w, authn.WithPrincipal(context.Background(), p), progress)
	if !allowed || w.Body.Len() != 0 {
		t.Fatal("leaked recording state")
	}
	release()
	other := progress
	other.AdapterID = "another"
	check(other, 200)
	other = progress
	other.Resource = &adapterproto.ResourceRef{Type: "channel", ID: "another"}
	check(other, 200)
	copyMedia := *progress.Media
	other = progress
	other.Media = &copyMedia
	other.Media.Metadata = json.RawMessage(`{"integrated_recorder_public_v1":{"title":"Same title","channel_id":"other-channel"}}`)
	check(other, 200)
	other.Media.Metadata = progress.Media.Metadata
	other.Media.SessionRef = "other-episode"
	check(other, 200)
	other.Media.SessionRef = ""
	possible, _ := sourceIdentity(other.AdapterID, other.Media, nil)
	match, err := s.matchActiveSource(ctx, other.AdapterID, possible)
	if err != nil || match == nil || match.Confidence != "channel" {
		t.Fatal("uncertain session elevated or discarded")
	}
	check(other, 200)
	owners.err = errors.New("private inventory error")
	check(progress, 503)
	owners.err = nil
	owners.ids = nil
	check(progress, 200)
	// Two manual requests which overlap before the owner/projection is visible.
	unlock, allowed := s.checkManualStart(httptest.NewRecorder(), ctx, progress)
	if !allowed {
		t.Fatal("initial start rejected")
	}
	busy := httptest.NewRecorder()
	if _, ok := s.checkManualStart(busy, ctx, progress); ok || busy.Code != http.StatusConflict {
		t.Fatal("parallel duplicate start admitted")
	}
	unlock()
	check(progress, 200)
}
