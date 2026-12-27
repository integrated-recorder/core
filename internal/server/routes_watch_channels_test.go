package server

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/integrated-recorder/core/internal/authn"
	"github.com/integrated-recorder/core/internal/management"
	"github.com/integrated-recorder/core/internal/sourceinfo"
	"github.com/integrated-recorder/core/internal/watch"
)

func TestWatchChannelProjectionUsesOnlyCurrentLinkedPublicSource(t *testing.T) {
	root := t.TempDir()
	products, err := management.Open(root)
	if err != nil {
		t.Fatal(err)
	}
	store, err := watch.Open(root)
	if err != nil {
		t.Fatal(err)
	}
	id, recordingID := strings.Repeat("a", 32), strings.Repeat("b", 32)
	now := time.Now().UTC()
	def := watch.Definition{ID: id, AdapterID: "example", Input: json.RawMessage(`{"channel":"private input"}`), PreviewMode: "disabled", CheckIntervalSeconds: 60, CreatedAt: now.Add(-time.Hour), UpdatedAt: now.Add(-time.Hour)}
	if err := store.Create(def, nil, watch.Runtime{State: watch.StateDisabled}); err != nil {
		t.Fatal(err)
	}
	if err := store.SaveRelation(watch.RecordingRelation{RecordingID: recordingID, WatchID: id, PartIndex: 1, CreatedAt: now, SessionDigest: "private digest"}); err != nil {
		t.Fatal(err)
	}
	if err := store.AddEvent(id, watch.Event{Type: "watch_created", At: def.UpdatedAt}); err != nil {
		t.Fatal(err)
	}
	if err := store.AddEvent(id, watch.Event{Type: "watch_disabled", At: now.Add(time.Second)}); err != nil {
		t.Fatal(err)
	}
	src := sourceinfo.Public{ChannelID: "public-id", ChannelName: "Public channel"}.Source("example", "session")
	if err := products.RecordSource(recordingID, "example", src); err != nil {
		t.Fatal(err)
	}
	watches, err := watch.New(root, struct{ watch.AdapterRuntime }{}, struct{ watch.RecordingManager }{}, watch.Options{})
	if err != nil {
		t.Fatal(err)
	}
	s := &Server{products: products, watches: watches}
	views := []watch.View{{Definition: def}}
	restricted := serverTestPrincipal(authn.RoleOwner)
	restricted.Permissions = []authn.Permission{authn.PermissionWatchRead}
	s.projectWatchChannels(authn.WithPrincipal(context.Background(), restricted), views)
	if views[0].ChannelName != "" {
		t.Fatal("watch-only caller received recording metadata")
	}
	s.projectWatchChannels(context.Background(), views)
	if views[0].ChannelName != "Public channel" {
		t.Fatalf("missing public label: %+v", views[0])
	}
	views[0].ChannelName = ""
	views[0].UpdatedAt = now.Add(time.Second)
	s.projectWatchChannels(context.Background(), views)
	if views[0].ChannelName != "Public channel" {
		t.Fatal("disabling monitoring lost the public channel label")
	}
	views[0].ChannelName = ""
	views[0].UpdatedAt = now.Add(2 * time.Second)
	s.projectWatchChannels(context.Background(), views)
	if views[0].ChannelName != "" {
		t.Fatal("stale label used after editing target")
	}
	views[0].UpdatedAt = def.UpdatedAt
	views[0].AdapterID = "other"
	s.projectWatchChannels(context.Background(), views)
	if views[0].ChannelName != "" {
		t.Fatal("cross-adapter label exposed")
	}
}

func TestWatchChannelUnchangedRejectsEditsAndIncompleteHistory(t *testing.T) {
	now := time.Now().UTC()
	events := []watch.Event{
		{Type: "watch_enabled", At: now.Add(time.Second)},
		{Type: "watch_updated", At: now.Add(-time.Second)},
	}
	if !watchChannelUnchanged(events, now.Add(time.Second), now) {
		t.Fatal("unchanged channel rejected")
	}
	events = append(events, watch.Event{Type: "watch_updated", At: now.Add(time.Millisecond)})
	if watchChannelUnchanged(events, now.Add(time.Second), now) {
		t.Fatal("edited target accepted")
	}
	if watchChannelUnchanged(events[:1], now.Add(time.Second), now) {
		t.Fatal("unanchored history accepted")
	}
}
