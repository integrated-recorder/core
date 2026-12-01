package server

import (
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/integrated-recorder/core/internal/authn"
	"github.com/integrated-recorder/core/internal/lease"
)

func TestRestoreCopyRoutesAreClassifiedAndUnknownActionsFailClosed(t *testing.T) {
	for _, item := range []struct {
		method, path string
		want         authn.Permission
	}{
		{http.MethodPost, "/api/replica-restores", authn.PermissionRecordingExport},
		{http.MethodGet, "/api/restored-archives", authn.PermissionRecordingRead},
		{http.MethodGet, "/api/restored-archives/rec_AAAAAAAAAAAAAAAAAAAAAA/play/index.m3u8", authn.PermissionRecordingRead},
		{http.MethodGet, "/api/restored-archives/rec_AAAAAAAAAAAAAAAAAAAAAA/play/playlists/track-001.m3u8", authn.PermissionRecordingRead},
		{http.MethodGet, "/api/restored-archives/rec_AAAAAAAAAAAAAAAAAAAAAA/play/objects/ob_AAAAAAAAAAAAAAAAAAAAAA.payload", authn.PermissionRecordingRead},
	} {
		if got := routePermission(item.method, item.path); got != item.want {
			t.Errorf("routePermission(%s %s)=%q, want %q", item.method, item.path, got, item.want)
		}
	}
	if got := routePermission(http.MethodDelete, "/api/restored-archives/rec_AAAAAAAAAAAAAAAAAAAAAA"); got != authn.Permission("permission.unclassified") {
		t.Fatalf("unknown restored-copy mutation route was not denied: %q", got)
	}
}

func TestReplicaRestoreTombstoneGateFailsClosed(t *testing.T) {
	archiveID := "arc_AAAAAAAAAAAAAAAAAAAAAA"
	otherArchiveID := "arc_BBBBBBBBBBBBBBBBBBBBBB"
	for _, test := range []struct {
		name      string
		store     replicaLeaseStore
		blocked   bool
		wantError bool
	}{
		{name: "no tombstones", store: replicaLeaseSnapshotFixture{}, blocked: false},
		{name: "other archive tombstone", store: replicaLeaseSnapshotFixture{tombstones: []lease.TombstoneRecord{{Signed: lease.SignedTombstone{Tombstone: lease.Tombstone{ArchiveID: otherArchiveID}}}}}, blocked: false},
		{name: "matching tombstone", store: replicaLeaseSnapshotFixture{tombstones: []lease.TombstoneRecord{{Signed: lease.SignedTombstone{Tombstone: lease.Tombstone{ArchiveID: archiveID}}}}}, blocked: true},
		{name: "frozen matching tombstone", store: replicaLeaseSnapshotFixture{tombstones: []lease.TombstoneRecord{{Signed: lease.SignedTombstone{Tombstone: lease.Tombstone{ArchiveID: archiveID}}, Frozen: true}}}, blocked: true},
		{name: "missing state", wantError: true},
		{name: "unreadable state", store: replicaLeaseSnapshotFixture{err: context.DeadlineExceeded}, wantError: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			blocked, err := replicaArchiveRestoreBlockedByTombstone(context.Background(), test.store, archiveID)
			if (err != nil) != test.wantError || blocked != test.blocked {
				t.Fatalf("blocked=%t err=%v, want blocked=%t error=%t", blocked, err, test.blocked, test.wantError)
			}
		})
	}
}

func TestReplicaRestoreRequiresHTTPSBeforeHandlingOneTimeKey(t *testing.T) {
	users, err := authn.Open(filepath.Join(t.TempDir(), "auth"))
	if err != nil {
		t.Fatal(err)
	}
	const login = "restore-owner"
	const password = "restore-owner-secure-password"
	if err := users.Bootstrap(login, password); err != nil {
		t.Fatal(err)
	}
	session, err := users.LoginAs(login, password)
	if err != nil {
		t.Fatal(err)
	}
	handler := NewWithOptions(nil, nil, nil, Options{Auth: users})
	key := strings.Repeat("x", 43)
	body := `{"owner_subject_id":"os_AAAAAAAAAAAAAAAAAAAAAA","grant_hash":"sha256:` + strings.Repeat("a", 64) + `","archive_id":"arc_AAAAAAAAAAAAAAAAAAAAAA","snapshot_id":"snap_` + strings.Repeat("b", 64) + `","key_epoch":"1","data_key":"` + key + `","confirm_plaintext_restore":true}`
	request := httptest.NewRequest(http.MethodPost, "http://recorder.example.com/api/replica-restores", strings.NewReader(body))
	request.Header.Set("Origin", "http://recorder.example.com")
	request.Header.Set("X-CSRF-Token", session.CSRFToken)
	request.AddCookie(&http.Cookie{Name: authn.SessionCookieName, Value: session.Token})
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	if response.Code != http.StatusUpgradeRequired {
		t.Fatalf("unencrypted restore request status=%d body=%s", response.Code, response.Body.String())
	}
	if strings.Contains(response.Body.String(), key) {
		t.Fatal("restore response reflected the one-time DEK")
	}
}
