package server

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/integrated-recorder/core/internal/authn"
	"github.com/integrated-recorder/core/internal/authority"
	"github.com/integrated-recorder/core/internal/lease"
	"github.com/integrated-recorder/core/internal/replication"
)

func TestRestoredCopiesListWithoutDistributedConfiguration(t *testing.T) {
	root := filepath.Join(t.TempDir(), ".ir-restored-copies")
	store, err := replication.NewRestoreCopyReader(root)
	if err != nil {
		t.Fatal(err)
	}
	s := &Server{restoreCopies: store}
	list := func() *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		s.restoredCopiesList(w, httptest.NewRequest(http.MethodGet, "/api/restored-archives", nil))
		return w
	}
	if w := list(); w.Code != http.StatusOK || !strings.Contains(w.Body.String(), `"restored_archives":[]`) {
		t.Fatalf("unused copy root: %d %s", w.Code, w.Body.String())
	}
	if err := os.Mkdir(root, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(root, 0755); err != nil {
		t.Fatal(err)
	}
	if w := list(); w.Code != http.StatusServiceUnavailable || !strings.Contains(w.Body.String(), "restored_archives_unavailable") || strings.Contains(w.Body.String(), root) {
		t.Fatalf("unsafe copy root: %d %s", w.Code, w.Body.String())
	}
}

func TestRestoreCopyRoutesAreClassifiedAndUnknownActionsFailClosed(t *testing.T) {
	for _, item := range []struct {
		method, path string
		want         authn.Permission
	}{
		{http.MethodPost, "/api/replica-restores", authn.PermissionRecordingExport},
		{http.MethodPost, "/api/replica-restores/preflight", authn.PermissionRecordingExport},
		{http.MethodGet, "/api/restored-archives", authn.PermissionRecordingRead},
		{http.MethodGet, "/api/restored-archives/rec_AAAAAAAAAAAAAAAAAAAAAA/original", authn.PermissionRecordingExport},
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

func TestReplicaRestorePublicationGuardRechecksTombstoneAtCommitBoundary(t *testing.T) {
	archiveID := "arc_AAAAAAAAAAAAAAAAAAAAAA"
	store := &mutableRestoreLeaseFixture{}
	if blocked, err := replicaArchiveRestoreBlockedByTombstone(context.Background(), store, archiveID); err != nil || blocked {
		t.Fatalf("initial state should allow restore staging: blocked=%t err=%v", blocked, err)
	}
	store.tombstones = []lease.TombstoneRecord{{Signed: lease.SignedTombstone{Tombstone: lease.Tombstone{ArchiveID: archiveID}}}}
	publish := replicaRestorePublisher(store, archiveID, "os_AAAAAAAAAAAAAAAAAAAAAA", "snap_"+strings.Repeat("b", 64), authority.Principal{Kind: authority.PrincipalNode, ID: "nd_AAAAAAAAAAAAAAAAAAAAAA"}, nil, restorePublicationAuthFixture{}, func(check func() error) error { return check() })
	if err := publish(context.Background(), func() error { return nil }); !errors.Is(err, replication.ErrRestoreTombstoned) {
		t.Fatalf("newly committed tombstone was not enforced at final publication: %v", err)
	}
	store.err = context.DeadlineExceeded
	if err := publish(context.Background(), func() error { return nil }); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("unavailable deletion state did not fail closed: %v", err)
	}
}

type restorePublicationAuthFixture struct{}

func (restorePublicationAuthFixture) Authorize(context.Context, string, string, string, string, authority.Principal, []authority.SignedGrant, time.Time) error {
	return nil
}

func (restorePublicationAuthFixture) AuthorizeAndRun(_ context.Context, _, _, _, _ string, _ authority.Principal, _ []authority.SignedGrant, _ func() time.Time, guard authority.PublicationGuard, publish func() error) error {
	return guard(publish)
}

func TestDecodeRestoreDataKeyRequiresCanonicalJSONBase64URL(t *testing.T) {
	want := bytes.Repeat([]byte{0x42}, 32)
	encoded := base64.RawURLEncoding.EncodeToString(want)
	raw, err := json.Marshal(encoded)
	if err != nil {
		t.Fatal(err)
	}
	got, err := decodeRestoreDataKey(raw)
	if err != nil || !bytes.Equal(got, want) {
		t.Fatalf("canonical one-time key decode: len=%d err=%v", len(got), err)
	}
	clear(got)

	for _, invalid := range []json.RawMessage{
		[]byte(`"` + encoded + `="`), // padding is not canonical for RawURLEncoding
		[]byte(`"` + encoded[:42] + `!"`),
		[]byte(`null`),
		[]byte(`"\\u0042"`), // escaped forms are not accepted as canonical key tokens
	} {
		if decoded, err := decodeRestoreDataKey(invalid); err == nil {
			clear(decoded)
			t.Fatalf("noncanonical key token was accepted: %q", invalid)
		}
	}
}

type mutableRestoreLeaseFixture struct {
	tombstones []lease.TombstoneRecord
	err        error
}

func (f *mutableRestoreLeaseFixture) Snapshot(context.Context) ([]lease.Lease, []lease.TombstoneRecord, error) {
	return nil, f.tombstones, f.err
}

func (f *mutableRestoreLeaseFixture) PublishRestoreIfNotTombstoned(_ context.Context, archiveID string, publish func() error) error {
	if f.err != nil {
		return f.err
	}
	for _, record := range f.tombstones {
		if record.Signed.Tombstone.ArchiveID == archiveID {
			return lease.ErrDenied
		}
	}
	return publish()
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

func TestRestoreRejectsAmbiguousPlaintextConsentBeforeAuthorityLookup(t *testing.T) {
	users, err := authn.Open(filepath.Join(t.TempDir(), "auth"))
	if err != nil {
		t.Fatal(err)
	}
	const password = "restore-local-test-account"
	if err := users.Bootstrap("local-owner", password); err != nil {
		t.Fatal(err)
	}
	session, err := users.LoginAs("local-owner", password)
	if err != nil {
		t.Fatal(err)
	}
	handler := NewWithOptions(nil, nil, nil, Options{Auth: users})
	key := strings.Repeat("x", 43)
	body := `{"owner_subject_id":"os_AAAAAAAAAAAAAAAAAAAAAA","grant_hash":"sha256:` + strings.Repeat("a", 64) + `","archive_id":"arc_AAAAAAAAAAAAAAAAAAAAAA","snapshot_id":"snap_` + strings.Repeat("b", 64) + `","key_epoch":"1","data_key":"` + key + `","confirm_plaintext_restore":true}`
	for name, input := range map[string]string{
		"contradictory confirmation": `{"confirm_plaintext_restore":false,` + body[1:],
		"duplicate epoch":            `{"key_epoch":"2",` + body[1:],
		"escaped duplicate":          `{"data_\u006bey":"secret-original",` + body[1:],
		"case alias":                 strings.Replace(body, "confirm_plaintext_restore", "CONFIRM_PLAINTEXT_RESTORE", 1),
		"trailing":                   body + `{}`,
		"oversized":                  body + strings.Repeat(" ", 8192),
	} {
		t.Run(name, func(t *testing.T) {
			response := httptest.NewRecorder()
			handler.ServeHTTP(response, authenticatedIdentityRequest(http.MethodPost, "https://recorder.example.com/api/replica-restores", input, session))
			if response.Code != 400 || !strings.Contains(response.Body.String(), "replica_restore_invalid") || strings.Contains(response.Body.String(), key) || strings.Contains(response.Body.String(), "secret-original") {
				t.Fatalf("invalid restore status=%d or unsafe response", response.Code)
			}
		})
	}
}
