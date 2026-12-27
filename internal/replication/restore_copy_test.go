package replication

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/integrated-recorder/core/internal/archivesnapshot"
	"github.com/integrated-recorder/core/internal/cryptoarchive"
)

func TestRestoreCopyIsIdempotentDurableAndReadOnly(t *testing.T) {
	checkRestoreCopy(t, t.TempDir(), nil)
}

func TestRestoreCopyReaderDoesNotInitializeOrRepairStorage(t *testing.T) {
	parent := t.TempDir()
	root := filepath.Join(parent, ".ir-restored-copies")
	reader, err := NewRestoreCopyReader(root)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if rows, next, err := reader.ListPage(ctx, "", 32); err != nil || len(rows) != 0 || next != "" {
		t.Fatalf("unused optional root: %v %q %v", rows, next, err)
	}
	id := restoredCopyRecordingID("archive", "snapshot")
	if _, _, err := reader.ListPage(ctx, id, 32); err == nil {
		t.Fatal("a missing root while paging was mistaken for the last page")
	}
	if _, err := reader.Get(ctx, id); !errors.Is(err, ErrSnapshotNotFound) {
		t.Fatalf("missing copy: %v", err)
	}
	if _, err := os.Lstat(root); !os.IsNotExist(err) {
		t.Fatalf("read created storage: %v", err)
	}
	if err := os.Mkdir(root, 0700); err != nil {
		t.Fatal(err)
	}
	if _, err := reader.List(ctx); err == nil {
		t.Fatal("incomplete storage was considered empty")
	}
	stage := filepath.Join(root, restoreCopiesDir, restoreStagePrefix+id)
	if err := os.MkdirAll(stage, 0700); err != nil {
		t.Fatal(err)
	}
	if rows, err := reader.List(ctx); err != nil || len(rows) != 0 {
		t.Fatalf("private stage exposed: %v %v", rows, err)
	}
	if _, err := os.Stat(stage); err != nil {
		t.Fatalf("read reaped staging data: %v", err)
	}
	if err := os.Mkdir(filepath.Join(root, restoreCopiesDir, id), 0700); err != nil {
		t.Fatal(err)
	}
	if _, err := reader.List(ctx); err == nil {
		t.Fatal("missing metadata was ignored")
	}
	for _, path := range []string{filepath.Join(parent, "link"), filepath.Join(parent, "missing", "private")} {
		if filepath.Base(path) == "link" {
			if err := os.Symlink(root, path); err != nil {
				t.Fatal(err)
			}
		}
		unsafeReader, err := NewRestoreCopyReader(path)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := unsafeReader.List(ctx); !errors.Is(err, ErrObjectUnavailable) {
			t.Fatalf("unsafe or missing mount did not fail closed: %v", err)
		}
	}
}

func checkRestoreCopy(t *testing.T, parent string, exhaust func() func()) {
	t.Helper()
	ctx := context.Background()
	replica, err := Open(filepath.Join(t.TempDir(), "replica-state"))
	if err != nil {
		t.Fatal(err)
	}
	snapshot, coordinate, payload := snapshotFixture(t)
	dek, err := cryptoarchive.NewDEK()
	if err != nil {
		t.Fatal(err)
	}
	defer dek.Destroy()
	bundle, err := replica.EncryptSnapshot(ctx, snapshot, &mapSource{coordinate: coordinate, payload: payload}, dek, 1, testAuthorization(&testAuthorizer{}))
	if err != nil {
		t.Fatal(err)
	}
	copiesRoot := filepath.Join(parent, "restored-copies")
	copies, err := OpenRestoreCopyStore(copiesRoot)
	if err != nil {
		t.Fatal(err)
	}
	if exhaust != nil {
		release := exhaust()
		if _, err := copies.Restore(ctx, replica, snapshot, bundle, dek, testAuthorization(&testAuthorizer{})); err != ErrObjectUnavailable {
			t.Fatalf("restore on exhausted volume: %v", err)
		}
		entries, err := os.ReadDir(filepath.Join(copiesRoot, restoreCopiesDir))
		if err != nil || len(entries) != 0 {
			t.Fatalf("failed restore left staged or published data: %d entries, %v", len(entries), err)
		}
		release()
		copies, err = OpenRestoreCopyStore(copiesRoot)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := copies.Restore(ctx, replica, snapshot, bundle, dek, testAuthorization(&testAuthorizer{denyOn: 1})); !errors.Is(err, ErrUnauthorized) {
			t.Fatalf("retry ignored revoked authorization: %v", err)
		}
	}
	copy, err := copies.Restore(ctx, replica, snapshot, bundle, dek, testAuthorization(&testAuthorizer{}))
	if err != nil {
		t.Fatalf("restore copy: %v", err)
	}
	if copy.RecordingID == "" || copy.ArchiveID != snapshot.Content.ArchiveID || copy.SnapshotID != snapshot.SnapshotID || copy.PlaybackPlaylist == "" {
		t.Fatalf("copy identity/playback metadata incomplete: %+v", copy)
	}
	reader, object, err := copies.OpenObject(ctx, copy.RecordingID, bundle.Objects[0].ObjectID)
	if err != nil {
		t.Fatal(err)
	}
	got, readErr := ioReadAllAndClose(reader)
	if readErr != nil || object.SHA256 != bundle.Objects[0].PlaintextSHA256 || !bytes.Equal(got, payload) {
		t.Fatalf("read restored object: bytes=%d err=%v", len(got), readErr)
	}
	playlist, err := copies.ReadPlaylist(ctx, copy.RecordingID, copy.PlaybackPlaylist)
	if err != nil || !bytes.Contains(playlist, []byte(copy.TrackPlaylists[0].Path)) {
		t.Fatalf("read restored playback playlist: body=%q err=%v", playlist, err)
	}
	if _, err := copies.ReadPlaylist(ctx, copy.RecordingID, "../../copy.json"); !errors.Is(err, ErrInvalid) {
		t.Fatalf("arbitrary path was accepted: %v", err)
	}

	retry, err := copies.Restore(ctx, replica, snapshot, bundle, dek, testAuthorization(&testAuthorizer{}))
	if err != nil || retry.RecordingID != copy.RecordingID {
		t.Fatalf("identical restore was not idempotent: copy=%+v err=%v", retry, err)
	}
	if _, err := copies.Restore(ctx, replica, snapshot, bundle, dek, testAuthorization(&testAuthorizer{denyOn: 1})); !errors.Is(err, ErrUnauthorized) {
		t.Fatalf("idempotent retry returned an existing copy after current authority was denied: %v", err)
	}
	reopened, err := OpenRestoreCopyStore(copiesRoot)
	if err != nil {
		t.Fatal(err)
	}
	listed, err := reopened.List(ctx)
	if err != nil || len(listed) != 1 || listed[0].RecordingID != copy.RecordingID {
		t.Fatalf("restart list: copies=%+v err=%v", listed, err)
	}
	loaded, err := reopened.Get(ctx, copy.RecordingID)
	if err != nil || loaded.ArchiveID != copy.ArchiveID || loaded.SnapshotID != copy.SnapshotID {
		t.Fatalf("restart get: copy=%+v err=%v", loaded, err)
	}
	metadata, err := os.ReadFile(filepath.Join(copies.publishedPath(copy.RecordingID), restoreCopyMetadata))
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(bytes.ToLower(metadata), []byte("dek")) {
		t.Fatal("restore-copy metadata contains a DEK field")
	}
	local, err := NewRestoreCopyReader(copiesRoot)
	if err != nil {
		t.Fatal(err)
	}
	if rows, err := local.List(ctx); err != nil || len(rows) != 1 || rows[0].RecordingID != copy.RecordingID {
		t.Fatalf("local catalog after disabling recovery: %v %v", rows, err)
	}
	if body, err := local.ReadPlaylist(ctx, copy.RecordingID, copy.PlaybackPlaylist); err != nil || !bytes.Equal(body, playlist) {
		t.Fatalf("local playlist changed: %v", err)
	}
	stream, _, err := local.OpenObject(ctx, copy.RecordingID, bundle.Objects[0].ObjectID)
	if err != nil {
		t.Fatal(err)
	}
	if data, err := ioReadAllAndClose(stream); err != nil || !bytes.Equal(data, payload) {
		t.Fatalf("local playback changed: %v", err)
	}
	if _, err := local.Restore(ctx, replica, snapshot, bundle, dek, testAuthorization(&testAuthorizer{})); !errors.Is(err, ErrUnauthorized) {
		t.Fatalf("local reader allowed publication: %v", err)
	}
}

func TestRestoreCopyRetryRequiresDurableParent(t *testing.T) {
	t.Run("directory", func(t *testing.T) { checkDurableRetry(t, false) })
	t.Run("linked", func(t *testing.T) { checkDurableRetry(t, true) })
}

func checkDurableRetry(t *testing.T, linked bool) {
	ctx := context.Background()
	replica, err := Open(filepath.Join(t.TempDir(), "replica"))
	if err != nil {
		t.Fatal(err)
	}
	snapshot, coordinate, payload := snapshotFixture(t)
	dek, err := cryptoarchive.NewDEK()
	if err != nil {
		t.Fatal(err)
	}
	defer dek.Destroy()
	auth := testAuthorization(&testAuthorizer{})
	bundle, err := replica.EncryptSnapshot(ctx, snapshot, &mapSource{coordinate: coordinate, payload: payload}, dek, 1, auth)
	if err != nil {
		t.Fatal(err)
	}
	root := filepath.Join(t.TempDir(), "copies")
	copies, err := OpenRestoreCopyStore(root)
	if err != nil {
		t.Fatal(err)
	}
	copies.linkPublication = linked
	inGuard := false
	auth.PublishIfAllowed = func(_ context.Context, publish func() error) error {
		inGuard = true
		defer func() { inGuard = false }()
		return publish()
	}
	attempts := 0
	copies.syncParent = func(path string) error {
		if !inGuard || path != filepath.Join(root, restoreCopiesDir) {
			t.Fatal("sync outside publication guard")
		}
		attempts++
		if attempts <= 2 {
			return errors.New("simulated directory sync failure")
		}
		return syncDirectory(path)
	}
	path := copies.copyPath(restoredCopyRecordingID(bundle.ArchiveID, bundle.SnapshotID))
	var original os.FileInfo
	for i := 1; i <= 3; i++ {
		got, err := copies.Restore(ctx, replica, snapshot, bundle, dek, auth)
		if i < 3 && !errors.Is(err, ErrObjectUnavailable) {
			t.Fatalf("attempt %d acknowledged without directory sync: %v", i, err)
		}
		if i == 3 && (err != nil || got.SnapshotID != bundle.SnapshotID) {
			t.Fatalf("durable retry failed: %v", err)
		}
		info, statErr := os.Stat(path)
		if statErr != nil || (original != nil && !os.SameFile(original, info)) || attempts != i {
			t.Fatalf("retry replaced copy or skipped sync: %v attempts=%d", statErr, attempts)
		}
		original = info
	}
}

func TestRestoreCopyRechecksAuthorityAndFinalGuardBeforePublication(t *testing.T) {
	t.Run("directory", func(t *testing.T) { checkPublicationGuard(t, false) })
	t.Run("linked", func(t *testing.T) { checkPublicationGuard(t, true) })
}

func checkPublicationGuard(t *testing.T, linked bool) {
	for _, test := range []struct {
		name            string
		deny            bool
		cancelAtPublish bool
	}{
		{name: "capability revoked after inner staging publication", deny: true},
		{name: "tombstone observed at final publish guard"},
		{name: "request canceled while awaiting publication locks", cancelAtPublish: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx := context.Background()
			replica, err := Open(filepath.Join(t.TempDir(), "replica-state"))
			if err != nil {
				t.Fatal(err)
			}
			snapshot, coordinate, payload := snapshotFixture(t)
			dek, err := cryptoarchive.NewDEK()
			if err != nil {
				t.Fatal(err)
			}
			defer dek.Destroy()
			bundle, err := replica.EncryptSnapshot(ctx, snapshot, &mapSource{coordinate: coordinate, payload: payload}, dek, 1, testAuthorization(&testAuthorizer{}))
			if err != nil {
				t.Fatal(err)
			}
			copiesRoot := filepath.Join(t.TempDir(), "restored-copies")
			copies, err := OpenRestoreCopyStore(copiesRoot)
			if err != nil {
				t.Fatal(err)
			}
			copies.linkPublication = linked
			authorizer := &testAuthorizer{denyOn: 3}
			auth := testAuthorization(authorizer)
			if !test.deny {
				// Model a durable deletion decision rejecting the atomic visibility
				// operation after the inner plaintext snapshot has been staged.
				auth.Verifier = &testAuthorizer{}
				auth.PublishIfAllowed = func(_ context.Context, _ func() error) error { return ErrRestoreTombstoned }
			}
			wantErr := ErrUnauthorized
			if !test.deny {
				wantErr = ErrRestoreTombstoned
			}
			if test.cancelAtPublish {
				var cancel context.CancelFunc
				ctx, cancel = context.WithCancel(ctx)
				defer cancel()
				auth.PublishIfAllowed = func(_ context.Context, publish func() error) error {
					cancel()
					return publish()
				}
				wantErr = context.Canceled
			}
			if _, err := copies.Restore(ctx, replica, snapshot, bundle, dek, auth); !errors.Is(err, wantErr) {
				t.Fatalf("restore crossed a failed final authorization guard: %v", err)
			}
			entries, err := os.ReadDir(filepath.Join(copiesRoot, restoreCopiesDir))
			if err != nil {
				t.Fatal(err)
			}
			if len(entries) != 0 {
				t.Fatalf("plaintext copy became visible despite failed final guard: %v", entries)
			}
		})
	}
}

func TestRestoreCopyRejectsUnsafeFilesAndCorruptConflict(t *testing.T) {
	ctx := context.Background()
	replica, err := Open(filepath.Join(t.TempDir(), "replica-state"))
	if err != nil {
		t.Fatal(err)
	}
	snapshot, coordinate, payload := snapshotFixture(t)
	dek, err := cryptoarchive.NewDEK()
	if err != nil {
		t.Fatal(err)
	}
	defer dek.Destroy()
	bundle, err := replica.EncryptSnapshot(ctx, snapshot, &mapSource{coordinate: coordinate, payload: payload}, dek, 1, testAuthorization(&testAuthorizer{}))
	if err != nil {
		t.Fatal(err)
	}
	copies, err := OpenRestoreCopyStore(filepath.Join(t.TempDir(), "restored-copies"))
	if err != nil {
		t.Fatal(err)
	}
	copy, err := copies.Restore(ctx, replica, snapshot, bundle, dek, testAuthorization(&testAuthorizer{}))
	if err != nil {
		t.Fatal(err)
	}
	metadataPath := filepath.Join(copies.copyPath(copy.RecordingID), restoreCopyMetadata)
	meta, err := readRestoreCopyMetadata(metadataPath)
	if err != nil {
		t.Fatal(err)
	}
	altered := meta
	altered.Copy.Sequence++
	altered.Copy.PreviousSnapshot = "snap_" + strings.Repeat("1", 64)
	replacement, err := json.Marshal(altered)
	if err != nil {
		t.Fatal(err)
	}
	intact, err := os.ReadFile(metadataPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(metadataPath, replacement, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := copies.Restore(ctx, replica, snapshot, bundle, dek, testAuthorization(&testAuthorizer{})); err == nil {
		t.Error("retry accepted different history")
	}
	if err := os.WriteFile(metadataPath, intact, 0600); err != nil {
		t.Fatal(err)
	}
	// A moved directory with a correspondingly relabeled manifest is
	// still the same archive and snapshot. It cannot acquire a new identity.
	original := copies.copyPath(copy.RecordingID)
	aliasID := restoredCopyRecordingID("other", "other")
	alias := copies.copyPath(aliasID)
	if err := os.Rename(original, alias); err != nil {
		t.Fatal(err)
	}
	changed := bytes.Replace(intact, []byte(copy.RecordingID), []byte(aliasID), 1)
	if err := os.WriteFile(filepath.Join(alias, restoreCopyMetadata), changed, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := copies.Get(ctx, aliasID); !errors.Is(err, ErrInvalid) {
		t.Fatalf("relabeled copy: %v", err)
	}
	if err := os.WriteFile(filepath.Join(alias, restoreCopyMetadata), intact, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(alias, original); err != nil {
		t.Fatal(err)
	}

	objectPath := filepath.Join(copies.copyPath(copy.RecordingID), "content", filepath.FromSlash(copy.Objects[0].Path))
	if err := os.Chmod(objectPath, 0644); err != nil {
		t.Fatal(err)
	}
	if _, _, err := copies.OpenObject(ctx, copy.RecordingID, bundle.Objects[0].ObjectID); !errors.Is(err, ErrInvalid) {
		t.Fatalf("world-readable restored object was accepted: %v", err)
	}
	if err := os.Chmod(objectPath, 0600); err != nil {
		t.Fatal(err)
	}
	playlistPath := filepath.Join(copies.copyPath(copy.RecordingID), "content", copy.PlaybackPlaylist)
	playlistBytes, err := os.ReadFile(playlistPath)
	if err != nil {
		t.Fatal(err)
	}
	playlistBytes[0] ^= 0xff
	if err := os.WriteFile(playlistPath, playlistBytes, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := copies.ReadPlaylist(ctx, copy.RecordingID, copy.PlaybackPlaylist); !errors.Is(err, ErrInvalid) {
		t.Fatalf("corrupt requested playlist was served: %v", err)
	}
	if _, err := copies.Get(ctx, copy.RecordingID); !errors.Is(err, ErrInvalid) {
		t.Fatalf("catalog accepted same-size playlist corruption: %v", err)
	}
	// Restore the local test fixture from the same immutable snapshot tree.
	refDir := filepath.Join(t.TempDir(), "playlist-reference")
	originalPlaylist, err := replica.RestoreSnapshot(ctx, snapshot, bundle, dek, refDir, testAuthorization(&testAuthorizer{}))
	if err != nil {
		t.Fatal(err)
	}
	originalBytes, err := os.ReadFile(filepath.Join(refDir, originalPlaylist.PlaybackPlaylist))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(playlistPath, originalBytes, 0600); err != nil {
		t.Fatal(err)
	}
	corrupt := append([]byte(nil), payload...)
	corrupt[0] ^= 0xff
	if err := os.WriteFile(objectPath, corrupt, 0600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := copies.OpenObject(ctx, copy.RecordingID, bundle.Objects[0].ObjectID); !errors.Is(err, ErrInvalid) {
		t.Fatalf("corrupt requested object was served: %v", err)
	}
	if _, err := copies.Restore(ctx, replica, snapshot, bundle, dek, testAuthorization(&testAuthorizer{})); !errors.Is(err, ErrInvalid) {
		t.Fatalf("corrupt existing copy was overwritten or accepted: %v", err)
	}

	// A symlink at a manifest-selected path must fail before any bytes are read.
	if err := os.Remove(objectPath); err != nil {
		t.Fatal(err)
	}
	outside := filepath.Join(t.TempDir(), "outside.payload")
	if err := os.WriteFile(outside, payload, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, objectPath); err != nil {
		t.Fatal(err)
	}
	if _, _, err := copies.OpenObject(ctx, copy.RecordingID, bundle.Objects[0].ObjectID); !errors.Is(err, ErrInvalid) && !errors.Is(err, ErrObjectUnavailable) {
		t.Fatalf("symlink object was accepted: %v", err)
	}
}

func TestRestoreCopyRejectsPreexistingConflictingDestination(t *testing.T) {
	ctx := context.Background()
	replica, err := Open(filepath.Join(t.TempDir(), "replica-state"))
	if err != nil {
		t.Fatal(err)
	}
	snapshot, coordinate, payload := snapshotFixture(t)
	dek, err := cryptoarchive.NewDEK()
	if err != nil {
		t.Fatal(err)
	}
	defer dek.Destroy()
	bundle, err := replica.EncryptSnapshot(ctx, snapshot, &mapSource{coordinate: coordinate, payload: payload}, dek, 1, testAuthorization(&testAuthorizer{}))
	if err != nil {
		t.Fatal(err)
	}
	copiesRoot := filepath.Join(t.TempDir(), "restored-copies")
	copies, err := OpenRestoreCopyStore(copiesRoot)
	if err != nil {
		t.Fatal(err)
	}
	recordingID := restoredCopyRecordingID(bundle.ArchiveID, bundle.SnapshotID)
	conflictPath := copies.copyPath(recordingID)
	if err := os.Mkdir(conflictPath, 0700); err != nil {
		t.Fatal(err)
	}
	marker := filepath.Join(conflictPath, "preserve")
	if err := os.WriteFile(marker, []byte("do not replace"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := copies.Restore(ctx, replica, snapshot, bundle, dek, testAuthorization(&testAuthorizer{})); err == nil {
		t.Fatal("conflicting destination was accepted")
	}
	if got, err := os.ReadFile(marker); err != nil || string(got) != "do not replace" {
		t.Fatalf("conflicting destination was modified: %q err=%v", got, err)
	}
}

func TestOpenRestoreCopyStoreRejectsSymlinkParent(t *testing.T) {
	base := t.TempDir()
	intended := filepath.Join(base, "intended")
	if err := os.Mkdir(intended, 0700); err != nil {
		t.Fatal(err)
	}
	redirect := filepath.Join(base, "redirect")
	if err := os.Symlink(intended, redirect); err != nil {
		t.Fatal(err)
	}
	root := filepath.Join(redirect, "restore-copies")
	if _, err := OpenRestoreCopyStore(root); !errors.Is(err, ErrInvalid) {
		t.Fatalf("symlink parent was accepted: %v", err)
	}
	if _, err := os.Lstat(filepath.Join(intended, "restore-copies")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("store root was created through symlink parent: %v", err)
	}
}

func ioReadAllAndClose(r io.ReadCloser) ([]byte, error) {
	b, err := io.ReadAll(r)
	if closeErr := r.Close(); err == nil {
		err = closeErr
	}
	return b, err
}

func TestRestoreRestartReapsOnlyUnlockedPrivateStages(t *testing.T) {
	root := filepath.Join(t.TempDir(), "copies-root")
	store, err := OpenRestoreCopyStore(root)
	if err != nil {
		t.Fatal(err)
	}
	id := restoredCopyRecordingID("archive", "snapshot")
	unlock, err := store.lock(context.Background(), id, true)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if unlock != nil {
			unlock()
		}
	}()
	stage := filepath.Join(root, restoreCopiesDir, restoreStagePrefix+id)
	legacy := filepath.Join(root, restoreCopiesDir, ".restore-copy-stage-123")
	for _, dir := range []string{stage, legacy} {
		if err := os.Mkdir(dir, 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "plaintext"), []byte("fixture"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := OpenRestoreCopyStore(root); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(stage, "plaintext")); err != nil {
		t.Fatal("active restore discarded")
	}
	unlock()
	unlock = nil
	if _, err := OpenRestoreCopyStore(root); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(stage); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("orphaned stage retained")
	}
	if err := os.Symlink(legacy, stage); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenRestoreCopyStore(root); !errors.Is(err, ErrInvalid) {
		t.Fatalf("unsafe stage: %v", err)
	}
	if _, err := os.Stat(filepath.Join(legacy, "plaintext")); err != nil {
		t.Fatal("unrelated stage changed")
	}
}

func TestRestoreLargeDirectoryHidesAndReapsStages(t *testing.T) {
	root := filepath.Join(t.TempDir(), "copies")
	store, err := OpenRestoreCopyStore(root)
	if err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(root, restoreCopiesDir)
	for i := 0; i < 1025; i++ {
		id := restoredCopyRecordingID("archive", strconv.Itoa(i))
		if err := os.Mkdir(filepath.Join(dir, restoreStagePrefix+id), 0700); err != nil {
			t.Fatal(err)
		}
	}
	if got, err := store.List(context.Background()); err != nil || len(got) != 0 {
		t.Errorf("hidden stages affected listing: %v", err)
	}
	if _, err := OpenRestoreCopyStore(root); err != nil {
		t.Fatal(err)
	}
	if entries, err := os.ReadDir(dir); err != nil || len(entries) != 0 {
		t.Fatalf("remaining stages=%d err=%v", len(entries), err)
	}
}

func TestRestoreCatalogPagesAreOrderedAndBounded(t *testing.T) {
	s, err := OpenRestoreCopyStore(filepath.Join(t.TempDir(), "root"))
	if err != nil {
		t.Fatal(err)
	}
	var want []string
	for i := 0; i < 1003; i++ {
		id := restoredCopyRecordingID("archive", strconv.Itoa(i))
		if err := os.Mkdir(s.copyPath(id), 0700); err != nil {
			t.Fatal(err)
		}
		want = append(want, id)
	}
	sort.Strings(want)
	ctx := context.Background()
	after := ""
	for len(want) > 0 {
		ids, next, err := s.pageIDs(ctx, after, 32)
		n := min(32, len(want))
		if err != nil || !slices.Equal(ids, want[:n]) {
			t.Fatalf("page after %q: %v", after, err)
		}
		want = want[n:]
		if len(want) > 0 && next != ids[n-1] || len(want) == 0 && next != "" {
			t.Fatal("incorrect continuation")
		}
		after = next
	}
	if _, _, err := s.ListPage(ctx, "../", 32); !errors.Is(err, ErrInvalid) {
		t.Fatal(err)
	}
	if _, _, err := s.ListPage(ctx, "", 32); err == nil {
		t.Fatal("unverified copy exposed")
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, _, err := s.ListPage(canceled, "", 32); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestRestoreLegacyRetryChecksBindingsEvenWithoutPlaylist(t *testing.T) {
	ctx := t.Context()
	snapshot, coordinate, payload := snapshotFixture(t)
	wire, err := archivesnapshot.Marshal(snapshot)
	if err != nil {
		t.Fatal(err)
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(wire, &fields); err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256(append([]byte("IR/archive-snapshot/v1/content\x00"), fields["content"]...))
	snapshot.SchemaVersion = 1
	snapshot.ContentHash = "sha256:" + hex.EncodeToString(digest[:])
	snapshot.SnapshotID = "snap_" + hex.EncodeToString(digest[:])
	if err := archivesnapshot.Verify(snapshot); err != nil {
		t.Fatal(err)
	}
	replica, err := Open(filepath.Join(t.TempDir(), "ciphertext"))
	if err != nil {
		t.Fatal(err)
	}
	dek, err := cryptoarchive.NewDEK()
	if err != nil {
		t.Fatal(err)
	}
	defer dek.Destroy()
	auth := testAuthorization(&testAuthorizer{})
	bundle, err := replica.EncryptSnapshot(ctx, snapshot, &mapSource{coordinate: coordinate, payload: payload}, dek, 1, auth)
	if err != nil {
		t.Fatal(err)
	}
	copies, err := OpenRestoreCopyStore(filepath.Join(t.TempDir(), "copies"))
	if err != nil {
		t.Fatal(err)
	}
	restored, err := copies.Restore(ctx, replica, snapshot, bundle, dek, auth)
	if err != nil || restored.PlaybackPlaylist != "" {
		t.Fatalf("legacy restore: %v", err)
	}
	if _, err := copies.Restore(ctx, replica, snapshot, bundle, dek, auth); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(copies.copyPath(restored.RecordingID), restoreCopyMetadata)
	disk, err := readRestoreCopyMetadata(path)
	if err != nil {
		t.Fatal(err)
	}
	disk.Copy.Objects[0].Coordinate.Sequence++
	disk.Content.Objects[0] = disk.Copy.Objects[0]
	changed, err := json.Marshal(disk)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, changed, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := copies.Restore(ctx, replica, snapshot, bundle, dek, auth); !errors.Is(err, ErrInvalid) {
		t.Fatalf("changed coordinate: %v", err)
	}
}

func TestLinkedRestorePublication(t *testing.T) {
	checkLinkedRestorePublication(t, t.TempDir())
}

func checkLinkedRestorePublication(t *testing.T, parent string) {
	ctx := context.Background()
	replica, err := Open(filepath.Join(t.TempDir(), "replica"))
	if err != nil {
		t.Fatal(err)
	}
	snapshot, coord, payload := snapshotFixture(t)
	dek, err := cryptoarchive.NewDEK()
	if err != nil {
		t.Fatal(err)
	}
	defer dek.Destroy()
	auth := testAuthorization(&testAuthorizer{})
	bundle, err := replica.EncryptSnapshot(ctx, snapshot, &mapSource{coordinate: coord, payload: payload}, dek, 1, auth)
	if err != nil {
		t.Fatal(err)
	}
	id := restoredCopyRecordingID(bundle.ArchiveID, bundle.SnapshotID)
	root := filepath.Join(parent, "copies")
	open := func() *RestoreCopyStore {
		s, err := OpenRestoreCopyStore(root)
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	s := open()
	s.linkPublication = true
	hidden := filepath.Join(root, restoreCopiesDir, linkedCopyPrefix+id)
	final := s.copyPath(id)
	var guarded bool
	auth.PublishIfAllowed = func(_ context.Context, publish func() error) error {
		if _, err := s.Get(ctx, id); !errors.Is(err, ErrSnapshotNotFound) {
			t.Fatal("staged copy visible")
		}
		if err := os.Mkdir(final, 0700); err != nil {
			t.Fatal(err)
		}
		guarded = true
		return publish()
	}
	if _, err := s.Restore(ctx, replica, snapshot, bundle, dek, auth); err == nil || !guarded {
		t.Fatal("concurrent empty destination not protected")
	}
	if entries, err := os.ReadDir(final); err != nil || len(entries) != 0 {
		t.Fatal("existing destination changed")
	}
	if err := os.Remove(final); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(hidden, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(hidden, "partial"), payload, 0600); err != nil {
		t.Fatal(err)
	}
	s = open()
	if _, err := os.Lstat(hidden); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("orphaned plaintext survived restart")
	}
	s.linkPublication = true
	// Simulate a completed NFS LINK whose reply was lost. A replay sees
	// EEXIST, then a negative lookup hides the published name. Preserve the
	// inode through cleanup and restart without exposing the hidden tree.
	lost := filepath.Join(root, "unobserved-link")
	auth.PublishIfAllowed = func(_ context.Context, publish func() error) error {
		if err := os.Link(filepath.Join(hidden, restoreCopyMetadata), final); err != nil {
			t.Fatal(err)
		}
		err := publish()
		if !errors.Is(err, os.ErrExist) {
			t.Fatalf("expected replay collision: %v", err)
		}
		if err := os.Rename(final, lost); err != nil {
			t.Fatal(err)
		}
		return err
	}
	if _, err := s.Restore(ctx, replica, snapshot, bundle, dek, auth); err == nil {
		t.Fatal("ambiguous publish acknowledged")
	}
	requirePreserved := func() {
		t.Helper()
		if _, err := os.Lstat(filepath.Join(hidden, restoreCopyMetadata)); err != nil {
			t.Fatal("ambiguous LINK removed previously published data")
		}
		if _, err := s.Get(ctx, id); !errors.Is(err, ErrSnapshotNotFound) {
			t.Fatal("unconfirmed entry became visible")
		}
	}
	requirePreserved()
	s = open()
	requirePreserved()
	if err := os.Rename(lost, final); err != nil {
		t.Fatal(err)
	}
	auth.PublishIfAllowed = nil
	copy, err := s.Restore(ctx, replica, snapshot, bundle, dek, auth)
	if err != nil {
		t.Fatal(err)
	}
	s = open()
	body, err := s.ReadPlaylist(ctx, id, copy.PlaybackPlaylist)
	if err != nil || len(body) == 0 {
		t.Fatalf("restart: %v", err)
	}
	stream, _, err := s.OpenObject(ctx, id, bundle.Objects[0].ObjectID)
	if err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(stream)
	stream.Close()
	if err != nil || !bytes.Equal(payload, got) {
		t.Fatal("payload changed")
	}
	b, err := os.ReadFile(final)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(final); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(final, b, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Get(ctx, id); err == nil {
		t.Fatal("detached marker accepted")
	}
	if _, err := s.Restore(ctx, replica, snapshot, bundle, dek, auth); err == nil {
		t.Fatal("invalid marker replaced")
	}
}
