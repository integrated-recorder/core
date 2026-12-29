package replication

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/integrated-recorder/core/internal/archiveindex"
	"github.com/integrated-recorder/core/internal/archivesnapshot"
	"github.com/integrated-recorder/core/internal/cryptoarchive"
	"github.com/integrated-recorder/core/internal/domain"
)

const (
	restoreCopiesDir       = "copies"
	linkedCopyPrefix       = ".linked-restore-v1-"
	restoreStagePrefix     = ".pending-restore-v1-"
	restoreCopyLocksDir    = ".copy-locks"
	restoreCopyMetadata    = "copy.json"
	maxRestoreCopyMetadata = 32 << 20
	maxRestoreCopies       = 1000
)

// RestoreCopy is a durable, read-only view of an explicitly restored snapshot.
// RecordingID is local to the destination; ArchiveID and SnapshotID retain
// the source's immutable logical identity.
type RestoreCopy struct {
	Version          string             `json:"restore_copy_version"`
	RecordingID      string             `json:"recording_id"`
	ArchiveID        string             `json:"archive_id"`
	SnapshotID       string             `json:"snapshot_id"`
	Sequence         uint64             `json:"sequence"`
	PreviousSnapshot string             `json:"previous_snapshot_id,omitempty"`
	PlaybackPlaylist string             `json:"playback_playlist,omitempty"`
	TrackPlaylists   []RestoredPlaylist `json:"track_playlists,omitempty"`
	Objects          []RestoredObject   `json:"objects"`
	OriginalKind     domain.UnitKind    `json:"-"`
	OriginalSize     uint64             `json:"-"`
	OriginalTracks   []string           `json:"-"`
}

type restoreCopyDisk struct {
	Copy          RestoreCopy       `json:"copy"`
	Content       RestoreManifest   `json:"content"`
	PlaylistFiles []restoreCopyFile `json:"playlist_files,omitempty"`
	// Native originals require the immutable descriptor to bind offsets and
	// plaintext hashes to the snapshot ID even without the replica store.
	Snapshot *archivesnapshot.Snapshot `json:"snapshot,omitempty"`
}

type restoreCopyFile struct {
	Path   string `json:"path"`
	Size   int64  `json:"size"`
	SHA256 string `json:"sha256"`
}

// RestoreCopyStore publishes trusted plaintext snapshot copies below a
// dedicated private directory. It intentionally has no mutation or deletion
// API for already-published copies.
type RestoreCopyStore struct {
	root            string
	syncParent      func(string) error
	linkPublication bool
	readOnly        bool
}

// NewRestoreCopyReader exposes already published local copies when distributed
// restoration is disabled. It never creates directories or reaps staging data.
// Probe on read so an optional archive mount does not block local startup.
func NewRestoreCopyReader(root string) (*RestoreCopyStore, error) {
	if !filepath.IsAbs(root) || filepath.Clean(root) != root {
		return nil, ErrInvalid
	}
	return &RestoreCopyStore{root: root, readOnly: true}, nil
}

// Only a missing, never-initialized copy root on a readable recordings
// directory is empty. Missing children, unsafe permissions and I/O errors
// are not evidence that an archive contains no restored recordings.
func (s *RestoreCopyStore) checkReaderRoot() error {
	if !s.readOnly {
		return nil
	}
	parent, err := os.Lstat(filepath.Dir(s.root))
	if err != nil || !parent.IsDir() {
		return ErrObjectUnavailable
	}
	info, err := os.Lstat(s.root)
	if errors.Is(err, os.ErrNotExist) {
		return ErrSnapshotNotFound
	}
	if err != nil || !info.IsDir() || info.Mode().Perm() != 0700 {
		return ErrObjectUnavailable
	}
	return nil
}

// OpenRestoreCopyStore opens or creates a dedicated private copy root.
func OpenRestoreCopyStore(root string) (*RestoreCopyStore, error) {
	if root == "" || !filepath.IsAbs(root) || filepath.Clean(root) != root {
		return nil, ErrInvalid
	}
	parentInfo, err := os.Lstat(filepath.Dir(root))
	if err != nil || !parentInfo.IsDir() || parentInfo.Mode()&os.ModeSymlink != 0 {
		return nil, ErrInvalid
	}
	if err := os.MkdirAll(root, 0700); err != nil {
		return nil, ErrObjectUnavailable
	}
	info, err := os.Lstat(root)
	if err != nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 || info.Mode().Perm() != 0700 {
		return nil, ErrInvalid
	}
	linked, err := restoreNeedsLink(root)
	if err != nil {
		return nil, ErrObjectUnavailable
	}
	store := &RestoreCopyStore{root: root, syncParent: syncDirectory, linkPublication: linked}
	if err := ensurePrivateDirectories(root, filepath.Join(root, restoreCopiesDir)); err != nil {
		return nil, err
	}
	if err := ensurePrivateDirectories(root, filepath.Join(root, restoreCopyLocksDir)); err != nil {
		return nil, err
	}
	if err := store.reapInterruptedCopies(); err != nil {
		return nil, err
	}
	return store, nil
}

// Only new, recording-scoped stages have a provable writer lock. Never guess
// whether an older anonymous directory belongs to an active writer.
func (s *RestoreCopyStore) reapInterruptedCopies() error {
	return s.walkNames(context.Background(), func(name string) error {
		id, ok := strings.CutPrefix(name, restoreStagePrefix)
		if !ok {
			id, ok = strings.CutPrefix(name, linkedCopyPrefix)
		}
		if !ok || !validRestoreRecordingID(id) {
			return nil
		}
		unlock, err := s.lock(context.Background(), id, false)
		if err != nil {
			return err
		}
		if unlock == nil {
			return nil
		}
		defer unlock()
		return s.discardStage(id)
	})
}

// Stream the entire directory, including stages beyond the first catalog page.
func (s *RestoreCopyStore) walkNames(ctx context.Context, visit func(string) error) error {
	root := filepath.Join(s.root, restoreCopiesDir)
	info, err := os.Lstat(root)
	if err != nil || !info.IsDir() || info.Mode().Perm() != 0700 {
		return ErrInvalid
	}
	dir, err := os.Open(root)
	if err != nil {
		return ErrObjectUnavailable
	}
	defer dir.Close()
	for {
		names, err := dir.Readdirnames(128)
		if err != nil && err != io.EOF {
			return ErrObjectUnavailable
		}
		for _, name := range names {
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := visit(name); err != nil {
				return err
			}
		}
		if err == io.EOF {
			return nil
		}
	}
}

// Caller holds the per-recording writer lock.
func (s *RestoreCopyStore) discardStage(id string) error {
	if err := discardPrivateStage(filepath.Join(s.root, restoreCopiesDir, restoreStagePrefix+id)); err != nil {
		return err
	}
	// A linked tree is permanent once a recording entry exists. Never
	// delete it on an ambiguous lookup, including a failed NFS RPC.
	if _, err := os.Lstat(s.copyPath(id)); err == nil {
		return nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return ErrObjectUnavailable
	}
	linked := filepath.Join(s.root, restoreCopiesDir, linkedCopyPrefix+id)
	// A negative name lookup alone is insufficient after an ambiguous
	// LINK reply. Never remove data still referenced by a published inode.
	if entry, err := os.Lstat(linked); errors.Is(err, os.ErrNotExist) {
		return nil
	} else if err != nil || !entry.IsDir() || entry.Mode().Perm() != 0700 {
		return ErrInvalid
	}
	unlinked, err := restoreStageUnpublished(filepath.Join(linked, restoreCopyMetadata))
	if err != nil {
		return ErrObjectUnavailable
	}
	if !unlinked {
		return nil
	}
	return discardPrivateStage(linked)
}

func discardPrivateStage(path string) error {
	info, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil || !info.IsDir() || info.Mode().Perm() != 0700 {
		return ErrInvalid
	}
	if os.RemoveAll(path) != nil || syncDirectory(filepath.Dir(path)) != nil {
		return ErrObjectUnavailable
	}
	return nil
}

// Restore explicitly decrypts and verifies a snapshot, then atomically
// publishes it as an immutable local copy. An identical retry returns the
// existing verified copy; a corrupt or conflicting destination is rejected.
func (s *RestoreCopyStore) Restore(ctx context.Context, encrypted *Store, snapshot archivesnapshot.Snapshot, bundle Bundle, dek *cryptoarchive.DEK, auth Authorization) (RestoreCopy, error) {
	if s != nil && s.readOnly {
		return RestoreCopy{}, ErrUnauthorized
	}
	if s == nil || encrypted == nil || ctx == nil || dek == nil || archivesnapshot.Verify(snapshot) != nil || validateBundle(snapshot, bundle) != nil || bundle.ArchiveID != snapshot.Content.ArchiveID || bundle.SnapshotID != snapshot.SnapshotID {
		return RestoreCopy{}, ErrInvalid
	}
	recordingID := restoredCopyRecordingID(bundle.ArchiveID, bundle.SnapshotID)
	unlock, err := s.lock(ctx, recordingID, true)
	if err != nil {
		return RestoreCopy{}, err
	}
	defer unlock()

	final := s.copyPath(recordingID)
	// A prior rename can be visible even though its directory sync failed.
	// Revalidate the immutable copy first, then require current authority and
	// repeat the durability barrier inside the same guard as a new publish.
	verifyExisting := func() (RestoreCopy, error) {
		if err := authorize(ctx, auth, snapshot, "archive.restore"); err != nil {
			return RestoreCopy{}, err
		}
		existing, err := s.loadAndVerify(s.publishedPath(recordingID), recordingID, bundle.ArchiveID, bundle.SnapshotID, snapshot)
		if err != nil {
			return RestoreCopy{}, err
		}
		syncExisting := func() error {
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := s.syncParent(filepath.Dir(final)); err != nil {
				return ErrObjectUnavailable
			}
			return nil
		}
		if auth.PublishIfAllowed != nil {
			err = auth.PublishIfAllowed(ctx, syncExisting)
		} else if err = authorize(ctx, auth, snapshot, "archive.restore"); err == nil {
			err = syncExisting()
		}
		if err != nil {
			return RestoreCopy{}, err
		}
		return existing, nil
	}
	if _, err := os.Lstat(final); err == nil {
		return verifyExisting()
	} else if !errors.Is(err, os.ErrNotExist) {
		return RestoreCopy{}, ErrObjectUnavailable
	}
	if err := s.discardStage(recordingID); err != nil {
		return RestoreCopy{}, err
	}
	prefix := restoreStagePrefix
	if s.linkPublication {
		prefix = linkedCopyPrefix
	}
	stage := filepath.Join(s.root, restoreCopiesDir, prefix+recordingID)
	if err := os.Mkdir(stage, 0700); err != nil {
		return RestoreCopy{}, ErrObjectUnavailable
	}
	if err := os.Chmod(stage, 0700); err != nil {
		_ = os.RemoveAll(stage)
		return RestoreCopy{}, ErrObjectUnavailable
	}
	committed := false
	defer func() {
		if !committed {
			_ = os.RemoveAll(stage)
		}
	}()
	contentPath := filepath.Join(stage, "content")
	content, err := encrypted.restoreSnapshot(ctx, snapshot, bundle, dek, contentPath, auth, s.linkPublication)
	if err != nil {
		return RestoreCopy{}, err
	}
	copy := RestoreCopy{
		Version: "ir.restore-copy/1", RecordingID: recordingID, ArchiveID: bundle.ArchiveID,
		SnapshotID: bundle.SnapshotID, Sequence: snapshot.Sequence,
		PreviousSnapshot: snapshot.PreviousSnapshotID, PlaybackPlaylist: content.PlaybackPlaylist,
		TrackPlaylists: append([]RestoredPlaylist(nil), content.TrackPlaylists...),
		Objects:        append([]RestoredObject(nil), content.Objects...),
	}
	disk := restoreCopyDisk{Copy: copy, Content: content}
	for _, object := range snapshot.Content.Objects {
		if object.Coordinate.UnitKind != domain.UnitSegment {
			disk.Snapshot = &snapshot
			break
		}
	}
	if disk.Snapshot != nil {
		if err := projectRestoredOriginal(&copy, snapshot); err != nil {
			return RestoreCopy{}, err
		}
	}
	for _, relative := range restoredPlaylistPaths(content) {
		data, err := os.ReadFile(filepath.Join(contentPath, filepath.FromSlash(relative)))
		if err != nil {
			return RestoreCopy{}, ErrObjectUnavailable
		}
		digest := sha256.Sum256(data)
		disk.PlaylistFiles = append(disk.PlaylistFiles, restoreCopyFile{Path: relative, Size: int64(len(data)), SHA256: "sha256:" + hex.EncodeToString(digest[:])})
	}
	encoded, err := json.Marshal(disk)
	if err != nil || len(encoded) > maxRestoreCopyMetadata {
		return RestoreCopy{}, ErrInvalid
	}
	if err := writeAtomic(filepath.Join(stage, restoreCopyMetadata), encoded); err != nil {
		return RestoreCopy{}, err
	}
	if err := syncDirectory(stage); err != nil || (s.linkPublication && syncDirectory(filepath.Dir(stage)) != nil) {
		return RestoreCopy{}, ErrObjectUnavailable
	}
	if err := ctx.Err(); err != nil {
		return RestoreCopy{}, err
	}
	// RestoreSnapshot checked authority before writing this private staging
	// directory. When the product supplies a publication guard, it performs the
	// final authority check while holding the authority mutation lock and the
	// tombstone store lock across the atomic visibility operation.
	published, collided := false, false
	publish := func() error {
		// Both durable guards may have blocked after staging. Honor cancellation
		// up to the visibility boundary, then always finish syncing a successful publication.
		if err := ctx.Err(); err != nil {
			return err
		}
		var err error
		if s.linkPublication {
			// Linux NFS rejects RENAME_NOREPLACE. LINK publishes one complete
			// metadata inode atomically and cannot replace any destination.
			err = os.Link(filepath.Join(stage, restoreCopyMetadata), final)
			if err != nil {
				// Even EEXIST can be a replay after a lost success response.
				// Decide retention before unwinding the authority guard. Only
				// discard immediately on a confirmed, unrelated destination.
				committed = true
				if errors.Is(err, os.ErrExist) {
					existing, lookupErr := os.Lstat(final)
					if lookupErr == nil && !existing.Mode().IsRegular() {
						committed = false
					}
				}
			}
		} else {
			err = replicationRenameNoReplace(stage, final)
		}
		if err != nil {
			collided = errors.Is(err, os.ErrExist)
			return err
		}
		published = true
		// Include the containing-directory durability barrier in the same
		// tombstone transaction as the visibility operation.
		if err := s.syncParent(filepath.Join(s.root, restoreCopiesDir)); err != nil {
			return ErrObjectUnavailable
		}
		return nil
	}
	var publishErr error
	if auth.PublishIfAllowed != nil {
		publishErr = auth.PublishIfAllowed(ctx, publish)
	} else {
		if err := authorize(ctx, auth, snapshot, "archive.restore"); err != nil {
			return RestoreCopy{}, err
		}
		publishErr = publish()
	}
	if err := publishErr; err != nil {
		if published {
			// The atomic visibility point already happened. Preserve the copy for
			// a verified retry even if the durability barrier reported failure.
			committed = true
		}
		if collided && errors.Is(err, os.ErrExist) {
			return verifyExisting()
		}
		if errors.Is(err, ErrRestoreTombstoned) || errors.Is(err, ErrUnauthorized) || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return RestoreCopy{}, err
		}
		return RestoreCopy{}, ErrObjectUnavailable
	}
	committed = true
	return copy, nil
}

// List is the bounded, all-or-error variant for callers requiring a full list.
func (s *RestoreCopyStore) List(ctx context.Context) ([]RestoreCopy, error) {
	copies, next, err := s.ListPage(ctx, "", maxRestoreCopies)
	if next != "" {
		return nil, ErrInvalid
	}
	return copies, err
}

// ListPage uses immutable recording IDs as exclusive cursors. A concurrent
// publication before the cursor becomes visible on a fresh traversal.
func (s *RestoreCopyStore) ListPage(ctx context.Context, after string, limit int) ([]RestoreCopy, string, error) {
	ids, next, err := s.pageIDs(ctx, after, limit)
	if err != nil {
		return nil, "", err
	}
	var copies []RestoreCopy
	for _, id := range ids {
		item, err := s.Get(ctx, id)
		if err != nil {
			return nil, "", err
		}
		copies = append(copies, item)
	}
	return copies, next, nil
}

func (s *RestoreCopyStore) pageIDs(ctx context.Context, after string, limit int) ([]string, string, error) {
	if s == nil || ctx == nil || limit < 1 || limit > maxRestoreCopies || after != "" && !validRestoreRecordingID(after) {
		return nil, "", ErrInvalid
	}
	if err := ctx.Err(); err != nil {
		return nil, "", err
	}
	// Directory order is unspecified. Retain only the smallest limit+1 names.
	if err := s.checkReaderRoot(); err != nil {
		if err == ErrSnapshotNotFound && after == "" {
			return nil, "", nil
		}
		return nil, "", err
	}
	ids := make([]string, 0, limit+1)
	err := s.walkNames(ctx, func(name string) error {
		if strings.HasPrefix(name, ".") {
			return nil
		}
		if !validRestoreRecordingID(name) {
			return ErrInvalid
		}
		if name <= after {
			return nil
		}
		i := sort.SearchStrings(ids, name)
		if i > limit || i < len(ids) && ids[i] == name {
			return nil
		}
		if len(ids) <= limit {
			ids = append(ids, "")
		}
		copy(ids[i+1:], ids[i:])
		ids[i] = name
		return nil
	})
	if err != nil {
		return nil, "", err
	}
	if len(ids) > limit {
		return ids[:limit], ids[limit-1], nil
	}
	return ids, "", nil
}

// Get returns one persisted copy after validating its private metadata and
// filesystem layout.
func (s *RestoreCopyStore) Get(ctx context.Context, recordingID string) (RestoreCopy, error) {
	if s == nil || ctx == nil || !validRestoreRecordingID(recordingID) {
		return RestoreCopy{}, ErrInvalid
	}
	if err := ctx.Err(); err != nil {
		return RestoreCopy{}, err
	}
	if err := s.checkReaderRoot(); err != nil {
		return RestoreCopy{}, err
	}
	return s.load(s.publishedPath(recordingID), recordingID, "", "", false)
}

// ReadPlaylist returns only a playlist explicitly listed in the immutable
// restore manifest. It does not accept arbitrary filesystem paths.
func (s *RestoreCopyStore) ReadPlaylist(ctx context.Context, recordingID, relativePath string) ([]byte, error) {
	copy, err := s.Get(ctx, recordingID)
	if err != nil {
		return nil, err
	}
	allowed := relativePath == copy.PlaybackPlaylist && relativePath != ""
	for _, playlist := range copy.TrackPlaylists {
		allowed = allowed || relativePath == playlist.Path
	}
	if !allowed || !safeRestoreRelativePath(relativePath) {
		return nil, ErrInvalid
	}
	disk, err := readRestoreCopyMetadata(filepath.Join(s.publishedPath(recordingID), restoreCopyMetadata))
	if err != nil {
		return nil, err
	}
	for _, playlist := range disk.PlaylistFiles {
		if playlist.Path == relativePath {
			return s.readVerifiedFile(filepath.Join(s.publishedPath(recordingID), "content", filepath.FromSlash(relativePath)), playlist.Size, playlist.SHA256)
		}
	}
	return nil, ErrInvalid
}

// OpenObject returns a fully digest-verified object stream. The path is
// resolved only from the persisted restore manifest; no caller-supplied path
// is joined to the store root.
func (s *RestoreCopyStore) OpenObject(ctx context.Context, recordingID, objectID string) (io.ReadSeekCloser, RestoredObject, error) {
	copy, err := s.Get(ctx, recordingID)
	if err != nil {
		return nil, RestoredObject{}, err
	}
	if !validObjectID(objectID) {
		return nil, RestoredObject{}, ErrInvalid
	}
	for _, object := range copy.Objects {
		if filepath.Base(object.Path) != objectID+".payload" {
			continue
		}
		if !safeRestoreRelativePath(object.Path) {
			return nil, RestoredObject{}, ErrInvalid
		}
		file, err := s.openVerifiedFile(filepath.Join(s.publishedPath(recordingID), "content", filepath.FromSlash(object.Path)), object.Size, object.SHA256)
		if err != nil {
			return nil, RestoredObject{}, err
		}
		return file, object, nil
	}
	return nil, RestoredObject{}, ErrObjectUnavailable
}

func (s *RestoreCopyStore) copyPath(recordingID string) string {
	return filepath.Join(s.root, restoreCopiesDir, recordingID)
}

// A bare hidden tree is never readable. For NFS the visible name must
// be the exact hard link to its private copy.json. Legacy directory copies
// remain readable regardless of the current filesystem.
func (s *RestoreCopyStore) publishedPath(id string) string {
	final := s.copyPath(id)
	info, err := os.Lstat(final)
	if err == nil && info.Mode().IsRegular() && info.Mode().Perm() == 0600 {
		dir := filepath.Join(s.root, restoreCopiesDir, linkedCopyPrefix+id)
		if d, e := os.Lstat(dir); e == nil && d.IsDir() && d.Mode().Perm() == 0700 {
			meta, e := os.Lstat(filepath.Join(dir, restoreCopyMetadata))
			if e == nil && meta.Mode().IsRegular() && os.SameFile(info, meta) {
				return dir
			}
		}
	}
	// load requires a directory, so an invalid link fails closed.
	return final
}

func (s *RestoreCopyStore) loadAndVerify(path, recordingID, archiveID, snapshotID string, snapshot archivesnapshot.Snapshot) (RestoreCopy, error) {
	copy, err := s.load(path, recordingID, archiveID, snapshotID, true)
	if err != nil {
		return RestoreCopy{}, err
	}
	if copy.Sequence != snapshot.Sequence || copy.PreviousSnapshot != snapshot.PreviousSnapshotID {
		return RestoreCopy{}, ErrRestoreConflict
	}
	// V1 has no playback projection to check the plaintext bindings. Compare
	// coordinates and bytes, not the encryption epoch or ciphertext object IDs.
	if snapshot.SchemaVersion < 2 {
		present := make(map[archiveindex.Coordinate]archivesnapshot.Object)
		for _, obj := range snapshot.Content.Objects {
			if obj.State == archiveindex.CoveragePresent {
				present[obj.Coordinate] = obj
			}
		}
		for _, obj := range copy.Objects {
			expected, ok := present[obj.Coordinate]
			if !ok || expected.PlaintextSHA256 != obj.SHA256 || expected.PlaintextSize != obj.Size {
				return RestoreCopy{}, ErrInvalid
			}
			delete(present, obj.Coordinate)
		}
		if len(present) != 0 {
			return RestoreCopy{}, ErrInvalid
		}
	}
	master, tracks, files, err := buildRestoredPlaylists(snapshot, copy.Objects)
	if err != nil || copy.PlaybackPlaylist != master || !equalRestoredPlaylists(copy.TrackPlaylists, tracks) {
		return RestoreCopy{}, ErrInvalid
	}
	for relative, expected := range files {
		actual, err := s.readVerifiedFile(filepath.Join(path, "content", filepath.FromSlash(relative)), int64(len(expected)), "")
		if err != nil || !bytes.Equal(actual, expected) {
			return RestoreCopy{}, ErrInvalid
		}
	}
	return copy, nil
}

func equalRestoredPlaylists(a, b []RestoredPlaylist) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func (s *RestoreCopyStore) load(path, recordingID, archiveID, snapshotID string, verifyPayload bool) (RestoreCopy, error) {
	copiesRoot := filepath.Join(s.root, restoreCopiesDir)
	rootInfo, rootErr := os.Lstat(copiesRoot)
	if rootErr != nil || !rootInfo.IsDir() || rootInfo.Mode()&os.ModeSymlink != 0 || rootInfo.Mode().Perm() != 0700 {
		return RestoreCopy{}, ErrInvalid
	}
	info, err := os.Lstat(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return RestoreCopy{}, ErrSnapshotNotFound
		}
		return RestoreCopy{}, ErrObjectUnavailable
	}
	if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 || info.Mode().Perm() != 0700 {
		return RestoreCopy{}, ErrInvalid
	}
	disk, err := readRestoreCopyMetadata(filepath.Join(path, restoreCopyMetadata))
	if err != nil {
		return RestoreCopy{}, err
	}
	copy := disk.Copy
	if copy.Version != "ir.restore-copy/1" || copy.RecordingID != recordingID || !validRestoreRecordingID(copy.RecordingID) || !validReplicaArchiveID(copy.ArchiveID) || !validReplicaSnapshotID(copy.SnapshotID) || copy.ArchiveID != disk.Content.ArchiveID || copy.SnapshotID != disk.Content.SnapshotID || copy.Sequence == 0 || disk.Content.Version != "ir.restored-snapshot/1" && disk.Content.Version != "ir.restored-snapshot/2" {
		return RestoreCopy{}, ErrInvalid
	}
	if archiveID != "" && copy.ArchiveID != archiveID || snapshotID != "" && copy.SnapshotID != snapshotID {
		return RestoreCopy{}, ErrRestoreConflict
	}
	if recordingID != restoredCopyRecordingID(copy.ArchiveID, copy.SnapshotID) ||
		(copy.Sequence == 1 && copy.PreviousSnapshot != "") ||
		(copy.Sequence > 1 && (!validReplicaSnapshotID(copy.PreviousSnapshot) || copy.PreviousSnapshot == copy.SnapshotID)) {
		return RestoreCopy{}, ErrInvalid
	}
	if !equalRestoreContent(copy, disk.Content) {
		return RestoreCopy{}, ErrInvalid
	}
	if disk.Snapshot != nil {
		if err := projectRestoredOriginal(&copy, *disk.Snapshot); err != nil {
			return RestoreCopy{}, err
		}
	}
	playlistPaths := restoredPlaylistPaths(disk.Content)
	if len(playlistPaths) != len(disk.PlaylistFiles) {
		return RestoreCopy{}, ErrInvalid
	}
	playlistSet := make(map[string]struct{}, len(playlistPaths))
	for _, relative := range playlistPaths {
		playlistSet[relative] = struct{}{}
	}
	for _, playlist := range disk.PlaylistFiles {
		if _, ok := playlistSet[playlist.Path]; !ok || playlist.Size < 0 || !validSHA256(playlist.SHA256) || !safeRestoreRelativePath(playlist.Path) {
			return RestoreCopy{}, ErrInvalid
		}
		delete(playlistSet, playlist.Path)
		path := filepath.Join(path, "content", filepath.FromSlash(playlist.Path))
		// Stream the playlist once even during listing. Reading the full file
		// into memory without checking its digest could mask same-size damage.
		if err := s.verifyFile(path, playlist.Size, playlist.SHA256); err != nil {
			return RestoreCopy{}, err
		}
	}
	if len(playlistSet) != 0 {
		return RestoreCopy{}, ErrInvalid
	}
	if (copy.PlaybackPlaylist == "") != (len(copy.TrackPlaylists) == 0) || copy.PlaybackPlaylist != "" && copy.PlaybackPlaylist != "index.m3u8" {
		return RestoreCopy{}, ErrInvalid
	}
	for _, playlist := range copy.TrackPlaylists {
		if playlist.TrackID == "" || !safeRestoreRelativePath(playlist.Path) || !strings.HasPrefix(playlist.Path, "playlists/") || !strings.HasSuffix(playlist.Path, ".m3u8") {
			return RestoreCopy{}, ErrInvalid
		}
	}
	for _, object := range copy.Objects {
		if object.Size < 0 || !validSHA256(object.SHA256) || !safeRestoreRelativePath(object.Path) || !strings.HasPrefix(object.Path, "objects/") || !strings.HasSuffix(object.Path, ".payload") {
			return RestoreCopy{}, ErrInvalid
		}
		if verifyPayload {
			if err := s.verifyFile(filepath.Join(path, "content", filepath.FromSlash(object.Path)), object.Size, object.SHA256); err != nil {
				return RestoreCopy{}, err
			}
		} else if err := s.verifyFile(filepath.Join(path, "content", filepath.FromSlash(object.Path)), object.Size, ""); err != nil {
			return RestoreCopy{}, err
		}
	}
	return copy, nil
}

func restoredPlaylistPaths(manifest RestoreManifest) []string {
	var paths []string
	if manifest.PlaybackPlaylist != "" {
		paths = append(paths, manifest.PlaybackPlaylist)
	}
	for _, playlist := range manifest.TrackPlaylists {
		paths = append(paths, playlist.Path)
	}
	sort.Strings(paths)
	return paths
}

func readRestoreCopyMetadata(path string) (restoreCopyDisk, error) {
	info, err := os.Lstat(path)
	if err != nil || !info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0 || info.Mode().Perm() != 0600 || info.Size() > maxRestoreCopyMetadata {
		return restoreCopyDisk{}, ErrInvalid
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return restoreCopyDisk{}, ErrObjectUnavailable
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	var disk restoreCopyDisk
	if err := decoder.Decode(&disk); err != nil {
		return restoreCopyDisk{}, ErrInvalid
	}
	if decoder.Decode(new(any)) != io.EOF {
		return restoreCopyDisk{}, ErrInvalid
	}
	return disk, nil
}

func equalRestoreContent(copy RestoreCopy, content RestoreManifest) bool {
	if copy.ArchiveID != content.ArchiveID || copy.SnapshotID != content.SnapshotID || copy.PlaybackPlaylist != content.PlaybackPlaylist || len(copy.Objects) != len(content.Objects) || len(copy.TrackPlaylists) != len(content.TrackPlaylists) {
		return false
	}
	for i := range copy.Objects {
		if copy.Objects[i] != content.Objects[i] {
			return false
		}
	}
	for i := range copy.TrackPlaylists {
		if copy.TrackPlaylists[i] != content.TrackPlaylists[i] {
			return false
		}
	}
	return true
}

func (s *RestoreCopyStore) readVerifiedFile(path string, size int64, digest string) ([]byte, error) {
	file, err := s.openVerifiedFile(path, size, digest)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	return io.ReadAll(file)
}

func (s *RestoreCopyStore) verifyFile(path string, size int64, digest string) error {
	file, err := s.openVerifiedFile(path, size, digest)
	if err != nil {
		return err
	}
	return file.Close()
}

func (s *RestoreCopyStore) openVerifiedFile(path string, size int64, digest string) (*os.File, error) {
	root := filepath.Join(s.root, restoreCopiesDir)
	rel, err := filepath.Rel(root, path)
	if err != nil || !safeRestoreRelativePath(filepath.ToSlash(rel)) {
		return nil, ErrInvalid
	}
	current := root
	for _, component := range strings.Split(filepath.FromSlash(rel), string(filepath.Separator)) {
		current = filepath.Join(current, component)
		info, err := os.Lstat(current)
		if err != nil || info.Mode()&os.ModeSymlink != 0 {
			return nil, ErrObjectUnavailable
		}
		if current == path && (!info.Mode().IsRegular() || info.Mode().Perm() != 0600) {
			return nil, ErrInvalid
		}
		if current != path && !info.IsDir() {
			return nil, ErrInvalid
		}
		if current != path && info.Mode().Perm() != 0700 {
			return nil, ErrInvalid
		}
	}
	file, err := os.Open(path)
	if err != nil {
		return nil, ErrObjectUnavailable
	}
	info, statErr := file.Stat()
	pathInfo, pathErr := os.Lstat(path)
	if statErr != nil || pathErr != nil || !info.Mode().IsRegular() || info.Mode().Perm() != 0600 || pathInfo.Mode()&os.ModeSymlink != 0 || !os.SameFile(info, pathInfo) || size >= 0 && info.Size() != size {
		_ = file.Close()
		return nil, ErrInvalid
	}
	if digest != "" {
		h := sha256.New()
		if _, err := io.Copy(h, file); err != nil {
			_ = file.Close()
			return nil, ErrObjectUnavailable
		}
		if "sha256:"+hex.EncodeToString(h.Sum(nil)) != digest {
			_ = file.Close()
			return nil, ErrInvalid
		}
		if _, err := file.Seek(0, io.SeekStart); err != nil {
			_ = file.Close()
			return nil, ErrObjectUnavailable
		}
	}
	return file, nil
}

func (s *RestoreCopyStore) lock(ctx context.Context, recordingID string, wait bool) (func(), error) {
	path := filepath.Join(s.root, restoreCopyLocksDir, recordingID+".lock")
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, ErrObjectUnavailable
	}
	info, statErr := os.Lstat(path)
	opened, fileErr := file.Stat()
	if statErr != nil || fileErr != nil || !info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0 || info.Mode().Perm() != 0600 || !os.SameFile(info, opened) {
		_ = file.Close()
		return nil, ErrInvalid
	}
	for {
		if err := ctx.Err(); err != nil {
			_ = file.Close()
			return nil, err
		}
		if err := replicationFlock(file); err == nil {
			return func() { replicationFunlock(file); _ = file.Close() }, nil
		} else if !replicationLockWouldBlock(err) {
			_ = file.Close()
			return nil, ErrObjectUnavailable
		}
		if !wait {
			_ = file.Close()
			return nil, nil
		}
		select {
		case <-ctx.Done():
			_ = file.Close()
			return nil, ctx.Err()
		case <-time.After(10 * time.Millisecond):
		}
	}
}

func restoredCopyRecordingID(archiveID, snapshotID string) string {
	h := sha256.Sum256([]byte("IR/restore-copy-recording/v1\x00" + archiveID + "\x00" + snapshotID))
	return "rec_" + base64.RawURLEncoding.EncodeToString(h[:16])
}

// ValidRestoreCursor accepts only canonical local recording IDs.
func ValidRestoreCursor(value string) bool { return len(value) == 26 && validRestoreRecordingID(value) }

func validRestoreRecordingID(value string) bool {
	if !strings.HasPrefix(value, "rec_") {
		return false
	}
	decoded, err := base64.RawURLEncoding.DecodeString(strings.TrimPrefix(value, "rec_"))
	return err == nil && len(decoded) == 16 && "rec_"+base64.RawURLEncoding.EncodeToString(decoded) == value
}

func safeRestoreRelativePath(value string) bool {
	if value == "" || strings.Contains(value, "\\") || strings.HasPrefix(value, "/") || filepath.IsAbs(value) || filepath.ToSlash(filepath.Clean(filepath.FromSlash(value))) != value {
		return false
	}
	for _, part := range strings.Split(value, "/") {
		if part == "" || part == "." || part == ".." {
			return false
		}
	}
	return true
}
