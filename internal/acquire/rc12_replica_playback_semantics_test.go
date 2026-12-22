package acquire

import (
	"context"
	"crypto/ecdh"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/integrated-recorder/core/internal/archiveindex"
	"github.com/integrated-recorder/core/internal/archivesnapshot"
	"github.com/integrated-recorder/core/internal/authority"
	"github.com/integrated-recorder/core/internal/cryptoarchive"
	"github.com/integrated-recorder/core/internal/identityprotocol"
	"github.com/integrated-recorder/core/internal/replication"
	"github.com/integrated-recorder/core/internal/storage"
)

// This exercises the persisted RC12 fixture's real timeline semantics through
// snapshot, encryption, restore, and the generated VOD playlist. The companion
// roundtrip test checks every restored object's bytes; these assertions ensure
// the index-level init-map and discontinuity meaning survives that path too.
func TestRC12EncryptedReplicaPreservesCanonicalPlaybackSemantics(t *testing.T) {
	ctx := context.Background()
	dataRoot := t.TempDir()
	fixtureRoot := filepath.Join("testdata", "rc12-sharded-archive")
	recordingRoot := filepath.Join(dataRoot, "recordings", rc12FixtureRecordingID)
	if err := copyArchiveFixture(fixtureRoot, recordingRoot); err != nil {
		t.Fatalf("copy persisted RC12 archive: %v", err)
	}
	before, err := archiveFixtureDigests(recordingRoot)
	if err != nil {
		t.Fatal(err)
	}

	store, err := storage.New(dataRoot)
	if err != nil {
		t.Fatal(err)
	}
	root, err := store.LoadRecordingReadOnly(rc12FixtureRecordingID)
	if err != nil {
		t.Fatalf("load RC12 recording: %v", err)
	}
	manager, _, _ := newRepairTestManager(t, store, &repairFixtureTransport{}, root, &repairOwnerFence{}, nil)
	snapshot, err := manager.BuildArchiveSnapshot(ctx, root.ID, 1, "")
	if err != nil {
		t.Fatalf("build canonical snapshot: %v", err)
	}
	if err := archivesnapshot.Verify(snapshot); err != nil {
		t.Fatalf("verify canonical snapshot: %v", err)
	}

	var initCount int
	media := make([]archivesnapshot.Object, 0, 2)
	for _, object := range snapshot.Content.Objects {
		switch object.Coordinate.Kind {
		case archiveindex.ObjectInit:
			initCount++
			if object.Coordinate.TrackID != "main" || object.Coordinate.DiscontinuitySequence != 7 || object.InitIdentity == "" {
				t.Fatalf("unexpected RC12 init-map identity: %+v", object)
			}
		case archiveindex.ObjectMedia:
			media = append(media, object)
		default:
			t.Fatalf("unexpected canonical object kind: %+v", object)
		}
	}
	if initCount != 1 || len(media) != 2 {
		t.Fatalf("snapshot init/media count=%d/%d, want 1/2", initCount, len(media))
	}
	wantSequences := []uint64{10, 11}
	for i, object := range media {
		if object.Coordinate.TrackID != "main" || object.Coordinate.SourceEpoch != 1 || object.Coordinate.DiscontinuitySequence != 7 ||
			object.Coordinate.Sequence != wantSequences[i] || object.TimelineOrdinal != uint64(i+1) || object.Duration != 4 ||
			object.InitIdentity == "" || object.State != archiveindex.CoveragePresent || object.PlaintextSize <= 0 {
			t.Fatalf("RC12 media timeline projection[%d] lost canonical semantics: %+v", i, object)
		}
	}
	if !media[0].Discontinuity || media[1].Discontinuity || media[0].InitIdentity != media[1].InitIdentity {
		t.Fatalf("RC12 discontinuity/init-map transition changed: first=%+v second=%+v", media[0], media[1])
	}

	source, err := manager.SnapshotObjectSource(ctx, root.ID, snapshot)
	if err != nil {
		t.Fatalf("bind snapshot to canonical archive: %v", err)
	}
	principal := authority.Principal{Kind: authority.PrincipalNode, ID: "nd_aaaaaaaaaaaaaaaaaaaaaa"}
	auth := replication.Authorization{SubjectID: "os_bbbbbbbbbbbbbbbbbbbbbb", Actor: principal,
		Chain: []authority.SignedGrant{{}}, Verifier: archiveRoundTripAuthorizer{}}
	replicaPath := filepath.Join(t.TempDir(), "encrypted-replica")
	replicaStore, err := replication.Open(replicaPath)
	if err != nil {
		t.Fatal(err)
	}
	dek, err := cryptoarchive.NewDEK()
	if err != nil {
		t.Fatal(err)
	}
	defer dek.Destroy()
	_, err = replicaStore.EncryptSnapshot(ctx, snapshot, source, dek, 1, auth)
	if err != nil {
		t.Fatalf("encrypt canonical snapshot: %v", err)
	}
	// The replica has ciphertext and a signed public envelope. Reopen it
	// without any source node key or in-memory plaintext DEK. Only the
	// simulated offline client below can open the envelope.
	pub, signer, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	signerID, err := identityprotocol.KeyID(pub)
	if err != nil {
		t.Fatal(err)
	}
	recipient, err := ecdh.X25519().GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	envelope, err := cryptoarchive.WrapDEK(dek, snapshot.Content.ArchiveID, 1, recipient.PublicKey().Bytes(), signerID, signer)
	if err != nil {
		t.Fatal(err)
	}
	encoded, err := cryptoarchive.MarshalKeyEnvelope(envelope)
	if err != nil {
		t.Fatal(err)
	}
	dek.Destroy()
	clear(signer)
	replicaStore, err = replication.Open(replicaPath)
	if err != nil {
		t.Fatal(err)
	}
	bundle, err := replicaStore.LoadBundle(snapshot, 1)
	if err != nil {
		t.Fatal(err)
	}
	parsed, err := cryptoarchive.ParseKeyEnvelope(encoded)
	if err != nil {
		t.Fatal(err)
	}
	secret := recipient.Bytes()
	recovered, err := cryptoarchive.OpenDEK(parsed, cryptoarchive.EnvelopeExpectation{
		ArchiveID: snapshot.Content.ArchiveID, KeyEpoch: 1, SignerKeyID: signerID, SignerPublicKey: pub,
		RecipientKeyID: cryptoarchive.RecipientKeyID(recipient.PublicKey().Bytes()), RecipientPrivate: secret,
	})
	clear(secret)
	if err != nil {
		t.Fatal(err)
	}
	defer recovered.Destroy()
	restoredRoot := filepath.Join(t.TempDir(), "restored")
	playback, err := replicaStore.RestoreSnapshot(ctx, snapshot, bundle, recovered, restoredRoot, auth)
	if err != nil {
		t.Fatalf("restore encrypted snapshot: %v", err)
	}
	if len(playback.TrackPlaylists) != 1 {
		t.Fatalf("restored playlist count=%d, want one main track", len(playback.TrackPlaylists))
	}
	playlist, err := os.ReadFile(filepath.Join(restoredRoot, filepath.FromSlash(playback.TrackPlaylists[0].Path)))
	if err != nil {
		t.Fatalf("read restored media playlist: %v", err)
	}
	text := string(playlist)
	if strings.Count(text, "#EXT-X-MAP:") != 1 || strings.Count(text, "#EXT-X-DISCONTINUITY\n") != 1 ||
		!strings.Contains(text, "#EXT-X-MEDIA-SEQUENCE:10\n") || !strings.Contains(text, "#EXTINF:4,\n") ||
		!strings.HasSuffix(text, "#EXT-X-ENDLIST\n") {
		t.Fatalf("restored RC12 playlist lost map, discontinuity, duration, or VOD boundary semantics:\n%s", text)
	}
	discontinuityAt := strings.Index(text, "#EXT-X-DISCONTINUITY\n")
	firstSegmentPath, secondSegmentPath := "", ""
	for _, object := range playback.Objects {
		if object.Coordinate.Kind != archiveindex.ObjectMedia {
			continue
		}
		switch object.Coordinate.Sequence {
		case 10:
			firstSegmentPath = "../" + filepath.ToSlash(object.Path)
		case 11:
			secondSegmentPath = "../" + filepath.ToSlash(object.Path)
		}
	}
	firstSegmentAt := strings.Index(text, firstSegmentPath)
	secondSegmentAt := strings.Index(text, secondSegmentPath)
	mapAt := strings.Index(text, "#EXT-X-MAP:")
	if firstSegmentPath == "../" || secondSegmentPath == "../" || mapAt < 0 || discontinuityAt < 0 ||
		discontinuityAt > mapAt || firstSegmentAt <= mapAt || secondSegmentAt <= firstSegmentAt {
		t.Fatalf("restored VOD ordering does not preserve init/discontinuity/media order:\n%s", text)
	}

	// Check the restored media payload hashes against the immutable snapshot;
	// this couples the playlist's coordinates to the exact source bytes.
	for _, object := range playback.Objects {
		if object.Coordinate.Kind != archiveindex.ObjectMedia {
			continue
		}
		body, err := os.ReadFile(filepath.Join(restoredRoot, filepath.FromSlash(object.Path)))
		if err != nil {
			t.Fatalf("read restored payload for %+v: %v", object.Coordinate, err)
		}
		digest := sha256.Sum256(body)
		if "sha256:"+hex.EncodeToString(digest[:]) != snapshotObjectHash(snapshot, object.Coordinate) {
			t.Fatalf("restored payload digest differs from canonical snapshot for %+v", object.Coordinate)
		}
	}
	after, err := archiveFixtureDigests(recordingRoot)
	if err != nil || !equalStringMap(before, after) {
		t.Fatalf("snapshot/replica path modified persisted RC12 source: err=%v", err)
	}
}

func snapshotObjectHash(snapshot archivesnapshot.Snapshot, coordinate archiveindex.Coordinate) string {
	for _, object := range snapshot.Content.Objects {
		if object.Coordinate == coordinate {
			return object.PlaintextSHA256
		}
	}
	return ""
}
