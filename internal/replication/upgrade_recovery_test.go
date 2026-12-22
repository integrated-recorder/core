package replication

import (
	"bytes"
	"crypto/ecdh"
	"crypto/ed25519"
	"crypto/sha256"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/integrated-recorder/core/internal/cryptoarchive"
	"github.com/integrated-recorder/core/internal/identityprotocol"
)

func TestUpgradeRecoveryFixture(t *testing.T) {
	root := t.TempDir()
	if err := os.Mkdir(filepath.Join(root, "recordings"), 0700); err != nil {
		t.Fatal(err)
	}
	checkUpgradeRecovery(t, root, true)
	checkUpgradeRecovery(t, root, false)
}

// Only the disposable RC12 upgrade job creates both markers on separate mounts.
func TestDockerUpgradeRecoveryFixture(t *testing.T) {
	action := os.Getenv("IR_DOCKER_RECOVERY_FIXTURE_ACTION")
	if action == "" {
		t.Skip("requires disposable RC12 upgrade container")
	}
	if (action != "create" && action != "verify") || os.Geteuid() != 10001 || os.Getegid() != 10001 {
		t.Fatal("invalid upgrade fixture action or service user")
	}
	for path, expected := range map[string]string{
		"/data/rc12-v020-state-marker":              "state-preserved",
		"/data/recordings/rc12-v020-archive-marker": "archive-preserved",
	} {
		if data, err := os.ReadFile(path); err != nil || string(data) != expected {
			t.Fatal("missing disposable upgrade fixture marker")
		}
	}
	checkUpgradeRecovery(t, "/data", action == "create")
}

func checkUpgradeRecovery(t *testing.T, root string, create bool) {
	ctx := t.Context()
	snapshot, coordinate, payload := snapshotFixture(t)
	archiveID := snapshot.Content.ArchiveID
	store, err := Open(filepath.Join(root, "replication", "ciphertext"))
	if err != nil {
		t.Fatal(err)
	}
	copies, err := OpenRestoreCopyStore(filepath.Join(root, "recordings", ".ir-restored-copies"))
	if err != nil {
		t.Fatal(err)
	}

	// Synthetic identities are reproducible across test processes. The random
	// archive DEK survives only inside its signed recovery envelope.
	seed := sha256.Sum256([]byte("disposable upgrade signing fixture"))
	signer := ed25519.NewKeyFromSeed(seed[:])
	defer clear(signer)
	public := signer.Public().(ed25519.PublicKey)
	signerID, err := identityprotocol.KeyID(public)
	if err != nil {
		t.Fatal(err)
	}
	recovery := sha256.Sum256([]byte("disposable upgrade recovery fixture"))
	recipient, err := ecdh.X25519().NewPrivateKey(recovery[:])
	if err != nil {
		t.Fatal(err)
	}
	recipientPublic := recipient.PublicKey().Bytes()
	auth := testAuthorization(&testAuthorizer{})
	if create {
		if _, err := store.LoadSnapshot(archiveID, snapshot.SnapshotID); !errors.Is(err, ErrSnapshotNotFound) {
			t.Fatal("expected a fresh upgrade fixture")
		}
		if err := store.PersistSnapshot(snapshot); err != nil {
			t.Fatal(err)
		}
		dek, err := cryptoarchive.NewDEK()
		if err != nil {
			t.Fatal(err)
		}
		defer dek.Destroy()
		bundle, err := store.EncryptSnapshot(ctx, snapshot, &mapSource{coordinate: coordinate, payload: payload}, dek, 1, auth)
		if err != nil {
			t.Fatal(err)
		}
		envelope, err := cryptoarchive.WrapDEK(dek, archiveID, 1, recipientPublic, signerID, signer)
		if err != nil {
			t.Fatal(err)
		}
		if err := store.PersistKeyEnvelope(snapshot, envelope, public); err != nil {
			t.Fatal(err)
		}
		if _, err := copies.Restore(ctx, store, snapshot, bundle, dek, auth); err != nil {
			t.Fatal(err)
		}
		return
	}
	stored, err := store.LoadSnapshot(archiveID, snapshot.SnapshotID)
	if err != nil {
		t.Fatal(err)
	}
	bundle, err := store.LoadBundle(stored, 1)
	if err != nil || len(bundle.Objects) != 1 {
		t.Fatalf("load single-object upgrade bundle: %v", err)
	}
	recipientID := cryptoarchive.RecipientKeyID(recipientPublic)
	envelope, err := store.LoadKeyEnvelope(stored, 1, recipientID)
	if err != nil {
		t.Fatal(err)
	}
	dek, err := cryptoarchive.OpenDEK(envelope, cryptoarchive.EnvelopeExpectation{
		ArchiveID: archiveID, KeyEpoch: 1, RecipientKeyID: recipientID,
		SignerKeyID: signerID, SignerPublicKey: public, RecipientPrivate: recovery[:],
	})
	if err != nil {
		t.Fatal(err)
	}
	defer dek.Destroy()
	// Recover independently so a missing published copy cannot be recreated.
	dest := filepath.Join(t.TempDir(), "recovered")
	manifest, err := store.RestoreSnapshot(ctx, stored, bundle, dek, dest, auth)
	if err != nil || len(manifest.Objects) != 1 {
		t.Fatalf("recover encrypted upgrade object: %v", err)
	}
	if data, err := os.ReadFile(filepath.Join(dest, manifest.Objects[0].Path)); err != nil || !bytes.Equal(data, payload) {
		t.Fatalf("recovered bytes changed: %v", err)
	}
	id := restoredCopyRecordingID(archiveID, stored.SnapshotID)
	published, err := copies.loadAndVerify(copies.publishedPath(id), id, archiveID, stored.SnapshotID, stored)
	if err != nil || !equalRestoreContent(published, manifest) {
		t.Fatalf("published upgrade copy changed: %v", err)
	}
	reader, _, err := copies.OpenObject(ctx, id, bundle.Objects[0].ObjectID)
	if err != nil {
		t.Fatal(err)
	}
	if data, err := ioReadAllAndClose(reader); err != nil || !bytes.Equal(data, payload) {
		t.Fatalf("published bytes changed: %v", err)
	}
}
