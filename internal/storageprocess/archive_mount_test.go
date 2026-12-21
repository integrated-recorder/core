package storageprocess

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"syscall"
	"testing"
	"time"

	"github.com/integrated-recorder/core/internal/runtimehost/storagecatalog"
)

// The Linux acceptance container has an executable private data filesystem
// and a separate, non-executable archive mount. A local package run exercises
// the provider restart and byte checks only, without making any NFS claim.
func TestStorageLocalSeparateArchiveRestart(t *testing.T) {
	mode := os.Getenv("IR_ARCHIVE_MOUNT_TEST")
	if mode == "" && testing.Short() {
		t.Skip("builds and runs the production storage provider")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	root := t.TempDir()
	t.Cleanup(func() {
		if err := makeTestTreeRemovable(root); err != nil {
			t.Error(err)
		}
	})
	var binary string
	parent := root
	if mode == "" {
		binary = buildStorageLocalProvider(t, ctx)
	} else {
		if runtime.GOOS != "linux" || os.Geteuid() != 10001 || os.Getegid() != 10001 {
			t.Fatal("isolated Linux UID/GID 10001 required")
		}
		parent = "/archive"
		binary = "/storage.local"
		expected := map[string]int64{"tmpfs": 0x01021994, "nfs": 0x6969}[mode]
		var fs syscall.Statfs_t
		if expected == 0 || syscall.Statfs(parent, &fs) != nil || int64(fs.Type) != expected {
			t.Fatal("archive mount filesystem does not match requested acceptance mode")
		}
		entries, err := os.ReadDir(parent)
		if err != nil || len(entries) != 0 {
			t.Fatal("requires an empty, dedicated archive test directory")
		}
	}
	archive, err := os.MkdirTemp(parent, "ir-archive-")
	if errors.Is(err, syscall.EROFS) {
		t.Fatal("archive root is read-only (EROFS)")
	}
	if errors.Is(err, syscall.EACCES) {
		t.Fatal("archive root denies test directory creation (EACCES)")
	}
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := os.RemoveAll(archive); err != nil {
			t.Error(err)
		}
	})
	data := filepath.Join(root, "data")
	catalogRoot := filepath.Join(data, "runtime", "storage-providers")
	catalog, err := storagecatalog.Open(catalogRoot)
	if err != nil {
		t.Fatal(err)
	}
	artifact, err := catalog.ImportBundled(ctx, binary, "local")
	if err != nil {
		t.Fatal(err)
	}
	if err := catalog.Install(artifact); err != nil {
		t.Fatal(err)
	}
	encoded, err := json.Marshal(archive)
	if err != nil {
		t.Fatal(err)
	}
	set, err := catalog.CreateSet(artifact.Digest, storagecatalog.SetConfig{Values: map[string]json.RawMessage{"root": encoded}})
	if err != nil {
		t.Fatal(err)
	}
	if err := catalog.SelectDesiredSet("local", set.ID); err != nil {
		t.Fatal(err)
	}
	for _, action := range []string{"create", "verify"} {
		func() {
			store, provider, err := OpenStore(ctx, data, catalogRoot, set.ID)
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				if err := provider.Close(); err != nil {
					t.Error(err)
				}
			}()
			exerciseUpgradeArchiveFixture(t, ctx, store, action)
		}()
		payload, err := os.ReadFile(filepath.Join(archive, "8a6c9c2e9d5140a8b7f00ce67a00c001", "tracks/main/objects/upgrade-fixture-000002.m4s"))
		if err != nil || string(payload) != "upgrade-fixture-media-segment-two" {
			t.Fatalf("%s: canonical payload missing on selected filesystem: %v", action, err)
		}
	}
}
