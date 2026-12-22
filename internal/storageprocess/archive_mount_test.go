package storageprocess

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/integrated-recorder/core/internal/runtimehost/storagecatalog"
	"github.com/integrated-recorder/core/internal/storage"
)

// Check the archive filesystem itself. Used and available blocks can change
// between calls, so allow a small amount of concurrent filesystem activity.
func checkArchiveCapacity(t *testing.T, store *storage.Store, archive string) {
	t.Helper()
	var fs syscall.Statfs_t
	if err := syscall.Statfs(archive, &fs); err != nil {
		t.Fatal(err)
	}
	block := uint64(fs.Bsize)
	total := uint64(fs.Blocks) * block
	used := (uint64(fs.Blocks) - uint64(fs.Bfree)) * block
	free := uint64(fs.Bavail) * block
	near := func(a, b uint64) bool {
		if a > b {
			return a-b <= 4<<20
		}
		return b-a <= 4<<20
	}
	check := func(source string, known bool, gotTotal, gotUsed, gotFree uint64) {
		t.Helper()
		if !known || gotTotal != total || !near(gotUsed, used) || !near(gotFree, free) {
			t.Fatalf("%s capacity known=%v total=%d used=%d free=%d; archive total=%d used=%d free=%d", source, known, gotTotal, gotUsed, gotFree, total, used, free)
		}
	}
	// CI supplies an independent GNU df reading of the NFS export.
	if raw := os.Getenv("IR_ARCHIVE_DF_BYTES"); raw != "" {
		parts := strings.Fields(raw)
		if len(parts) != 3 {
			t.Fatal("invalid df capacity")
		}
		var values [3]uint64
		for i, part := range parts {
			v, err := strconv.ParseUint(part, 10, 64)
			if err != nil {
				t.Fatal(err)
			}
			values[i] = v
		}
		check("df", true, values[0], values[1], values[2])
	}
	probe := store.RunSetupProbe()
	if !probe.WritePassed || !probe.DurabilityPassed {
		t.Fatalf("setup probe failed: %+v", probe)
	}
	check("setup probe", probe.CapacityKnown, probe.TotalBytes, probe.UsedBytes, probe.FreeBytes)
	stats, err := store.StorageCapacityStats()
	if err != nil {
		t.Fatal(err)
	}
	check("storage stats", stats.CapacityKnown, stats.FilesystemTotalBytes, stats.FilesystemUsedBytes, stats.FilesystemAvailableBytes)
	pool := store.PoolMetrics()
	check("pool metrics", pool.CapacityKnown, pool.Capacity.TotalBytes, pool.Capacity.UsedBytes, pool.Capacity.AvailableBytes)
}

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
		if mode == "nfs3" {
			parent = "/data/recordings"
			mounts, err := os.ReadFile("/proc/self/mountinfo")
			if err != nil {
				t.Fatal(err)
			}
			found := false
			for _, line := range strings.Split(string(mounts), "\n") {
				parts := strings.SplitN(line, " - ", 2)
				if len(parts) != 2 {
					continue
				}
				left, right := strings.Fields(parts[0]), strings.Fields(parts[1])
				if len(left) >= 5 && len(right) >= 3 && left[4] == parent && right[0] == "nfs" {
					for _, option := range strings.Split(right[2], ",") {
						if option == "vers=3" {
							found = true
						}
					}
				}
			}
			if !found {
				t.Fatal("requires an NFSv3 mount at /data/recordings")
			}
		}
		binary = "/storage.local"
		expected := map[string]int64{"tmpfs": 0x01021994, "nfs": 0x6969, "nfs3": 0x6969}[mode]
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
			checkArchiveCapacity(t, store, archive)
			exerciseUpgradeArchiveFixture(t, ctx, store, action)
		}()
		payload, err := os.ReadFile(filepath.Join(archive, "8a6c9c2e9d5140a8b7f00ce67a00c001", "tracks/main/objects/upgrade-fixture-000002.m4s"))
		if err != nil || string(payload) != "upgrade-fixture-media-segment-two" {
			t.Fatalf("%s: canonical payload missing on selected filesystem: %v", action, err)
		}
	}
}
