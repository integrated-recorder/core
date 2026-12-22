package replication

import (
	"bytes"
	"errors"
	"os"
	"syscall"
	"testing"
)

type quotaObserver struct {
	transferPartialFile
	full bool
}

func (q *quotaObserver) Write(p []byte) (int, error) {
	n, err := q.transferPartialFile.Write(p)
	if errors.Is(err, syscall.ENOSPC) {
		q.full = true
	}
	return n, err
}

// Run only in the isolated acceptance container. Consume space between
// admission and the first write, without simulating a kernel return value.
func TestCiphertextResumeOnFullTmpfs(t *testing.T) {
	work := privateQuotaRoot(t)
	checkCiphertextResume(t, work, func(store *Store) func() {
		filler, err := os.CreateTemp(work, "pressure-")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { filler.Close() })
		open := store.openPartial
		var observer *quotaObserver
		store.openPartial = func(path string, offset int64) (transferPartialFile, bool, error) {
			file, created, err := open(path, offset)
			if err != nil {
				return nil, created, err
			}
			if _, err := filler.Write(bytes.Repeat([]byte{1}, 2<<20)); !errors.Is(err, syscall.ENOSPC) {
				_ = file.Close()
				t.Fatalf("failed to exhaust private tmpfs: %v", err)
			}
			observer = &quotaObserver{transferPartialFile: file}
			return observer, created, nil
		}
		return func() {
			if observer == nil || !observer.full {
				t.Fatal("provider did not encounter kernel ENOSPC")
			}
			if err := filler.Truncate(0); err != nil {
				t.Fatal(err)
			}
		}
	}, func(path string, remaining int64) func() {
		// Leave room for rounding at the end of the checkpoint's block,
		// but not for another copy of the uncheckpointed tail.
		var fs syscall.Statfs_t
		if err := syscall.Statfs(path, &fs); err != nil {
			t.Fatal(err)
		}
		filler, err := os.CreateTemp(work, "crash-pressure-")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = filler.Close() })
		n, err := filler.Write(bytes.Repeat([]byte{1}, 2<<20))
		if !errors.Is(err, syscall.ENOSPC) || int64(n) < fs.Bsize {
			t.Fatal("could not fill isolated staging filesystem")
		}
		if err := filler.Truncate(int64(n) - fs.Bsize); err != nil {
			t.Fatal(err)
		}
		if transferSpaceAvailable(work, remaining) {
			t.Fatal("uncommitted tail does not block initial capacity check")
		}
		return func() {
			if err := filler.Truncate(0); err != nil {
				t.Fatal(err)
			}
		}
	})
}

func privateQuotaRoot(t *testing.T) string {
	t.Helper()
	if os.Getenv("IR_TEST_PRIVATE_TMPFS") != "1" {
		t.Skip("requires a private 1 MiB tmpfs")
	}
	const dir = "/quota"
	var fs syscall.Statfs_t
	if err := syscall.Statfs(dir, &fs); err != nil || fs.Type != 0x01021994 || fs.Bsize <= 0 || fs.Blocks != (1<<20)/uint64(fs.Bsize) {
		t.Fatal("expected isolated 1 MiB tmpfs")
	}
	work, err := os.MkdirTemp(dir, "provider-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(work) })
	return work
}

func TestRestoreRetryOnFullTmpfs(t *testing.T) {
	// The payload is larger than 64 KiB. Exercise both immediate failure and
	// cleanup of a partially written plaintext object.
	for name, free := range map[string]int64{"full": 0, "partial": 64 << 10} {
		t.Run(name, func(t *testing.T) {
			work := privateQuotaRoot(t)
			checkRestoreCopy(t, work, func() func() {
				filler, err := os.CreateTemp(work, "restore-pressure-")
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { filler.Close() })
				if _, err := filler.Write(bytes.Repeat([]byte{1}, 2<<20)); !errors.Is(err, syscall.ENOSPC) {
					t.Fatalf("expected kernel ENOSPC, got %v", err)
				}
				if err := filler.Truncate((1 << 20) - free); err != nil {
					t.Fatal(err)
				}
				return func() {
					if err := filler.Truncate(0); err != nil {
						t.Fatal(err)
					}
				}
			})
		})
	}
}

// Only the restored copy belongs on the recording mount. Leave the encrypted
// replica and key material on the private filesystem, as in Control Plane.
func TestRestoreRetryOnFullNFS(t *testing.T) {
	if os.Getenv("IR_TEST_PRIVATE_NFS") != "1" {
		t.Skip("requires disposable loopback NFS backed by a 32 MiB filesystem")
	}
	const root = "/quota"
	var fs syscall.Statfs_t
	if os.Geteuid() != 10001 || os.Getegid() != 10001 || syscall.Statfs(root, &fs) != nil ||
		fs.Type != 0x6969 || fs.Bsize <= 0 || fs.Bsize > 32<<20 || fs.Blocks == 0 || fs.Blocks > (32<<20)/uint64(fs.Bsize) {
		t.Fatal("expected isolated NFS mount of at most 32 MiB and UID/GID 10001")
	}
	entries, err := os.ReadDir(root)
	if err != nil || len(entries) != 0 {
		t.Fatal("expected empty dedicated restore directory")
	}
	dir, err := os.MkdirTemp(root, "restore-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := os.RemoveAll(dir); err != nil {
			t.Error(err)
		}
	})
	// Separate filesystem capability diagnostics from product assertions.
	// Record only operation names and numeric errnos, never test paths or data.
	probe := func(name string, err error) {
		t.Helper()
		var errno syscall.Errno
		if err == nil {
			t.Logf("%s ok", name)
			return
		}
		if errors.As(err, &errno) {
			t.Logf("%s errno=%d", name, errno)
			return
		}
		t.Logf("%s failed", name)
	}
	if err := os.Mkdir(dir+"/stage", 0700); err != nil {
		t.Fatal(err)
	}
	probe("sync_directory", syncDirectory(dir))
	probe("rename_noreplace", replicationRenameNoReplace(dir+"/stage", dir+"/destination"))
	f, err := os.OpenFile(dir+"/probe", os.O_CREATE|os.O_EXCL|os.O_RDWR, 0600)
	if err != nil {
		t.Fatal(err)
	}
	probe("writer_lock", replicationFlock(f))
	_ = f.Close()
	probe("exclusive_link", os.Link(dir+"/probe", dir+"/published"))
	// The recording mount parent must already exist on every installation.
	for _, parent := range []string{dir + "/healthy", dir + "/retry"} {
		if err := os.Mkdir(parent, 0700); err != nil {
			t.Fatal(err)
		}
	}
	t.Run("healthy", func(t *testing.T) { checkRestoreCopy(t, dir+"/healthy", nil) })
	t.Run("ambiguous_link", func(t *testing.T) { checkLinkedRestorePublication(t, dir) })
	t.Run("exhausted", func(t *testing.T) {
		checkRestoreCopy(t, dir+"/retry", func() func() {
			// Force server allocation before the restore. NFS can otherwise report
			// successful buffered writes and surface ENOSPC only on sync or close.
			filler, err := os.OpenFile(dir+"/pressure", os.O_CREATE|os.O_EXCL|os.O_WRONLY|os.O_SYNC, 0600)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = filler.Close() })
			block := bytes.Repeat([]byte{1}, 4096) // one backing ext4 block
			for written := 0; written <= 32<<20; written += len(block) {
				_, err = filler.Write(block)
				if err != nil {
					break
				}
			}
			if !errors.Is(err, syscall.ENOSPC) {
				t.Fatalf("expected NFS ENOSPC, got %v", err)
			}
			return func() {
				if err := filler.Truncate(0); err != nil {
					t.Fatal(err)
				}
				if err := filler.Close(); err != nil {
					t.Fatal(err)
				}
			}
		})
	})
}
