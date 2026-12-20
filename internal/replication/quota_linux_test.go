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
