//go:build ignore

// Compiled against both tags in disposable CI workspaces. No existing archive
// is opened. One scratch dataset is shared by both readers for each size.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"syscall"
	"time"

	"github.com/integrated-recorder/core/internal/storagelocal"
	"github.com/integrated-recorder/core/internal/storageproto"
)

func must(err error) {
	if err != nil {
		panic(err)
	}
}

func main() {
	if os.Getenv("IR_SCALE_FIXTURE") != "1" {
		panic("isolated scale runner required")
	}
	root := "/data/scale"
	count, err := strconv.Atoi(os.Args[2])
	must(err)
	if os.Args[1] == "seed" {
		prev, err := strconv.Atoi(os.Args[3])
		must(err)
		if count == 0 {
			must(os.Mkdir(root, 0700))
		}
		for i := prev; i < count; i++ {
			d := filepath.Join(root, fmt.Sprintf("%032x", i))
			must(os.Mkdir(d, 0700))
			must(os.WriteFile(filepath.Join(d, "recording.json"), []byte("{}"), 0600))
		}
		return
	}
	p := storagelocal.New()
	value, err := json.Marshal(root)
	must(err)
	must(p.Configure(context.Background(), storageproto.Config{Values: map[string]json.RawMessage{"root": value}}))
	for trial := 0; trial < 2; trial++ {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		if os.Args[1] == "candidate" {
			cancel()
			ctx, cancel = context.WithTimeout(context.Background(), 3*time.Minute)
		}
		ctx = storageproto.WithRecordingRoots(ctx)
		start := time.Now()
		cursor := ""
		seen := 0
		last := -1
		missing := 0
		var first, next time.Duration
		for {
			pageStart := time.Now()
			page, err := p.List(ctx, "recordings/", cursor, 1000)
			if err == context.DeadlineExceeded && os.Args[1] == "baseline" {
				fmt.Printf("baseline timeout n=%d trial=%d after=%s seen=%d first=%s next=%s\n", count, trial, time.Since(start), seen, first, next)
				break
			}
			must(err)
			if cursor == "" {
				first = time.Since(pageStart)
			} else if next == 0 {
				next = time.Since(pageStart)
			}
			for _, entry := range page.Items {
				id, parseErr := strconv.ParseInt(filepath.Base(filepath.Dir(entry.Key)), 16, 32)
				if parseErr != nil || int(id) <= last || int(id) >= count || entry.Key != fmt.Sprintf("recordings/%032x/recording.json", id) || entry.Size != 2 {
					panic("unexpected object")
				}
				missing += int(id) - last - 1
				last = int(id)
				seen++
			}
			if page.NextCursor == "" {
				missing += count - last - 1
				if missing > 0 && os.Args[1] == "baseline" && os.Getenv("IR_SCALE_FS") == "nfs3" {
					fmt.Printf("baseline INVALID incomplete NFS listing n=%d trial=%d seen=%d missing=%d\n", count, trial, seen, missing)
					break
				}
				if seen != count || missing != 0 {
					panic("incomplete listing")
				}
				fmt.Printf("%s n=%d trial=%d total=%s first=%s next=%s\n", os.Args[1], count, trial, time.Since(start), first, next)
				break
			}
			cursor = page.NextCursor
		}
		cancel()
	}
	var r syscall.Rusage
	must(syscall.Getrusage(syscall.RUSAGE_SELF, &r))
	fmt.Printf("maxRSS_KiB=%d user_us=%d sys_us=%d\n", r.Maxrss, r.Utime.Sec*1000000+r.Utime.Usec, r.Stime.Sec*1000000+r.Stime.Usec)
}
