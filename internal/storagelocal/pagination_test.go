//go:build linux || darwin

package storagelocal

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/integrated-recorder/core/internal/storageproto"
)

func TestRootDiscoveryAndPagedTraversalCost(t *testing.T) {
	p, root := configuredProvider(t)
	for i := 0; i < 83; i++ {
		d := filepath.Join(root, fmt.Sprintf("%032x", i))
		if err := os.MkdirAll(filepath.Join(d, "payload"), 0700); err != nil {
			t.Fatal(err)
		}
		for _, name := range []string{"recording.json", "payload/recording.json", "payload/a.bin"} {
			if err := os.WriteFile(filepath.Join(d, name), []byte("x"), 0600); err != nil {
				t.Fatal(err)
			}
		}
	}
	for _, roots := range []bool{true, false} {
		ctx := context.Background()
		if roots {
			ctx = storageproto.WithRecordingRoots(ctx)
		}
		visits, count, reads := 0, 0, 0
		limits := listLimits{maxDepth: maxListTraversalDepth, maxEntries: maxListVisitedEntries, onVisit: func(k string) {
			visits++
			if roots && strings.Contains(k, "/payload") {
				t.Fatal("descended into payload")
			}
		}, onReadDir: func() { reads++ }}
		cursor := ""
		for {
			page, err := p.listWithLimits(ctx, "recordings/", cursor, 7, limits)
			if err != nil {
				t.Fatal(err)
			}
			for _, item := range page.Items {
				if item.Key <= cursor {
					t.Fatal("cursor regressed")
				}
				cursor = item.Key
				count++
			}
			if page.NextCursor == "" {
				break
			}
		}
		want := 249
		if roots {
			want = 83
		}
		if count != want || visits > 6*want || roots && reads != 1 || !roots && reads > 220 {
			t.Fatalf("roots=%v count=%d visits=%d directory scans=%d", roots, count, visits, reads)
		}
	}
}

func TestListContinuationRechecksFilesAndRefreshesNames(t *testing.T) {
	p, root := configuredProvider(t)
	ctx := context.Background()
	write := func(n string) {
		if err := os.WriteFile(filepath.Join(root, n), []byte("x"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	for _, n := range []string{"a.bin", "b", "c", "d"} {
		write(n)
	}
	if err := os.Mkdir(filepath.Join(root, "a"), 0700); err != nil {
		t.Fatal(err)
	}
	write("a/item")
	first, err := p.List(ctx, "recordings/", "", 2)
	if err != nil || !reflect.DeepEqual(entryKeys(first.Items), []string{"recordings/a.bin", "recordings/a/item"}) {
		t.Fatal(first, err)
	}
	for _, n := range []string{"b", "c"} {
		if err := os.Remove(filepath.Join(root, n)); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Symlink(filepath.Join(root, "d"), filepath.Join(root, "c")); err != nil {
		t.Fatal(err)
	}
	write("e")
	next, err := p.List(ctx, "recordings/", first.NextCursor, 10)
	if err != nil || !reflect.DeepEqual(entryKeys(next.Items), []string{"recordings/d"}) {
		t.Fatal(next, err)
	}
	fresh, err := p.List(ctx, "recordings/", "", 10)
	if err != nil || !reflect.DeepEqual(entryKeys(fresh.Items), []string{"recordings/a.bin", "recordings/a/item", "recordings/d", "recordings/e"}) {
		t.Fatal(fresh, err)
	}
}

// Run this opt-in sweep on the same filesystem and page size for both refs.
func TestRecordingScaleSweep(t *testing.T) {
	if os.Getenv("IR_LIST_SCALE") != "1" {
		t.Skip("opt-in scale measurement")
	}
	p, root := configuredProvider(t)
	previous := 0
	for _, n := range []int{0, 100, 1000, 10000, 100000} {
		for i := previous; i < n; i++ {
			d := filepath.Join(root, fmt.Sprintf("%032x", i))
			if err := os.Mkdir(d, 0700); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(d, "recording.json"), []byte("{}"), 0600); err != nil {
				t.Fatal(err)
			}
		}
		previous = n
		for trial := 0; trial < 2; trial++ {
			start := time.Now()
			cursor := ""
			count, visits := 0, 0
			var first, second time.Duration
			for {
				before := time.Now()
				page, err := p.listWithLimits(storageproto.WithRecordingRoots(context.Background()), "recordings/", cursor, 1000, listLimits{maxEntries: maxListVisitedEntries, maxDepth: maxListTraversalDepth, onVisit: func(string) { visits++ }})
				if err != nil {
					t.Fatal(err)
				}
				if cursor == "" {
					first = time.Since(before)
				} else if second == 0 {
					second = time.Since(before)
				}
				count += len(page.Items)
				if page.NextCursor == "" {
					break
				}
				cursor = page.NextCursor
			}
			if count != n {
				t.Fatal(count, n)
			}
			t.Logf("n=%d trial=%d first=%v second=%v total=%v visits=%d", n, trial, first, second, time.Since(start), visits)
		}
	}
}
