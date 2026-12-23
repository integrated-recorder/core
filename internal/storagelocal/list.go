package storagelocal

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"sort"
	"strings"

	"github.com/integrated-recorder/core/internal/storageproto"
)

// Only retain directory names along the boundary of an unfinished walk.
// Never cache a file descriptor, object size or authorization decision. Each
// first page starts a fresh enumeration; cursor misses seek from disk.
type directoryNames struct {
	items []string
	bytes int
}

type listContinuation struct {
	prefix, cursor string
	roots          bool
	dirs           map[string]directoryNames
	bytes          int
}

const maxListCacheBytes = 32 << 20

func (p *Provider) resumeList(epoch uint64, prefix, cursor string, roots bool) map[string]directoryNames {
	if cursor != "" {
		p.mu.Lock()
		defer p.mu.Unlock()
		for i, c := range p.continuations {
			if epoch == p.rootEpoch && c.prefix == prefix && c.cursor == cursor && c.roots == roots {
				p.continuations = append(p.continuations[:i], p.continuations[i+1:]...)
				return c.dirs
			}
		}
	}
	return make(map[string]directoryNames)
}

func (p *Provider) rememberList(epoch uint64, prefix, cursor string, roots bool, dirs map[string]directoryNames) {
	c := listContinuation{prefix: prefix, cursor: cursor, roots: roots, dirs: dirs}
	for key, names := range dirs {
		c.bytes += len(key) + names.bytes
	}
	if c.bytes > maxListCacheBytes {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if epoch != p.rootEpoch {
		return
	}
	keep := []listContinuation{c}
	total := c.bytes
	for _, old := range p.continuations {
		if old.prefix == prefix && old.cursor == cursor && old.roots == roots {
			continue
		}
		total += old.bytes
		if total > maxListCacheBytes || len(keep) >= 8 {
			break
		}
		keep = append(keep, old)
	}
	p.continuations = keep
}

func readNames(ctx context.Context, fd, depth int, b *listBudget) ([]string, error) {
	if b.limits.onReadDir != nil {
		b.limits.onReadDir()
	}
	copyFD, err := duplicateFD(fd)
	if err != nil {
		return nil, err
	}
	dir := os.NewFile(uintptr(copyFD), "local-storage-list-directory")
	defer dir.Close()
	var names []string
	for {
		// Go 1.26 ReadDir falls back to lstat(file.Name()/entry) for
		// DT_UNKNOWN (NFS READDIR). Our fd has no usable pathname.
		entries, err := dir.Readdirnames(readDirBatchSize)
		for _, name := range entries {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			if err := b.visit(depth); err != nil {
				return nil, err
			}

			if name == "" || name == "." || name == ".." || strings.Contains(name, "/") || strings.HasPrefix(name, temporaryPrefix) {
				continue
			}
			// Sort directories with their slash: "a.bin" precedes "a/part".
			// In the header projection only directories are candidates.
			// openDirAt verifies the type without following symlinks.
			if !b.roots {
				directory, statErr := directoryAt(fd, name)
				if isMissing(statErr) {
					continue
				}
				if statErr != nil {
					return nil, fmt.Errorf("classify storage entry: %w", statErr)
				}
				if !directory {
					names = append(names, name)
					continue
				}
			}
			names = append(names, name+"/")
		}
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("read local storage listing directory: %w", err)
		}
	}
	sort.Strings(names)
	return names, nil
}

func (p *Provider) walkTree(ctx context.Context, directory int, relative string, recordings bool, prefix, cursor string, retain, depth int, b *listBudget, selected *[]storageproto.ObjectEntry) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if depth > b.limits.maxDepth {
		return errListLimit
	}
	base := ""
	if recordings {
		base = "recordings/"
	}
	if relative != "" {
		base += relative + "/"
	}
	listing, ok := b.dirs[base]
	names := listing.items
	if b.roots && relative != "" {
		// Only the canonical header can contribute a recording ID.
		if err := b.visit(depth + 1); err != nil {
			return err
		}
		names = []string{"recording.json"}
	} else if !ok {
		var err error
		names, err = readNames(ctx, directory, depth+1, b)
		if err != nil {
			return err
		}
	}
	delete(b.dirs, base)
	start := 0
	if strings.HasPrefix(cursor, base) {
		tail := cursor[len(base):]
		if slash := strings.IndexByte(tail, '/'); slash >= 0 {
			tail = tail[:slash+1]
		}
		start = sort.SearchStrings(names, tail)
	}
	for _, entry := range names[start:] {
		if err := ctx.Err(); err != nil {
			return err
		}
		isDir := strings.HasSuffix(entry, "/")
		name := strings.TrimSuffix(entry, "/")
		if relative == "" && recordings && name == privateDirectory {
			continue
		}
		logical := base + name
		if storageproto.ValidateKey(logical) != nil || !recordings && strings.HasPrefix(logical, "recordings/") {
			continue
		}
		b.observe(logical)
		if isDir {
			path := logical + "/"
			if !directoryMayMatchPrefix(path, prefix) || path < cursor && !strings.HasPrefix(cursor, path) {
				continue
			}
			child, err := openDirAt(directory, name)
			if err != nil {
				if isMissing(err) || isNotDirectory(err) || isSymlink(err) {
					continue
				}
				return fmt.Errorf("open local storage listing entry: %w", err)
			}
			rel := logical
			if recordings {
				rel = strings.TrimPrefix(logical, "recordings/")
			}
			err = p.walkTree(ctx, child, rel, recordings, prefix, cursor, retain, depth+1, b, selected)
			_ = closeFD(child)
			if err != nil {
				return err
			}
		} else {
			if b.roots && relative == "" || logical <= cursor || !strings.HasPrefix(logical, prefix) {
				continue
			}
			file, info, err := openRegularAt(directory, name)
			if err != nil {
				if isMissing(err) || isSymlink(err) || errors.Is(err, errUnsafeEntry) || isUnsafeEntry(err) {
					continue
				}
				return fmt.Errorf("inspect local storage listing entry: %w", err)
			}
			if err := file.Close(); err != nil {
				return err
			}
			if info.Size() < 0 || info.Size() > storageproto.MaxObjectBytes {
				continue
			}
			*selected = append(*selected, storageproto.ObjectEntry{Key: logical, Size: info.Size()})
		}
		if len(*selected) >= retain {
			if !ok {
				listing = directoryNames{items: names, bytes: cap(names) * 16}
				for _, n := range names {
					listing.bytes += len(n)
				}
			}
			b.dirs[base] = listing
			break
		}
	}
	return nil
}
