package supervisor

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"maps"
	"net/http"
	"net/url"
	"path"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	uiAssetPrefix      = "/static/ui/assets/"
	uiAssetIndexPath   = "/static/ui/asset-index.json"
	maxUIAssetNames    = 256
	maxUIAssetBytes    = 2 << 20
	maxUISnapshotBytes = 8 << 20
	maxUISnapshots     = 2
	uiSnapshotTimeout  = 5 * time.Second
)

var uiAssetNamePattern = regexp.MustCompile(`^[A-Za-z0-9_][A-Za-z0-9_-]*-[A-Za-z0-9_-]{8}\.(js|css)$`)

type uiAsset struct {
	body        []byte
	contentType string
}

type uiSnapshot struct {
	id     string
	assets map[string]uiAsset
}

// uiAssetCache stores only bytes fetched from a fixed, trusted Control's public
// static endpoints. It never stores HTTP responses, request headers or HTML.
type uiAssetCache struct {
	mu        sync.Mutex
	snapshots []uiSnapshot
	cancel    context.CancelFunc
	sequence  uint64
}

func validUIAssetName(name string) bool {
	return len(name) <= 128 && uiAssetNamePattern.MatchString(name)
}

// warm runs outside activation. A new activation cancels any incomplete
// capture, and only complete, bounded snapshots are published.
func (c *uiAssetCache) warm(id string, target *url.URL) {
	if validateControlTarget(target) != nil {
		return
	}
	copyTarget := *target
	c.mu.Lock()
	if c.cancel != nil {
		c.cancel()
	}
	c.sequence++
	sequence := c.sequence
	ctx, cancel := context.WithTimeout(context.Background(), uiSnapshotTimeout)
	c.cancel = cancel
	c.mu.Unlock()
	go func() {
		defer cancel()
		assets := fetchUIAssets(ctx, &copyTarget)
		if assets == nil || ctx.Err() != nil {
			return
		}
		c.mu.Lock()
		defer c.mu.Unlock()
		if c.sequence != sequence || ctx.Err() != nil {
			return
		}
		next := []uiSnapshot{{id: id, assets: assets}}
		for _, snapshot := range c.snapshots {
			// A plugin-only generation usually has identical web assets. It
			// must not evict the previous application's lazy chunks.
			if snapshot.id != id && len(next) < maxUISnapshots && !maps.EqualFunc(assets, snapshot.assets, func(a, b uiAsset) bool {
				return a.contentType == b.contentType && bytes.Equal(a.body, b.body)
			}) {
				next = append(next, snapshot)
			}
		}
		c.snapshots = next
	}()
}

func (c *uiAssetCache) close() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.cancel != nil {
		c.cancel()
	}
	c.sequence++
	c.snapshots = nil
}

func fetchUIAssets(ctx context.Context, target *url.URL) map[string]uiAsset {
	if validateControlTarget(target) != nil {
		return nil
	}
	// No cookie jar, proxy environment, redirects, or incoming request headers.
	transport := &http.Transport{Proxy: nil, DisableCompression: true, MaxIdleConnsPerHost: 1}
	defer transport.CloseIdleConnections()
	get := func(p string, limit int64) ([]byte, string, bool) {
		u := *target
		u.Path, u.RawPath, u.RawQuery = p, "", ""
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
		if err != nil {
			return nil, "", false
		}
		resp, err := transport.RoundTrip(req)
		if err != nil {
			return nil, "", false
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK || resp.ContentLength > limit || resp.Header.Get("Content-Encoding") != "" {
			return nil, "", false
		}
		body, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
		if err != nil || len(body) == 0 || int64(len(body)) > limit {
			return nil, "", false
		}
		return body, strings.ToLower(strings.TrimSpace(strings.Split(resp.Header.Get("Content-Type"), ";")[0])), true
	}
	index, contentType, ok := get(uiAssetIndexPath, 64<<10)
	if !ok || contentType != "application/json" {
		return nil
	}
	var names []string
	if json.Unmarshal(index, &names) != nil || len(names) == 0 || len(names) > maxUIAssetNames {
		return nil
	}
	seen := make(map[string]bool, len(names))
	for _, name := range names {
		if !validUIAssetName(name) || seen[name] {
			return nil
		}
		seen[name] = true
	}
	assets := make(map[string]uiAsset, len(names))
	total := 0
	for _, name := range names {
		body, contentType, ok := get(uiAssetPrefix+name, maxUIAssetBytes)
		if !ok {
			return nil
		}
		isCSS := strings.HasSuffix(name, ".css")
		if (isCSS && contentType != "text/css") || (!isCSS && contentType != "text/javascript" && contentType != "application/javascript") {
			return nil
		}
		total += len(body)
		if total > maxUISnapshotBytes {
			return nil
		}
		// Use fixed types rather than copying any response headers.
		if isCSS {
			contentType = "text/css; charset=utf-8"
		} else {
			contentType = "text/javascript; charset=utf-8"
		}
		assets[name] = uiAsset{body: body, contentType: contentType}
	}
	return assets
}

func uiAssetRequestName(r *http.Request) string {
	if (r.Method != http.MethodGet && r.Method != http.MethodHead) || r.URL.RawQuery != "" || r.URL.RawPath != "" || !strings.HasPrefix(r.URL.Path, uiAssetPrefix) {
		return ""
	}
	name := strings.TrimPrefix(r.URL.Path, uiAssetPrefix)
	if path.Base(name) != name || !validUIAssetName(name) {
		return ""
	}
	return name
}

func (c *uiAssetCache) serve(w http.ResponseWriter, r *http.Request, name string) bool {
	if name == "" {
		return false
	}
	c.mu.Lock()
	var asset uiAsset
	for _, snapshot := range c.snapshots {
		if found, ok := snapshot.assets[name]; ok {
			asset = found
			break
		}
	}
	c.mu.Unlock()
	if asset.body == nil {
		return false
	}
	w.Header().Set("Content-Type", asset.contentType)
	w.Header().Set("Content-Length", strconv.Itoa(len(asset.body)))
	w.Header().Set("Cache-Control", "public, max-age=31536000, immutable")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(http.StatusOK)
	if r.Method == http.MethodGet {
		_, _ = w.Write(asset.body)
	}
	return true
}
