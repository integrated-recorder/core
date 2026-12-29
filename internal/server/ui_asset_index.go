package server

import (
	"io/fs"
	"net/http"
	"regexp"
	"sort"
)

var uiAssetNamePattern = regexp.MustCompile(`^[A-Za-z0-9_][A-Za-z0-9_-]*-[A-Za-z0-9_-]{8}\.(js|css)$`)

// uiAssetIndex exposes only names of public, content-versioned build assets.
// The Runtime Host uses it to retain static files across Control generations.
func uiAssetIndex(w http.ResponseWriter, r *http.Request) {
	entries, err := fs.ReadDir(staticFiles, "static/ui/assets")
	if err != nil {
		http.NotFound(w, r)
		return
	}
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		name := entry.Name()
		if !entry.IsDir() && len(name) <= 128 && uiAssetNamePattern.MatchString(name) {
			names = append(names, name)
		}
	}
	sort.Strings(names)
	w.Header().Set("Cache-Control", "no-store")
	writeJSON(w, http.StatusOK, names)
}
