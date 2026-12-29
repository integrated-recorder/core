package server

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestUIAssetIndexListsOnlyPublicVersionedAssets(t *testing.T) {
	rec := httptest.NewRecorder()
	uiAssetIndex(rec, httptest.NewRequest(http.MethodGet, "/static/ui/asset-index.json", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("status %d", rec.Code)
	}
	var names []string
	if err := json.Unmarshal(rec.Body.Bytes(), &names); err != nil {
		t.Fatal(err)
	}
	if len(names) == 0 {
		t.Fatal("no embedded versioned assets")
	}
	for _, name := range names {
		if len(name) > 128 || !uiAssetNamePattern.MatchString(name) {
			t.Fatalf("invalid name %q", name)
		}
	}
	if rec.Header().Get("Cache-Control") != "no-store" {
		t.Fatal("index should not be cached")
	}
}
