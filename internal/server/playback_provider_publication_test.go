//go:build linux || darwin

package server

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/integrated-recorder/core/internal/storage"
	"github.com/integrated-recorder/core/internal/storagelocal"
	"github.com/integrated-recorder/core/internal/storageproto"
)

// Exercise the detail route's format probe against the real storage.local
// Stat implementation. Other reads use the same immutable fixture bytes.
type rootStatObjects struct {
	*rangeTrackingObjects
	probe func(context.Context, string) (storage.PhysicalObjectInfo, error)
}

func (o *rootStatObjects) Stat(ctx context.Context, key string) (storage.PhysicalObjectInfo, error) {
	if o.probe != nil && strings.HasSuffix(key, "/recording.json") {
		return o.probe(ctx, key)
	}
	return o.rangeTrackingObjects.Stat(ctx, key)
}

type rootStatContext struct {
	context.Context
	checks  int
	publish func()
}

func (c *rootStatContext) Err() error {
	c.checks++
	if c.checks == 2 {
		c.publish()
	} // First cold hash read after the provider opens the file.
	return c.Context.Err()
}

func TestRecordingDetailWhileLocalProviderHashesReplacedRoot(t *testing.T) {
	objects := &rootStatObjects{rangeTrackingObjects: newRangeTrackingObjects()}
	store, err := storage.NewWithObjectStore(t.TempDir(), objects)
	if err != nil {
		t.Fatal(err)
	}
	_, id, _ := populateShardedVODFixture(t, store, 20)
	root, err := json.Marshal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	reader, writer := storagelocal.New(), storagelocal.New()
	for _, provider := range []*storagelocal.Provider{reader, writer} {
		if err := provider.Configure(context.Background(), storageproto.Config{Values: map[string]json.RawMessage{"root": root}}); err != nil {
			t.Fatal(err)
		}
	}
	published := false
	objects.probe = func(ctx context.Context, key string) (storage.PhysicalObjectInfo, error) {
		objects.probe = nil
		objects.mu.Lock()
		data := bytes.Clone(objects.objects[key])
		objects.mu.Unlock()
		if len(data) == 0 {
			t.Fatal("fixture has no root")
		}
		put := func() {
			if _, err := writer.Put(ctx, key, bytes.NewReader(data), int64(len(data))); err != nil {
				t.Fatal(err)
			}
		}
		put()
		info, err := reader.Stat(&rootStatContext{Context: ctx, publish: func() { put(); published = true }}, key)
		return storage.PhysicalObjectInfo{Key: key, Size: info.Size, SHA256: info.SHA256}, err
	}
	handler := NewWithOptions(nil, nil, nil, Options{Storage: store})
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/recordings/"+id, nil))
	var detail struct {
		ID    string `json:"id"`
		Count int    `json:"segment_count"`
	}
	if !published || rec.Code != http.StatusOK || json.Unmarshal(rec.Body.Bytes(), &detail) != nil || detail.ID != id || detail.Count != 20 {
		t.Fatalf("root replaced=%v HTTP=%d segments=%d", published, rec.Code, detail.Count)
	}
}
