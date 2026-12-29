package storage

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/integrated-recorder/core/internal/domain"
)

func TestRecordingRootRequiresStreamAwareReader(t *testing.T) {
	for _, backend := range []string{"local", "object"} {
		for _, kind := range []domain.UnitKind{domain.UnitSegment, domain.UnitBytes, domain.UnitPackets, domain.UnitMPEGTS} {
			t.Run(backend+"/"+string(kind), func(t *testing.T) {
				ctx := context.Background()
				root := t.TempDir()
				r := v2ScaleHeader("a123456789abcdef0123456789abcdef")
				r.UnitKind = kind
				var store *Store
				var err error
				var data func() []byte
				if backend == "object" {
					objects := newMemoryPhysicalObjects()
					store, err = NewWithObjectStore(root, objects)
					data = func() []byte { return objects.get(recordingObjectKey(r.ID, "recording.json")) }
				} else {
					store, err = New(root)
					data = func() []byte {
						raw, err := os.ReadFile(filepath.Join(root, "recordings", r.ID, "recording.json"))
						if err != nil {
							t.Fatal(err)
						}
						return raw
					}
				}
				if err != nil {
					t.Fatal(err)
				}
				if err := store.CreateShardedRecording(r); err != nil {
					t.Fatal(err)
				}
				check := func() {
					t.Helper()
					raw := data()
					// Pre-stream readers ignore unknown fields and require a
					// sharded_archive for v2. They must never admit a stream.
					var legacy domain.Recording
					if err := json.Unmarshal(raw, &legacy); err != nil {
						t.Fatal(err)
					}
					legacy.UnitKind = domain.UnitSegment
					if kind == domain.UnitSegment {
						want, err := json.MarshalIndent(r, "", "  ")
						if err != nil || !bytes.Equal(raw, append(want, '\n')) || validateV2Header(&legacy) != nil {
							t.Fatal("segment root encoding changed")
						}
					} else if legacy.ShardedArchive != nil || validateV2Header(&legacy) == nil {
						t.Fatal("old recovery could admit and rewrite a stream")
					}
					got, err := store.LoadRecordingHeader(ctx, r.ID)
					if err != nil || got.UnitKind != kind || got.State != r.State || got.ShardedArchive == nil {
						t.Fatalf("root did not round trip: %v", err)
					}
				}
				check()
				r.State = domain.StateStopped
				if err := store.SaveRecordingHeader(ctx, r); err != nil {
					t.Fatal(err)
				}
				check()
				if err := store.StorageBackend.SaveRecording(r); err != nil {
					t.Fatal(err)
				}
				check()
			})
		}
	}
}

func TestStreamRootRejectsAmbiguousSummaries(t *testing.T) {
	for _, input := range []string{
		`{"format_version":2,"stream_archive":{}}`,
		`{"format_version":2,"unit_kind":"byte_extent","sharded_archive":{}}`,
		`{"format_version":2,"unit_kind":"byte_extent","stream_archive":{},"sharded_archive":{}}`,
		`{"format_version":1,"unit_kind":"packet_batch","stream_archive":{}}`,
		`{"format_version":2,"unit_kind":"unknown","stream_archive":{}}`,
	} {
		if err := unmarshalRecordingRoot([]byte(input), new(domain.Recording)); err == nil {
			t.Fatalf("accepted ambiguous recording root: %s", input)
		}
	}
}
