package storage

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"testing"

	"github.com/integrated-recorder/core/internal/archiveindex"
	"github.com/integrated-recorder/core/internal/domain"
)

func TestReadUnitReservesBeforeReadAndRetainsFinalPrefix(t *testing.T) {
	s := newSmallIngest(t, 1)
	ctx := context.Background()
	check := func(reserved, used int64) {
		t.Helper()
		status := s.Snapshot()
		if status.ReservedBytes != reserved || status.BufferUsedBytes != used {
			t.Fatalf("budget reserved=%d, used=%d", status.ReservedBytes, status.BufferUsedBytes)
		}
	}
	p, err := s.ReadUnit(ctx, "raw", 8, func(dst []byte) (int, error) {
		check(8, 0)
		return copy(dst, "ok"), io.ErrUnexpectedEOF
	})
	want := sha256.Sum256([]byte("ok"))
	if !errors.Is(err, io.ErrUnexpectedEOF) || p == nil || p.Result().Size != 2 || p.Result().SHA256 != hex.EncodeToString(want[:]) {
		t.Fatal("partial read lost its verified prefix")
	}
	check(8, 2)
	p.Release()
	check(0, 0)
	for _, n := range []int{-1, 0, 9} {
		p, err := s.ReadUnit(ctx, "raw", 8, func([]byte) (int, error) { return n, nil })
		if err == nil || p != nil {
			t.Fatalf("bad read of %d admitted", n)
		}
		check(0, 0)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	for _, tc := range []struct {
		ctx context.Context
		n   int64
	}{{canceled, 8}, {ctx, 9}, {ctx, 0}} {
		if _, err := s.ReadUnit(tc.ctx, "raw", tc.n, func([]byte) (int, error) { t.Fatal("invalid reservation consumed input"); return 0, nil }); err == nil {
			t.Fatal("invalid reservation accepted")
		}
		check(0, 0)
	}
}

func TestContinuousAppendVisibilityRetryRestartAndCorruption(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	store, err := New(root)
	if err != nil {
		t.Fatal(err)
	}
	header := v2ScaleHeader("4f6ebf240e7c4e758dcfe0ad38aa1012")
	header.UnitKind = domain.UnitBytes
	if err := store.CreateShardedRecording(header); err != nil {
		t.Fatal(err)
	}
	record := func(ordinal, offset uint64, content string) V2MediaRecord {
		t.Helper()
		key := fmt.Sprintf("tracks/main/objects/unit-%d.bin", ordinal)
		size := int64(len(content))
		result, err := store.StorageBackend.SavePayloadExact(header.ID, key, bytes.NewBufferString(content), size, size)
		if err != nil {
			t.Fatal(err)
		}
		coord := archiveindex.Coordinate{UnitKind: domain.UnitBytes, Kind: archiveindex.ObjectMedia, SessionID: header.SourceSessionID, TrackID: "main", Sequence: ordinal, StreamOffset: offset}
		rec := v2ScaleMediaRecord(coord, ordinal, key, size, result.SHA256)
		rec.Segment.UnitKind, rec.Segment.StreamOffset, rec.Segment.Duration = coord.UnitKind, coord.StreamOffset, 0
		rec.SelectedClaim = &archiveindex.Claim{ID: fmt.Sprintf("claim-%d", ordinal), Source: archiveindex.ClaimLiveOrigin,
			AcquiredAt: header.StartedAt, PayloadPath: key, Size: size, SHA256: result.SHA256, Verification: archiveindex.VerificationVerified}
		rec.ClaimState = archiveindex.CoveragePresent
		return rec
	}
	first := record(1, 0, "first")
	second := record(2, 5, "-second")
	publish := func(unit V2MediaRecord) error { return store.PublishShardedMedia(ctx, header, unit) }
	for i := 0; i < 2; i++ {
		if err := publish(first); err != nil {
			t.Fatalf("publish or retry: %v", err)
		}
	}
	load := func() *domain.Recording {
		t.Helper()
		h, err := store.LoadRecordingHeader(ctx, header.ID)
		if err != nil {
			t.Fatal(err)
		}
		return h
	}
	header = load()
	if header.Tracks["main"].MediaCount != 1 || header.ShardedArchive.PayloadBytes != 5 {
		t.Fatal("idempotent retry advanced counters")
	}
	for _, tc := range []func(*V2MediaRecord){
		func(u *V2MediaRecord) { u.Segment.StreamOffset, u.Coordinate.StreamOffset = 4, 4 },
		func(u *V2MediaRecord) { u.Segment.StreamOffset, u.Coordinate.StreamOffset = 6, 6 },
		func(u *V2MediaRecord) {
			u.Segment.UnitKind, u.Coordinate.UnitKind = domain.UnitPackets, domain.UnitPackets
		},
		func(u *V2MediaRecord) { u.Segment.Duration = 2 },
		func(u *V2MediaRecord) { u.Segment.Sequence, u.Coordinate.Sequence = 3, 3 },
		func(u *V2MediaRecord) { u.Segment.StreamOffset = 0 },
	} {
		bad := second
		tc(&bad)
		if err := publish(bad); err == nil {
			t.Fatal("invalid append accepted")
		}
	}
	badHeader := load()
	badHeader.ShardedArchive.PayloadBytes++
	badHeader.Tracks["main"].PayloadBytes++
	if err := store.SaveRecordingHeader(ctx, badHeader); err == nil {
		t.Fatal("metadata update grew the stream without media")
	}
	injected := errors.New("interrupted after media page")
	backend := store.StorageBackend
	store.StorageBackend = &failAfterV2SidecarWrite{StorageBackend: backend, relative: v2MediaPagePath("main", false, 0), failure: injected}
	if err := publish(second); !errors.Is(err, injected) {
		t.Fatalf("crash injection: %v", err)
	}
	store.StorageBackend = backend
	if load().Tracks["main"].MediaCount != 1 {
		t.Fatal("orphan visible before recovery")
	}
	store, err = New(root)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.ReconcileShardedArchive(ctx, header.ID); err != nil {
		t.Fatal(err)
	}
	header = load()
	if err := publish(second); err != nil {
		t.Fatalf("recovered unit not idempotent: %v", err)
	}
	header = load()
	if header.Tracks["main"].MediaCount != 2 || header.ShardedArchive.PayloadBytes != 12 {
		t.Fatal("recovery did not expose exactly one more unit")
	}
	header.State = domain.StateCompleted
	if err := store.SaveRecordingHeader(ctx, header); err != nil {
		t.Fatal(err)
	}
	read := func() (string, error) {
		var b bytes.Buffer
		err := store.VisitOriginal(ctx, header, "main", func(data []byte) error { _, err := b.Write(data); return err })
		return b.String(), err
	}
	if data, err := read(); err != nil || data != "first-second" {
		t.Fatalf("bad recovery %q, %v", data, err)
	}
	page, err := store.loadV2MediaPage(ctx, header.ID, "main", false, 0)
	if err != nil {
		t.Fatal(err)
	}
	page.Entries[1].Coordinate.StreamOffset++
	page.Entries[1].Segment.StreamOffset++
	if err := writeShardedFixtureJSON(store, header.ID, v2MediaPagePath("main", false, 0), page); err != nil {
		t.Fatal(err)
	}
	if got, err := read(); err == nil || got != "first" {
		t.Fatalf("exposed corrupt suffix %q, %v", got, err)
	}
	if err := store.IterateShardedTimeline(ctx, header.ID, "main", func(V2MediaRecord) error { return nil }); err == nil {
		t.Fatal("timeline hid corrupt offset")
	}
}
