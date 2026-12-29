package archivesnapshot

import (
	"errors"
	"testing"
	"time"

	"github.com/integrated-recorder/core/internal/archiveindex"
	"github.com/integrated-recorder/core/internal/domain"
)

func TestNativeSnapshotMustDescribeOneOrderedLayout(t *testing.T) {
	inv := snapshotInventory(t)
	for index, payload := range []string{"one", "two"} {
		seq := uint64(index + 1)
		_, err := archiveindex.ApplyClaim(&inv, archiveindex.ClaimInput{
			Coordinate: archiveindex.Coordinate{SessionID: inv.Session.ID, TrackID: "main",
				SourceEpoch: 1, Sequence: seq, Kind: archiveindex.ObjectMedia,
				UnitKind: domain.UnitBytes, StreamOffset: uint64(index * 3)},
			ClaimID: payload, Source: archiveindex.ClaimLiveOrigin, AcquiredAt: time.Unix(1700000000, 0).UTC(),
			PayloadPath: "private/" + payload, Size: int64(len(payload)), SHA256: hexDigest(payload),
			Verification: archiveindex.VerificationVerified,
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	snapshot, err := Build(inv, 1, "")
	if err != nil {
		t.Fatal(err)
	}
	if err := Verify(snapshot); err != nil {
		t.Fatal(err)
	}
	if err := validateSnapshotContent(1, snapshot.Content, snapshot.Provenance); !errors.Is(err, ErrInvalidSnapshot) {
		t.Fatalf("v1 accepted stream layout: %v", err)
	}
	for _, tc := range []struct {
		kind  domain.UnitKind
		count int
	}{{domain.UnitBytes, domain.MaxStreamTracks + 1}, {domain.UnitPackets, 2}} {
		group := snapshotInventory(t)
		for i := range tc.count {
			id := string(rune('a' + i))
			_, err := archiveindex.ApplyClaim(&group, archiveindex.ClaimInput{
				Coordinate: archiveindex.Coordinate{SessionID: group.Session.ID, TrackID: id,
					SourceEpoch: 1, Sequence: 1, Kind: archiveindex.ObjectMedia, UnitKind: tc.kind},
				ClaimID: id, Source: archiveindex.ClaimLiveOrigin, AcquiredAt: time.Unix(1700000000, 0).UTC(),
				PayloadPath: "private/" + id, Size: 1, SHA256: hexDigest(id), Verification: archiveindex.VerificationVerified,
			})
			if err != nil {
				t.Fatal(err)
			}
		}
		if _, err := Build(group, 1, ""); !errors.Is(err, ErrInvalidSnapshot) {
			t.Fatalf("%d tracks of kind %s: %v", tc.count, tc.kind, err)
		}
	}
	for name, mutate := range map[string]func(*Object){
		"overlap":           func(o *Object) { o.Coordinate.StreamOffset-- },
		"missing prefix":    func(o *Object) { o.Coordinate.StreamOffset++ },
		"mixed":             func(o *Object) { o.Coordinate.UnitKind = domain.UnitPackets },
		"unknown":           func(o *Object) { o.Coordinate.UnitKind = "other" },
		"zero index":        func(o *Object) { o.Coordinate.Sequence = 0 },
		"skipped index":     func(o *Object) { o.Coordinate.Sequence++ },
		"oversized":         func(o *Object) { o.PlaintextSize = domain.MaxStreamUnitBytes + 1 },
		"playlist map":      func(o *Object) { o.InitIdentity = "init" },
		"byte range":        func(o *Object) { o.ByteRange = &ByteRange{Length: 1} },
		"invented duration": func(o *Object) { o.Duration = 1 },
		"timeline gap":      func(o *Object) { o.TimelineOrdinal++ },
	} {
		t.Run(name, func(t *testing.T) {
			content := snapshot.Content
			content.Objects = append([]Object(nil), content.Objects...)
			mutate(&content.Objects[1])
			if err := validateSnapshotContent(2, content, snapshot.Provenance); !errors.Is(err, ErrInvalidSnapshot) {
				t.Fatalf("invalid stream layout accepted: %v", err)
			}
		})
	}
}
