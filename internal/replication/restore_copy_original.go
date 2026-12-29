package replication

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"math"
	"path/filepath"
	"sort"

	"github.com/integrated-recorder/core/internal/archiveindex"
	"github.com/integrated-recorder/core/internal/archivesnapshot"
	"github.com/integrated-recorder/core/internal/domain"
)

// projectRestoredOriginal binds the local manifest to the immutable snapshot
// before advertising a contiguous native bytestream. An incomplete or mixed
// inventory remains available as individual objects.
func projectRestoredOriginal(copy *RestoreCopy, snapshot archivesnapshot.Snapshot) error {
	if archivesnapshot.Verify(snapshot) != nil || copy.ArchiveID != snapshot.Content.ArchiveID ||
		copy.SnapshotID != snapshot.SnapshotID || copy.Sequence != snapshot.Sequence ||
		copy.PreviousSnapshot != snapshot.PreviousSnapshotID {
		return ErrInvalid
	}
	if err := verifyRestoredObjectBindings(snapshot, copy.Objects); err != nil {
		return ErrInvalid
	}
	// Replicas only carry present claims. An unresolved tail (or another
	// whole track) would otherwise leave a valid-looking shorter prefix.
	for _, object := range snapshot.Content.Objects {
		if object.State != archiveindex.CoveragePresent {
			return nil
		}
	}
	for _, coverage := range snapshot.Content.Coverage {
		switch coverage.State {
		case archiveindex.CoverageKnownMissing, archiveindex.CoverageAcquisitionFailed, archiveindex.CoverageConflict:
			return nil
		}
	}
	objects := append([]RestoredObject(nil), copy.Objects...)
	sort.Slice(objects, func(i, j int) bool {
		if objects[i].Coordinate.TrackID != objects[j].Coordinate.TrackID {
			return objects[i].Coordinate.TrackID < objects[j].Coordinate.TrackID
		}
		return objects[i].Coordinate.StreamOffset < objects[j].Coordinate.StreamOffset
	})
	var offset, total, sequence uint64
	var kind domain.UnitKind
	var track, session string
	var tracks []string
	for i, object := range objects {
		c := object.Coordinate
		if i == 0 {
			kind, session = c.UnitKind, c.SessionID
		}
		if c.TrackID != track {
			track = c.TrackID
			tracks = append(tracks, track)
			offset, sequence = 0, 0
		}
		if kind == domain.UnitSegment || !kind.Valid() || c.UnitKind != kind || !domain.ValidStreamTrackID(track) ||
			c.SessionID != session || c.Kind != archiveindex.ObjectMedia || c.Sequence != sequence+1 ||
			c.StreamOffset != offset || object.Size <= 0 || object.Size > domain.MaxStreamUnitBytes ||
			uint64(object.Size) > math.MaxInt64-total {
			return nil
		}
		offset += uint64(object.Size)
		total += uint64(object.Size)
		sequence++
	}
	// A capture may stop before main delivers the first byte. Preserve
	// verified secondary tracks without inventing an empty primary.
	if len(tracks) > domain.MaxStreamTracks || (len(tracks) > 1 && kind != domain.UnitBytes) {
		return nil
	}
	if total > 0 && len(tracks) > 0 {
		copy.OriginalKind, copy.OriginalSize, copy.OriginalTracks = kind, total, tracks
	}
	return nil
}

// VisitOriginal streams one native track. Multiple tracks must be requested
// separately through VisitOriginalTracks.
func (s *RestoreCopyStore) VisitOriginal(ctx context.Context, recordingID string, visit func([]byte) error) error {
	if visit == nil {
		return ErrInvalid
	}
	copy, err := s.Get(ctx, recordingID)
	if err != nil {
		return err
	}
	if copy.OriginalSize == 0 || len(copy.OriginalTracks) != 1 {
		return ErrInvalid
	}
	return s.visitOriginal(ctx, recordingID, copy, func(_ string, data []byte) error { return visit(data) })
}

// VisitOriginalTracks streams verified native units in track ID and byte
// offset order. Each unit is verified in memory before publication.
func (s *RestoreCopyStore) VisitOriginalTracks(ctx context.Context, recordingID string, visit func(trackID string, data []byte) error) error {
	if visit == nil {
		return ErrInvalid
	}
	copy, err := s.Get(ctx, recordingID)
	if err != nil {
		return err
	}
	return s.visitOriginal(ctx, recordingID, copy, visit)
}

func (s *RestoreCopyStore) visitOriginal(ctx context.Context, recordingID string, copy RestoreCopy, visit func(string, []byte) error) error {
	if copy.OriginalSize == 0 || copy.OriginalKind == domain.UnitSegment || len(copy.OriginalTracks) == 0 {
		return ErrInvalid
	}
	sort.Slice(copy.Objects, func(i, j int) bool {
		if copy.Objects[i].Coordinate.TrackID != copy.Objects[j].Coordinate.TrackID {
			return copy.Objects[i].Coordinate.TrackID < copy.Objects[j].Coordinate.TrackID
		}
		return copy.Objects[i].Coordinate.StreamOffset < copy.Objects[j].Coordinate.StreamOffset
	})
	var buffer []byte
	for _, object := range copy.Objects {
		if err := ctx.Err(); err != nil {
			return err
		}
		file, err := s.openVerifiedFile(filepath.Join(s.publishedPath(recordingID), "content", filepath.FromSlash(object.Path)), object.Size, "")
		if err != nil {
			return err
		}
		if int64(cap(buffer)) < object.Size {
			buffer = make([]byte, object.Size)
		}
		buffer = buffer[:object.Size]
		_, readErr := io.ReadFull(file, buffer)
		closeErr := file.Close()
		if readErr != nil || closeErr != nil {
			return ErrObjectUnavailable
		}
		digest := sha256.Sum256(buffer)
		if "sha256:"+hex.EncodeToString(digest[:]) != object.SHA256 {
			return ErrInvalid
		}
		if err := visit(object.Coordinate.TrackID, buffer); err != nil {
			return err
		}
	}
	return nil
}
