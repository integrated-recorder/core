package storage

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"

	"github.com/integrated-recorder/core/internal/domain"
)

// VisitOriginal reassembles the selected, contiguous bytes of a terminal
// stream in append order. No unverified unit reaches the consumer. The slice
// is borrowed only for the duration of visit; memory is independent of length.
func (s *Store) VisitOriginal(ctx context.Context, header *domain.Recording, trackID string, visit func([]byte) error) error {
	if visit == nil || header == nil || !header.UnitKind.Valid() || header.UnitKind == domain.UnitSegment ||
		header.FormatVersion != ShardedArchiveFormatVersion || header.ShardedArchive == nil ||
		(header.State != domain.StateCompleted && header.State != domain.StateStopped && header.State != domain.StateInterrupted) {
		return ErrShardedArchiveInvalid
	}
	track := header.Tracks[trackID]
	if track == nil || track.MediaCount == 0 || track.MediaCount != track.MediaHighWater || track.InitCount != 0 || track.PayloadBytes == 0 {
		return ErrShardedArchiveInvalid
	}
	var buf []byte
	var offset, count uint64
	err := s.IterateShardedMedia(ctx, header.ID, trackID, func(record V2MediaRecord) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		unit := record.Segment
		if validateV2Record(header, record) != nil || unit.Sequence != count+1 || unit.StreamOffset != offset || count >= track.MediaCount || uint64(unit.PayloadSize) > track.PayloadBytes-offset {
			return ErrShardedArchiveInvalid
		}
		offset += uint64(unit.PayloadSize)
		count++
		if (count == track.MediaCount) != (offset == track.PayloadBytes) {
			return ErrShardedArchiveInvalid
		}
		info, err := s.StatPayload(header.ID, unit.StoragePath)
		if err != nil || !info.Regular || info.Size != unit.PayloadSize {
			return ErrShardedArchiveConflict
		}
		input, err := s.OpenPayloadRangeReaderContext(ctx, header.ID, unit.StoragePath, 0, unit.PayloadSize)
		if err != nil {
			return err
		}
		if int64(cap(buf)) < unit.PayloadSize {
			buf = make([]byte, unit.PayloadSize)
		}
		buf = buf[:unit.PayloadSize]
		_, readErr := io.ReadFull(input, buf)
		closeErr := input.Close()
		if readErr != nil {
			return readErr
		}
		if closeErr != nil {
			return closeErr
		}
		digest := sha256.Sum256(buf)
		if hex.EncodeToString(digest[:]) != unit.SHA256 {
			return ErrShardedArchiveConflict
		}
		return visit(buf)
	})
	if err != nil {
		return err
	}
	if count != track.MediaCount || offset != track.PayloadBytes {
		return ErrShardedArchiveInvalid
	}
	return nil
}
