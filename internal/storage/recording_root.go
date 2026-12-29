package storage

import (
	"encoding/json"

	"github.com/integrated-recorder/core/internal/domain"
)

// Stream recordings use the same v2 shards and commit protocol as HLS, but
// require a reader that understands their unit boundaries. A v2 HLS reader
// ignores unknown JSON fields and requires sharded_archive. Give streams
// their own mandatory summary so an older recovery pass cannot mistake one
// for a segment recording and rewrite its root without the stream identity.
// This distinction belongs to recording.json, not public API/IPC projections.
type recordingRoot struct {
	*domain.Recording
	StreamArchive *domain.ShardedArchiveSummary `json:"stream_archive,omitempty"`
}

func marshalRecordingRoot(r *domain.Recording) ([]byte, error) {
	if r.UnitKind == domain.UnitSegment {
		return json.MarshalIndent(r, "", "  ")
	}
	if !r.UnitKind.Valid() || r.FormatVersion != ShardedArchiveFormatVersion || r.ShardedArchive == nil {
		return nil, ErrShardedArchiveInvalid
	}
	header := *r
	header.ShardedArchive = nil
	return json.MarshalIndent(recordingRoot{Recording: &header, StreamArchive: r.ShardedArchive}, "", "  ")
}

func unmarshalRecordingRoot(data []byte, r *domain.Recording) error {
	doc := recordingRoot{Recording: r}
	if err := json.Unmarshal(data, &doc); err != nil {
		return err
	}
	if r.UnitKind == domain.UnitSegment {
		if doc.StreamArchive != nil {
			return ErrShardedArchiveInvalid
		}
		return nil
	}
	if !r.UnitKind.Valid() || r.FormatVersion != ShardedArchiveFormatVersion ||
		r.ShardedArchive != nil || doc.StreamArchive == nil {
		return ErrShardedArchiveInvalid
	}
	r.ShardedArchive = doc.StreamArchive
	return nil
}
