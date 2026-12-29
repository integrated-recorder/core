package domain

import "regexp"

// Stream track labels are public identifiers, never URL fragments or paths.
const MaxStreamTracks = 8

var streamTrackID = regexp.MustCompile(`^[a-z][a-z0-9_-]{0,31}$`)

func ValidStreamTrackID(id string) bool { return streamTrackID.MatchString(id) }

// UnitKind describes how original data is delimited. It is independent of
// the adapter, container and codec. The zero value preserves object archives
// and their serialized identities, including existing HLS segments and maps.
type UnitKind string

// MaxStreamUnitBytes is the maximum verifiable continuous unit. Original
// downloads and bounded ingest never need to materialize an entire stream.
const MaxStreamUnitBytes = 8 << 20

const (
	UnitSegment UnitKind = ""
	UnitBytes   UnitKind = "byte_extent"
	UnitPackets UnitKind = "packet_batch"
	UnitMPEGTS  UnitKind = "mpegts_extent"
)

func (k UnitKind) Valid() bool {
	return k == UnitSegment || k == UnitBytes || k == UnitPackets || k == UnitMPEGTS
}

// HLSPlayable indicates a timed projection is available, not codec support.
func (k UnitKind) HLSPlayable() bool {
	return k == UnitSegment || k == UnitMPEGTS
}
