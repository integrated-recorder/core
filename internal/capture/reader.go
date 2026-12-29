// Package capture delimits continuous input for canonical storage. It knows
// nothing about URL schemes, adapter identity, playback, or persistence.
package capture

import (
	"bufio"
	"encoding/binary"
	"errors"
	"io"
	"time"

	"github.com/integrated-recorder/core/internal/domain"
	"github.com/integrated-recorder/core/internal/mpegts"
)

// Frame describes a prefix written into the caller's reserved memory.
// Duration is measured media time, never processing or wall-clock time.
type Frame struct {
	Size          int
	Duration      float64
	Discontinuity bool
}

// Reader is the boundary between a producer and the canonical writer. A
// producer may emit a last complete unit together with EOF or an input error.
// The destination is valid only during Next and must not be retained.
type Reader interface {
	Next(dst []byte) (Frame, error)
}

type input struct {
	r    *bufio.Reader
	kind domain.UnitKind
}

// ReadAhead is also the maximum distance a stream transport may have read
// past a committed capture boundary. A successor can replay that prefix.
const ReadAhead = 64 << 10

// Remaining returns the original input *including* any unread packet header
// or TS lookahead. Only the current reader's owner may call it, between Next
// calls. Once it consumes from Remaining it must never call Next again.
func Remaining(reader Reader) (io.Reader, bool) {
	input, ok := reader.(*input)
	if !ok || input.r.Size() > ReadAhead {
		return nil, false
	}
	return input.r, true
}

// Open accepts byte readers, including pipes and packet-preserving bridges.
// The returned size is an upper bound on one atomic persistence job.
func Open(r io.Reader, kind domain.UnitKind, limit int64) (Reader, int64, error) {
	if r == nil || limit <= 0 {
		return nil, 0, errors.New("invalid capture input")
	}
	switch kind {
	case domain.UnitBytes:
		limit = min(limit, 1<<20)
	case domain.UnitPackets:
		limit = min(limit, 256<<10)
	case domain.UnitMPEGTS:
		limit = min(limit, domain.MaxStreamUnitBytes)
	default:
		return nil, 0, errors.New("unsupported capture framing")
	}
	return &input{r: bufio.NewReaderSize(r, ReadAhead), kind: kind}, limit, nil
}

func (s *input) Next(dst []byte) (Frame, error) {
	if len(dst) == 0 {
		return Frame{}, io.ErrShortBuffer
	}
	if s.kind == domain.UnitMPEGTS {
		n, d, disc, err := mpegts.ReadExtent(s.r, dst)
		return Frame{Size: n, Duration: d, Discontinuity: disc}, err
	}
	var f Frame
	// Low-rate producers should checkpoint even when the buffer is not
	// full. This is not a duration or a promise of a seekable boundary.
	until := time.Now().Add(2 * time.Second)
	for f.Size < len(dst) {
		remaining := dst[f.Size:]
		if s.kind == domain.UnitPackets {
			// RFC 4571 framing. Peek before consuming a length so a whole
			// packet moves to the next batch if necessary. The original two
			// octets, null packets and any RTP/RTCP metadata remain intact.
			prefix, err := s.r.Peek(2)
			if err != nil {
				if err == io.EOF && len(prefix) > 0 {
					err = io.ErrUnexpectedEOF
				}
				return f, err
			}
			size := int(binary.BigEndian.Uint16(prefix)) + 2
			if size > len(remaining) {
				if f.Size == 0 {
					return f, io.ErrShortBuffer
				}
				break
			}
			if _, err := io.ReadFull(s.r, remaining[:size]); err != nil {
				// The incomplete frame never enters the canonical archive.
				return f, err
			}
			f.Size += size
		} else {
			n, err := s.r.Read(remaining)
			f.Size += n
			if err != nil {
				return f, err
			}
			if n == 0 {
				return f, io.ErrNoProgress
			}
		}
		if time.Now().After(until) {
			break
		}
	}
	return f, nil
}
