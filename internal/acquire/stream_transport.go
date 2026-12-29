package acquire

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"time"

	"github.com/integrated-recorder/core/internal/capture"
)

// Only the first Engine retains the connected producer. Successive Engines
// take the same local reader endpoint, never a chain of relays. Framing and
// admission run in the new Engine. The producer sees no second Open or GET.
// Use explicit EOF, so a broken local pipe cannot certify complete media.
var errStreamTransport = errors.New("stream continuation unavailable")

const (
	streamData = iota
	streamEOF
	streamFailure
)

type streamReceiver struct {
	conn   *net.UnixConn
	offset uint64
}

func (r *streamReceiver) Read(dst []byte) (int, error) {
	if len(dst) == 0 {
		return 0, nil
	}
	size := min(len(dst), capture.ReadAhead)
	var request [12]byte
	binary.BigEndian.PutUint64(request[:8], r.offset)
	binary.BigEndian.PutUint32(request[8:], uint32(size))
	if _, err := r.conn.Write(request[:]); err != nil {
		return 0, errStreamTransport
	}
	var header [5]byte
	if _, err := io.ReadFull(r.conn, header[:]); err != nil {
		return 0, errStreamTransport
	}
	n := int(binary.BigEndian.Uint32(header[1:]))
	if n < 0 || n > size || header[0] > streamFailure || n == 0 && header[0] == streamData {
		return 0, errStreamTransport
	}
	if _, err := io.ReadFull(r.conn, dst[:n]); err != nil {
		return 0, errStreamTransport
	}
	r.offset += uint64(n)
	switch header[0] {
	case streamEOF:
		return n, io.EOF
	case streamFailure:
		return n, errStreamTransport
	default:
		return n, nil
	}
}

// Each consumer pulls only under its existing ingest reservation. Remember
// at most one capture buffer, even across many moves. At a new boundary the
// old consumer may have peeked past a packet or a random access point.
func serveStreamInput(ctx context.Context, cancelInput context.CancelFunc, conn *net.UnixConn, input io.Reader, end uint64) {
	defer conn.Close()
	done := make(chan struct{})
	defer close(done)
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stop()
	requests := make(chan [12]byte)
	go func() {
		defer close(requests)
		defer cancelInput()
		for {
			var request [12]byte
			if _, err := io.ReadFull(conn, request[:]); err != nil {
				return
			}
			select {
			case requests <- request:
			case <-done:
				return
			}
		}
	}()
	var result byte
	buffer := make([]byte, capture.ReadAhead)
	// Circular replay window. Appending a small packet should only copy the
	// packet, not shift the preceding 64 KiB of input on every read.
	tail := make([]byte, capture.ReadAhead)
	filled := 0
	for req := range requests {
		pos, size := binary.BigEndian.Uint64(req[:8]), int(binary.BigEndian.Uint32(req[8:]))
		if size <= 0 || size > len(buffer) || pos > end || end-pos > uint64(filled) {
			return
		}
		var data []byte
		if pos < end {
			n := min(int(end-pos), size)
			data = buffer[:n]
			start := int(pos % uint64(len(tail)))
			first := copy(data, tail[start:])
			copy(data[first:], tail)
		} else if result == streamData {
			n, err := input.Read(buffer[:size])
			if n < 0 || n > size {
				return
			}
			switch {
			case err == io.EOF:
				result = streamEOF
			case err != nil || n == 0:
				result = streamFailure
			}
			data = buffer[:n]
			start := int(end % uint64(len(tail)))
			first := copy(tail[start:], data)
			copy(tail, data[first:])
			filled = min(len(tail), filled+n)
			end += uint64(n)
		}
		var header [5]byte
		if pos+uint64(len(data)) == end {
			header[0] = result
		}
		binary.BigEndian.PutUint32(header[1:], uint32(len(data)))
		if _, err := conn.Write(header[:]); err != nil {
			return
		}
		if len(data) > 0 {
			if _, err := conn.Write(data); err != nil {
				return
			}
		}
	}
}

// Stop only the write direction to interrupt a blocked upstream read. Keep
// the read direction alive long enough for the producer to flush its prefix.
func interruptStreamRead(conn *net.UnixConn) {
	_ = conn.CloseWrite()
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
}
