// Package mpegts groups a live, single-program MPEG transport stream into
// bounded, byte-preserving extents beginning with program tables.
package mpegts

import (
	"bufio"
	"encoding/binary"
	"errors"
	"io"
)

const packetSize = 188
const clockMask = uint64(1<<33 - 1)

// Allow for the final frame interval before a roughly two second PAT.
const targetTicks = uint64(19 * 90000 / 10)

var (
	ErrLimit     = errors.New("mpegts: extent exceeds byte limit")
	ErrSync      = errors.New("mpegts: invalid packet sync")
	ErrPacket    = errors.New("mpegts: invalid transport packet")
	ErrTables    = errors.New("mpegts: missing or invalid program tables")
	ErrClock     = errors.New("mpegts: missing or invalid PCR clock")
	ErrTruncated = errors.New("mpegts: truncated packet")
)

// ReadExtent fills dst with a playable extent. The caller must retain the
// same buffered reader for subsequent calls. A nil error indicates another
// extent may follow. A terminal error can accompany a valid final prefix.
// EOF means clean termination. Partial packets are never returned.
//
// Duration uses the first PCR and, when available, the first PCR of the next
// extent. Otherwise it uses the last observed PCR in this extent. The
// resulting duration excludes any unmeasured tail. Extents do not promise
// independently decodable video. Discontinuity indicates an announced clock
// reset at the beginning of the extent.
func ReadExtent(r *bufio.Reader, dst []byte) (n int, duration float64, discontinuity bool, err error) {
	if len(dst) < packetSize {
		return 0, 0, false, ErrLimit
	}
	s := reader{pmt: 0xffff, pcr: 0xffff}
	var terminal error
	// A corrupt packet can partially update the PSI parser before failing.
	// Remember the last verifiable prefix without copying the media or
	// treating the failed packet (or an unfinished section) as committed.
	var prefix int
	var ticks uint64
	var disc bool
	finish := func(cause error) (int, float64, bool, error) {
		if n > prefix {
			cause = errors.Join(s.valid(), nonEOF(cause))
		}
		return prefix, float64(ticks) / 90000, disc, cause
	}
	for {
		p, e := r.Peek(packetSize)
		if e != nil {
			if terminal == nil {
				terminal = e
			}
			if len(p) != 0 {
				terminal = errors.Join(ErrTruncated, nonEOF(terminal))
			}
			return finish(terminal)
		}
		// Peek at the next PAT before committing to a boundary. This also
		// avoids producing a final extent consisting only of tables.
		if terminal == nil && p[0] == 0x47 && p[1]&0x5f == 0x40 && p[2] == 0 &&
			prefix == n && n > 0 &&
			(s.ticks >= targetTicks || n >= len(dst)/2) {
			next, probeErr := probe(r)
			if probeErr != nil && probeErr != bufio.ErrBufferFull {
				terminal = probeErr
			} else if next != nil {
				d := s.ticks
				if next != nil && next.clock && !next.discontinuity {
					delta := (next.first - s.last) & clockMask
					if delta > 10*90000 {
						return n, float64(s.ticks) / 90000, s.discontinuity, ErrClock
					}
					d += delta
				}
				return n, float64(d) / 90000, s.discontinuity, nil
			}
			// Peek in probe can move the buffered bytes. Refresh the slice.
			p, _ = r.Peek(packetSize)
		}
		if n+packetSize > len(dst) {
			return finish(ErrLimit)
		}
		if e := s.packet(p); e != nil {
			return finish(e)
		}
		copy(dst[n:], p)
		n += packetSize
		if s.valid() == nil {
			prefix, ticks, disc = n, s.ticks, s.discontinuity
		}
		_, _ = r.Discard(packetSize)
		if terminal != nil && r.Buffered() < packetSize {
			left, _ := r.Peek(r.Buffered())
			if len(left) != 0 {
				terminal = errors.Join(ErrTruncated, nonEOF(terminal))
			}
			return finish(terminal)
		}
	}
}

func nonEOF(err error) error {
	if err == io.EOF {
		return nil
	}
	return err
}

// probe checks a prospective boundary without consuming any input.
func probe(r *bufio.Reader) (*reader, error) {
	s := reader{pmt: 0xffff, pcr: 0xffff}
	for size := packetSize; size <= r.Size(); size += packetSize {
		b, err := r.Peek(size)
		if err != nil {
			return nil, err
		}
		if err := s.packet(b[size-packetSize:]); err != nil {
			// This PAT cannot begin an extent. The current parser may
			// already have the PMT needed for intervening media.
			// Continue there so genuine errors are still reported.
			return nil, nil
		}
		if s.tables && s.clock && s.ticks > 0 {
			return &s, nil
		}
	}
	return nil, bufio.ErrBufferFull
}

type reader struct {
	pmt, pcr, program  uint16
	pat, tables, clock bool
	first, last, ticks uint64
	discontinuity      bool
	patPSI, pmtPSI     section
}

func (s *reader) valid() error {
	if !s.tables || len(s.patPSI.buf) != 0 || len(s.pmtPSI.buf) != 0 {
		return ErrTables
	}
	if !s.clock || s.ticks == 0 {
		return ErrClock
	}
	return nil
}

// section assembles PSI sections, including sections split across packets.
type section struct {
	buf  []byte
	cc   byte
	seen bool
}

func (s *section) feed(payload []byte, start bool, cc byte, accept func([]byte) error) error {
	if s.seen && cc != (s.cc+1)&15 {
		return ErrTables
	}
	s.cc, s.seen = cc, true
	if start {
		if len(payload) == 0 || int(payload[0])+1 > len(payload) {
			return ErrTables
		}
		pointer := int(payload[0])
		if len(s.buf) > 0 {
			s.buf = append(s.buf, payload[1:1+pointer]...)
			if len(s.buf) < 3 {
				return ErrTables
			}
			size := 3 + (int(s.buf[1]&15)<<8 | int(s.buf[2]))
			if size < 12 || size > 1024 || len(s.buf) < size {
				return ErrTables
			}
			if err := accept(s.buf[:size]); err != nil {
				return err
			}
		}
		s.buf = nil
		payload = payload[1+pointer:]
	} else if len(s.buf) == 0 {
		return nil
	}
	s.buf = append(s.buf, payload...)
	for len(s.buf) > 0 {
		if s.buf[0] == 0xff {
			s.buf = nil
			return nil
		}
		if len(s.buf) < 3 {
			return nil
		}
		size := 3 + (int(s.buf[1]&15)<<8 | int(s.buf[2]))
		if size < 12 || size > 1024 {
			return ErrTables
		}
		if len(s.buf) < size {
			return nil
		}
		if err := accept(s.buf[:size]); err != nil {
			return err
		}
		s.buf = s.buf[size:]
	}
	return nil
}

func crcOK(b []byte) bool {
	crc := uint32(0xffffffff)
	for _, v := range b {
		crc ^= uint32(v) << 24
		for i := 0; i < 8; i++ {
			if crc&0x80000000 != 0 {
				crc = crc<<1 ^ 0x04c11db7
			} else {
				crc <<= 1
			}
		}
	}
	return crc == 0
}

func (s *reader) parsePAT(b []byte) error {
	if b[0] != 0 || b[1]&0x80 == 0 || b[5]&1 == 0 || b[6] != 0 || b[7] != 0 || !crcOK(b) || (len(b)-12)%4 != 0 {
		return ErrTables
	}
	pid := uint16(0xffff)
	var program uint16
	for i := 8; i < len(b)-4; i += 4 {
		if binary.BigEndian.Uint16(b[i:i+2]) == 0 {
			continue
		}
		if pid != 0xffff {
			return ErrTables
		}
		program = binary.BigEndian.Uint16(b[i : i+2])
		pid = uint16(b[i+2]&31)<<8 | uint16(b[i+3])
	}
	if pid == 0xffff || pid == 0 || pid == 0x1fff {
		return ErrTables
	}
	if s.pmt != 0xffff && s.pmt != pid {
		return ErrTables
	}
	if s.program != 0 && s.program != program {
		return ErrTables
	}
	s.pmt, s.pat, s.program = pid, true, program
	return nil
}

func (s *reader) parsePMT(b []byte) error {
	if len(b) < 16 || b[0] != 2 || b[1]&0x80 == 0 || b[5]&1 == 0 || b[6] != 0 || b[7] != 0 || !crcOK(b) {
		return ErrTables
	}
	if binary.BigEndian.Uint16(b[3:5]) != s.program {
		return ErrTables
	}
	pcr := uint16(b[8]&31)<<8 | uint16(b[9])
	if pcr == 0x1fff || pcr == 0 {
		return ErrTables
	}
	if s.pcr != 0xffff && s.pcr != pcr {
		return ErrTables
	}
	i := 12 + (int(b[10]&15)<<8 | int(b[11]))
	count := 0
	for i < len(b)-4 {
		if i+5 > len(b)-4 {
			return ErrTables
		}
		pid := uint16(b[i+1]&31)<<8 | uint16(b[i+2])
		if pid == 0 || pid == s.pmt || pid == 0x1fff {
			return ErrTables
		}
		count++
		i += 5 + (int(b[i+3]&15)<<8 | int(b[i+4]))
	}
	if i != len(b)-4 || count == 0 {
		return ErrTables
	}
	s.pcr, s.tables = pcr, true
	return nil
}

func (s *reader) packet(p []byte) error {
	if p[0] != 0x47 {
		return ErrSync
	}
	if p[1]&0x80 != 0 || p[3]&0xc0 != 0 {
		return ErrPacket
	}
	pid := uint16(p[1]&31)<<8 | uint16(p[2])
	start := p[1]&0x40 != 0
	af := (p[3] >> 4) & 3
	if af == 0 {
		return ErrPacket
	}
	pos := 4
	var pcr uint64
	var hasPCR, disc bool
	if af&2 != 0 {
		n := int(p[4])
		if 5+n > packetSize || (af == 2 && n != 183) || (af == 3 && n > 182) {
			return ErrPacket
		}
		if n > 0 {
			disc = p[5]&0x80 != 0
			if p[5]&0x10 != 0 {
				if n < 7 || p[10]&0x7e != 0x7e || (uint16(p[10]&1)<<8|uint16(p[11])) >= 300 {
					return ErrClock
				}
				pcr = uint64(p[6])<<25 | uint64(p[7])<<17 | uint64(p[8])<<9 | uint64(p[9])<<1 | uint64(p[10]>>7)
				hasPCR = true
			}
		}
		pos = 5 + n
	}
	if !s.pat && len(s.patPSI.buf) == 0 && ((pid == 0 && (!start || af&1 == 0)) || (pid != 0 && pid != 0x11 && pid != 0x1fff)) {
		return ErrTables
	}
	if pid == 0 && af&1 != 0 {
		if err := s.patPSI.feed(p[pos:], start, p[3]&15, s.parsePAT); err != nil {
			return err
		}
	} else if s.pat && pid == s.pmt && af&1 != 0 {
		if err := s.pmtPSI.feed(p[pos:], start, p[3]&15, s.parsePMT); err != nil {
			return err
		}
	} else if !s.tables && pid != 0x11 && pid != 0x1fff {
		return ErrTables
	}
	if disc && s.tables && pid == s.pcr {
		if s.clock {
			return ErrClock
		}
		s.discontinuity = true
	}
	if hasPCR && s.tables && pid == s.pcr {
		if !s.clock {
			s.first, s.last, s.clock = pcr, pcr, true
			s.discontinuity = s.discontinuity || disc
		} else {
			delta := (pcr - s.last) & clockMask
			// Large jumps and backwards clocks cannot describe a useful extent.
			if delta > 10*90000 {
				return ErrClock
			}
			s.ticks += delta
			s.last = pcr
		}
	}
	return nil
}
