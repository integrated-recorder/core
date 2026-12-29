package mpegts

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
)

func withCRC(b []byte) []byte {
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
	return binary.BigEndian.AppendUint32(b, crc)
}

func psiPacket(pid uint16, cc byte, section []byte) []byte {
	p := bytes.Repeat([]byte{0xff}, 188)
	p[0], p[1], p[2], p[3], p[4] = 0x47, 0x40|byte(pid>>8), byte(pid), 0x10|cc&15, 0
	copy(p[5:], section)
	return p
}
func tables(cc byte) []byte {
	pat := withCRC([]byte{0, 0xb0, 13, 0, 1, 0xc1, 0, 0, 0, 1, 0xe1, 0})
	pmt := withCRC([]byte{2, 0xb0, 23, 0, 1, 0xc1, 0, 0, 0xe1, 1, 0xf0, 0, 0x1b, 0xe1, 1, 0xf0, 0, 0x0f, 0xe1, 2, 0xf0, 0})
	return append(psiPacket(0, cc, pat), psiPacket(0x100, cc, pmt)...)
}
func clockPacket(tick uint64, cc byte, disc bool) []byte {
	p := bytes.Repeat([]byte{0xff}, 188)
	p[0], p[1], p[2], p[3], p[4], p[5] = 0x47, 1, 1, 0x30|cc&15, 7, 0x10
	if disc {
		p[5] |= 0x80
	}
	p[6], p[7], p[8], p[9], p[10], p[11] = byte(tick>>25), byte(tick>>17), byte(tick>>9), byte(tick>>1), byte(tick<<7)|0x7e, 0
	return p
}

type fragments struct {
	r io.Reader
	n int
}

func (f fragments) Read(b []byte) (int, error) {
	if len(b) > f.n {
		b = b[:f.n]
	}
	return f.r.Read(b)
}
func collect(r io.Reader, limit int) ([]byte, []float64, error) {
	br := bufio.NewReaderSize(r, 64<<10)
	dst := make([]byte, limit)
	var data []byte
	var durations []float64
	for {
		n, d, _, err := ReadExtent(br, dst)
		if n > 0 {
			data = append(data, dst[:n]...)
			durations = append(durations, d)
		}
		if err != nil {
			return data, durations, err
		}
		if n == 0 {
			return data, durations, errors.New("empty successful extent")
		}
	}
}
func TestReadExtents(t *testing.T) {
	var input []byte
	input = append(input, tables(0)...)
	input = append(input, clockPacket(clockMask-89999, 0, false)...)
	input = append(input, clockPacket(0, 1, false)...)
	input = append(input, clockPacket(90000, 2, false)...)
	input = append(input, tables(1)...)
	input = append(input, clockPacket(180000, 3, false)...)
	input = append(input, clockPacket(270000, 4, false)...)
	got, durations, err := collect(fragments{bytes.NewReader(input), 7}, 4096)
	if err != io.EOF {
		t.Fatal(err)
	}
	if !bytes.Equal(got, input) {
		t.Fatal("bytes changed")
	}
	if len(durations) != 2 || durations[0] != 3 || durations[1] != 1 {
		t.Fatalf("durations %v", durations)
	}
}
func TestErrors(t *testing.T) {
	valid := append(tables(0), clockPacket(0, 0, false)...)
	valid = append(valid, clockPacket(90000, 1, false)...)
	badSync := append([]byte(nil), valid...)
	badSync[0] = 0
	badCRC := append([]byte(nil), valid...)
	badCRC[15] ^= 1
	cases := []struct {
		name string
		data []byte
		max  int
		want error
	}{
		{"empty", nil, 4096, io.EOF},
		{"sync", badSync, 4096, ErrSync},
		{"crc", badCRC, 4096, ErrTables},
		{"no tables", clockPacket(0, 0, false), 4096, ErrTables},
		{"no clock", tables(0), 4096, ErrClock},
		{"limit", valid, 3 * 188, ErrLimit},
		{"truncated", append(append([]byte(nil), valid...), 1, 2), 4096, ErrTruncated},
		{"backwards", append(append([]byte(nil), valid...), clockPacket(20, 2, false)...), 4096, ErrClock},
		{"reset", append(append([]byte(nil), valid...), clockPacket(20, 2, true)...), 4096, ErrClock},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, _, err := collect(bytes.NewReader(tc.data), tc.max)
			if !errors.Is(err, tc.want) {
				t.Fatalf("got %v want %v", err, tc.want)
			}
			if tc.want == ErrTruncated && !bytes.Equal(got, valid) {
				t.Fatal("lost valid prefix")
			}
		})
	}
}

func TestCorruptPacketPreservesOnlyMeasuredPrefix(t *testing.T) {
	prefix := append(tables(0), clockPacket(0, 0, false)...)
	prefix = append(prefix, clockPacket(90000, 1, false)...)
	invalidTable := tables(1)
	invalidTable[12] ^= 1
	for _, tc := range []struct {
		suffix []byte
		limit  int
		want   error
	}{
		{make([]byte, 188), 4096, ErrSync},
		{invalidTable, 4096, ErrTables},
		{clockPacket(5, 2, false), 4096, ErrClock},
		{clockPacket(180000, 2, false), len(prefix), ErrLimit},
	} {
		got, d, err := collect(io.MultiReader(bytes.NewReader(prefix), bytes.NewReader(tc.suffix)), tc.limit)
		if !errors.Is(err, tc.want) || !bytes.Equal(got, prefix) || len(d) != 1 || d[0] != 1 {
			t.Fatalf("prefix=%d duration=%v error=%v, want %d and %v", len(got), d, err, len(prefix), tc.want)
		}
	}
}

type failureReader struct {
	r   *bytes.Reader
	err error
}

func (f *failureReader) Read(b []byte) (int, error) {
	if f.r.Len() == 0 {
		return 0, f.err
	}
	return f.r.Read(b)
}
func TestInterruption(t *testing.T) {
	data := append(tables(0), clockPacket(0, 0, true)...)
	data = append(data, clockPacket(90000, 1, false)...)
	stop := errors.New("interrupted")
	br := bufio.NewReaderSize(&failureReader{bytes.NewReader(data), stop}, 64<<10)
	dst := make([]byte, 4096)
	n, d, disc, err := ReadExtent(br, dst)
	if !errors.Is(err, stop) || !disc || d != 1 || !bytes.Equal(dst[:n], data) {
		t.Fatalf("n=%d duration=%v discontinuity=%v err=%v", n, d, disc, err)
	}
}
func TestTrailingTablesStayWithFinalExtent(t *testing.T) {
	data := append(tables(0), clockPacket(0, 0, false)...)
	data = append(data, clockPacket(180000, 1, false)...)
	data = append(data, tables(1)...)
	got, ds, err := collect(bytes.NewReader(data), 4096)
	if err != io.EOF || !bytes.Equal(got, data) || len(ds) != 1 || ds[0] != 2 {
		t.Fatalf("length %d durations %v error %v", len(got), ds, err)
	}
}
func TestLeadingSDT(t *testing.T) {
	sdt := bytes.Repeat([]byte{0xff}, 188)
	sdt[0], sdt[1], sdt[2], sdt[3] = 0x47, 0x40, 0x11, 0x10
	data := append(sdt, tables(0)...)
	data = append(data, clockPacket(0, 0, false)...)
	data = append(data, clockPacket(90000, 1, false)...)
	got, _, err := collect(bytes.NewReader(data), 4096)
	if err != io.EOF || !bytes.Equal(got, data) {
		t.Fatalf("lost prefix: %v", err)
	}
}
func TestShortPointerSection(t *testing.T) {
	s := section{buf: []byte{0, 0xb0, 1}, seen: true, cc: 0}
	err := s.feed([]byte{1, 0, 0xff}, true, 1, func([]byte) error { t.Fatal("accepted short section"); return nil })
	if !errors.Is(err, ErrTables) {
		t.Fatal(err)
	}
}

// Run with IR_MPEGTS_FFMPEG_TEST=1 on systems with ffmpeg and libx264.
func TestFFmpeg(t *testing.T) {
	if os.Getenv("IR_MPEGTS_FFMPEG_TEST") != "1" {
		t.Skip("optional ffmpeg integration")
	}
	ffmpeg, err := exec.LookPath("ffmpeg")
	if err != nil {
		t.Fatal(err)
	}
	for _, duration := range []string{"0.5", "1.95", "2.1", "4.1", "7.3"} {
		t.Run(duration, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "sample.ts")
			cmd := exec.Command(ffmpeg, "-hide_banner", "-loglevel", "error", "-f", "lavfi", "-i", "testsrc2=size=320x180:rate=30", "-f", "lavfi", "-i", "sine=frequency=440:sample_rate=48000", "-t", duration, "-c:v", "libx264", "-preset", "ultrafast", "-c:a", "aac", "-f", "mpegts", path)
			if out, err := cmd.CombinedOutput(); err != nil {
				t.Fatalf("%v: %s", err, out)
			}
			input, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			got, ds, err := collect(bytes.NewReader(input), 8<<20)
			if err != io.EOF || !bytes.Equal(got, input) || len(ds) == 0 {
				t.Fatalf("bytes %d/%d durations %v error %v", len(got), len(input), ds, err)
			}
			t.Logf("durations %v", ds)
		})
	}
}

func TestBoundaryLeavesNextExtent(t *testing.T) {
	first := append(tables(0), clockPacket(0, 0, false)...)
	first = append(first, clockPacket(180000, 1, false)...)
	second := append(tables(1), clockPacket(189000, 2, false)...)
	second = append(second, clockPacket(198000, 3, false)...)
	br := bufio.NewReaderSize(bytes.NewReader(append(append([]byte(nil), first...), second...)), 64<<10)
	dst := make([]byte, 4096)
	n, d, _, err := ReadExtent(br, dst)
	if err != nil || n != len(first) || d != 2.1 || !bytes.Equal(dst[:n], first) {
		t.Fatalf("first n=%d d=%v err=%v", n, d, err)
	}
	next, _ := br.Peek(188)
	if !bytes.Equal(next, second[:188]) {
		t.Fatal("consumed next PAT")
	}
	n, _, _, err = ReadExtent(br, dst)
	if err != io.EOF || !bytes.Equal(dst[:n], second) {
		t.Fatalf("second n=%d err=%v", n, err)
	}
}
func TestInterruptionDuringBoundaryProbe(t *testing.T) {
	data := append(tables(0), clockPacket(0, 0, false)...)
	data = append(data, clockPacket(180000, 1, false)...)
	data = append(data, tables(1)...)
	stop := errors.New("closed")
	br := bufio.NewReaderSize(&failureReader{bytes.NewReader(data), stop}, 64<<10)
	dst := make([]byte, 4096)
	n, d, _, err := ReadExtent(br, dst)
	if !errors.Is(err, stop) || d != 2 || !bytes.Equal(dst[:n], data) {
		t.Fatalf("n=%d d=%v err=%v", n, d, err)
	}
}
func TestBoundaryClockReset(t *testing.T) {
	data := append(tables(0), clockPacket(900000, 0, false)...)
	data = append(data, clockPacket(1080000, 1, false)...)
	data = append(data, tables(1)...)
	data = append(data, clockPacket(0, 2, false)...)
	data = append(data, clockPacket(9000, 3, false)...)
	_, _, err := collect(bytes.NewReader(data), 4096)
	if !errors.Is(err, ErrClock) {
		t.Fatal(err)
	}
}

func TestBoundaryWithDelayedPMT(t *testing.T) {
	first := append(tables(0), clockPacket(0, 0, false)...)
	first = append(first, clockPacket(180000, 1, false)...)
	repeated := tables(1)
	first = append(first, repeated[:188]...)
	first = append(first, clockPacket(189000, 2, false)...)
	first = append(first, repeated[188:]...)
	first = append(first, clockPacket(198000, 3, false)...)
	second := append(tables(2), clockPacket(207000, 4, false)...)
	second = append(second, clockPacket(216000, 5, false)...)
	br := bufio.NewReaderSize(bytes.NewReader(append(append([]byte(nil), first...), second...)), 64<<10)
	dst := make([]byte, 8192)
	n, d, _, err := ReadExtent(br, dst)
	if err != nil || n != len(first) || d != 2.3 || !bytes.Equal(dst[:n], first) {
		t.Fatalf("first n=%d duration=%v err=%v", n, d, err)
	}
	n, _, _, err = ReadExtent(br, dst)
	if err != io.EOF || !bytes.Equal(dst[:n], second) {
		t.Fatalf("second n=%d err=%v", n, err)
	}
}

func TestBoundaryProbeFullContinuesCurrentExtent(t *testing.T) {
	first := append(tables(0), clockPacket(0, 0, false)...)
	first = append(first, clockPacket(180000, 1, false)...)
	repeated := tables(1)
	first = append(first, repeated[:188]...)
	null := bytes.Repeat([]byte{0xff}, 188)
	null[0], null[1], null[2], null[3] = 0x47, 0x1f, 0xff, 0x10
	for i := 0; i < 32; i++ {
		first = append(first, null...)
	}
	first = append(first, repeated[188:]...)
	first = append(first, clockPacket(189000, 2, false)...)
	second := append(tables(2), clockPacket(198000, 3, false)...)
	second = append(second, clockPacket(207000, 4, false)...)
	br := bufio.NewReaderSize(bytes.NewReader(append(append([]byte(nil), first...), second...)), 4096)
	dst := make([]byte, 16384)
	n, _, _, err := ReadExtent(br, dst)
	if err != nil || n != len(first) || !bytes.Equal(dst[:n], first) {
		t.Fatalf("first n=%d want=%d err=%v", n, len(first), err)
	}
	n, _, _, err = ReadExtent(br, dst)
	if err != io.EOF || !bytes.Equal(dst[:n], second) {
		t.Fatalf("second n=%d err=%v", n, err)
	}
}

func TestBoundaryProbeDoesNotHideCorruption(t *testing.T) {
	data := append(tables(0), clockPacket(0, 0, false)...)
	data = append(data, clockPacket(180000, 1, false)...)
	repeated := tables(1)
	data = append(data, repeated[:188]...)
	data = append(data, clockPacket(189000, 2, false)...)
	bad := append([]byte(nil), repeated[188:]...)
	bad[15] ^= 1
	data = append(data, bad...)
	dst := make([]byte, 8192)
	n, _, _, err := ReadExtent(bufio.NewReaderSize(bytes.NewReader(data), 4096), dst)
	if !errors.Is(err, ErrTables) || n == 0 || !bytes.Equal(dst[:n], data[:n]) {
		t.Fatalf("prefix=%d err=%v", n, err)
	}
}

func TestMultiplePATBeforePMT(t *testing.T) {
	first := append(tables(0), clockPacket(0, 0, false)...)
	first = append(first, clockPacket(180000, 1, false)...)
	first = append(first, tables(1)[:188]...)
	first = append(first, clockPacket(189000, 2, false)...)
	first = append(first, tables(2)[:188]...)
	first = append(first, tables(1)[188:]...)
	first = append(first, clockPacket(198000, 3, false)...)
	second := append(tables(3)[:188], tables(2)[188:]...)
	second = append(second, clockPacket(207000, 4, false)...)
	second = append(second, clockPacket(216000, 5, false)...)
	got, ds, err := collect(bytes.NewReader(append(append([]byte(nil), first...), second...)), 8192)
	if err != io.EOF || len(ds) != 2 || !bytes.Equal(got, append(first, second...)) {
		t.Fatalf("durations=%v bytes=%d err=%v", ds, len(got), err)
	}
}

func TestAnnouncedBoundaryDiscontinuity(t *testing.T) {
	first := append(tables(0), clockPacket(900000, 0, false)...)
	first = append(first, clockPacket(1080000, 1, false)...)
	second := append(tables(1), clockPacket(0, 2, true)...)
	second = append(second, clockPacket(9000, 3, false)...)
	br := bufio.NewReaderSize(bytes.NewReader(append(append([]byte(nil), first...), second...)), 64<<10)
	dst := make([]byte, 8192)
	n, d, disc, err := ReadExtent(br, dst)
	if err != nil || disc || d != 2 || !bytes.Equal(dst[:n], first) {
		t.Fatalf("first n=%d duration=%v discontinuity=%v err=%v", n, d, disc, err)
	}
	n, d, disc, err = ReadExtent(br, dst)
	if err != io.EOF || !disc || d != 0.1 || !bytes.Equal(dst[:n], second) {
		t.Fatalf("second n=%d duration=%v discontinuity=%v err=%v", n, d, disc, err)
	}
}
