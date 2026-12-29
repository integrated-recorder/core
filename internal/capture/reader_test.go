package capture

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"testing"
	"testing/iotest"

	"github.com/integrated-recorder/core/internal/domain"
)

func TestGenericReaderRetainsArbitraryBytesAndPacketBoundaries(t *testing.T) {
	var wire []byte
	for _, n := range []int{0, 1, 65535, 2, 32767, 300, 0} {
		wire = binary.BigEndian.AppendUint16(wire, uint16(n))
		wire = append(wire, bytes.Repeat([]byte{byte(n)}, n)...)
	}
	for _, kind := range []domain.UnitKind{domain.UnitBytes, domain.UnitPackets} {
		for _, split := range []func(io.Reader) io.Reader{iotest.OneByteReader, iotest.HalfReader, iotest.DataErrReader} {
			reader, limit, err := Open(split(bytes.NewReader(wire)), kind, 65537)
			if err != nil || limit != 65537 {
				t.Fatalf("limit=%d err=%v", limit, err)
			}
			var stored []byte
			dst := make([]byte, limit)
			for {
				frame, err := reader.Next(dst)
				if frame.Duration != 0 || frame.Discontinuity || (err == nil && frame.Size == 0) {
					t.Fatal("fabricated timing or no progress")
				}
				if kind == domain.UnitPackets {
					for i := 0; i < frame.Size; {
						if frame.Size-i < 2 {
							t.Fatal("split length")
						}
						i += int(binary.BigEndian.Uint16(dst[i:])) + 2
						if i > frame.Size {
							t.Fatal("split packet")
						}
					}
				}
				stored = append(stored, dst[:frame.Size]...)
				if err == io.EOF {
					break
				}
				if err != nil {
					t.Fatal(err)
				}
			}
			if !bytes.Equal(stored, wire) {
				t.Fatal("framing or payload changed")
			}
		}
	}
}

func TestCaptureRequiresBoundedCompleteUnits(t *testing.T) {
	for _, tc := range []struct {
		wire []byte
		want int
		err  error
	}{
		{[]byte{0, 0, 0}, 2, io.ErrUnexpectedEOF},
		{[]byte{0, 0, 0, 2, 1}, 2, io.ErrUnexpectedEOF},
		{[]byte{0, 8, 1, 2, 3, 4, 5, 6, 7, 8}, 0, io.ErrShortBuffer},
	} {
		r, _, err := Open(bytes.NewReader(tc.wire), domain.UnitPackets, 8)
		if err != nil {
			t.Fatal(err)
		}
		var buf [8]byte
		f, err := r.Next(buf[:])
		if f.Size != tc.want || !errors.Is(err, tc.err) {
			t.Errorf("got %d, %v", f.Size, err)
		}
	}
	broken := errors.New("producer error")
	r, limit, err := Open(io.MultiReader(bytes.NewReader([]byte{1, 2, 3}), iotest.ErrReader(broken)), domain.UnitBytes, 1<<36)
	if err != nil || limit != 1<<20 {
		t.Fatalf("unbounded workspace size=%d err=%v", limit, err)
	}
	buf := make([]byte, limit)
	f, err := r.Next(buf)
	if !errors.Is(err, broken) || f.Size != 3 || !bytes.Equal(buf[:f.Size], []byte{1, 2, 3}) {
		t.Fatal("lost complete prefix on terminal error")
	}
	for _, kind := range []domain.UnitKind{"invalid", domain.UnitSegment} {
		if _, _, err := Open(bytes.NewReader(nil), kind, 1); err == nil {
			t.Fatalf("unexpected framing %q", kind)
		}
	}
}
