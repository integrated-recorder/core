package acquire

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"io"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/integrated-recorder/core/internal/adapterproto"
	"github.com/integrated-recorder/core/internal/domain"
)

type handoverStreamFixture struct {
	mediaType string
	writers   map[string]*io.PipeWriter
	readers   map[string]*io.PipeReader
	queues    map[string]chan []byte
	opens     atomic.Int32
}

func newHandoverStreamFixture(t *testing.T) *handoverStreamFixture {
	t.Helper()
	f := &handoverStreamFixture{writers: map[string]*io.PipeWriter{}, readers: map[string]*io.PipeReader{}, queues: map[string]chan []byte{}}
	done := make(chan struct{})
	for _, id := range []string{"video"} {
		r, w := io.Pipe()
		f.readers[id], f.writers[id] = r, w
		q := make(chan []byte, 8)
		f.queues[id] = q
		go func() {
			defer w.Close()
			for {
				select {
				case data, ok := <-q:
					if !ok {
						return
					}
					if _, err := w.Write(data); err != nil {
						return
					}
				case <-done:
					return
				}
			}
		}()
	}
	t.Cleanup(func() {
		close(done)
		for id, w := range f.writers {
			_ = w.CloseWithError(context.Canceled)
			_ = f.readers[id].CloseWithError(context.Canceled)
		}
	})
	return f
}
func (f *handoverStreamFixture) Resolve(context.Context, string, json.RawMessage, *adapterproto.ResourceRef) (adapterproto.MediaSource, error) {
	return adapterproto.MediaSource{Type: f.mediaType, StreamRef: "video", SessionRef: "broadcast"}, nil
}
func (f *handoverStreamFixture) Provenance(id string) (adapterproto.AdapterProvenance, error) {
	return adapterproto.AdapterProvenance{ID: id, Version: "1.0.0", ProtocolVersion: 1, Fingerprint: "fixture"}, nil
}
func (f *handoverStreamFixture) Descriptor(id string) (adapterproto.Descriptor, error) {
	return adapterproto.Descriptor{ID: id, Version: "2.0.0", ProtocolVersion: 1, MediaTypes: []string{f.mediaType}}, nil
}
func (f *handoverStreamFixture) OpenMediaStream(ctx context.Context, id string, resource *adapterproto.ResourceRef, media adapterproto.MediaSource) (io.ReadCloser, error) {
	f.opens.Add(1)
	r := f.readers[media.StreamRef]
	if r == nil {
		return nil, io.ErrUnexpectedEOF
	}
	context.AfterFunc(ctx, func() { _ = r.CloseWithError(ctx.Err()) })
	return r, nil
}

// The older resolver has the stream opener but no descriptor capability.
// Changing to it must leave the source parked and its ticket unconsumed.
type legacyHandoverStreamFixture struct{ f *handoverStreamFixture }

func (f legacyHandoverStreamFixture) Resolve(ctx context.Context, id string, input json.RawMessage, r *adapterproto.ResourceRef) (adapterproto.MediaSource, error) {
	return f.f.Resolve(ctx, id, input, r)
}
func (f legacyHandoverStreamFixture) Provenance(id string) (adapterproto.AdapterProvenance, error) {
	return f.f.Provenance(id)
}
func (f legacyHandoverStreamFixture) OpenMediaStream(ctx context.Context, id string, r *adapterproto.ResourceRef, m adapterproto.MediaSource) (io.ReadCloser, error) {
	return f.f.OpenMediaStream(ctx, id, r, m)
}

// These tables and PCR packets form a single-program transport stream, as
// delivered by a Grid-style adapter. Each extent begins with PAT and PMT.
func handoverTSCRC(b []byte) []byte {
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
func handoverTSPsi(pid uint16, cc byte, section []byte) []byte {
	p := bytes.Repeat([]byte{0xff}, 188)
	p[0], p[1], p[2], p[3], p[4] = 0x47, 0x40|byte(pid>>8), byte(pid), 0x10|cc&15, 0
	copy(p[5:], section)
	return p
}
func handoverTSBatch(batch int) []byte {
	pat := handoverTSCRC([]byte{0, 0xb0, 13, 0, 1, 0xc1, 0, 0, 0, 1, 0xe1, 0})
	pmt := handoverTSCRC([]byte{2, 0xb0, 23, 0, 1, 0xc1, 0, 0, 0xe1, 1, 0xf0, 0, 0x1b, 0xe1, 1, 0xf0, 0, 0x0f, 0xe1, 2, 0xf0, 0})
	out := append(handoverTSPsi(0, byte(batch), pat), handoverTSPsi(0x100, byte(batch), pmt)...)
	for i := 0; i < 3; i++ {
		tick := uint64(batch*180000 + i*90000)
		p := bytes.Repeat([]byte{0xff}, 188)
		p[0], p[1], p[2], p[3], p[4], p[5] = 0x47, 1, 1, 0x30|byte(batch*3+i)&15, 7, 0x10
		p[6], p[7], p[8], p[9], p[10], p[11] = byte(tick>>25), byte(tick>>17), byte(tick>>9), byte(tick>>1), byte(tick<<7)|0x7e, 0
		out = append(out, p...)
	}
	return out
}

func TestStreamHandoverMPEGTSAdapterSession(t *testing.T) {
	testStreamHandoverAdapterSession(t, "mpegts", handoverTSBatch)
}

// Each batch spans a capture unit. Include interleaved SSRCs and RFC 4571
// null packets so the transferred read-ahead must preserve packet framing.
func handoverPacketBatch(batch int) []byte {
	var out []byte
	for i := 0; i < 300; i++ {
		index := batch*300 + i
		if index%31 == 0 {
			out = append(out, 0, 0)
			continue
		}
		packet := make([]byte, 1200)
		packet[0], packet[1] = 0x80, 0x60
		binary.BigEndian.PutUint16(packet[2:], uint16(index))
		binary.BigEndian.PutUint32(packet[4:], uint32(index*3000))
		binary.BigEndian.PutUint32(packet[8:], uint32(1+index%2))
		for j := 12; j < len(packet); j++ {
			packet[j] = byte(index + j)
		}
		out = binary.BigEndian.AppendUint16(out, uint16(len(packet)))
		out = append(out, packet...)
	}
	return out
}

func TestStreamHandoverPacketAdapterSession(t *testing.T) {
	testStreamHandoverAdapterSession(t, "packet_stream", handoverPacketBatch)
}

func testStreamHandoverAdapterSession(t *testing.T, mediaType string, batchData func(int) []byte) {
	t.Helper()
	if runtime.GOOS != "darwin" && runtime.GOOS != "linux" {
		t.Skip("Unix stream descriptor handover")
	}
	store, owners, _ := newHandoverStores(t)
	fixture := newHandoverStreamFixture(t)
	fixture.mediaType = mediaType
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	newManager := func(resolver Resolver) *Manager {
		m, err := NewManagerWithMode(store, nil, resolver, func(context.Context, string) error { return nil }, FreshGeneration)
		if err != nil {
			t.Fatal(err)
		}
		if err = m.ConfigureCanonicalCommitFence(owners); err != nil {
			t.Fatal(err)
		}
		return m
	}
	source := newManager(fixture)
	defer source.Close(context.Background())
	target := newManager(fixture)
	defer target.Close(context.Background())
	legacy := newManager(legacyHandoverStreamFixture{fixture})
	defer legacy.Close(context.Background())
	defer func() {
		for _, r := range fixture.readers {
			_ = r.CloseWithError(context.Canceled)
		}
	}()
	owner := claimHandoverOwner(t, owners, handoverGenA, handoverWorkerA)
	media, err := fixture.Resolve(ctx, "producer", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	recording, err := source.StartResolvedWithIDOwned(ctx, owner, handoverRecordingID, "producer", media, nil, "stream", nil)
	if err != nil {
		t.Fatal(err)
	}
	waitHandover(t, func() bool { return fixture.opens.Load() == 1 }, "original adapter stream opened")
	var expected bytes.Buffer
	send := func(batch int) {
		data := batchData(batch)
		_, _ = expected.Write(data)
		select {
		case fixture.queues["video"] <- data:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	send(0)
	send(1)
	waitHandover(t, func() bool {
		e, ok := source.entry(recording.ID)
		if !ok {
			return false
		}
		e.mu.Lock()
		defer e.mu.Unlock()
		return e.recording != nil && e.recording.Tracks["main"] != nil && e.recording.Tracks["main"].MediaCount >= 1
	}, "first extent committed")
	if err = source.RequestHandoverCutoff(ctx, recording.ID, owner); err != nil {
		e, _ := source.entry(recording.ID)
		e.mu.Lock()
		t.Logf("cutoff: state=%v stream=%+v terminal=%v tracks=%+v", e.recording.State, e.stream, e.terminalErr, e.recording.Tracks)
		e.mu.Unlock()
		t.Fatal(err)
	}
	send(2)
	snapshot, err := source.PauseForHandover(ctx, recording.ID, owner)
	if err != nil {
		r, _ := source.GetManagementHeader(context.Background(), recording.ID)
		e, _ := source.entry(recording.ID)
		e.mu.Lock()
		terminal, ended := e.terminalErr, e.stream.ended
		e.mu.Unlock()
		t.Fatalf("pause: %v terminal=%v ended=%t recording=%+v", err, terminal, ended, r)
	}
	if len(snapshot.Streams) != 1 {
		t.Fatalf("missing boundary: %+v", snapshot.Streams)
	}
	if cursor, ok := snapshot.Streams["main"]; !ok || cursor.Offset == 0 {
		t.Fatalf("missing committed source prefix: %+v", snapshot.Streams)
	}
	snapshot.AdapterChanged = true
	identity := HandoverTargetIdentity{EngineGeneration: handoverGenB, WorkerInstance: handoverWorkerB}
	if err = legacy.PrepareHandoverTargetAfterSourceDrain(ctx, snapshot, identity); err == nil {
		t.Fatal("older adapter without descriptor accepted changed source")
	}
	if current, e := owners.Current(recording.ID); e != nil || current != owner {
		t.Fatalf("owner changed on rejection: %+v %v", current, e)
	}
	if err = target.PrepareHandoverTargetAfterSourceDrain(ctx, snapshot, identity); err != nil {
		t.Fatal(err)
	}
	next, err := owners.Transfer(owner, handoverGenB, handoverWorkerB)
	if err != nil {
		t.Fatal(err)
	}
	if err = target.ActivatePreparedHandover(next); err != nil {
		t.Fatal(err)
	}
	if err = source.CompleteHandover(recording.ID, owner); err != nil {
		t.Fatal(err)
	}
	if source.LiveInputCount() != 1 {
		t.Fatal("original producer not retained")
	}
	send(3)
	send(4)
	close(fixture.queues["video"])
	waitHandover(t, func() bool {
		r, e := target.GetManagementHeader(ctx, recording.ID)
		return e == nil && r.State == domain.StateCompleted
	}, "target stream completion")
	waitHandover(t, func() bool { return source.LiveInputCount() == 0 }, "original producer gate released")
	if fixture.opens.Load() != 1 {
		t.Fatalf("producer reopened: %d", fixture.opens.Load())
	}
	r, err := target.GetManagementHeader(ctx, recording.ID)
	if err != nil || len(r.Gaps) != 0 {
		t.Fatalf("final recording: %+v %v", r, err)
	}
	var got bytes.Buffer
	if err = store.VisitOriginal(ctx, r, "main", func(b []byte) error { _, e := got.Write(b); return e }); err != nil || !bytes.Equal(got.Bytes(), expected.Bytes()) {
		t.Fatalf("original mismatch: got=%d want=%d err=%v", got.Len(), expected.Len(), err)
	}
	if mediaType == "packet_stream" {
		data := got.Bytes()
		frames := 0
		for len(data) > 0 {
			if len(data) < 2 {
				t.Fatal("incomplete RFC 4571 length")
			}
			n := int(binary.BigEndian.Uint16(data)) + 2
			if n > len(data) {
				t.Fatal("incomplete RFC 4571 frame")
			}
			data = data[n:]
			frames++
		}
		if frames != 5*300 {
			t.Fatalf("got %d complete frames, want 1500", frames)
		}
	}
}
