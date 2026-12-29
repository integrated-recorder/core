package acquire

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/integrated-recorder/core/internal/adapterproto"
	"github.com/integrated-recorder/core/internal/domain"
	"github.com/integrated-recorder/core/internal/hls"
)

type changedAdapterFixture struct {
	descriptor adapterproto.Descriptor
	result     adapterproto.MediaSource
	calls      int
	commits    int
	err        error
}

func (f *changedAdapterFixture) Resolve(context.Context, string, json.RawMessage, *adapterproto.ResourceRef) (adapterproto.MediaSource, error) {
	return adapterproto.MediaSource{}, errors.New("unexpected resolve")
}

func (f *changedAdapterFixture) Descriptor(string) (adapterproto.Descriptor, error) {
	return f.descriptor, nil
}

func (f *changedAdapterFixture) PrepareRefresh(_ context.Context, _ string, _ *adapterproto.ResourceRef, _ adapterproto.MediaSource) (adapterproto.MediaSource, func() error, error) {
	f.calls++
	return f.result, func() error { f.commits++; return nil }, f.err
}

func TestChangedAdapterMediaRequiresCompatibleTarget(t *testing.T) {
	old := adapterproto.MediaSource{Type: "hls", ManifestURL: "https://example.test/live.m3u8?secret=old", SessionRef: "broadcast", Metadata: json.RawMessage(`{"opaque":true}`)}
	f := &changedAdapterFixture{descriptor: adapterproto.Descriptor{ID: "source", MediaTypes: []string{"hls"}, Capabilities: []string{adapterproto.CapabilityRefresh}}, result: old}
	m := &Manager{resolver: f, validate: func(context.Context, string) error { return nil }}
	snapshot := HandoverSnapshot{AdapterID: "source", Media: old}
	_, commit, refreshed, err := m.prepareChangedAdapterMedia(context.Background(), snapshot)
	if err != nil || !refreshed || commit == nil || f.calls != 1 || f.commits != 0 {
		t.Fatalf("refresh not prepared without committing: %v", err)
	}
	f.result.SessionRef = "different"
	if _, _, _, err = m.prepareChangedAdapterMedia(context.Background(), snapshot); err == nil {
		t.Fatal("accepted changed broadcast")
	}
	f.descriptor.ID = "other"
	if _, _, _, err = m.prepareChangedAdapterMedia(context.Background(), snapshot); err == nil || f.calls != 2 {
		t.Fatal("sent source state to a different adapter")
	}
	f.descriptor.ID = "source"
	f.descriptor.Capabilities = nil
	if _, _, _, err = m.prepareChangedAdapterMedia(context.Background(), snapshot); err == nil {
		t.Fatal("accepted opaque source without refresh")
	}
	snapshot.Media = adapterproto.MediaSource{Type: "hls", ManifestURL: "https://example.test/live.m3u8"}
	if _, _, refreshed, err = m.prepareChangedAdapterMedia(context.Background(), snapshot); err != nil || refreshed {
		t.Fatalf("static source rejected: %v", err)
	}
	// The Owncast descriptor has no refresh operation. Its only metadata
	// is the public channel identity attached to the static manifest.
	snapshot.Media.Metadata = json.RawMessage(`{"integrated_recorder_public_v1":{"channel_id":"station","channel_name":"Station"}}`)
	continued, _, refreshed, err := m.prepareChangedAdapterMedia(context.Background(), snapshot)
	if err != nil || refreshed || string(continued.Metadata) != string(snapshot.Media.Metadata) {
		t.Fatalf("static public channel identity lost: %v", err)
	}
	for _, private := range []string{
		`{"integrated_recorder_public_v1":{"channel_id":"station"},"opaque":true}`,
		`{"integrated_recorder_public_v1":{"channel_id":"station","opaque":true}}`,
		`{"integrated_recorder_public_v1":{"channel_id":"station","access":"age_restricted"}}`,
	} {
		snapshot.Media.Metadata = json.RawMessage(private)
		if _, _, _, err := m.prepareChangedAdapterMedia(context.Background(), snapshot); err == nil {
			t.Fatal("unverified adapter metadata accepted for a static source")
		}
	}
}

func TestChangedAdapterOverlapRequiresAdjacentStableCoordinate(t *testing.T) {
	now := time.Now()
	track := &domain.Track{ID: "main", SourceEpoch: 2, Segments: []domain.Segment{
		{Sequence: 8, SourceEpoch: 2, DiscontinuitySequence: 3, SourceURI: "https://example.test/8.ts?old", SHA256: "hash", PayloadSize: 10, ProgramDateTime: &now},
	}}
	recording := &domain.Recording{Tracks: map[string]*domain.Track{"main": track}}
	playlist := hls.MediaPlaylist{Segments: []hls.MediaSegment{
		{Sequence: 8, DiscontinuitySequence: 3, URI: "https://example.test/8.ts?new", ProgramTime: &now},
		{Sequence: 9, DiscontinuitySequence: 3, URI: "https://example.test/9.ts"},
	}}
	next := playlist.Segments[1]
	if _, _, ok := changedAdapterOverlap(recording, playlist, 2, next); !ok {
		t.Fatal("rejected adjacent overlap")
	}
	for _, tc := range []struct {
		name   string
		mutate func(*hls.MediaPlaylist, *hls.MediaSegment)
	}{
		{"skip", func(_ *hls.MediaPlaylist, n *hls.MediaSegment) { n.Sequence++ }},
		{"discontinuity", func(_ *hls.MediaPlaylist, n *hls.MediaSegment) { n.Discontinuity = true }},
		{"epoch", func(p *hls.MediaPlaylist, _ *hls.MediaSegment) { p.Segments[0].URI = "https://other.test/8.ts" }},
		{"missing overlap", func(p *hls.MediaPlaylist, _ *hls.MediaSegment) { p.Segments = p.Segments[1:] }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := playlist
			p.Segments = append([]hls.MediaSegment(nil), playlist.Segments...)
			n := next
			tc.mutate(&p, &n)
			if _, _, ok := changedAdapterOverlap(recording, p, 2, n); ok {
				t.Fatal("accepted unsafe boundary")
			}
		})
	}
}

func TestChangedAdapterBoundaryRequiresArchivedBytes(t *testing.T) {
	store, owners, _ := newHandoverStores(t)
	fixture := &handoverFixture{}
	m := newHandoverManagerWithResolver(t, store, owners, fixture, func(context.Context, string) error { return nil }, &changedAdapterFixture{})
	data := []byte("source-segment-000008")
	hash := sha256.Sum256(data)
	recording := &domain.Recording{ID: handoverRecordingID, Tracks: map[string]*domain.Track{"main": {
		ID: "main", SourceEpoch: 2, Segments: []domain.Segment{{Sequence: 8, SourceEpoch: 2,
			SourceURI: "https://fixture.invalid/segment-000008.ts", PayloadSize: int64(len(data)), SHA256: hex.EncodeToString(hash[:])}},
	}}}
	playlist := hls.MediaPlaylist{Segments: []hls.MediaSegment{
		{Sequence: 8, URI: "https://fixture.invalid/segment-000008.ts?fresh"},
		{Sequence: 9, URI: "https://fixture.invalid/segment-000009.ts"},
	}}
	epoch, next, ok, err := m.findChangedAdapterCandidate(context.Background(), recording, playlist)
	if err != nil || !ok || epoch != 2 || next.Sequence != 9 {
		t.Fatalf("candidate: epoch=%d sequence=%d ok=%t err=%v", epoch, next.Sequence, ok, err)
	}
	media := adapterproto.MediaSource{Type: "hls", ManifestURL: "https://fixture.invalid/live.m3u8"}
	if !m.verifyChangedAdapterBoundary(context.Background(), recording.ID, recording, playlist, epoch, next, media) {
		t.Fatal("rejected matching archived bytes")
	}
	recording.Tracks["main"].Segments[0].SHA256 = "wrong"
	if m.verifyChangedAdapterBoundary(context.Background(), recording.ID, recording, playlist, epoch, next, media) {
		t.Fatal("accepted different archived bytes")
	}
}
