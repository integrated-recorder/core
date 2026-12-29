package adapterproto

import (
	"fmt"
	"testing"
)

func TestMediaTrackLocatorContract(t *testing.T) {
	const base = "https://example.test/"
	media := MediaSource{Type: "stream", ManifestURL: base + "main"}
	for i := range 7 {
		id := fmt.Sprintf("track_%d", i)
		media.AdditionalStreams = append(media.AdditionalStreams, StreamTrack{TrackID: id, URL: base + id})
	}
	if err := ValidateMediaSource(media, []string{"stream"}); err != nil {
		t.Fatal(err)
	}
	for _, track := range []StreamTrack{
		{TrackID: "main", URL: base + "other"},
		{TrackID: "track_0", URL: base + "other"},
		{TrackID: "audio", URL: base + "main"},
		{TrackID: "audio", URL: base + "track_0"},
		{TrackID: "../audio", URL: base + "other"},
		{TrackID: "audio", URL: "file:///dev/null"},
		{TrackID: "audio", URL: base + "other", StreamRef: "ref"},
		{TrackID: "audio", StreamRef: "ref"},
		{TrackID: "audio"},
	} {
		candidate := media
		candidate.AdditionalStreams = []StreamTrack{media.AdditionalStreams[0], track}
		if ValidateMediaSource(candidate, []string{"stream"}) == nil {
			t.Fatalf("bad stream track accepted: %+v", track)
		}
	}
	for _, kind := range []string{"hls", "mpegts", "packet_stream"} {
		candidate := media
		candidate.Type = kind
		if ValidateMediaSource(candidate, []string{kind}) == nil {
			t.Fatalf("%s accepted separate byte streams", kind)
		}
	}
	media.AdditionalStreams = append(media.AdditionalStreams, StreamTrack{TrackID: "ninth", URL: base + "ninth"})
	if ValidateMediaSource(media, []string{"stream"}) == nil {
		t.Fatal("accepted more than eight independent inputs")
	}
}
