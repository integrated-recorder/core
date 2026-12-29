package adapterproto

import (
	"encoding/json"
	"regexp"

	"github.com/integrated-recorder/core/internal/domain"
)

// A reference is opaque, short lived and scoped to a single resolved source.
// It must work in a fresh instance of the same adapter. Core never interprets
// this as an executable, filesystem path or URL.
var streamRefPattern = regexp.MustCompile(`^[A-Za-z0-9._~-]+$`)

// A source can expose independently delivered original streams, such as
// separate video and audio representations. Each track owns its locator.
// No credentials, forwarding rules or headers are inherited from main.
type StreamTrack struct {
	TrackID   string `json:"track_id"`
	URL       string `json:"url,omitempty"`
	StreamRef string `json:"stream_ref,omitempty"`
}

func (t StreamTrack) Source() MediaSource {
	return MediaSource{Type: "stream", ManifestURL: t.URL, StreamRef: t.StreamRef}
}

func validStreamTracks(m MediaSource) bool {
	if m.Type != "stream" || len(m.AdditionalStreams) >= domain.MaxStreamTracks {
		return false
	}
	ids := map[string]bool{"main": true}
	locators := map[string]bool{m.ManifestURL + m.StreamRef: true}
	for _, t := range m.AdditionalStreams {
		key := t.URL + t.StreamRef
		if !domain.ValidStreamTrackID(t.TrackID) || ids[t.TrackID] || locators[key] ||
			(t.StreamRef == "") != (m.StreamRef == "") ||
			ValidateMediaSource(t.Source(), []string{"stream"}) != nil {
			return false
		}
		ids[t.TrackID], locators[key] = true, true
	}
	return true
}

func validProducerSource(m MediaSource) bool {
	switch m.Type {
	case "stream", "packet_stream", "mpegts":
	default:
		return false
	}
	return len(m.StreamRef) <= 4096 && streamRefPattern.MatchString(m.StreamRef) &&
		len(m.Headers) == 0 && m.RequestPolicy == nil &&
		m.SourceURIClassification() == "sensitive"
}

// Media reads are pull based. Offset counts the original wire bytes, including
// any packet framing, and is never a promise that the source is seekable.
const MaxMediaReadBytes = 256 << 10

type MediaOpenParams struct {
	Type          string                     `json:"type"`
	StreamRef     string                     `json:"stream_ref"`
	Resource      *ResourceRef               `json:"resource,omitempty"`
	Configuration map[string]json.RawMessage `json:"configuration,omitempty"`
	Secrets       map[string]string          `json:"secrets,omitempty"`
	State         []StateDocument            `json:"state,omitempty"`
}

type MediaOpenResult struct {
	Ready bool `json:"ready"`
}

type MediaReadParams struct {
	Offset uint64 `json:"offset"`
	Limit  int    `json:"limit"`
}

type MediaReadResult struct {
	Offset uint64 `json:"offset"`
	Data   []byte `json:"data,omitempty"`
	EOF    bool   `json:"eof"`
}
