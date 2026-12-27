package server

import (
	"github.com/integrated-recorder/core/internal/domain"
	"github.com/integrated-recorder/core/internal/sourceinfo"
)

// Project legacy names in the read model only. The archive's title and its
// identity remain unchanged.
func recordingDisplayTitle(r *domain.Recording, source *sourceinfo.Source) string {
	if r == nil {
		return ""
	}
	var broadcast, channel string
	if source != nil {
		broadcast, channel = source.Title, source.ChannelName
	}
	started := r.StartedAt
	if started.IsZero() {
		started = r.CreatedAt
	}
	return sourceinfo.RecordingTitle(r.Title, broadcast, channel, r.AdapterID, started)
}
