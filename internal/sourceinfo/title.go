package sourceinfo

import (
	"regexp"
	"strings"
	"time"

	"github.com/integrated-recorder/core/internal/streammeta"
)

// Reject common filesystem paths and credential assignments in automatic
// labels. Explicit user-entered names remain unchanged.
var privateLabel = regexp.MustCompile(`(?i)(^[/\\]|^[a-z]:[/\\]|^(~|\.\.?)[/\\]|(?:token|password|authorization|cookie|api[_-]?key|login|nid_(?:aut|ses))\s*[:=])`)

func titleLabel(value string, limit int) string {
	value = Text(value, limit)
	if privateLabel.MatchString(value) {
		return ""
	}
	return value
}

// RecordingTitle selects a display name without consulting transport or private
// metadata. Explicit names are supplied by the user and remain authoritative.
func RecordingTitle(explicit, broadcast, channel, platform string, started time.Time) string {
	if explicit = strings.TrimSpace(explicit); explicit != "" {
		return explicit
	}
	if title := titleLabel(broadcast, streammeta.MaxTitleBytes); title != "" {
		return title
	}
	if name := titleLabel(channel, 512); name != "" {
		return name
	}
	// Platform must be an identifier, never a URL, path or arbitrary input.
	if !idPattern.MatchString(platform) {
		platform = "Recording"
	}
	if strings.EqualFold(platform, "hls") {
		platform = "HLS"
	}
	if started.IsZero() {
		return platform
	}
	return platform + " · " + started.In(time.Local).Format("2006-01-02 15:04")
}
