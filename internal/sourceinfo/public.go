// Package sourceinfo owns the small, opt-in public channel projection. It
// never derives identity from display labels, input URLs or adapter-private
// state. Archive identity and permissions are independent of this projection.
package sourceinfo

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"regexp"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/integrated-recorder/core/internal/streammeta"
)

const PublicKey = "integrated_recorder_public_v1"

var idPattern = regexp.MustCompile(`^[a-zA-Z0-9_][a-zA-Z0-9._-]{0,127}$`)
var keyPattern = regexp.MustCompile(`^[a-f0-9]{64}$`)

type Public struct {
	Access      string     `json:"access,omitempty"`
	ChannelID   string     `json:"channel_id"`
	ChannelName string     `json:"channel_name,omitempty"`
	Title       string     `json:"title,omitempty"`
	Category    string     `json:"category,omitempty"`
	StartedAt   *time.Time `json:"started_at,omitempty"`
}

// Read returns only the public v1 allowlist. Private metadata remains opaque
// even when it contains fields named title, channel_id or session_ref.
func Read(metadata json.RawMessage) (Public, bool) {
	if len(metadata) == 0 || !utf8.Valid(metadata) {
		return Public{}, false
	}
	var object map[string]json.RawMessage
	if json.Unmarshal(metadata, &object) != nil {
		return Public{}, false
	}
	var p Public
	if raw := object[PublicKey]; len(raw) == 0 || len(raw) > 32<<10 || json.Unmarshal(raw, &p) != nil || !idPattern.MatchString(p.ChannelID) {
		return Public{}, false
	}
	if p.Access != "public" && p.Access != "age_restricted" {
		p.Access = ""
	}
	p.ChannelName = Text(p.ChannelName, 512)
	p.Title = Text(p.Title, streammeta.MaxTitleBytes)
	p.Category = Text(p.Category, 512)
	if streammeta.ValidateTimestamp(p.StartedAt) != nil {
		p.StartedAt = nil
	}
	return p, true
}

// Text is the display-only subset. Never render transport headers, control
// characters, or URLs as source identity.
func Text(raw string, limit int) string {
	value := strings.TrimSpace(raw)
	if len(value) > limit || !utf8.ValidString(value) || strings.Contains(value, "://") || strings.ContainsAny(value, "\u202a\u202b\u202c\u202d\u202e\u2066\u2067\u2068\u2069") || strings.IndexFunc(value, unicode.IsControl) >= 0 {
		return ""
	}
	return value
}

type Source struct {
	Title        string     `json:"title,omitempty"`
	ChannelKey   string     `json:"channel_key"`
	ChannelID    string     `json:"channel_id"`
	ChannelName  string     `json:"channel_name,omitempty"`
	BroadcastKey string     `json:"broadcast_key,omitempty"`
	Category     string     `json:"category,omitempty"`
	StartedAt    *time.Time `json:"started_at,omitempty"`
}

func ValidKey(k string) bool { return keyPattern.MatchString(k) }

func fingerprint(kind, scope, id string) string {
	key := sha256.Sum256([]byte("ir.source.v1\x00" + kind + "\x00" + scope + "\x00" + id))
	return hex.EncodeToString(key[:])
}

// sessionID must be Core's recording fingerprint, and only when the plugin
// supplied a stable session_ref. A fallback recording ID is not a broadcast.
func (p Public) Source(adapterID, sessionID string) Source {
	s := Source{ChannelKey: fingerprint("channel", adapterID, p.ChannelID), ChannelID: p.ChannelID, ChannelName: p.ChannelName, Title: p.Title, Category: p.Category, StartedAt: p.StartedAt}
	if sessionID != "" {
		s.BroadcastKey = fingerprint("broadcast", s.ChannelKey, sessionID)
	}
	return s
}

func (s Source) Valid(adapterID string) bool {
	return adapterID != "" && idPattern.MatchString(s.ChannelID) && s.ChannelKey == fingerprint("channel", adapterID, s.ChannelID) &&
		(s.BroadcastKey == "" || ValidKey(s.BroadcastKey)) && Text(s.ChannelName, 512) == s.ChannelName &&
		Text(s.Title, streammeta.MaxTitleBytes) == s.Title && Text(s.Category, 512) == s.Category && streammeta.ValidateTimestamp(s.StartedAt) == nil
}
