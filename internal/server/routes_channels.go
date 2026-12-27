package server

import (
	"math"
	"net/http"
	"time"

	"github.com/integrated-recorder/core/internal/domain"
	"github.com/integrated-recorder/core/internal/recordquery"
	"github.com/integrated-recorder/core/internal/sourceinfo"
	"github.com/integrated-recorder/core/internal/storage"
)

type channelSummary struct {
	ChannelKey            string    `json:"channel_key"`
	ChannelID             string    `json:"channel_id"`
	ChannelName           string    `json:"channel_name,omitempty"`
	AdapterID             string    `json:"adapter_id"`
	RecordingCount        int       `json:"recording_count"`
	BroadcastCount        int       `json:"broadcast_count"`
	MediaPayloadSizeBytes int64     `json:"media_payload_size_bytes"`
	LastStartedAt         time.Time `json:"last_started_at"`
	Partial               bool      `json:"partial,omitempty"`
	nameAt                time.Time
	nameRecording         string
}

type channelPage struct {
	Items          []*channelSummary `json:"items"`
	Total          int               `json:"total"`
	NextCursor     string            `json:"next_cursor,omitempty"`
	Unclassified   int               `json:"unclassified_count"`
	TotalIsPartial bool              `json:"total_is_partial,omitempty"`
}

func (s *Server) recordingSource(r *domain.Recording, item *recordquery.Item) bool {
	item.Title = recordingDisplayTitle(r, nil)
	if s.products == nil || r.AdapterID == "" {
		return true
	}
	src, err := s.products.RecordingSource(r.ID, r.AdapterID)
	if err != nil {
		item.StatisticsStatus = "partial"
		item.UnavailableFields = appendUnique(item.UnavailableFields, "source")
		return false
	}
	item.Source = src
	item.Title = recordingDisplayTitle(r, src)
	return true
}

// Channel membership comes exclusively from the public projection of a
// locally readable recording. Never enumerate adapter state, remote claims,
// orphaned projections, or the archive payload directory.
func (s *Server) channelsQuery(w http.ResponseWriter, r *http.Request) {
	values := r.URL.Query()
	for k := range values {
		if k != "q" && k != "limit" && k != "cursor" {
			writeError(w, 400, "invalid channel query")
			return
		}
	}
	query, err := recordquery.ParseQuery(values)
	if err != nil {
		writeError(w, 400, "invalid channel query")
		return
	}
	if s.manager == nil || s.products == nil {
		writeError(w, 503, "channel library is unavailable")
		return
	}
	// Channel cursors have their own namespace. Validate the complete cursor
	// before reading any local recording summaries, including its sort value.
	query.ResourceType = "channel-v1"
	selection, err := recordquery.NewSelection(query, false)
	if err != nil {
		writeError(w, 400, "invalid channel query")
		return
	}
	groups := map[string]*channelSummary{}
	broadcasts := map[string]struct{}{}
	page := channelPage{Items: []*channelSummary{}}
	err = visitManagementSummaries(r.Context(), s.manager, func(rec *domain.Recording) {
		if rec == nil || rec.ID == "" {
			page.TotalIsPartial = true
			return
		}
		var item recordquery.Item
		if !s.recordingSource(rec, &item) {
			page.TotalIsPartial = true
			return
		}
		src := item.Source
		if src == nil {
			page.Unclassified++
			return
		}
		group := groups[src.ChannelKey]
		if group == nil {
			group = &channelSummary{ChannelKey: src.ChannelKey, ChannelID: src.ChannelID, AdapterID: rec.AdapterID}
			groups[src.ChannelKey] = group
		}
		group.RecordingCount++
		if rec.StartedAt.After(group.LastStartedAt) {
			group.LastStartedAt = rec.StartedAt
		}
		if src.ChannelName != "" && (rec.StartedAt.After(group.nameAt) || (rec.StartedAt.Equal(group.nameAt) && rec.ID > group.nameRecording)) {
			group.ChannelName = src.ChannelName
			group.nameAt, group.nameRecording = rec.StartedAt, rec.ID
		}
		if src.BroadcastKey != "" {
			if _, seen := broadcasts[src.BroadcastKey]; !seen {
				broadcasts[src.BroadcastKey] = struct{}{}
				group.BroadcastCount++
			}
		} else {
			group.Partial = true
		}
		// The sharded header already has the canonical media payload count.
		// A channel total needs neither per-record integrity nor preview reads.
		var size int64
		if rec.FormatVersion == storage.ShardedArchiveFormatVersion {
			if rec.ShardedArchive == nil || rec.ShardedArchive.PayloadBytes > math.MaxInt64 {
				group.Partial = true
				return
			}
			size = int64(rec.ShardedArchive.PayloadBytes)
		} else {
			stats, statErr := s.deriveRecordingStatistics(r.Context(), rec, false)
			if statErr != nil {
				group.Partial = true
				return
			}
			size = stats.MediaPayloadSizeBytes
		}
		if size < 0 || math.MaxInt64-group.MediaPayloadSizeBytes < size {
			group.Partial = true
		} else {
			group.MediaPayloadSizeBytes += size
		}
	})
	if err != nil {
		writeError(w, 503, "recording summaries are temporarily unavailable")
		return
	}
	// Project directly into the bounded page selector. Group iteration order is
	// arbitrary, so the selector also checks IDs for duplicates.
	selection.ReserveIDs(len(groups))
	for _, g := range groups {
		if r.Context().Err() != nil {
			writeError(w, 503, "recording summaries are temporarily unavailable")
			return
		}
		item := recordquery.Item{ID: g.ChannelKey, AdapterID: g.AdapterID, ResourceID: g.ChannelID, ResourceType: query.ResourceType, Title: g.ChannelName, StartedAt: g.LastStartedAt}
		if _, _, err := selection.Offer(&item); err != nil {
			writeError(w, 400, "invalid channel query")
			return
		}
	}
	result, err := selection.Finish()
	if err != nil {
		writeError(w, 400, "invalid channel query")
		return
	}
	page.Total, page.NextCursor = result.Total, result.NextCursor
	for _, item := range result.Items {
		page.Items = append(page.Items, groups[item.ID])
	}
	writeJSON(w, http.StatusOK, page)
}

func (s *Server) observeSource(rec *domain.Recording, public sourceinfo.Public, stableSession bool) {
	if s.products == nil || rec == nil || public.ChannelID == "" {
		return
	}
	session := ""
	if stableSession {
		session = rec.SourceSessionID
	}
	if err := s.products.RecordSource(rec.ID, rec.AdapterID, public.Source(rec.AdapterID, session)); err != nil {
		s.reportReadModelFailure(rec.ID, "source", "management_unavailable")
	}
}
