package server

import (
	"context"
	"net/http"

	"github.com/integrated-recorder/core/internal/acquire"
	"github.com/integrated-recorder/core/internal/adapterhost"
	"github.com/integrated-recorder/core/internal/adapterproto"
	"github.com/integrated-recorder/core/internal/archiveindex"
	"github.com/integrated-recorder/core/internal/authn"
	"github.com/integrated-recorder/core/internal/domain"
	"github.com/integrated-recorder/core/internal/sourceinfo"
)

type activeSourceMatch struct {
	ID         string `json:"id"`
	Confidence string `json:"confidence"`
}

func (s *Server) canReadRecordings(ctx context.Context) bool {
	p, ok := authn.PrincipalFromContext(ctx)
	if !ok {
		return s.auth == nil
	}
	return authn.HasPermission(p, authn.PermissionRecordingRead)
}

func sourceResource(ref *adapterproto.ResourceRef) *domain.ResourceReference {
	if ref == nil {
		return nil
	}
	return &domain.ResourceReference{Type: ref.Type, ID: ref.ID, Parent: sourceResource(ref.Parent)}
}

// Compare the same public channel and resource-scoped session fingerprint as
// the Engine. No opaque session reference, input or media URL leaves Core.
func sourceIdentity(adapterID string, media *adapterproto.MediaSource, resource *adapterproto.ResourceRef) (sourceinfo.Source, bool) {
	p, ok := sourceinfo.Read(media.Metadata)
	if !ok {
		return sourceinfo.Source{}, false
	}
	var session string
	if media.SessionRef != "" {
		// A nonempty stable session excludes the fallback recording ID.
		if identity, err := archiveindex.NewSessionIdentity("preview", adapterID, sourceResource(resource), media.SessionRef); err == nil {
			session = identity.ID
		}
	}
	return p.Source(adapterID, session), true
}

type activeInventory interface {
	ActiveRecordingIDs(context.Context) ([]string, error)
}

// Use only active owners at this node. Embedders using acquire.Manager
// directly have the same in-memory inventory without an IPC round trip.
func (s *Server) matchActiveSource(ctx context.Context, adapterID string, source sourceinfo.Source) (*activeSourceMatch, error) {
	if s.products == nil {
		return nil, nil
	}
	var ids []string
	switch m := s.manager.(type) {
	case activeInventory:
		var err error
		if ids, err = m.ActiveRecordingIDs(ctx); err != nil {
			return nil, err
		}
	case interface {
		OwnedStates(int) ([]acquire.OwnedRecordingState, error)
	}:
		rows, err := m.OwnedStates(0)
		if err != nil {
			return nil, err
		}
		for _, row := range rows {
			if row.State == domain.StateRecording {
				ids = append(ids, row.ID)
			}
		}
	}
	var possible *activeSourceMatch
	for _, id := range ids {
		active, err := s.products.FindRecordingSource(id, adapterID)
		if err != nil {
			return nil, err
		}
		if active == nil || active.ChannelKey != source.ChannelKey {
			continue // Includes other adapters and unclassified legacy captures.
		}
		if active.BroadcastKey == "" || source.BroadcastKey == "" {
			possible = &activeSourceMatch{ID: id, Confidence: "channel"}
		} else if active.BroadcastKey == source.BroadcastKey {
			return &activeSourceMatch{ID: id, Confidence: "broadcast"}, nil
		}
	}
	return possible, nil
}

// Recheck the freshly resolved broadcast when the UI asks to avoid duplicates.
// This is an opt-in safeguard for manual starts, not a lock on the archive or
// watch scheduler. Explicit separate captures and existing API clients retain
// the ability to record the same programme independently.
func (s *Server) checkManualStart(w http.ResponseWriter, ctx context.Context, progress adapterhost.WorkflowProgress) (func(), bool) {
	if !s.canReadRecordings(ctx) {
		return func() {}, true
	}
	source, ok := sourceIdentity(progress.AdapterID, progress.Media, progress.Resource)
	if !ok || source.BroadcastKey == "" {
		return func() {}, true
	}
	if _, pending := s.pendingManualStarts.LoadOrStore(source.BroadcastKey, struct{}{}); pending {
		writeCodedError(w, http.StatusConflict, "source_busy", "Recording start in progress")
		return nil, false
	}
	release := func() { s.pendingManualStarts.Delete(source.BroadcastKey) }
	match, err := s.matchActiveSource(ctx, progress.AdapterID, source)
	if err != nil {
		release()
		writeCodedError(w, http.StatusServiceUnavailable, "source_inventory_unavailable", "Could not check active recordings")
		return nil, false
	}
	if match != nil && match.Confidence == "broadcast" {
		release()
		writeJSON(w, http.StatusConflict, map[string]string{"error_code": "source_already_recording", "error": "Recording already active", "recording_id": match.ID})
		return nil, false
	}
	return release, true
}
