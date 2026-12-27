package server

import (
	"encoding/json"
	"errors"
	"net/http"
	"time"

	"github.com/integrated-recorder/core/internal/adapterhost"
	"github.com/integrated-recorder/core/internal/adapterproto"
	"github.com/integrated-recorder/core/internal/sourceinfo"
	"github.com/integrated-recorder/core/internal/streammeta"
)

func writeSourceError(w http.ResponseWriter, err error) bool {
	var safe *adapterhost.SafeProtocolError
	if errors.As(err, &safe) {
		switch safe.Code {
		case "not_live", "authentication_required", "configuration_required", "interaction_required":
			writeCodedError(w, http.StatusBadRequest, "source_"+safe.Code, "Source unavailable")
			return true
		}
	}
	return false
}

type sourcePreviewView struct {
	ActiveRecording  *activeSourceMatch `json:"active_recording,omitempty"`
	CheckUnavailable bool               `json:"active_check_unavailable,omitempty"`
	State            string             `json:"state"`
	Title            string             `json:"title,omitempty"`
	StartedAt        *time.Time         `json:"started_at,omitempty"`
	ChannelID        string             `json:"channel_id,omitempty"`
	ChannelName      string             `json:"channel_name,omitempty"`
	Category         string             `json:"category,omitempty"`
	Access           string             `json:"access,omitempty"`
}

func previewView(result adapterproto.WatchCheckResult) sourcePreviewView {
	if result.State != "live" {
		return sourcePreviewView{State: "offline"}
	}
	view := sourcePreviewView{State: "live", Title: sourceinfo.Text(result.Title, streammeta.MaxTitleBytes), StartedAt: result.StartedAt}
	if result.Media != nil {
		if p, ok := sourceinfo.Read(result.Media.Metadata); ok {
			view.ChannelID, view.ChannelName, view.Category, view.Access = p.ChannelID, p.ChannelName, p.Category, p.Access
			if view.Title == "" {
				view.Title = p.Title
			}
			if view.StartedAt == nil {
				view.StartedAt = p.StartedAt
			}
		}
	}
	return view
}

func (s *Server) sourcePreview(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	var body struct {
		Input    json.RawMessage           `json:"input"`
		Resource *adapterproto.ResourceRef `json:"resource,omitempty"`
	}
	if err := decodeJSONBody(w, r, 16<<10, &body); err != nil || len(body.Input) == 0 {
		writeError(w, http.StatusBadRequest, "invalid preview input")
		return
	}
	if s.adapters == nil {
		writeError(w, http.StatusServiceUnavailable, "adapter resolver is unavailable")
		return
	}
	// Credentials are never accepted from this endpoint. Host schema validation
	// rejects inline secrets and looks up only this adapter's effective scope.
	result, err := s.adapters.PreviewSource(r.Context(), r.PathValue("id"), body.Input, body.Resource)
	if err != nil {
		if writeSourceError(w, err) {
			return
		}
		if errors.Is(err, adapterhost.ErrPreviewBusy) {
			w.Header().Set("Retry-After", "1")
			writeCodedError(w, http.StatusTooManyRequests, "source_busy", "Source busy")
			return
		}
		writeError(w, http.StatusBadRequest, "source preview unavailable")
		return
	}
	view := previewView(result)
	if view.State == "live" && result.Media != nil && s.canReadRecordings(r.Context()) {
		if src, ok := sourceIdentity(r.PathValue("id"), result.Media, body.Resource); ok {
			view.ActiveRecording, err = s.matchActiveSource(r.Context(), r.PathValue("id"), src)
			view.CheckUnavailable = err != nil
		}
	}
	writeJSON(w, http.StatusOK, view)
}
