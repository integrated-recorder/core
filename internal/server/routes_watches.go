package server

import (
	"context"
	"errors"
	"net/http"
	"strconv"
	"time"

	"github.com/integrated-recorder/core/internal/domain"
	"github.com/integrated-recorder/core/internal/storage"
	"github.com/integrated-recorder/core/internal/watch"
)

func (s *Server) registerWatchRoutes() {
	s.mux.HandleFunc("POST /api/watches", s.watchCreate)
	s.mux.HandleFunc("GET /api/watches", s.watchList)
	s.mux.HandleFunc("GET /api/watches/{id}", s.watchGet)
	s.mux.HandleFunc("PUT /api/watches/{id}", s.watchUpdate)
	s.mux.HandleFunc("DELETE /api/watches/{id}", s.watchDelete)
	s.mux.HandleFunc("POST /api/watches/{id}/enable", s.watchEnable)
	s.mux.HandleFunc("POST /api/watches/{id}/disable", s.watchDisable)
	s.mux.HandleFunc("POST /api/watches/{id}/check", s.watchCheck)
	s.mux.HandleFunc("GET /api/watches/{id}/recordings", s.watchRecordings)
	s.mux.HandleFunc("GET /api/watches/{id}/events", s.watchEvents)
}

func (s *Server) watchCreate(w http.ResponseWriter, r *http.Request) {
	var request watch.Update
	if err := decodeJSONBody(w, r, 256<<10, &request); err != nil {
		writeError(w, http.StatusBadRequest, "invalid Watch request")
		return
	}
	if s.watches == nil {
		writeError(w, http.StatusServiceUnavailable, "automatic recording is unavailable")
		return
	}
	view, err := s.watches.Create(request)
	if err != nil {
		writeWatchError(w, err)
		return
	}
	s.auditMutation(w, r, "watch_created", view.ID)
	items := []watch.View{view}
	s.projectWatchChannels(r.Context(), items)
	writeJSON(w, http.StatusCreated, items[0])
}

func (s *Server) watchList(w http.ResponseWriter, r *http.Request) {
	if s.watches == nil {
		writeError(w, http.StatusServiceUnavailable, "automatic recording is unavailable")
		return
	}
	items := s.watches.ListContext(r.Context())
	s.projectWatchChannels(r.Context(), items)
	writeJSON(w, http.StatusOK, map[string]any{"items": items})
}

func (s *Server) watchGet(w http.ResponseWriter, r *http.Request) {
	if s.watches == nil {
		writeError(w, http.StatusServiceUnavailable, "automatic recording is unavailable")
		return
	}
	view, err := s.watches.GetContext(r.Context(), r.PathValue("id"))
	if err != nil {
		writeWatchError(w, err)
		return
	}
	items := []watch.View{view}
	s.projectWatchChannels(r.Context(), items)
	writeJSON(w, http.StatusOK, items[0])
}

// Channel labels come only from the validated public source projection of a
// recording linked to this watch. Never derive labels from watch input.
func (s *Server) projectWatchChannels(ctx context.Context, items []watch.View) {
	if s.products == nil || s.watches == nil || !s.canReadRecordings(ctx) {
		return
	}
	ids := make(map[string]bool, len(items))
	for _, item := range items {
		ids[item.ID] = true
	}
	latest := s.watches.LatestRecordingRelations(ids)
	for i := range items {
		if ctx.Err() != nil {
			return
		}
		relation, ok := latest[items[i].ID]
		if !ok {
			continue
		}
		if items[i].UpdatedAt.After(relation.CreatedAt) {
			// Enabling and disabling also update the definition timestamp.
			// Require a complete event trail back to the recording, and reject
			// labels after any edit that could have changed the target.
			events, err := s.watches.Events(items[i].ID, watch.MaxEventsPerWatch)
			if err != nil || !watchChannelUnchanged(events, items[i].UpdatedAt, relation.CreatedAt) {
				continue
			}
		}
		src, err := s.products.RecordingSource(relation.RecordingID, items[i].AdapterID)
		if err == nil && src != nil {
			items[i].ChannelName = src.ChannelName
		}
	}
}

func watchChannelUnchanged(events []watch.Event, updatedAt, recordedAt time.Time) bool {
	var latestMutation, anchored bool
	for _, event := range events {
		if !event.At.After(recordedAt) {
			anchored = true
		}
		switch event.Type {
		case "watch_updated":
			if event.At.After(recordedAt) {
				return false
			}
		case "watch_created", "watch_enabled", "watch_disabled":
			if event.At.Equal(updatedAt) {
				latestMutation = true
			}
		}
	}
	return anchored && latestMutation
}

func (s *Server) writeProjectedWatch(w http.ResponseWriter, r *http.Request, view watch.View) {
	items := []watch.View{view}
	s.projectWatchChannels(r.Context(), items)
	writeJSON(w, http.StatusOK, items[0])
}

func (s *Server) watchUpdate(w http.ResponseWriter, r *http.Request) {
	var request watch.Update
	if err := decodeJSONBody(w, r, 256<<10, &request); err != nil {
		writeError(w, http.StatusBadRequest, "invalid Watch request")
		return
	}
	if s.watches == nil {
		writeError(w, http.StatusServiceUnavailable, "automatic recording is unavailable")
		return
	}
	view, err := s.watches.Update(r.PathValue("id"), request)
	if err != nil {
		writeWatchError(w, err)
		return
	}
	s.auditMutation(w, r, "watch_updated", view.ID)
	s.writeProjectedWatch(w, r, view)
}

func (s *Server) watchDelete(w http.ResponseWriter, r *http.Request) {
	if s.watches == nil {
		writeError(w, http.StatusServiceUnavailable, "automatic recording is unavailable")
		return
	}
	id := r.PathValue("id")
	if err := s.watches.Delete(id); err != nil {
		writeWatchError(w, err)
		return
	}
	s.auditMutation(w, r, "watch_deleted", id)
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) watchEnable(w http.ResponseWriter, r *http.Request)  { s.watchSetEnabled(w, r, true) }
func (s *Server) watchDisable(w http.ResponseWriter, r *http.Request) { s.watchSetEnabled(w, r, false) }

func (s *Server) watchSetEnabled(w http.ResponseWriter, r *http.Request, enabled bool) {
	if s.watches == nil {
		writeError(w, http.StatusServiceUnavailable, "automatic recording is unavailable")
		return
	}
	view, err := s.watches.SetEnabled(r.PathValue("id"), enabled)
	if err != nil {
		writeWatchError(w, err)
		return
	}
	kind := "watch_enabled"
	if !enabled {
		kind = "watch_disabled"
	}
	s.auditMutation(w, r, kind, view.ID)
	s.writeProjectedWatch(w, r, view)
}

func (s *Server) watchCheck(w http.ResponseWriter, r *http.Request) {
	if s.watches == nil {
		writeError(w, http.StatusServiceUnavailable, "automatic recording is unavailable")
		return
	}
	id := r.PathValue("id")
	ctx, cancel := context.WithTimeout(r.Context(), 27*time.Second)
	defer cancel()
	if err := s.watches.ManualCheck(ctx, id); err != nil {
		writeWatchError(w, err)
		return
	}
	s.auditMutation(w, r, "manual_watch_check", id)
	view, err := s.watches.GetContext(r.Context(), id)
	if err != nil {
		writeWatchError(w, err)
		return
	}
	s.writeProjectedWatch(w, r, view)
}

func (s *Server) watchRecordings(w http.ResponseWriter, r *http.Request) {
	if s.watches == nil || s.manager == nil {
		writeError(w, http.StatusServiceUnavailable, "Watch recording history is unavailable")
		return
	}
	limit, err := watchQueryLimit(r, watch.MaxListLimit, 20)
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid Watch recording limit")
		return
	}
	relations, truncated, err := s.watches.RelationsPage(r.PathValue("id"), limit)
	if err != nil {
		writeWatchError(w, err)
		return
	}
	items := make([]recordingSummary, 0, len(relations))
	headers, ok := s.manager.(interface {
		GetManagementHeader(context.Context, string) (*domain.Recording, error)
	})
	for _, relation := range relations {
		var recording *domain.Recording
		var getErr error
		if ok && s.storage == nil {
			recording, getErr = headers.GetManagementHeader(r.Context(), relation.RecordingID)
		} else {
			recording, getErr = s.recordingSnapshot(r.Context(), relation.RecordingID)
		}
		// A Watch can outlive a deliberately deleted recording. Other
		// failures must not be presented as an empty or partial history.
		if errors.Is(getErr, storage.ErrNotFound) {
			continue
		}
		if getErr != nil {
			writeStorageError(w, getErr)
			return
		}
		items = append(items, s.recordingSummary(recording))
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": items, "truncated": truncated, "retention_limit": watch.RelationRetentionLimit})
}

func (s *Server) watchEvents(w http.ResponseWriter, r *http.Request) {
	if s.watches == nil {
		writeError(w, http.StatusServiceUnavailable, "Watch events are unavailable")
		return
	}
	limit, err := watchQueryLimit(r, watch.MaxEventsPerWatch, watch.MaxEventsPerWatch)
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid Watch event limit")
		return
	}
	items, err := s.watches.Events(r.PathValue("id"), limit)
	if err != nil {
		writeWatchError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": items})
}

func watchQueryLimit(r *http.Request, maximum, defaultValue int) (int, error) {
	value := r.URL.Query().Get("limit")
	if value == "" {
		return defaultValue, nil
	}
	limit, err := strconv.Atoi(value)
	if err != nil || limit < 1 || limit > maximum {
		return 0, errors.New("invalid limit")
	}
	return limit, nil
}

func writeWatchError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, watch.ErrNotFound):
		writeError(w, http.StatusNotFound, "Watch not found")
	case errors.Is(err, watch.ErrConflict), errors.Is(err, watch.ErrActiveRecording):
		writeError(w, http.StatusConflict, "Watch cannot be changed in its current state")
	case errors.Is(err, watch.ErrInvalid):
		writeError(w, http.StatusUnprocessableEntity, "Watch settings are invalid")
	case errors.Is(err, watch.ErrUnsupported):
		writeError(w, http.StatusNotImplemented, "This adapter does not support automatic recording")
	case errors.Is(err, watch.ErrQueueFull), errors.Is(err, watch.ErrServiceClosed):
		writeError(w, http.StatusServiceUnavailable, "Watch scheduler is temporarily unavailable")
	default:
		writeError(w, http.StatusServiceUnavailable, "Watch operation could not be completed")
	}
}
