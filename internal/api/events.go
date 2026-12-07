package api

import (
	"database/sql"
	"errors"
	"net/http"
	"strconv"
	"time"

	"github.com/alephmelo/nagare/internal/events"
)

func (s *Server) handleIngestEvent(w http.ResponseWriter, r *http.Request) {
	var candidate events.Event
	if err := decodeRequest(w, r, &candidate, events.MaxRequestBytes); err != nil {
		return
	}
	s.recordEvent(w, r, candidate)
}

func (s *Server) recordEvent(w http.ResponseWriter, r *http.Request, candidate events.Event) {
	event, created, err := s.store.IngestEvent(r.Context(), candidate, time.Now())
	var invalid *events.ValidationError
	switch {
	case errors.As(err, &invalid):
		http.Error(w, invalid.Error(), http.StatusBadRequest)
	case errors.Is(err, events.ErrConflict):
		http.Error(w, err.Error(), http.StatusConflict)
	case err != nil:
		http.Error(w, "unable to ingest event", http.StatusInternalServerError)
	default:
		if s.scheduler != nil {
			s.scheduler.RequestProgress()
		}
		if created {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusCreated)
		}
		writeJSON(w, event)
	}
}

func (s *Server) handleGetEvent(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil || id < 1 {
		http.Error(w, "event not found", http.StatusNotFound)
		return
	}
	event, err := s.store.GetEvent(r.Context(), id)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		http.Error(w, "event not found", http.StatusNotFound)
	case err != nil:
		http.Error(w, "unable to load event", http.StatusInternalServerError)
	default:
		writeJSON(w, event)
	}
}
