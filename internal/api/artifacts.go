package api

import (
	"database/sql"
	"errors"
	"net/http"
	"time"

	"github.com/alephmelo/nagare/internal/artifacts"
	"github.com/alephmelo/nagare/internal/models"
)

func (s *Server) handleRunInputs(w http.ResponseWriter, r *http.Request) {
	run, err := s.store.GetDagRun(r.PathValue("runID"))
	if errors.Is(err, sql.ErrNoRows) {
		http.Error(w, "run not found", http.StatusNotFound)
		return
	}
	if err != nil {
		http.Error(w, "unable to load run inputs", http.StatusInternalServerError)
		return
	}
	writeJSON(w, run.Inputs)
}

func (s *Server) handleListArtifacts(w http.ResponseWriter, r *http.Request) {
	records, err := s.store.ListArtifacts(r.Context(), r.PathValue("runID"))
	if errors.Is(err, sql.ErrNoRows) {
		http.Error(w, "run not found", http.StatusNotFound)
		return
	}
	if err != nil {
		http.Error(w, "unable to load artifacts", http.StatusInternalServerError)
		return
	}
	writeJSON(w, records)
}

func (s *Server) handleGetArtifact(w http.ResponseWriter, r *http.Request) {
	record, err := s.store.GetArtifact(r.Context(), r.PathValue("runID"), r.PathValue("artifactID"))
	if errors.Is(err, artifacts.ErrNotFound) {
		http.Error(w, "artifact not found", http.StatusNotFound)
		return
	}
	if err != nil {
		http.Error(w, "unable to load artifact", http.StatusInternalServerError)
		return
	}
	writeJSON(w, record)
}

func (s *Server) handlePublishArtifact(w http.ResponseWriter, r *http.Request) {
	var candidate artifacts.Record
	if err := decodeRequest(w, r, &candidate, artifacts.MaxRequestBytes); err != nil {
		return
	}
	if candidate.Producer.RunID != r.PathValue("runID") {
		http.Error(w, "artifact producer must belong to the requested run", http.StatusBadRequest)
		return
	}
	record, created, err := s.store.PublishArtifact(r.Context(), candidate, time.Now())
	if err != nil {
		writePublicationError(w, err)
		return
	}
	if created {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
	}
	writeJSON(w, record)
}

func writePublicationError(w http.ResponseWriter, err error) {
	var invalid *artifacts.ValidationError
	status, message := http.StatusInternalServerError, "unable to publish artifact"
	switch {
	case errors.As(err, &invalid):
		status, message = http.StatusBadRequest, err.Error()
	case errors.Is(err, artifacts.ErrProducerNotFound):
		status, message = http.StatusNotFound, "artifact producer not found"
	case errors.Is(err, artifacts.ErrConflict), errors.Is(err, models.ErrArtifactProducerInactive):
		status, message = http.StatusConflict, err.Error()
	case errors.Is(err, artifacts.ErrLimit):
		status, message = http.StatusUnprocessableEntity, err.Error()
	}
	http.Error(w, message, status)
}
