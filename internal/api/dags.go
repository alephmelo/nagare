package api

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"sort"
	"strings"

	"github.com/alephmelo/nagare/internal/models"
)

func (s *Server) handleGetDAGs(w http.ResponseWriter, r *http.Request) {
	dagsMap := s.scheduler.GetDAGs()

	type DAGResponse struct {
		*models.DAGDef
		Paused bool `json:"Paused"`
	}

	// Convert map to slice for frontend convenience
	dagsList := make([]DAGResponse, 0, len(dagsMap))
	for _, dag := range dagsMap {
		dagsList = append(dagsList, DAGResponse{
			DAGDef: dag,
			Paused: s.scheduler.IsDAGPaused(dag.ID),
		})
	}

	sort.Slice(dagsList, func(i, j int) bool {
		return dagsList[i].ID < dagsList[j].ID
	})

	writeJSON(w, dagsList)
}

func (s *Server) handleGetDAGErrors(w http.ResponseWriter, r *http.Request) {
	errorsMap := s.scheduler.GetDAGErrors()

	writeJSON(w, errorsMap)
}

// handleGetDAGYAML serves the loaded, redacted YAML source of a DAG.
func (s *Server) handleGetDAGYAML(w http.ResponseWriter, r *http.Request) {
	source, ok := s.scheduler.DAGSource(r.PathValue("id"))
	if !ok {
		http.Error(w, "DAG source not found", http.StatusNotFound)
		return
	}
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	_, _ = io.WriteString(w, source) //nolint:gosec // G705: A nosniff plain-text response serves loaded YAML.
}

func (s *Server) handleTriggerDAG(w http.ResponseWriter, r *http.Request) {
	var request struct {
		Conf   map[string]string `json:"conf"`
		Inputs json.RawMessage   `json:"inputs"`
	}
	if err := decodeRequest(w, r, &request, 1<<20); err != nil {
		return
	}
	for key, value := range request.Conf {
		if !models.ValidWebhookEnvKey(key) || strings.ContainsRune(value, 0) {
			http.Error(w, "invalid environment input", http.StatusBadRequest)
			return
		}
	}
	dagID := r.PathValue("id")
	if _, ok := s.scheduler.GetDAG(dagID); !ok {
		http.Error(w, "DAG not found", http.StatusNotFound)
		return
	}
	run, err := s.scheduler.TriggerDAGWithInputs(dagID, "manual", request.Conf, request.Inputs)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	writeJSON(w, run)
}

func decodeRequest(w http.ResponseWriter, r *http.Request, request any, maxBytes int64) error {
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBytes))
	decoder.DisallowUnknownFields()
	err := decoder.Decode(request)
	if errors.Is(err, io.EOF) {
		return nil
	}
	if err == nil {
		var extra json.RawMessage
		err = decoder.Decode(&extra)
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err == nil {
			err = errors.New("expected a single JSON object")
		}
	}
	writeBodyError(w, err)
	return err
}

func writeBodyError(w http.ResponseWriter, err error) {
	var tooLarge *http.MaxBytesError
	if errors.As(err, &tooLarge) {
		http.Error(w, "request body too large", http.StatusRequestEntityTooLarge)
		return
	}
	http.Error(w, "invalid request body", http.StatusBadRequest)
}

// handlePauseDAG handles POST /api/dags/{id}/pause
func (s *Server) handlePauseDAG(w http.ResponseWriter, r *http.Request) {
	dagID := r.PathValue("id")

	if err := s.scheduler.PauseDAG(dagID); err != nil {
		http.Error(w, err.Error(), http.StatusNotFound)
		return
	}

	writeJSON(w, map[string]interface{}{"dag_id": dagID, "paused": true})
}

// handleActivateDAG handles POST /api/dags/{id}/activate
func (s *Server) handleActivateDAG(w http.ResponseWriter, r *http.Request) {
	dagID := r.PathValue("id")

	if err := s.scheduler.ActivateDAG(dagID); err != nil {
		http.Error(w, err.Error(), http.StatusNotFound)
		return
	}

	writeJSON(w, map[string]interface{}{"dag_id": dagID, "paused": false})
}
