package api

import (
	"net/http"
)

// handleAutoscalerStatus returns a snapshot of the autoscaler's current state.
// Route: GET /api/autoscaler/status
func (s *Server) handleAutoscalerStatus(w http.ResponseWriter, r *http.Request) {
	if s.as == nil {
		http.Error(w, "autoscaler not configured", http.StatusServiceUnavailable)
		return
	}
	snap := s.as.Status()
	writeJSON(w, snap)
}

// handleAutoscalerCosts returns aggregate cost metrics for all cloud instances.
// Route: GET /api/autoscaler/costs
func (s *Server) handleAutoscalerCosts(w http.ResponseWriter, r *http.Request) {
	summary, err := s.store.GetCloudCostSummary()
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	writeJSON(w, summary)
}
