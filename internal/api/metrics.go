package api

import (
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/alephmelo/nagare/internal/mapid"
	"github.com/alephmelo/nagare/internal/models"
	"github.com/alephmelo/nagare/internal/scheduler"
)

// handleGetTaskMetrics returns metrics for a specific task instance.
// Route: GET /api/metrics/tasks/{taskInstanceID}
func (s *Server) handleGetTaskMetrics(w http.ResponseWriter, r *http.Request) {
	taskInstanceID := r.PathValue("id")
	if s.scheduler != nil {
		runIDs, resolveErr := s.store.GetRunIDsForTaskInstanceID(taskInstanceID)
		if resolveErr != nil {
			http.Error(w, "Metrics not found", http.StatusNotFound)
			return
		}
		resolved := false
		for _, runID := range runIDs {
			storageID, err := s.scheduler.ResolveTaskInstanceID(runID, taskInstanceID)
			if err == nil {
				taskInstanceID = storageID
				resolved = true
				break
			}
		}
		if len(runIDs) > 0 && !resolved {
			http.Error(w, "Metrics not found", http.StatusNotFound)
			return
		}
	}

	m, err := s.store.GetTaskMetrics(taskInstanceID)
	if err != nil {
		http.Error(w, "Metrics not found", http.StatusNotFound)
		return
	}
	task, taskErr := s.store.GetTaskInstance(m.TaskInstanceID)
	if taskErr == nil {
		m = projectTaskMetrics(m, *task)
	}
	writeJSON(w, m)
}

// handleGetRunMetrics returns all task metrics for a specific run.
// Route: GET /api/metrics/runs/{runID}
func (s *Server) handleGetRunMetrics(w http.ResponseWriter, r *http.Request) {
	runID := r.PathValue("id")

	metrics, err := s.store.GetMetricsByRunID(runID)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	filters, err := s.loadTaskFilters([]string{runID})
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	projected := make([]models.TaskMetrics, 0, len(metrics))
	for i := range metrics {
		if !filters[runID].includes(metrics[i].TaskID) {
			continue
		}
		task := models.TaskInstance{
			ID: metrics[i].TaskInstanceID, RunID: metrics[i].RunID, TaskID: metrics[i].TaskID,
		}
		projected = append(projected, *projectTaskMetrics(&metrics[i], task))
	}

	writeJSON(w, projected)
}

// handleGetDAGMetrics returns recent task metrics and aggregate stats for a DAG.
// Route: GET /api/metrics/dags/{dagID}?since=24h&limit=200
func (s *Server) handleGetDAGMetrics(w http.ResponseWriter, r *http.Request) {
	dagID := r.PathValue("id")

	since, limit := parseSinceAndLimit(r)

	agg, err := s.store.GetAggregateMetrics(dagID, since)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	series, err := s.store.GetMetricsTimeSeries(dagID, since, limit)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	series, err = s.projectCurrentTimeSeries(series)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	response := map[string]interface{}{
		"aggregate":   agg,
		"time_series": series,
	}
	writeJSON(w, response)
}

// handleGetMetricsOverview returns system-wide metrics for the Metrics dashboard.
// Route: GET /api/metrics/overview?since=24h
func (s *Server) handleGetMetricsOverview(w http.ResponseWriter, r *http.Request) {
	since, _ := parseSinceAndLimit(r)

	overview, err := s.store.GetOverviewMetrics(since)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	writeJSON(w, overview)
}

// handleGetMetricsTimeSeries returns global time-series data for charting.
// Route: GET /api/metrics/timeseries?dag_id=...&since=24h&limit=500
func (s *Server) handleGetMetricsTimeSeries(w http.ResponseWriter, r *http.Request) {
	dagID := r.URL.Query().Get("dag_id")
	since, limit := parseSinceAndLimit(r)

	series, err := s.store.GetMetricsTimeSeries(dagID, since, limit)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	series, err = s.projectCurrentTimeSeries(series)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	writeJSON(w, series)
}

func projectTaskMetrics(metrics *models.TaskMetrics, storageTask models.TaskInstance) *models.TaskMetrics {
	if metrics == nil {
		return nil
	}
	projected := *metrics
	identity := storageTask
	identity.ID = metrics.TaskInstanceID
	publicTask := scheduler.ProjectTaskInstance(identity)
	projected.TaskInstanceID = publicTask.ID
	projected.TaskID = scheduler.PublicTaskID(metrics.TaskID)
	return &projected
}

func (s *Server) projectCurrentTimeSeries(series []models.TimeSeriesPoint) ([]models.TimeSeriesPoint, error) {
	runIDs := make([]string, 0)
	seen := make(map[string]bool)
	for _, point := range series {
		if !seen[point.RunID] {
			runIDs = append(runIDs, point.RunID)
			seen[point.RunID] = true
		}
	}
	filters, err := s.loadTaskFilters(runIDs)
	if err != nil {
		return nil, err
	}
	projected := make([]models.TimeSeriesPoint, 0, len(series))
	for _, point := range series {
		if !filters[point.RunID].includes(point.TaskID) {
			continue
		}
		point.TaskID = scheduler.PublicTaskID(point.TaskID)
		projected = append(projected, point)
	}
	return projected, nil
}

type currentTaskFilter struct {
	dag         *models.DAGDef
	generations map[string]int
}

func newCurrentTaskFilter(dag *models.DAGDef, tasks []models.TaskInstance) currentTaskFilter {
	filter := currentTaskFilter{dag: dag}
	if dag == nil {
		return filter
	}
	filter.generations = make(map[string]int)
	for _, task := range tasks {
		if def := dag.FindTask(task.TaskID); def != nil && def.Type == "map" {
			filter.generations[task.TaskID] = task.Attempt
		}
	}
	return filter
}

func (f currentTaskFilter) includes(id string) bool {
	public, generation := mapid.Split(id)
	parent, child := mapid.SplitChild(public)
	if !child || f.dag == nil || f.dag.FindTask(public) != nil {
		return true
	}
	current, ok := f.generations[parent]
	return !ok || generation == current
}

func (s *Server) loadTaskFilters(runIDs []string) (map[string]currentTaskFilter, error) {
	filters := make(map[string]currentTaskFilter)
	if s.scheduler == nil || len(runIDs) == 0 {
		return filters, nil
	}
	runs, err := s.store.GetRunTaskIdentities(runIDs)
	if err != nil {
		return nil, err
	}
	for id, run := range runs {
		dag, _ := s.scheduler.GetDAG(run.DAGID)
		filters[id] = newCurrentTaskFilter(dag, run.Tasks)
	}
	return filters, nil
}

// parseSinceAndLimit accepts positive Go durations and an integer day suffix.
func parseSinceAndLimit(r *http.Request) (time.Time, int) {
	const defaultRange = 24 * time.Hour
	const maxRange = 365 * defaultRange
	input := r.URL.Query().Get("since")
	duration, err := time.ParseDuration(input)
	if days, hasSuffix := strings.CutSuffix(input, "d"); hasSuffix {
		days, daysErr := strconv.Atoi(days)
		if daysErr == nil && days > 0 && days <= 365 {
			duration, err = time.Duration(days)*defaultRange, nil
		}
	}
	if err != nil || duration <= 0 || duration > maxRange {
		duration = defaultRange
	}
	return time.Now().Add(-duration), queryInt(r, "limit", 500, 1000)
}
