package api

import (
	"database/sql"
	"errors"
	"net/http"

	"github.com/alephmelo/nagare/internal/models"
	"github.com/alephmelo/nagare/internal/runinspection"
	"github.com/alephmelo/nagare/internal/scheduler"
)

// enrichedTask extends a TaskInstance with its command from the DAG definition
// and optional resource metrics.
type enrichedTask struct {
	models.TaskInstance
	Command string              `json:"Command"`
	Metrics *models.TaskMetrics `json:"Metrics,omitempty"`
}

type inspectionDefinitions struct {
	scheduler *scheduler.Scheduler
}

func (d inspectionDefinitions) DAG(id string) (*models.DAGDef, bool) {
	return d.scheduler.GetDAG(id)
}

func (s *Server) handleGetRuns(w http.ResponseWriter, r *http.Request) {
	query := r.URL.Query()

	page := queryInt(r, "page", 1, 1_000_000)
	limit := queryInt(r, "limit", 10, 1000)

	dagID := query.Get("dag_id")
	if dagID == "all" {
		dagID = ""
	}

	status := query.Get("status")
	if status == "all" {
		status = ""
	}

	trigger := query.Get("trigger")
	if trigger == "all" {
		trigger = ""
	}

	offset := (page - 1) * limit

	runs, err := s.store.GetDagRuns(limit, offset, dagID, status, trigger)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	total, err := s.store.GetDagRunsCount(dagID, status, trigger)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	response := map[string]interface{}{
		"data":  runs,
		"total": total,
	}

	writeJSON(w, response)
}

func (s *Server) handleGetStats(w http.ResponseWriter, r *http.Request) {
	stats, err := s.store.GetSystemStats()
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	dagsMap := s.scheduler.GetDAGs()

	response := map[string]interface{}{
		"active_runs":     stats.ActiveRuns,
		"failed_runs_24h": stats.FailedRuns24h,
		"total_runs":      stats.TotalRuns,
		"loaded_dags":     len(dagsMap),
	}

	writeJSON(w, response)
}

func (s *Server) handleGetRun(w http.ResponseWriter, r *http.Request) {
	// Route: GET /api/runs/{runID}
	runID := r.PathValue("id")

	run, err := s.store.GetDagRun(runID)
	if err != nil {
		http.Error(w, err.Error(), http.StatusNotFound)
		return
	}

	writeJSON(w, run)
}

// handleGetRunInspection exposes the cohesive lifecycle read used by the run
// page. Existing run/task endpoints remain as compatibility contracts.
func (s *Server) handleGetRunInspection(w http.ResponseWriter, r *http.Request) {
	query := runinspection.NewQuery(s.store, inspectionDefinitions{scheduler: s.scheduler})
	inspection, err := query.InspectWithOutput(r.Context(), r.PathValue("runID"), r.URL.Query().Get("include_output") != "false")
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			http.Error(w, err.Error(), http.StatusNotFound)
			return
		}
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	writeJSON(w, inspection)
}

func (s *Server) handleGetRunTasks(w http.ResponseWriter, r *http.Request) {
	// Simple path parameter extraction (e.g. /api/runs/run_1/tasks)
	runID := r.PathValue("runID")

	tasks, err := s.store.GetTaskInstancesByRun(runID)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	run, err := s.store.GetDagRunState(runID)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	dag, ok := s.scheduler.GetDAG(run.DAGID)

	metrics, err := s.store.GetMetricsByRunID(runID)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	byAttempt := make(map[string]*models.TaskMetrics, len(metrics))
	for i := range metrics {
		byAttempt[metrics[i].TaskInstanceID] = &metrics[i]
	}
	filter := newCurrentTaskFilter(dag, tasks)

	enriched := make([]enrichedTask, 0, len(tasks))
	for _, task := range tasks {
		if !filter.includes(task.TaskID) {
			continue
		}
		projected := scheduler.ProjectTaskInstance(task)
		enriched = append(enriched, enrichedTask{
			TaskInstance: projected,
			Command:      resolveTaskCommand(dag, ok, task.TaskID),
			Metrics:      projectTaskMetrics(byAttempt[task.ID], task),
		})
	}

	writeJSON(w, enriched)
}

func (s *Server) handleGetTaskAttempts(w http.ResponseWriter, r *http.Request) {
	// Route: /api/runs/{runID}/tasks/{taskID}/attempts
	runID := r.PathValue("runID")
	taskID := r.PathValue("taskID")
	storageTaskID, err := s.scheduler.ResolveTaskID(runID, taskID)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	attempts, err := s.store.GetTaskAttempts(runID, storageTaskID)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	run, err := s.store.GetDagRunState(runID)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	dag, ok := s.scheduler.GetDAG(run.DAGID)

	enriched := make([]enrichedTask, 0, len(attempts))
	for _, t := range attempts {
		t = scheduler.ProjectTaskInstance(t)
		enriched = append(enriched, enrichedTask{
			TaskInstance: t,
			Command:      resolveTaskCommand(dag, ok, t.TaskID),
		})
	}

	writeJSON(w, enriched)
}

// resolveTaskCommand returns the configured command template.
func resolveTaskCommand(dag *models.DAGDef, dagFound bool, taskID string) string {
	if dagFound && dag != nil {
		if task := dag.FindTaskForInstance(taskID); task != nil {
			return task.Command
		}
	}
	return ""
}

func (s *Server) handleRetryTask(w http.ResponseWriter, r *http.Request) {
	// Route mapping: /api/runs/{run_id}/tasks/{task_id}/retry
	runID := r.PathValue("runID")
	taskID := r.PathValue("taskID")

	err := s.scheduler.RetryTask(runID, taskID)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	writeJSON(w, map[string]string{"message": "Task queued for retry successfully"})
}

func (s *Server) handleKillRun(w http.ResponseWriter, r *http.Request) {
	runID := r.PathValue("id")

	err := s.scheduler.KillDagRun(runID, s.taskStopper())
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	writeJSON(w, map[string]string{"message": "Run killed successfully"})
}

func (s *Server) handleKillTask(w http.ResponseWriter, r *http.Request) {
	runID := r.PathValue("runID")
	taskID := r.PathValue("taskID")

	err := s.scheduler.CancelTask(runID, taskID, s.taskStopper())
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	writeJSON(w, map[string]string{"message": "Task killed successfully"})
}

func (s *Server) taskStopper() interface{ KillTask(string) error } {
	if s.pool == nil {
		return nil
	}
	return s.pool
}
