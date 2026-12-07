package models

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
)

// RunStatus represents the state of a DagRun
type RunStatus string

const (
	RunRunning   RunStatus = "running"
	RunSuccess   RunStatus = "success"
	RunFailed    RunStatus = "failed"
	RunCancelled RunStatus = "cancelled"
)

// TaskStatus represents the state of a TaskInstance
type TaskStatus string

// SystemStats represents the high-level dashboard health metrics
type SystemStats struct {
	ActiveRuns    int `json:"active_runs"`
	FailedRuns24h int `json:"failed_runs_24h"`
	TotalRuns     int `json:"total_runs"`
}

const (
	TaskPending    TaskStatus = "pending"
	TaskQueued     TaskStatus = "queued"
	TaskRunning    TaskStatus = "running"
	TaskWaiting    TaskStatus = "waiting"
	TaskSkipped    TaskStatus = "skipped"
	TaskSuccess    TaskStatus = "success"
	TaskFailed     TaskStatus = "failed"
	TaskUpForRetry TaskStatus = "up_for_retry"
	TaskCancelled  TaskStatus = "cancelled"
)

// DagRun represents a single execution of a DAG
type DagRun struct {
	ID          string
	DAGID       string
	Status      RunStatus
	ExecDate    time.Time
	TriggerType string
	Conf        map[string]string // Dynamically extracted payloads as env variables
	Inputs      json.RawMessage   `json:"inputs,omitempty"`
	CreatedAt   time.Time
	CompletedAt *time.Time
}

// SetDAGPaused persists the paused/active state for a DAG.
// It upserts a row in dag_states so the state survives restarts.
func (s *Store) SetDAGPaused(dagID string, paused bool) error {
	pausedInt := 0
	if paused {
		pausedInt = 1
	}
	_, err := s.db.Exec(
		`INSERT INTO dag_states (dag_id, paused, updated_at)
		 VALUES (?, ?, ?)
		 ON CONFLICT(dag_id) DO UPDATE SET paused = excluded.paused, updated_at = excluded.updated_at`,
		dagID, pausedInt, time.Now().UTC(),
	)
	return err
}

// GetPausedDAGs returns the set of DAG IDs that are currently paused.
func (s *Store) GetPausedDAGs() (map[string]bool, error) {
	rows, err := s.db.Query(`SELECT dag_id FROM dag_states WHERE paused = 1`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	result := make(map[string]bool)
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		result[id] = true
	}
	return result, rows.Err()
}

// CreateDagRun inserts a new DagRun into the database
func (s *Store) CreateDagRun(run *DagRun) error {
	return createDagRunOn(s.db, run)
}

// CreateDagRunWithTasks creates a run and its complete initial task set as one
// transaction. A task conflict or insert error rolls back the run and every
// task inserted before it.
func (s *Store) CreateDagRunWithTasks(run *DagRun, tasks []TaskInstance) (err error) {
	for i := range tasks {
		if tasks[i].RunID != run.ID {
			return fmt.Errorf(
				"initial task %s belongs to run %s, want %s",
				tasks[i].ID, tasks[i].RunID, run.ID,
			)
		}
	}

	conn, finish, err := s.beginImmediate()
	if err != nil {
		return err
	}
	defer finish(&err)

	if err = createDagRunOn(conn, run); err != nil {
		return fmt.Errorf("create dag run %s: %w", run.ID, err)
	}
	for i := range tasks {
		task := tasks[i]
		if task.Attempt == 0 {
			task.Attempt = 1
		}
		if err = createTaskInstanceOn(conn, task); err != nil {
			return fmt.Errorf("create initial task instance %s: %w", task.ID, err)
		}
	}
	return nil
}

func createDagRunOn(q contextExecer, run *DagRun) error {
	confJSON, err := json.Marshal(run.Conf)
	if err != nil {
		return fmt.Errorf("encode run conf: %w", err)
	}
	if run.Conf == nil {
		confJSON = []byte("{}")
	}
	var inputs any
	if len(run.Inputs) != 0 {
		if len(run.Inputs) > 1<<20 || !json.Valid(run.Inputs) {
			return errors.New("run inputs must be valid JSON of at most 1 MiB")
		}
		inputs = string(run.Inputs)
	}

	query := `INSERT INTO dag_runs (id, dag_id, status, exec_date, trigger_type, conf, created_at, completed_at, inputs)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`
	_, err = q.ExecContext(
		context.Background(),
		query,
		run.ID, run.DAGID, run.Status, run.ExecDate.UTC(), run.TriggerType,
		string(confJSON), run.CreatedAt.UTC(), utcTime(run.CompletedAt), inputs,
	)
	return err
}

// CompareAndSetDagRunStatus applies a run transition only when the caller's
// observed status is still current. A completion time is set once when entering
// a terminal state and is preserved by replays and terminal-to-terminal
// transitions. Returning to running clears it.
func (s *Store) CompareAndSetDagRunStatus(runID string, observed, desired RunStatus, now time.Time) (bool, error) {
	return compareAndSetDagRunStatusOn(s.db, runID, observed, desired, now)
}

func compareAndSetDagRunStatusOn(
	q contextExecer,
	runID string,
	observed, desired RunStatus,
	now time.Time,
) (bool, error) {
	completedAt := now.UTC()
	result, err := q.ExecContext(
		context.Background(),
		`UPDATE dag_runs
		 SET status = ?,
		     completed_at = CASE
		       WHEN status = ? THEN completed_at
		       WHEN ? = ? THEN NULL
		       WHEN status = ? THEN ?
		       ELSE COALESCE(completed_at, ?)
		     END
		 WHERE id = ? AND status = ?`,
		desired,
		desired,
		desired, RunRunning,
		RunRunning, completedAt,
		completedAt,
		runID, observed,
	)
	if err != nil {
		return false, err
	}
	affected, err := result.RowsAffected()
	return affected == 1, err
}

// buildDagRunsWhere builds a shared WHERE clause for dag_runs queries.
func buildDagRunsWhere(dagID, status, triggerType string) (string, []interface{}) {
	var clauses []string
	var params []interface{}
	if dagID != "" && dagID != "all" {
		clauses = append(clauses, "dag_id = ?")
		params = append(params, dagID)
	}
	if status != "" && status != "all" {
		clauses = append(clauses, "status = ?")
		params = append(params, status)
	}
	if triggerType != "" && triggerType != "all" {
		clauses = append(clauses, "trigger_type = ?")
		params = append(params, triggerType)
	}
	where := ""
	if len(clauses) > 0 {
		where = "WHERE " + strings.Join(clauses, " AND ")
	}
	return where, params
}

// GetDagRuns retrieves recent DAG runs, optionally filtered by dagID, status, and triggerType, with pagination
func (s *Store) GetDagRuns(limit int, offset int, dagID string, status string, triggerType string) ([]DagRun, error) {
	where, params := buildDagRunsWhere(dagID, status, triggerType)
	query := fmt.Sprintf(`SELECT id, dag_id, status, exec_date, trigger_type, conf, created_at, completed_at, NULL FROM dag_runs %s ORDER BY created_at DESC LIMIT ? OFFSET ?`, where) //nolint:gosec // where contains only static column clauses with ? placeholders
	params = append(params, limit, offset)

	rows, err := s.db.Query(query, params...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return s.scanDagRuns(rows)
}

// GetDagRunsCount gets the total number of runs, optionally filtered by dagID, status, and triggerType
func (s *Store) GetDagRunsCount(dagID string, status string, triggerType string) (int, error) {
	where, params := buildDagRunsWhere(dagID, status, triggerType)
	query := fmt.Sprintf(`SELECT COUNT(*) FROM dag_runs %s`, where) //nolint:gosec // where contains only static column clauses with ? placeholders

	var count int
	err := s.db.QueryRow(query, params...).Scan(&count)
	return count, err
}

// LastScheduledExecution returns the persisted cron cursor for a DAG.
func (s *Store) LastScheduledExecution(dagID string) (time.Time, error) {
	var latest time.Time
	err := s.db.QueryRow(`SELECT exec_date FROM dag_runs
		WHERE dag_id = ? AND trigger_type = 'scheduled'
		ORDER BY julianday(exec_date) DESC LIMIT 1`, dagID).Scan(&latest)
	if errors.Is(err, sql.ErrNoRows) {
		return time.Time{}, nil
	}
	return latest, err
}

// GetSystemStats retrieves high-level metrics for the dashboard banner
func (s *Store) GetSystemStats() (*SystemStats, error) {
	stats := &SystemStats{}

	// 1. Total Runs
	err := s.db.QueryRow(`SELECT COUNT(*) FROM dag_runs`).Scan(&stats.TotalRuns)
	if err != nil {
		return nil, err
	}

	// 2. Active Runs
	err = s.db.QueryRow(`SELECT COUNT(*) FROM dag_runs WHERE status = ?`, RunRunning).Scan(&stats.ActiveRuns)
	if err != nil {
		return nil, err
	}

	// 3. Failed Runs in last 24h
	// The range uses the same timestamp expression as the legacy-compatible index.
	yesterday := time.Now().UTC().Add(-24 * time.Hour).Format(time.RFC3339)
	err = s.db.QueryRow(
		`SELECT COUNT(*) FROM dag_runs WHERE status = ? AND julianday(created_at) >= julianday(?)`,
		RunFailed, yesterday,
	).Scan(&stats.FailedRuns24h)
	if err != nil {
		return nil, err
	}

	return stats, nil
}

// GetActiveDagRuns retrieves all DAG runs currently marked as 'running'.
func (s *Store) GetActiveDagRuns() ([]DagRun, error) {
	query := `SELECT id, dag_id, status, exec_date, trigger_type, conf, created_at, completed_at, NULL FROM dag_runs WHERE status = ?`
	rows, err := s.db.Query(query, RunRunning)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return s.scanDagRuns(rows)
}

// scanDagRuns is a shared helper to scan rows into []DagRun.
func (s *Store) scanDagRuns(rows *sql.Rows) ([]DagRun, error) {
	runs := make([]DagRun, 0)
	for rows.Next() {
		var r DagRun
		var confStr, inputs sql.NullString
		if err := rows.Scan(&r.ID, &r.DAGID, &r.Status, &r.ExecDate, &r.TriggerType, &confStr, &r.CreatedAt, &r.CompletedAt, &inputs); err != nil {
			return nil, err
		}
		if confStr.Valid && confStr.String != "" {
			if err := json.Unmarshal([]byte(confStr.String), &r.Conf); err != nil {
				return nil, fmt.Errorf("decode conf for run %s: %w", r.ID, err)
			}
		}
		if inputs.Valid {
			r.Inputs = json.RawMessage(inputs.String)
		}
		runs = append(runs, r)
	}
	return runs, rows.Err()
}

// GetDagRun retrieves a DagRun by ID
func (s *Store) GetDagRun(runID string) (*DagRun, error) {
	return s.getDagRun(runID, true)
}

// GetDagRunState loads run metadata and environment projection for dispatch.
func (s *Store) GetDagRunState(runID string) (*DagRun, error) {
	return s.getDagRun(runID, false)
}

func (s *Store) getDagRun(runID string, includeInputs bool) (*DagRun, error) {
	query := `SELECT id, dag_id, status, exec_date, trigger_type, conf, created_at, completed_at, CASE WHEN ? THEN inputs ELSE NULL END FROM dag_runs WHERE id = ?`
	rows, err := s.db.Query(query, includeInputs, runID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	results, err := s.scanDagRuns(rows)
	if err != nil {
		return nil, err
	}
	if len(results) == 0 {
		return nil, sql.ErrNoRows
	}
	return &results[0], nil
}
