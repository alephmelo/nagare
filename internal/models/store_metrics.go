package models

import (
	"database/sql"
	"encoding/json"
	"time"
)

// TaskMetrics stores resource usage captured during a task execution.
type TaskMetrics struct {
	TaskInstanceID  string
	RunID           string
	DAGID           string
	TaskID          string
	DurationMs      int64
	CpuUserMs       int64
	CpuSystemMs     int64
	PeakMemoryBytes int64
	ExitCode        int
	ExecutorType    string // "local" or "docker"
	CreatedAt       time.Time
}

// AggregateMetrics holds pre-computed aggregate stats for a DAG.
type AggregateMetrics struct {
	DAGID          string  `json:"dag_id"`
	RunCount       int     `json:"run_count"`
	AvgDurationMs  float64 `json:"avg_duration_ms"`
	P50DurationMs  float64 `json:"p50_duration_ms"`
	P95DurationMs  float64 `json:"p95_duration_ms"`
	MaxDurationMs  float64 `json:"max_duration_ms"`
	AvgMemoryBytes float64 `json:"avg_memory_bytes"`
	MaxMemoryBytes int64   `json:"max_memory_bytes"`
	AvgCpuMs       float64 `json:"avg_cpu_ms"`
	SuccessRate    float64 `json:"success_rate"`
}

// TimeSeriesPoint is a single data point for charting.
type TimeSeriesPoint struct {
	Timestamp   time.Time `json:"timestamp"`
	DurationMs  int64     `json:"duration_ms"`
	MemoryBytes int64     `json:"memory_bytes"`
	CpuMs       int64     `json:"cpu_ms"`
	TaskID      string    `json:"task_id"`
	RunID       string    `json:"run_id"`
	Status      string    `json:"status"`
}

// InsertTaskMetrics persists resource usage captured during a task execution.
func (s *Store) InsertTaskMetrics(m *TaskMetrics) error {
	query := `
		INSERT INTO task_metrics
			(task_instance_id, run_id, dag_id, task_id, duration_ms, cpu_user_ms, cpu_system_ms, peak_memory_bytes, exit_code, executor_type, created_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(task_instance_id) DO UPDATE SET
			duration_ms       = excluded.duration_ms,
			cpu_user_ms       = excluded.cpu_user_ms,
			cpu_system_ms     = excluded.cpu_system_ms,
			peak_memory_bytes = excluded.peak_memory_bytes,
			exit_code         = excluded.exit_code,
			executor_type     = excluded.executor_type`
	_, err := s.db.Exec(query,
		m.TaskInstanceID, m.RunID, m.DAGID, m.TaskID,
		m.DurationMs, m.CpuUserMs, m.CpuSystemMs, m.PeakMemoryBytes,
		m.ExitCode, m.ExecutorType, m.CreatedAt.UTC(),
	)
	return err
}

// GetTaskMetrics retrieves metrics for a specific task instance.
func (s *Store) GetTaskMetrics(taskInstanceID string) (*TaskMetrics, error) {
	query := `
		SELECT task_instance_id, run_id, dag_id, task_id, duration_ms, cpu_user_ms, cpu_system_ms, peak_memory_bytes, exit_code, executor_type, created_at
		FROM task_metrics WHERE task_instance_id = ?`
	row := s.db.QueryRow(query, taskInstanceID)
	var m TaskMetrics
	err := row.Scan(&m.TaskInstanceID, &m.RunID, &m.DAGID, &m.TaskID,
		&m.DurationMs, &m.CpuUserMs, &m.CpuSystemMs, &m.PeakMemoryBytes,
		&m.ExitCode, &m.ExecutorType, &m.CreatedAt)
	if err != nil {
		return nil, err
	}
	return &m, nil
}

// GetMetricsByRunID retrieves all task metrics for a specific DAG run.
func (s *Store) GetMetricsByRunID(runID string) ([]TaskMetrics, error) {
	query := `
		SELECT task_instance_id, run_id, dag_id, task_id, duration_ms, cpu_user_ms, cpu_system_ms, peak_memory_bytes, exit_code, executor_type, created_at
		FROM task_metrics WHERE run_id = ? ORDER BY created_at ASC`
	rows, err := s.db.Query(query, runID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return s.scanTaskMetrics(rows)
}

// GetMetricsByDAGID retrieves the most recent N task metrics for a given DAG.
func (s *Store) GetMetricsByDAGID(dagID string, limit int) ([]TaskMetrics, error) {
	query := `
		SELECT task_instance_id, run_id, dag_id, task_id, duration_ms, cpu_user_ms, cpu_system_ms, peak_memory_bytes, exit_code, executor_type, created_at
		FROM task_metrics WHERE dag_id = ? ORDER BY created_at DESC LIMIT ?`
	rows, err := s.db.Query(query, dagID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return s.scanTaskMetrics(rows)
}

// GetAggregateMetrics returns aggregate statistics for a DAG since a given time.
// Percentile approximations use SQLite's built-in ordering (no extension needed).
func (s *Store) GetAggregateMetrics(dagID string, since time.Time) (*AggregateMetrics, error) {
	since = since.UTC()

	var agg AggregateMetrics
	agg.DAGID = dagID

	// Basic aggregates
	baseQuery := `
		SELECT
			COUNT(*),
			COALESCE(AVG(duration_ms), 0),
			COALESCE(MAX(duration_ms), 0),
			COALESCE(AVG(peak_memory_bytes), 0),
			COALESCE(MAX(peak_memory_bytes), 0),
			COALESCE(AVG(cpu_user_ms + cpu_system_ms), 0),
			COALESCE(SUM(CASE WHEN exit_code = 0 THEN 1 ELSE 0 END) * 1.0 / COUNT(*), 0)
		FROM task_metrics
		WHERE dag_id = ? AND julianday(created_at) >= julianday(?)`

	err := s.db.QueryRow(baseQuery, dagID, since).Scan(
		&agg.RunCount, &agg.AvgDurationMs, &agg.MaxDurationMs,
		&agg.AvgMemoryBytes, &agg.MaxMemoryBytes,
		&agg.AvgCpuMs, &agg.SuccessRate,
	)
	if err != nil {
		return nil, err
	}

	if agg.RunCount == 0 {
		return &agg, nil
	}

	// P50 approximation
	p50Offset := agg.RunCount / 2
	p50Query := `SELECT duration_ms FROM task_metrics WHERE dag_id = ? AND julianday(created_at) >= julianday(?) ORDER BY duration_ms LIMIT 1 OFFSET ?`
	_ = s.db.QueryRow(p50Query, dagID, since, p50Offset).Scan(&agg.P50DurationMs)

	// P95 approximation
	p95Offset := int(float64(agg.RunCount) * 0.95)
	if p95Offset >= agg.RunCount {
		p95Offset = agg.RunCount - 1
	}
	p95Query := `SELECT duration_ms FROM task_metrics WHERE dag_id = ? AND julianday(created_at) >= julianday(?) ORDER BY duration_ms LIMIT 1 OFFSET ?`
	_ = s.db.QueryRow(p95Query, dagID, since, p95Offset).Scan(&agg.P95DurationMs)

	return &agg, nil
}

// GetMetricsTimeSeries returns time-series data points for a DAG (or all DAGs if dagID is empty).
// Points are ordered chronologically, limited to the given count.
func (s *Store) GetMetricsTimeSeries(dagID string, since time.Time, limit int) ([]TimeSeriesPoint, error) {
	since = since.UTC()

	var rows *sql.Rows
	var err error

	if dagID == "" {
		rows, err = s.db.Query(`
			SELECT tm.created_at, tm.duration_ms, tm.peak_memory_bytes, tm.cpu_user_ms+tm.cpu_system_ms, tm.task_id, tm.run_id, ti.status
			FROM task_metrics tm
			LEFT JOIN task_instances ti ON ti.id = tm.task_instance_id
			WHERE julianday(tm.created_at) >= julianday(?)
			ORDER BY tm.created_at ASC LIMIT ?`, since, limit)
	} else {
		rows, err = s.db.Query(`
			SELECT tm.created_at, tm.duration_ms, tm.peak_memory_bytes, tm.cpu_user_ms+tm.cpu_system_ms, tm.task_id, tm.run_id, ti.status
			FROM task_metrics tm
			LEFT JOIN task_instances ti ON ti.id = tm.task_instance_id
			WHERE tm.dag_id = ? AND julianday(tm.created_at) >= julianday(?)
			ORDER BY tm.created_at ASC LIMIT ?`, dagID, since, limit)
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var points []TimeSeriesPoint
	for rows.Next() {
		var p TimeSeriesPoint
		var status sql.NullString
		if err := rows.Scan(&p.Timestamp, &p.DurationMs, &p.MemoryBytes, &p.CpuMs, &p.TaskID, &p.RunID, &status); err != nil {
			return nil, err
		}
		if status.Valid {
			p.Status = status.String
		}
		points = append(points, p)
	}
	return points, rows.Err()
}

// GetOverviewMetrics returns system-wide aggregate metrics across all DAGs.
func (s *Store) GetOverviewMetrics(since time.Time) (map[string]interface{}, error) {
	since = since.UTC()

	var totalTasks int
	var avgDuration, maxMemory, totalCpu, successRate float64

	err := s.db.QueryRow(`
		SELECT
			COUNT(*),
			COALESCE(AVG(duration_ms), 0),
			COALESCE(MAX(peak_memory_bytes), 0),
			COALESCE(SUM(cpu_user_ms + cpu_system_ms), 0),
			COALESCE(AVG(exit_code = 0), 0)
		FROM task_metrics WHERE julianday(created_at) >= julianday(?)`, since).Scan(
		&totalTasks, &avgDuration, &maxMemory, &totalCpu, &successRate,
	)
	if err != nil {
		return nil, err
	}

	// Per-DAG aggregates for the table
	dagRows, err := s.db.Query(`
		SELECT dag_id, COUNT(*), COALESCE(AVG(duration_ms),0), COALESCE(MAX(duration_ms),0),
			COALESCE(AVG(peak_memory_bytes),0), COALESCE(MAX(peak_memory_bytes),0),
			COALESCE(SUM(CASE WHEN exit_code=0 THEN 1 ELSE 0 END)*1.0/COUNT(*),0)
		FROM task_metrics WHERE julianday(created_at) >= julianday(?)
		GROUP BY dag_id ORDER BY COUNT(*) DESC`, since)
	if err != nil {
		return nil, err
	}
	defer dagRows.Close()

	type dagStat struct {
		DAGID          string  `json:"dag_id"`
		Count          int     `json:"count"`
		AvgDurationMs  float64 `json:"avg_duration_ms"`
		MaxDurationMs  float64 `json:"max_duration_ms"`
		AvgMemoryBytes float64 `json:"avg_memory_bytes"`
		MaxMemoryBytes float64 `json:"max_memory_bytes"`
		SuccessRate    float64 `json:"success_rate"`
	}
	dagStats := make([]dagStat, 0)
	for dagRows.Next() {
		var d dagStat
		if err := dagRows.Scan(&d.DAGID, &d.Count, &d.AvgDurationMs, &d.MaxDurationMs,
			&d.AvgMemoryBytes, &d.MaxMemoryBytes, &d.SuccessRate); err != nil {
			return nil, err
		}
		dagStats = append(dagStats, d)
	}
	if err := dagRows.Err(); err != nil {
		return nil, err
	}
	dagRows.Close()

	// Top 10 slowest tasks
	slowRows, err := s.db.Query(`
		SELECT task_instance_id, dag_id, task_id, run_id, duration_ms, peak_memory_bytes, exit_code, created_at
		FROM task_metrics WHERE julianday(created_at) >= julianday(?)
		ORDER BY duration_ms DESC LIMIT 10`, since)
	if err != nil {
		return nil, err
	}
	defer slowRows.Close()

	type slowTask struct {
		TaskInstanceID  string    `json:"task_instance_id"`
		DAGID           string    `json:"dag_id"`
		TaskID          string    `json:"task_id"`
		RunID           string    `json:"run_id"`
		DurationMs      int64     `json:"duration_ms"`
		PeakMemoryBytes int64     `json:"peak_memory_bytes"`
		ExitCode        int       `json:"exit_code"`
		CreatedAt       time.Time `json:"created_at"`
	}
	slowTasks := make([]slowTask, 0)
	for slowRows.Next() {
		var t slowTask
		if err := slowRows.Scan(&t.TaskInstanceID, &t.DAGID, &t.TaskID, &t.RunID,
			&t.DurationMs, &t.PeakMemoryBytes, &t.ExitCode, &t.CreatedAt); err != nil {
			return nil, err
		}
		slowTasks = append(slowTasks, t)
	}
	if err := slowRows.Err(); err != nil {
		return nil, err
	}

	return map[string]interface{}{
		"total_tasks":      totalTasks,
		"avg_duration_ms":  avgDuration,
		"max_memory_bytes": maxMemory,
		"total_cpu_ms":     totalCpu,
		"success_rate":     successRate,
		"dag_stats":        dagStats,
		"slowest_tasks":    slowTasks,
	}, nil
}

// RunTaskIdentities gives projection queries the latest logical task identities
// for multiple runs without reading their output or doing a query per run.
type RunTaskIdentities struct {
	DAGID string
	Tasks []TaskInstance
}

func (s *Store) GetRunTaskIdentities(runIDs []string) (map[string]RunTaskIdentities, error) {
	encoded, err := json.Marshal(runIDs)
	if err != nil {
		return nil, err
	}
	rows, err := s.db.Query(`SELECT ti.run_id, dr.dag_id, ti.task_id, MAX(ti.attempt)
		FROM task_instances ti JOIN dag_runs dr ON ti.run_id = dr.id
		WHERE ti.run_id IN (SELECT value FROM json_each(?))
		GROUP BY ti.run_id, ti.task_id`, string(encoded))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	runs := make(map[string]RunTaskIdentities)
	for rows.Next() {
		var instance TaskInstance
		var dagID string
		if err := rows.Scan(&instance.RunID, &dagID, &instance.TaskID, &instance.Attempt); err != nil {
			return nil, err
		}
		run := runs[instance.RunID]
		run.DAGID = dagID
		run.Tasks = append(run.Tasks, instance)
		runs[instance.RunID] = run
	}
	return runs, rows.Err()
}

// scanTaskMetrics is a shared helper to scan rows into []TaskMetrics.
func (s *Store) scanTaskMetrics(rows *sql.Rows) ([]TaskMetrics, error) {
	var metrics []TaskMetrics
	for rows.Next() {
		var m TaskMetrics
		if err := rows.Scan(&m.TaskInstanceID, &m.RunID, &m.DAGID, &m.TaskID,
			&m.DurationMs, &m.CpuUserMs, &m.CpuSystemMs, &m.PeakMemoryBytes,
			&m.ExitCode, &m.ExecutorType, &m.CreatedAt); err != nil {
			return nil, err
		}
		metrics = append(metrics, m)
	}
	return metrics, rows.Err()
}
