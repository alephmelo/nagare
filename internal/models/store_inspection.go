package models

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/alephmelo/nagare/internal/events"
)

// RunInspectionInputs is the persisted portion of a run detail read. Keeping
// this bulk read in Store prevents read-model callers from issuing one query
// per task or metric.
type RunInspectionInputs struct {
	Run      DagRun
	Attempts []TaskInstance
	Metrics  []TaskMetrics
	Waits    map[string]events.Wait
}

// GetRunInspectionInputs reads all lifecycle rows needed to inspect one run.
// The individual statements share a read transaction, so an active run cannot
// produce a response containing attempts and metrics from different snapshots.
func (s *Store) GetRunInspectionInputs(ctx context.Context, runID string) (*RunInspectionInputs, error) {
	return s.ReadRunInspectionInputs(ctx, runID, true)
}

// ReadRunInspectionInputs skips log bodies when only lifecycle metadata is needed.
func (s *Store) ReadRunInspectionInputs(ctx context.Context, runID string, includeOutput bool) (*RunInspectionInputs, error) {
	return s.getRunInspectionInputs(ctx, runID, includeOutput, nil)
}

func (s *Store) getRunInspectionInputs(
	ctx context.Context,
	runID string,
	includeOutput bool,
	afterRunRead func(),
) (*RunInspectionInputs, error) {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback() //nolint:errcheck

	var result RunInspectionInputs
	var confJSON sql.NullString
	err = tx.QueryRowContext(ctx, `
		SELECT id, dag_id, status, exec_date, trigger_type, conf, created_at, completed_at
		FROM dag_runs WHERE id = ?`, runID).Scan(
		&result.Run.ID, &result.Run.DAGID, &result.Run.Status,
		&result.Run.ExecDate, &result.Run.TriggerType, &confJSON,
		&result.Run.CreatedAt, &result.Run.CompletedAt,
	)
	if err != nil {
		return nil, err
	}
	if afterRunRead != nil {
		afterRunRead()
	}
	if confJSON.Valid && confJSON.String != "" {
		if err := json.Unmarshal([]byte(confJSON.String), &result.Run.Conf); err != nil {
			return nil, fmt.Errorf("decode run conf: %w", err)
		}
	}

	rows, err := tx.QueryContext(ctx, `
		SELECT id, run_id, task_id, status, CASE WHEN ? THEN COALESCE(output,'') ELSE '' END, item_value,
			attempt, created_at, updated_at, started_at
		FROM task_instances WHERE run_id = ?
		ORDER BY created_at ASC, task_id ASC, attempt ASC, id ASC`, includeOutput, runID)
	if err != nil {
		return nil, err
	}
	for rows.Next() {
		var attempt TaskInstance
		if err := rows.Scan(
			&attempt.ID, &attempt.RunID, &attempt.TaskID, &attempt.Status,
			&attempt.Output, &attempt.ItemValue, &attempt.Attempt,
			&attempt.CreatedAt, &attempt.UpdatedAt, &attempt.StartedAt,
		); err != nil {
			rows.Close()
			return nil, err
		}
		result.Attempts = append(result.Attempts, attempt)
	}
	if err := rows.Close(); err != nil {
		return nil, err
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}

	metricRows, err := tx.QueryContext(ctx, `
		SELECT task_instance_id, run_id, dag_id, task_id, duration_ms,
			cpu_user_ms, cpu_system_ms, peak_memory_bytes, exit_code,
			executor_type, created_at
		FROM task_metrics WHERE run_id = ? ORDER BY created_at ASC`, runID)
	if err != nil {
		return nil, err
	}
	defer metricRows.Close()
	for metricRows.Next() {
		var metric TaskMetrics
		if err := metricRows.Scan(
			&metric.TaskInstanceID, &metric.RunID, &metric.DAGID, &metric.TaskID,
			&metric.DurationMs, &metric.CpuUserMs, &metric.CpuSystemMs,
			&metric.PeakMemoryBytes, &metric.ExitCode, &metric.ExecutorType,
			&metric.CreatedAt,
		); err != nil {
			return nil, err
		}
		result.Metrics = append(result.Metrics, metric)
	}
	if err := metricRows.Err(); err != nil {
		return nil, err
	}
	if err := metricRows.Close(); err != nil {
		return nil, err
	}
	result.Waits, err = eventWaitsOn(ctx, tx, runID)
	if err != nil {
		return nil, err
	}

	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return &result, nil
}

// GetRunIDsForTaskInstanceID returns runs whose ID is a valid prefix of an
// instance ID. Longer matches come first to make nested run-ID prefixes stable.
func (s *Store) GetRunIDsForTaskInstanceID(instanceID string) ([]string, error) {
	if len(instanceID) > 4096 {
		return nil, errors.New("task instance ID exceeds 4096 bytes")
	}
	var candidates []string
	for i, char := range instanceID {
		if char == '_' && i != 0 {
			candidates = append(candidates, instanceID[:i])
		}
	}
	encoded, err := json.Marshal(candidates)
	if err != nil {
		return nil, err
	}
	rows, err := s.db.Query(`SELECT id FROM dag_runs
		WHERE id IN (SELECT value FROM json_each(?))
		ORDER BY length(id) DESC`, string(encoded))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}
