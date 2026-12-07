package models

import (
	"context"
	"database/sql"
	"fmt"
	"time"
)

// TaskInstance represents the execution of a specific task within a DagRun
type TaskInstance struct {
	OutputRevision int64 `json:"-"`
	ID             string
	RunID          string
	TaskID         string
	Status         TaskStatus
	Output         string
	ItemValue      *string
	Attempt        int
	CreatedAt      time.Time
	UpdatedAt      time.Time
	StartedAt      *time.Time
}

// TaskAttemptMutation describes the fields changed by one persisted lifecycle
// transition. Output is optional because claims and promotions preserve it.
type TaskAttemptMutation struct {
	Status    TaskStatus
	Output    string
	SetOutput bool
	UpdatedAt time.Time
	StartedAt *time.Time
}

// CurrentAttemptResult describes the row resolved by an atomic logical-task
// operation. Applied is false when the resolved row was not changed.
type CurrentAttemptResult struct {
	Attempt *TaskInstance
	Applied bool
	Replay  bool
}

// GetTaskInstancesByRun retrieves all task instances for a specific run.
// Returns the latest attempt for each task (for backward compatibility).
func (s *Store) GetTaskInstancesByRun(runID string) ([]TaskInstance, error) {
	return s.GetLatestTaskAttempts(runID)
}

// GetLatestTaskAttempts returns the most recent attempt for each task in a run.
func (s *Store) GetLatestTaskAttempts(runID string) ([]TaskInstance, error) {
	return getLatestTaskAttemptsOn(s.db, runID, true)
}

// GetLatestTaskAttemptStates returns the same guarded snapshot without copying output.
func (s *Store) GetLatestTaskAttemptStates(runID string) ([]TaskInstance, error) {
	return getLatestTaskAttemptsOn(s.db, runID, false)
}

type rowsQueryer interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}

func getLatestTaskAttemptsOn(q rowsQueryer, runID string, includeOutput bool) ([]TaskInstance, error) {
	rows, err := q.QueryContext(context.Background(), `
		SELECT id, run_id, task_id, status, CASE WHEN ? THEN COALESCE(output,'') ELSE '' END,
			item_value, attempt, created_at, updated_at, started_at, output_revision
		FROM task_instances
		WHERE run_id = ?
		  AND attempt = (
			SELECT MAX(t2.attempt)
			FROM task_instances t2
			WHERE t2.run_id = task_instances.run_id
			  AND t2.task_id = task_instances.task_id
		  )
		ORDER BY created_at ASC`, includeOutput, runID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var tasks []TaskInstance
	for rows.Next() {
		var task TaskInstance
		if err := rows.Scan(
			&task.ID, &task.RunID, &task.TaskID, &task.Status, &task.Output,
			&task.ItemValue, &task.Attempt, &task.CreatedAt, &task.UpdatedAt,
			&task.StartedAt, &task.OutputRevision,
		); err != nil {
			return nil, err
		}
		tasks = append(tasks, task)
	}
	return tasks, rows.Err()
}

// GetAllTaskAttemptsByRun returns every persisted attempt in a run. It is used
// when resolving public attempt identities whose retry suffix is historical.
func (s *Store) GetAllTaskAttemptsByRun(runID string) ([]TaskInstance, error) {
	rows, err := s.db.Query(`
		SELECT id, run_id, task_id, status, COALESCE(output,''), item_value,
			attempt, created_at, updated_at, started_at
		FROM task_instances
		WHERE run_id = ?
		ORDER BY created_at ASC, task_id ASC, attempt ASC`, runID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return s.scanTaskInstances(rows)
}

// GetTaskAttempts returns all attempts for a single task within a run, ordered oldest first.
func (s *Store) GetTaskAttempts(runID, taskID string) ([]TaskInstance, error) {
	query := `
		SELECT id, run_id, task_id, status, COALESCE(output,''), item_value, attempt, created_at, updated_at, started_at
		FROM task_instances
		WHERE run_id = ? AND task_id = ?
		ORDER BY attempt ASC`
	rows, err := s.db.Query(query, runID, taskID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return s.scanTaskInstances(rows)
}

// scanTaskInstances is a shared helper to scan rows into []TaskInstance.
func (s *Store) scanTaskInstances(rows *sql.Rows) ([]TaskInstance, error) {
	var tasks []TaskInstance
	for rows.Next() {
		var ti TaskInstance
		if err := rows.Scan(&ti.ID, &ti.RunID, &ti.TaskID, &ti.Status, &ti.Output, &ti.ItemValue, &ti.Attempt, &ti.CreatedAt, &ti.UpdatedAt, &ti.StartedAt); err != nil {
			return nil, err
		}
		tasks = append(tasks, ti)
	}
	return tasks, rows.Err()
}

// CreateTaskInstance inserts a new TaskInstance into the database
func (s *Store) CreateTaskInstance(ti *TaskInstance) error {
	if ti.Attempt == 0 {
		ti.Attempt = 1
	}
	return createTaskInstanceOn(s.db, *ti)
}

func createTaskInstanceOn(q contextExecer, ti TaskInstance) error {
	query := `INSERT INTO task_instances (id, run_id, task_id, status, output, item_value, attempt, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`
	_, err := q.ExecContext(
		context.Background(),
		query,
		ti.ID, ti.RunID, ti.TaskID, ti.Status, ti.Output, ti.ItemValue,
		ti.Attempt, ti.CreatedAt.UTC(), ti.UpdatedAt.UTC(),
	)
	return err
}

// EnsureTaskInstance inserts one deterministic logical attempt. Replays return
// the existing row without creating a duplicate.
func (s *Store) EnsureTaskInstance(ti *TaskInstance) (_ bool, err error) {
	if ti.Attempt == 0 {
		ti.Attempt = 1
	}
	conn, finish, err := s.beginImmediate()
	if err != nil {
		return false, err
	}
	defer finish(&err)

	return ensureTaskInstanceOn(conn, *ti)
}

func ensureTaskInstanceOn(q immediateConn, ti TaskInstance) (bool, error) {
	result, err := q.ExecContext(
		context.Background(),
		`INSERT INTO task_instances
		 (id, run_id, task_id, status, output, item_value, attempt, created_at, updated_at)
		 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
		 ON CONFLICT(run_id, task_id, attempt) DO NOTHING`,
		ti.ID, ti.RunID, ti.TaskID, ti.Status, ti.Output, ti.ItemValue,
		ti.Attempt, ti.CreatedAt.UTC(), ti.UpdatedAt.UTC(),
	)
	if err != nil {
		return false, err
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return false, err
	}
	if affected == 1 {
		return true, nil
	}

	var existingID string
	var existingItem sql.NullString
	err = q.QueryRowContext(
		context.Background(),
		`SELECT id, item_value FROM task_instances
		 WHERE run_id = ? AND task_id = ? AND attempt = ?`,
		ti.RunID, ti.TaskID, ti.Attempt,
	).Scan(&existingID, &existingItem)
	if err != nil {
		return false, fmt.Errorf(
			"verify task instance %s logical-attempt conflict: %w", ti.ID, err,
		)
	}
	if existingID != ti.ID {
		return false, fmt.Errorf(
			"task instance %s conflicts with existing identity %s for logical attempt %s/%s/%d",
			ti.ID, existingID, ti.RunID, ti.TaskID, ti.Attempt,
		)
	}
	if !sameItemBinding(existingItem, ti.ItemValue) {
		return false, fmt.Errorf(
			"task instance %s has conflicting item binding for logical attempt %s/%s/%d",
			ti.ID, ti.RunID, ti.TaskID, ti.Attempt,
		)
	}
	return false, nil
}

func sameItemBinding(persisted sql.NullString, requested *string) bool {
	if !persisted.Valid || requested == nil {
		return !persisted.Valid && requested == nil
	}
	return persisted.String == *requested
}

// GetTasksByStatus retrieves all TaskInstances with a specific status
func (s *Store) GetTasksByStatus(status TaskStatus) ([]TaskInstance, error) {
	query := `SELECT id, run_id, task_id, status, COALESCE(output,''), item_value, attempt, created_at, updated_at, started_at FROM task_instances WHERE status = ?`
	rows, err := s.db.Query(query, status)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return s.scanTaskInstances(rows)
}

// GetQueuedTasks retrieves all TaskInstances with 'queued' status
func (s *Store) GetQueuedTasks() ([]TaskInstance, error) {
	return s.GetTasksByStatus(TaskQueued)
}

// GetTaskInstance retrieves a specific TaskInstance by its unique ID
func (s *Store) GetTaskInstance(id string) (*TaskInstance, error) {
	query := `SELECT id, run_id, task_id, status, COALESCE(output,''), item_value, attempt, created_at, updated_at, started_at FROM task_instances WHERE id = ?`
	row := s.db.QueryRow(query, id)

	var ti TaskInstance
	if err := row.Scan(&ti.ID, &ti.RunID, &ti.TaskID, &ti.Status, &ti.Output, &ti.ItemValue, &ti.Attempt, &ti.CreatedAt, &ti.UpdatedAt, &ti.StartedAt); err != nil {
		return nil, err
	}
	return &ti, nil
}

// CompareAndSetTaskAttempt atomically applies a lifecycle mutation only while
// the attempt remains in the status observed by the caller.
func (s *Store) CompareAndSetTaskAttempt(id string, expected TaskStatus, mutation TaskAttemptMutation) (bool, error) {
	result, err := s.db.Exec(`
		UPDATE task_instances
		SET status = ?,
			output = CASE WHEN ? THEN ? ELSE output END,
			updated_at = ?,
			started_at = CASE WHEN ? THEN ? ELSE started_at END
		WHERE id = ? AND status = ?`,
		mutation.Status,
		mutation.SetOutput, mutation.Output,
		mutation.UpdatedAt.UTC(),
		mutation.StartedAt != nil, utcTime(mutation.StartedAt),
		id, expected,
	)
	if err != nil {
		return false, err
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return false, err
	}
	return affected == 1, nil
}

// CompareAndSetTaskAttemptForRunStatus applies one exact attempt mutation only
// while both the attempt and its owning run remain in the caller's observed
// statuses. It is the run-terminal guard for claims, setup ownership, and
// ordinary promotions that do not require a complete dependency snapshot.
func (s *Store) CompareAndSetTaskAttemptForRunStatus(
	id string,
	expectedTaskStatus TaskStatus,
	expectedRunStatus RunStatus,
	mutation TaskAttemptMutation,
) (bool, error) {
	return compareAndSetTaskAttemptForRunStatusOn(
		s.db, id, expectedTaskStatus, expectedRunStatus, mutation,
	)
}

func compareAndSetTaskAttemptForRunStatusOn(
	q contextExecer,
	id string,
	expectedTaskStatus TaskStatus,
	expectedRunStatus RunStatus,
	mutation TaskAttemptMutation,
) (bool, error) {
	result, err := q.ExecContext(context.Background(), `
		UPDATE task_instances
		SET status = ?,
			output = CASE WHEN ? THEN ? ELSE output END,
			updated_at = ?,
			started_at = CASE WHEN ? THEN ? ELSE started_at END
		WHERE id = ?
		  AND status = ?
		  AND EXISTS (
			SELECT 1
			FROM dag_runs
			WHERE dag_runs.id = task_instances.run_id
			  AND dag_runs.status = ?
		  )`,
		mutation.Status,
		mutation.SetOutput, mutation.Output,
		mutation.UpdatedAt.UTC(),
		mutation.StartedAt != nil, utcTime(mutation.StartedAt),
		id, expectedTaskStatus, expectedRunStatus,
	)
	if err != nil {
		return false, err
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return false, err
	}
	return affected == 1, nil
}

// CancelCurrentTaskAttempt atomically resolves and cancels the latest eligible
// attempt for a logical task.
func (s *Store) CancelCurrentTaskAttempt(runID, taskID string, cancelledAt time.Time) (_ CurrentAttemptResult, err error) {
	conn, finish, err := s.beginImmediate()
	if err != nil {
		return CurrentAttemptResult{}, err
	}
	defer finish(&err)

	current, retryOf, err := getCurrentTaskAttemptOn(conn, runID, taskID)
	if err != nil {
		return CurrentAttemptResult{}, err
	}
	if current.Status == TaskCancelled {
		return CurrentAttemptResult{Attempt: current}, nil
	}
	switch current.Status {
	case TaskPending, TaskQueued, TaskRunning, TaskWaiting, TaskUpForRetry:
	default:
		return CurrentAttemptResult{Attempt: current, Replay: retryOf.Valid}, nil
	}
	sqlResult, err := conn.ExecContext(context.Background(), `
		UPDATE task_instances
		SET status = ?, updated_at = ?, lifecycle_serialized_at = ?
		WHERE id = ? AND status = ?`,
		TaskCancelled, cancelledAt, cancelledAt.UnixNano(), current.ID, current.Status,
	)
	if err != nil {
		return CurrentAttemptResult{}, err
	}
	affected, err := sqlResult.RowsAffected()
	if err != nil {
		return CurrentAttemptResult{}, err
	}
	current.Status, current.UpdatedAt = TaskCancelled, cancelledAt
	return CurrentAttemptResult{Attempt: current, Applied: affected == 1}, nil
}

// RetryCurrentTaskAttempt atomically inserts a queued successor when the
// latest attempt remains retryable. A cancellation at the same logical instant
// wins over a racing retry; a later explicit retry of a cancelled task remains
// eligible.
func (s *Store) RetryCurrentTaskAttempt(runID, taskID string, retriedAt time.Time) (_ CurrentAttemptResult, err error) {
	return s.retryCurrentTaskAttempt(runID, taskID, TaskQueued, retriedAt)
}

// RetryCurrentTaskAttemptPending atomically inserts a pending successor when
// the latest attempt remains retryable. It is intended for scheduler-owned
// setup which must not expose the successor to workers before setup starts.
func (s *Store) RetryCurrentTaskAttemptPending(runID, taskID string, retriedAt time.Time) (_ CurrentAttemptResult, err error) {
	return s.retryCurrentTaskAttempt(runID, taskID, TaskPending, retriedAt)
}

func (s *Store) retryCurrentTaskAttempt(runID, taskID string, successorStatus TaskStatus, retriedAt time.Time) (_ CurrentAttemptResult, err error) {
	conn, finish, err := s.beginImmediate()
	if err != nil {
		return CurrentAttemptResult{}, err
	}
	defer finish(&err)

	current, retryOf, err := getCurrentTaskAttemptOn(conn, runID, taskID)
	if err != nil {
		return CurrentAttemptResult{}, err
	}
	if retryOf.Valid && (current.Status == TaskPending || current.Status == TaskQueued) {
		if current.Status == successorStatus {
			return CurrentAttemptResult{Attempt: current, Replay: true}, nil
		}
		return CurrentAttemptResult{Attempt: current}, nil
	}
	switch current.Status {
	case TaskPending, TaskUpForRetry, TaskFailed, TaskSuccess, TaskSkipped:
	case TaskCancelled:
		var serializedAt sql.NullInt64
		if err = conn.QueryRowContext(context.Background(),
			`SELECT lifecycle_serialized_at FROM task_instances WHERE id = ?`, current.ID,
		).Scan(&serializedAt); err != nil {
			return CurrentAttemptResult{}, err
		}
		if serializedAt.Valid && serializedAt.Int64 >= retriedAt.UnixNano() {
			return CurrentAttemptResult{Attempt: current}, nil
		}
	default:
		return CurrentAttemptResult{Attempt: current}, nil
	}

	sqlResult, err := conn.ExecContext(context.Background(), `
		INSERT INTO task_instances
			(id, run_id, task_id, status, item_value, attempt, created_at, updated_at, manual_retry_of)
		SELECT run_id || '_' || task_id || '_' || (attempt + 1),
			run_id, task_id, ?, item_value, attempt + 1, ?, ?, id
		FROM task_instances
		WHERE id = ?
		ON CONFLICT(run_id, task_id, attempt) DO NOTHING`,
		successorStatus, retriedAt, retriedAt, current.ID,
	)
	if err != nil {
		return CurrentAttemptResult{}, err
	}
	affected, err := sqlResult.RowsAffected()
	if err != nil {
		return CurrentAttemptResult{}, err
	}
	current, retryOf, err = getCurrentTaskAttemptOn(conn, runID, taskID)
	if err != nil {
		return CurrentAttemptResult{}, err
	}
	return CurrentAttemptResult{Attempt: current, Applied: affected == 1, Replay: affected == 0 && retryOf.Valid}, nil
}

func getCurrentTaskAttemptOn(q immediateConn, runID, taskID string) (*TaskInstance, sql.NullString, error) {
	row := q.QueryRowContext(context.Background(), `
		SELECT id, run_id, task_id, status, COALESCE(output,''), item_value,
			attempt, created_at, updated_at, started_at, manual_retry_of
		FROM task_instances
		WHERE run_id = ? AND task_id = ?
		ORDER BY attempt DESC LIMIT 1`, runID, taskID)
	var attempt TaskInstance
	var retryOf sql.NullString
	err := row.Scan(
		&attempt.ID, &attempt.RunID, &attempt.TaskID, &attempt.Status,
		&attempt.Output, &attempt.ItemValue, &attempt.Attempt,
		&attempt.CreatedAt, &attempt.UpdatedAt, &attempt.StartedAt, &retryOf,
	)
	return &attempt, retryOf, err
}

// TaskAttemptHasRunStatus verifies a replay using a read-only snapshot.
func (s *Store) TaskAttemptHasRunStatus(id string, status TaskStatus, runStatus RunStatus) (bool, error) {
	var exists bool
	err := s.db.QueryRow(`SELECT EXISTS (SELECT 1 FROM task_instances ti
		JOIN dag_runs dr ON dr.id = ti.run_id WHERE ti.id = ? AND ti.status = ? AND dr.status = ?)`,
		id, status, runStatus).Scan(&exists)
	return exists, err
}

// GetTaskStatus retrieves the status of the latest attempt for a specific task within a run
func (s *Store) GetTaskStatus(runID, taskID string) (TaskStatus, error) {
	query := `SELECT status FROM task_instances WHERE run_id = ? AND task_id = ? ORDER BY attempt DESC LIMIT 1`
	var status TaskStatus
	err := s.db.QueryRow(query, runID, taskID).Scan(&status)
	return status, err
}
