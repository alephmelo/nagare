package models

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"
)

// MapSetup durably binds one map-parent attempt to the exact upstream attempt
// and output used to expand it. StartedAt is also the lifecycle watermark used
// to prove that the scheduler, rather than a worker, owns a running setup.
type MapSetup struct {
	ParentAttemptID   string
	UpstreamAttemptID string
	UpstreamOutput    string
	StartedAt         time.Time
}

// GuardedTaskPromotionResult classifies an atomic run-and-task guarded
// promotion without collapsing a reloadable stale observation into an illegal
// task transition.
type GuardedTaskPromotionResult uint8

const (
	GuardedTaskPromotionApplied GuardedTaskPromotionResult = iota + 1
	GuardedTaskPromotionAlreadyApplied
	GuardedTaskPromotionStale
	GuardedTaskPromotionInvalid
)

// GuardedTaskSetupResult uses the same classification contract for atomic
// scheduler-owned setup transitions.
type GuardedTaskSetupResult = GuardedTaskPromotionResult

const (
	GuardedTaskSetupApplied        GuardedTaskSetupResult = GuardedTaskPromotionApplied
	GuardedTaskSetupAlreadyApplied GuardedTaskSetupResult = GuardedTaskPromotionAlreadyApplied
	GuardedTaskSetupStale          GuardedTaskSetupResult = GuardedTaskPromotionStale
	GuardedTaskSetupInvalid        GuardedTaskSetupResult = GuardedTaskPromotionInvalid
)

func (r GuardedTaskPromotionResult) String() string {
	switch r {
	case GuardedTaskPromotionApplied:
		return "Applied"
	case GuardedTaskPromotionAlreadyApplied:
		return "AlreadyApplied"
	case GuardedTaskPromotionStale:
		return "Stale"
	case GuardedTaskPromotionInvalid:
		return "Invalid"
	default:
		return fmt.Sprintf("GuardedTaskPromotionResult(%d)", r)
	}
}

// CompareAndSetDagRunStatusForTaskSnapshot applies a run transition only when
// both the run status and its latest task-attempt snapshot remain current.
// observedTasks must be the complete, unfiltered result of
// GetLatestTaskAttempts for runID.
func (s *Store) CompareAndSetDagRunStatusForTaskSnapshot(
	runID string,
	observed, desired RunStatus,
	now time.Time,
	observedTasks []TaskInstance,
) (_ bool, err error) {
	conn, finish, err := s.beginImmediate()
	if err != nil {
		return false, err
	}
	defer finish(&err)

	currentTasks, err := getLatestTaskAttemptsOn(conn, runID, false)
	if err != nil {
		return false, err
	}
	if !sameTaskAttemptSnapshot(runID, observedTasks, currentTasks) {
		return false, nil
	}
	return compareAndSetDagRunStatusOn(conn, runID, observed, desired, now)
}

// PromoteTaskAttemptForRunSnapshot promotes one exact pending attempt under
// the same guards as the batched progression path.
func (s *Store) PromoteTaskAttemptForRunSnapshot(
	runID, attemptID string,
	observedRunStatus RunStatus,
	observedTasks []TaskInstance,
	queuedAt time.Time,
) (GuardedTaskPromotionResult, error) {
	return s.PromoteTaskAttemptsForRunSnapshot(runID, []string{attemptID}, observedRunStatus, observedTasks, queuedAt)
}

// PromoteTaskAttemptsForRunSnapshot checks one complete snapshot, then
// promotes all evaluator-selected pending attempts in one transaction.
func (s *Store) PromoteTaskAttemptsForRunSnapshot(
	runID string,
	attemptIDs []string,
	observedRunStatus RunStatus,
	observedTasks []TaskInstance,
	queuedAt time.Time,
) (GuardedTaskPromotionResult, error) {
	return s.transitionPendingAttempts(runID, attemptIDs, observedRunStatus, observedTasks, TaskQueued, "", queuedAt)
}

// FinishPendingAttemptsForRunSnapshot records scheduler-owned outcomes without
// exposing the attempts to a worker queue.
func (s *Store) FinishPendingAttemptsForRunSnapshot(
	runID string, attemptIDs []string, observedTasks []TaskInstance, status TaskStatus, reason string, now time.Time,
) (GuardedTaskPromotionResult, error) {
	if status != TaskSkipped && status != TaskFailed {
		return GuardedTaskPromotionInvalid, nil
	}
	return s.transitionPendingAttempts(runID, attemptIDs, RunRunning, observedTasks, status, reason, now)
}

func (s *Store) transitionPendingAttempts(
	runID string, attemptIDs []string, observedRunStatus RunStatus, observedTasks []TaskInstance,
	target TaskStatus, reason string, now time.Time,
) (_ GuardedTaskPromotionResult, err error) {
	conn, finish, err := s.beginImmediate()
	if err != nil {
		return 0, err
	}
	defer finish(&err)

	current, classification, err := guardedSnapshotOn(conn, runID, observedRunStatus, observedTasks)
	if err != nil || classification != 0 {
		return classification, err
	}
	byID := make(map[string]TaskStatus, len(current))
	for _, task := range current {
		byID[task.ID] = task.Status
	}
	for _, id := range attemptIDs {
		if status := byID[id]; status != TaskPending && status != target {
			return GuardedTaskPromotionInvalid, nil
		}
	}
	changed := false
	for _, id := range attemptIDs {
		if byID[id] == target {
			continue
		}
		var updateErr error
		if target == TaskQueued {
			updateErr = queueAttemptOn(conn, id, now)
		} else {
			_, updateErr = conn.ExecContext(context.Background(),
				`UPDATE task_instances SET status = ?, updated_at = ?, output = ? WHERE id = ?`, target, now.UTC(), reason, id)
		}
		if updateErr != nil {
			return 0, updateErr
		}
		byID[id] = target
		changed = true
	}
	if changed {
		return GuardedTaskPromotionApplied, nil
	}
	return GuardedTaskPromotionAlreadyApplied, nil
}

func queueAttemptOn(conn immediateConn, id string, queuedAt time.Time) error {
	_, err := conn.ExecContext(context.Background(), `UPDATE task_instances SET status = ?, updated_at = ?, started_at = NULL WHERE id = ?`, TaskQueued, queuedAt.UTC(), id)
	return err
}

// EnsureTaskInstanceForRunSnapshot atomically inserts one deterministic child
// attempt only while the observed running run, its complete latest-attempt
// snapshot, and the exact current running parent remain authoritative.
//
// Applied means the child was inserted. AlreadyApplied means the same logical
// attempt already has the requested identity and immutable item binding. Stale
// requires a full reload; Invalid means the current snapshot cannot authorize
// this parent/child relationship.
func (s *Store) EnsureTaskInstanceForRunSnapshot(
	runID, parentAttemptID string,
	expectedParentStartedAt time.Time,
	observedRunStatus RunStatus,
	observedTasks []TaskInstance,
	child *TaskInstance,
) (_ GuardedTaskPromotionResult, err error) {
	if child == nil {
		return GuardedTaskPromotionInvalid, nil
	}
	if child.Attempt == 0 {
		child.Attempt = 1
	}

	conn, finish, err := s.beginImmediate()
	if err != nil {
		return 0, err
	}
	defer finish(&err)

	parent, classification, err := guardedSnapshotTaskOn(
		conn, runID, parentAttemptID, observedRunStatus, observedTasks,
	)
	if err != nil {
		return 0, err
	}
	if classification != 0 {
		return classification, nil
	}
	if parent.Status != TaskRunning || parent.StartedAt == nil ||
		expectedParentStartedAt.IsZero() ||
		!parent.StartedAt.Equal(expectedParentStartedAt) {
		return GuardedTaskPromotionInvalid, nil
	}
	if child.RunID != runID || child.ID == "" || child.TaskID == "" ||
		child.Attempt < 1 || child.Status != TaskPending ||
		child.StartedAt != nil {
		return GuardedTaskPromotionInvalid, nil
	}

	created, err := ensureTaskInstanceOn(conn, *child)
	if err != nil {
		return 0, err
	}
	if !created {
		return GuardedTaskPromotionAlreadyApplied, nil
	}
	return GuardedTaskPromotionApplied, nil
}

// EnsureAndPromoteMapChildren makes a complete set of children claimable
// atomically while the observed map parent still owns its setup.
func (s *Store) EnsureAndPromoteMapChildren(
	parent TaskInstance, observedTasks, children []TaskInstance, queuedAt time.Time,
) (_ GuardedTaskPromotionResult, err error) {
	conn, finish, err := s.beginImmediate()
	if err != nil {
		return 0, err
	}
	defer finish(&err)
	snapshot, classification, err := guardedSnapshotOn(conn, parent.RunID, RunRunning, observedTasks)
	if err != nil || classification != 0 {
		return classification, err
	}
	byTask := make(map[string]TaskInstance, len(snapshot))
	for _, attempt := range snapshot {
		byTask[attempt.TaskID] = attempt
	}
	currentParent := byTask[parent.TaskID]
	if currentParent.ID != parent.ID || currentParent.Status != TaskRunning ||
		parent.StartedAt == nil || !sameOptionalTime(parent.StartedAt, currentParent.StartedAt) {
		return GuardedTaskPromotionInvalid, nil
	}
	for _, child := range children {
		current, found := byTask[child.TaskID]
		if child.RunID != parent.RunID || child.Attempt != 1 || child.ItemValue == nil ||
			(found && !sameOptionalString(current.ItemValue, child.ItemValue)) {
			return GuardedTaskPromotionInvalid, nil
		}
	}
	changed := false
	for _, child := range children {
		current, found := byTask[child.TaskID]
		if !found {
			child.Status = TaskQueued
			child.UpdatedAt = queuedAt.UTC()
			if err := createTaskInstanceOn(conn, child); err != nil {
				return 0, err
			}
			changed = true
		} else if current.Status == TaskPending {
			if err := queueAttemptOn(conn, current.ID, queuedAt); err != nil {
				return 0, err
			}
			changed = true
		}
	}
	if changed {
		return GuardedTaskPromotionApplied, nil
	}
	return GuardedTaskPromotionAlreadyApplied, nil
}

// StartMapSetupForRunSnapshot atomically persists or verifies a map binding,
// verifies a running run and its complete latest-attempt snapshot, and takes
// scheduler setup ownership of one exact current pending or queued attempt. A
// running attempt is an exact replay only when both its persisted binding and
// ownership watermark match setup.
func (s *Store) StartMapSetupForRunSnapshot(
	runID, attemptID string,
	observedRunStatus RunStatus,
	observedTasks []TaskInstance,
	setup MapSetup,
) (_ GuardedTaskSetupResult, err error) {
	if setup.ParentAttemptID != attemptID {
		return GuardedTaskSetupInvalid, nil
	}

	conn, finish, err := s.beginImmediate()
	if err != nil {
		return 0, err
	}
	defer finish(&err)

	target, classification, err := guardedSnapshotTaskOn(
		conn, runID, attemptID, observedRunStatus, observedTasks,
	)
	if err != nil {
		return 0, err
	}
	if classification != 0 {
		return classification, nil
	}

	persistedSetup, setupErr := getMapSetupOn(conn, attemptID)
	switch target.Status {
	case TaskRunning:
		if setupErr == nil && sameMapSetup(persistedSetup, setup) &&
			target.StartedAt != nil && target.StartedAt.Equal(setup.StartedAt) {
			return GuardedTaskSetupAlreadyApplied, nil
		}
		if setupErr != nil && !errors.Is(setupErr, sql.ErrNoRows) {
			return 0, setupErr
		}
		return GuardedTaskSetupInvalid, nil
	case TaskPending, TaskQueued:
	default:
		return GuardedTaskSetupInvalid, nil
	}

	switch {
	case setupErr == nil:
		if !sameMapSetup(persistedSetup, setup) {
			return GuardedTaskSetupInvalid, nil
		}
	case errors.Is(setupErr, sql.ErrNoRows):
		if err = insertMapSetupOn(conn, setup); err != nil {
			return 0, err
		}
	default:
		return 0, setupErr
	}

	startedAt := setup.StartedAt.UTC()
	applied, err := compareAndSetTaskAttemptForRunStatusOn(
		conn,
		attemptID,
		target.Status,
		RunRunning,
		TaskAttemptMutation{
			Status: TaskRunning, UpdatedAt: startedAt, StartedAt: &startedAt,
		},
	)
	if err != nil {
		return 0, err
	}
	if !applied {
		return GuardedTaskSetupStale, nil
	}
	return GuardedTaskSetupApplied, nil
}

func getMapSetupOn(q immediateConn, parentAttemptID string) (MapSetup, error) {
	var setup MapSetup
	err := q.QueryRowContext(
		context.Background(),
		`SELECT parent_attempt_id, upstream_attempt_id, upstream_output, started_at
		 FROM map_setups
		 WHERE parent_attempt_id = ?`,
		parentAttemptID,
	).Scan(
		&setup.ParentAttemptID,
		&setup.UpstreamAttemptID,
		&setup.UpstreamOutput,
		&setup.StartedAt,
	)
	return setup, err
}

func insertMapSetupOn(q contextExecer, setup MapSetup) error {
	_, err := q.ExecContext(
		context.Background(),
		`INSERT INTO map_setups (
			parent_attempt_id, upstream_attempt_id, upstream_output, started_at
		) VALUES (?, ?, ?, ?)`,
		setup.ParentAttemptID,
		setup.UpstreamAttemptID,
		setup.UpstreamOutput,
		setup.StartedAt.UTC(),
	)
	return err
}

func sameMapSetup(a, b MapSetup) bool {
	return a.ParentAttemptID == b.ParentAttemptID &&
		a.UpstreamAttemptID == b.UpstreamAttemptID &&
		a.UpstreamOutput == b.UpstreamOutput &&
		a.StartedAt.Equal(b.StartedAt)
}

func guardedSnapshotTaskOn(
	q immediateConn,
	runID, attemptID string,
	observedRunStatus RunStatus,
	observedTasks []TaskInstance,
) (*TaskInstance, GuardedTaskPromotionResult, error) {
	currentTasks, classification, err := guardedSnapshotOn(q, runID, observedRunStatus, observedTasks)
	if err != nil || classification != 0 {
		return nil, classification, err
	}
	for i := range currentTasks {
		if currentTasks[i].ID == attemptID {
			return &currentTasks[i], 0, nil
		}
	}
	return nil, GuardedTaskPromotionInvalid, nil
}

func guardedSnapshotOn(q immediateConn, runID string, observedRunStatus RunStatus, observedTasks []TaskInstance) ([]TaskInstance, GuardedTaskPromotionResult, error) {
	var currentRunStatus RunStatus
	if err := q.QueryRowContext(
		context.Background(),
		`SELECT status FROM dag_runs WHERE id = ?`,
		runID,
	).Scan(&currentRunStatus); err != nil {
		return nil, 0, err
	}
	if currentRunStatus != observedRunStatus {
		return nil, GuardedTaskPromotionStale, nil
	}

	currentTasks, err := getLatestTaskAttemptsOn(q, runID, false)
	if err != nil {
		return nil, 0, err
	}
	if !sameTaskAttemptSnapshot(runID, observedTasks, currentTasks) {
		return nil, GuardedTaskPromotionStale, nil
	}
	if observedRunStatus != RunRunning {
		return nil, GuardedTaskPromotionInvalid, nil
	}
	return currentTasks, 0, nil
}

func sameTaskAttemptSnapshot(runID string, observed, current []TaskInstance) bool {
	if len(observed) != len(current) {
		return false
	}
	observedByTask := make(map[string]TaskInstance, len(observed))
	for _, task := range observed {
		if task.RunID != runID {
			return false
		}
		if _, duplicate := observedByTask[task.TaskID]; duplicate {
			return false
		}
		observedByTask[task.TaskID] = task
	}
	for _, currentTask := range current {
		observedTask, ok := observedByTask[currentTask.TaskID]
		if !ok || !sameTaskAttempt(observedTask, currentTask) {
			return false
		}
	}
	return true
}

func sameTaskAttempt(a, b TaskInstance) bool {
	return a.ID == b.ID &&
		a.RunID == b.RunID &&
		a.TaskID == b.TaskID &&
		a.Status == b.Status &&
		a.OutputRevision == b.OutputRevision &&
		sameOptionalString(a.ItemValue, b.ItemValue) &&
		a.Attempt == b.Attempt &&
		a.CreatedAt.Equal(b.CreatedAt) &&
		a.UpdatedAt.Equal(b.UpdatedAt) &&
		sameOptionalTime(a.StartedAt, b.StartedAt)
}

func sameOptionalString(a, b *string) bool {
	return a == nil && b == nil || a != nil && b != nil && *a == *b
}

func sameOptionalTime(a, b *time.Time) bool {
	return a == nil && b == nil || a != nil && b != nil && a.Equal(*b)
}

// EnsureMapSetup inserts setup metadata once and returns the durable value.
// The returned boolean is true only for the caller that created the binding.
func (s *Store) EnsureMapSetup(setup MapSetup) (MapSetup, bool, error) {
	result, err := s.db.Exec(
		`INSERT INTO map_setups (
			parent_attempt_id, upstream_attempt_id, upstream_output, started_at
		) VALUES (?, ?, ?, ?)
		ON CONFLICT(parent_attempt_id) DO NOTHING`,
		setup.ParentAttemptID,
		setup.UpstreamAttemptID,
		setup.UpstreamOutput,
		setup.StartedAt.UTC(),
	)
	if err != nil {
		return MapSetup{}, false, fmt.Errorf("persist map setup %s: %w", setup.ParentAttemptID, err)
	}

	rowsAffected, err := result.RowsAffected()
	if err != nil {
		return MapSetup{}, false, fmt.Errorf("inspect map setup insert %s: %w", setup.ParentAttemptID, err)
	}
	persisted, err := s.GetMapSetup(setup.ParentAttemptID)
	if err != nil {
		return MapSetup{}, false, err
	}
	return *persisted, rowsAffected == 1, nil
}

// GetMapSetup returns the durable expansion binding for a map-parent attempt.
func (s *Store) GetMapSetup(parentAttemptID string) (*MapSetup, error) {
	var setup MapSetup
	err := s.db.QueryRow(
		`SELECT parent_attempt_id, upstream_attempt_id, upstream_output, started_at
		 FROM map_setups
		 WHERE parent_attempt_id = ?`,
		parentAttemptID,
	).Scan(
		&setup.ParentAttemptID,
		&setup.UpstreamAttemptID,
		&setup.UpstreamOutput,
		&setup.StartedAt,
	)
	if err != nil {
		return nil, err
	}
	return &setup, nil
}

// GetPendingRunIDs returns the runs with work eligible for scheduler recovery.
func (s *Store) GetPendingRunIDs() ([]string, error) {
	rows, err := s.db.Query(`SELECT DISTINCT ti.run_id FROM task_instances ti
		JOIN dag_runs dr ON ti.run_id = dr.id WHERE ti.status = ? AND dr.status = ? ORDER BY ti.run_id`, TaskPending, RunRunning)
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

// GetRecoverableMapAttempts loads only map attempts with a durable binding.
func (s *Store) GetRecoverableMapAttempts() ([]TaskInstance, error) {
	rows, err := s.db.Query(`SELECT ti.id, ti.run_id, ti.task_id
		FROM map_setups ms JOIN task_instances ti ON ti.id = ms.parent_attempt_id
		WHERE ti.status IN (?, ?)`, TaskQueued, TaskRunning)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var attempts []TaskInstance
	for rows.Next() {
		var task TaskInstance
		if err := rows.Scan(&task.ID, &task.RunID, &task.TaskID); err != nil {
			return nil, err
		}
		attempts = append(attempts, task)
	}
	return attempts, rows.Err()
}
