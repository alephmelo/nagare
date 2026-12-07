package models

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/alephmelo/nagare/internal/events"
)

func createEventTables(ctx context.Context, conn immediateConn) error {
	_, err := conn.ExecContext(ctx, `
		CREATE TABLE IF NOT EXISTS workflow_events (
			id INTEGER PRIMARY KEY,
			source TEXT NOT NULL,
			kind TEXT NOT NULL,
			correlation_key TEXT NOT NULL,
			idempotency_key TEXT NOT NULL,
			payload TEXT NOT NULL,
			artifact TEXT NOT NULL,
			observed_at DATETIME NOT NULL,
			consumed BOOLEAN NOT NULL DEFAULT 0,
			UNIQUE(source, idempotency_key)
		);
		CREATE INDEX IF NOT EXISTS workflow_events_available ON
			workflow_events(source, kind, correlation_key, id) WHERE consumed = 0;
		CREATE TABLE IF NOT EXISTS event_waits (
			attempt_id TEXT PRIMARY KEY NOT NULL REFERENCES task_instances(id),
			run_id TEXT NOT NULL REFERENCES dag_runs(id),
			source TEXT NOT NULL,
			kind TEXT NOT NULL,
			correlation_key TEXT NOT NULL,
			expires_at DATETIME NOT NULL,
			on_timeout TEXT NOT NULL,
			started_at DATETIME NOT NULL,
			completed_at DATETIME,
			event_id INTEGER UNIQUE REFERENCES workflow_events(id),
			outcome TEXT NOT NULL DEFAULT ''
		);
		CREATE INDEX IF NOT EXISTS event_waits_open ON
			event_waits(started_at, attempt_id) WHERE completed_at IS NULL;
		CREATE INDEX IF NOT EXISTS event_waits_run ON event_waits(run_id, attempt_id)`)
	return err
}

// IngestEvent durably records an event or returns the original receipt for
// an identical replay under the same source and idempotency key.
func (s *Store) IngestEvent(ctx context.Context, candidate events.Event, now time.Time) (_ events.Event, _ bool, err error) {
	record, err := events.New(candidate, now)
	if err != nil {
		return events.Event{}, false, err
	}
	artifact, err := json.Marshal(record.Artifact)
	if err != nil {
		return events.Event{}, false, err
	}
	conn, finish, err := s.beginImmediate()
	if err != nil {
		return events.Event{}, false, err
	}
	defer finish(&err)

	existing, err := getEventOn(ctx, conn, record.Source, record.IdempotencyKey)
	switch {
	case err == nil:
		if !existing.SamePublication(record) {
			return events.Event{}, false, events.ErrConflict
		}
		return existing, false, nil
	case !errors.Is(err, sql.ErrNoRows):
		return events.Event{}, false, err
	}

	if record.Artifact != nil {
		var digest string
		err := conn.QueryRowContext(ctx, `SELECT json_extract(document, '$.digest') FROM artifacts WHERE run_id = ? AND id = ?`,
			record.Artifact.RunID, record.Artifact.ID).Scan(&digest)
		if errors.Is(err, sql.ErrNoRows) || (err == nil && digest != record.Artifact.Digest) {
			return events.Event{}, false, &events.ValidationError{Field: "artifact", Reason: "requires a published artifact with the matching digest"}
		}
		if err != nil {
			return events.Event{}, false, err
		}
	}

	inserted, err := conn.ExecContext(ctx, `INSERT INTO workflow_events
		(source, kind, correlation_key, idempotency_key, payload, artifact, observed_at)
		VALUES (?, ?, ?, ?, ?, ?, ?)`, record.Source, record.Kind, record.CorrelationKey,
		record.IdempotencyKey, string(record.Payload), string(artifact), record.ObservedAt)
	if err != nil {
		return events.Event{}, false, err
	}
	record.ID, err = inserted.LastInsertId()
	return record, err == nil, err
}

const eventColumns = `id, source, kind, correlation_key, idempotency_key, payload, artifact, observed_at`

func getEventOn(ctx context.Context, conn immediateConn, source, key string) (events.Event, error) {
	return scanEvent(conn.QueryRowContext(ctx, `SELECT `+eventColumns+`
		FROM workflow_events WHERE source = ? AND idempotency_key = ?`, source, key))
}

// GetEvent retrieves a durable receipt and its bounded payload.
func (s *Store) GetEvent(ctx context.Context, id int64) (events.Event, error) {
	return scanEvent(s.db.QueryRowContext(ctx, `SELECT `+eventColumns+` FROM workflow_events WHERE id = ?`, id))
}

func scanEvent(row *sql.Row) (events.Event, error) {
	var record events.Event
	var payload, artifact string
	if err := row.Scan(&record.ID, &record.Source, &record.Kind, &record.CorrelationKey,
		&record.IdempotencyKey, &payload, &artifact, &record.ObservedAt); err != nil {
		return events.Event{}, err
	}
	if payload != "" {
		record.Payload = json.RawMessage(payload)
	}
	if err := json.Unmarshal([]byte(artifact), &record.Artifact); err != nil {
		return events.Event{}, err
	}
	record.ObservedAt = record.ObservedAt.UTC()
	return record, nil
}

// StartEventWait binds one exact pending attempt under the complete run
// snapshot guard. A waiting attempt never becomes visible to worker queues.
func (s *Store) StartEventWait(target TaskInstance, observed []TaskInstance, binding events.Binding, now time.Time) (_ GuardedTaskSetupResult, err error) {
	binding, err = binding.Normalize(now)
	if err != nil {
		return 0, err
	}
	conn, finish, err := s.beginImmediate()
	if err != nil {
		return 0, err
	}
	defer finish(&err)

	current, classification, err := guardedSnapshotTaskOn(conn, target.RunID, target.ID, RunRunning, observed)
	if err != nil || classification != 0 {
		return classification, err
	}
	ctx := context.Background()
	switch current.Status {
	case TaskPending:
	case TaskWaiting:
		return classifyWaitingReplay(ctx, conn, *current, binding)
	default:
		return GuardedTaskSetupInvalid, nil
	}
	now = now.UTC()
	applied, err := compareAndSetTaskAttemptForRunStatusOn(conn, current.ID, TaskPending, RunRunning,
		TaskAttemptMutation{Status: TaskWaiting, StartedAt: &now, UpdatedAt: now})
	if err != nil {
		return 0, err
	}
	if !applied {
		return GuardedTaskSetupStale, nil
	}
	_, err = conn.ExecContext(ctx, `INSERT INTO event_waits
		(attempt_id, run_id, source, kind, correlation_key, expires_at, on_timeout, started_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?)`, current.ID, current.RunID, binding.Source, binding.Kind,
		binding.CorrelationKey, binding.ExpiresAt, binding.OnTimeout, now)
	return GuardedTaskSetupApplied, err
}

const eventWaitColumns = `attempt_id, source, kind, correlation_key, expires_at, on_timeout,
	started_at, completed_at, event_id, outcome`

func classifyWaitingReplay(ctx context.Context, conn immediateConn, current TaskInstance, binding events.Binding) (GuardedTaskSetupResult, error) {
	wait, err := scanEventWait(conn.QueryRowContext(ctx, `SELECT `+eventWaitColumns+
		` FROM event_waits WHERE attempt_id = ?`, current.ID))
	if errors.Is(err, sql.ErrNoRows) {
		return GuardedTaskSetupInvalid, nil
	}
	if err != nil {
		return 0, err
	}
	if wait.CompletedAt != nil || current.StartedAt == nil || !current.StartedAt.Equal(wait.StartedAt) ||
		wait.Binding != binding {
		return GuardedTaskSetupInvalid, nil
	}
	return GuardedTaskSetupAlreadyApplied, nil
}

func scanEventWait(row interface{ Scan(...any) error }) (events.Wait, error) {
	var wait events.Wait
	err := row.Scan(&wait.AttemptID, &wait.Source, &wait.Kind, &wait.CorrelationKey, &wait.ExpiresAt,
		&wait.OnTimeout, &wait.StartedAt, &wait.CompletedAt, &wait.EventID, &wait.Outcome)
	wait.ExpiresAt = wait.ExpiresAt.UTC()
	wait.StartedAt = wait.StartedAt.UTC()
	if wait.CompletedAt != nil {
		completed := wait.CompletedAt.UTC()
		wait.CompletedAt = &completed
	}
	return wait, err
}

func (s *Store) ListEventWaits(ctx context.Context, runID string) (map[string]events.Wait, error) {
	return eventWaitsOn(ctx, s.db, runID)
}

func eventWaitsOn(ctx context.Context, q rowsQueryer, runID string) (map[string]events.Wait, error) {
	rows, err := q.QueryContext(ctx, `SELECT `+eventWaitColumns+` FROM event_waits WHERE run_id = ?`, runID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	waits := make(map[string]events.Wait)
	for rows.Next() {
		wait, err := scanEventWait(rows)
		if err != nil {
			return nil, err
		}
		waits[wait.AttemptID] = wait
	}
	return waits, rows.Err()
}

// ReconcileEventWaits consumes one event per active wait and one wait per
// event. Across restarts an event observed by the deadline wins over expiry.
func (s *Store) ReconcileEventWaits(ctx context.Context, now time.Time) (int, error) {
	var open bool
	if err := s.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM event_waits WHERE completed_at IS NULL)`).Scan(&open); err != nil || !open {
		return 0, err
	}
	total := 0
	for {
		changed, more, err := s.reconcileEventWaitBatch(ctx, now.UTC())
		if err != nil {
			return total, err
		}
		total += changed
		if !more {
			return total, nil
		}
	}
}

func (s *Store) reconcileEventWaitBatch(ctx context.Context, now time.Time) (_ int, _ bool, err error) {
	if err := ctx.Err(); err != nil {
		return 0, false, err
	}
	conn, finish, err := s.beginImmediate()
	if err != nil {
		return 0, false, err
	}
	defer finish(&err)

	if err := retireInactiveWaits(ctx, conn, now); err != nil {
		return 0, false, err
	}
	ready, err := readyEventWaits(ctx, conn, now)
	if err != nil {
		return 0, false, err
	}
	changed := 0
	for _, wait := range ready {
		applied, err := resolveEventWait(ctx, conn, wait, now)
		if err != nil {
			return 0, false, err
		}
		if applied {
			changed++
		}
	}
	return changed, len(ready) == eventWaitBatchSize && changed > 0, nil
}

func retireInactiveWaits(ctx context.Context, conn immediateConn, now time.Time) error {
	_, err := conn.ExecContext(ctx, `UPDATE event_waits AS w SET completed_at = ?, outcome = ?
		WHERE w.completed_at IS NULL AND NOT EXISTS (
			SELECT 1 FROM task_instances t JOIN dag_runs r ON r.id = t.run_id
			WHERE t.id = w.attempt_id AND t.run_id = w.run_id AND t.started_at = w.started_at
			  AND t.status = ? AND r.status = ? AND NOT EXISTS (
				SELECT 1 FROM task_instances newer
				WHERE newer.run_id = t.run_id AND newer.task_id = t.task_id
				  AND newer.id <> t.id AND newer.attempt >= t.attempt
			)
		)`, now, TaskCancelled, TaskWaiting, RunRunning)
	return err
}

const eventWaitBatchSize = 128

func readyEventWaits(ctx context.Context, conn immediateConn, now time.Time) ([]events.Wait, error) {
	rows, err := conn.QueryContext(ctx, `SELECT `+eventWaitColumns+` FROM event_waits w
		WHERE w.completed_at IS NULL AND (w.expires_at <= ? OR EXISTS (
			SELECT 1 FROM workflow_events e WHERE e.source = w.source AND e.kind = w.kind
				AND e.correlation_key = w.correlation_key AND e.consumed = 0
				AND e.observed_at <= w.expires_at AND e.observed_at <= ?
		))
		ORDER BY w.started_at, w.attempt_id LIMIT ?`, now, now, eventWaitBatchSize)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var waits []events.Wait
	for rows.Next() {
		wait, err := scanEventWait(rows)
		if err != nil {
			return nil, err
		}
		waits = append(waits, wait)
	}
	return waits, rows.Err()
}

func resolveEventWait(ctx context.Context, conn immediateConn, wait events.Wait, now time.Time) (bool, error) {
	var eventID *int64
	status := TaskStatus(wait.OnTimeout)
	output := "No matching event arrived by the deadline."
	var match int64
	err := conn.QueryRowContext(ctx, `SELECT id FROM workflow_events
		WHERE source = ? AND kind = ? AND correlation_key = ? AND consumed = 0
		  AND observed_at <= ? AND observed_at <= ?
		ORDER BY id LIMIT 1`, wait.Source, wait.Kind, wait.CorrelationKey, wait.ExpiresAt, now).Scan(&match)
	switch {
	case err == nil:
		eventID = &match
		status = TaskSuccess
		output = fmt.Sprintf(`{"event_id":%d}`, match)
	case !errors.Is(err, sql.ErrNoRows):
		return false, err
	case wait.ExpiresAt.After(now):
		return false, nil
	}

	applied, err := compareAndSetTaskAttemptForRunStatusOn(conn, wait.AttemptID, TaskWaiting, RunRunning,
		TaskAttemptMutation{Status: status, Output: output, SetOutput: true, UpdatedAt: now})
	if err != nil {
		return false, err
	}
	if !applied {
		return false, fmt.Errorf("waiting attempt %q changed during reconciliation", wait.AttemptID)
	}
	if eventID != nil {
		if _, err := conn.ExecContext(ctx, `UPDATE workflow_events SET consumed = 1 WHERE id = ? AND consumed = 0`, *eventID); err != nil {
			return false, err
		}
	}
	_, err = conn.ExecContext(ctx, `UPDATE event_waits SET completed_at = ?, event_id = ?, outcome = ?
		WHERE attempt_id = ? AND completed_at IS NULL`, now, eventID, status, wait.AttemptID)
	return err == nil, err
}
