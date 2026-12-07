package models

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"github.com/alephmelo/nagare/internal/artifacts"
)

const maxInlineArtifactBytesPerRun = 8 << 20

var ErrArtifactProducerInactive = errors.New("artifact producer has not started or was cancelled")

func createArtifactTable(ctx context.Context, conn immediateConn) error {
	_, err := conn.ExecContext(ctx, `
		CREATE TABLE IF NOT EXISTS artifacts (
			run_id TEXT NOT NULL REFERENCES dag_runs(id),
			id TEXT NOT NULL,
			task_attempt_id TEXT NOT NULL REFERENCES task_instances(id),
			created_at DATETIME NOT NULL,
			document TEXT NOT NULL,
			metadata TEXT NOT NULL,
			inline_content TEXT,
			inline_bytes INTEGER NOT NULL,
			PRIMARY KEY(run_id, id)
		);
		CREATE INDEX IF NOT EXISTS artifacts_run_created ON artifacts(run_id, created_at, id)`)
	return err
}

// PublishArtifact records immutable evidence produced by an exact local or
// remote attempt. It returns created=false on an identical replay.
func (s *Store) PublishArtifact(ctx context.Context, candidate artifacts.Record, now time.Time) (_ artifacts.Record, _ bool, err error) {
	record, err := artifacts.New(candidate, now)
	if err != nil {
		return artifacts.Record{}, false, err
	}
	conn, finish, err := s.beginImmediate()
	if err != nil {
		return artifacts.Record{}, false, err
	}
	defer finish(&err)
	existing, err := getArtifactOn(ctx, conn, record.Producer.RunID, record.ID)
	switch {
	case err == nil:
		if !existing.SamePublication(record) {
			return artifacts.Record{}, false, artifacts.ErrConflict
		}
		return existing, false, nil
	case !errors.Is(err, artifacts.ErrNotFound):
		return artifacts.Record{}, false, err
	}

	if err := checkArtifactProducer(ctx, conn, record.Producer); err != nil {
		return artifacts.Record{}, false, err
	}
	if err := insertArtifactOn(ctx, conn, record); err != nil {
		return artifacts.Record{}, false, err
	}
	return record, true, nil
}

func checkArtifactProducer(ctx context.Context, conn immediateConn, producer artifacts.Producer) error {
	var status TaskStatus
	var runStatus RunStatus
	err := conn.QueryRowContext(ctx, `
		SELECT ti.status, dr.status FROM task_instances ti
		JOIN dag_runs dr ON ti.run_id = dr.id WHERE ti.id = ? AND ti.run_id = ?`,
		producer.TaskAttemptID, producer.RunID).Scan(&status, &runStatus)
	if errors.Is(err, sql.ErrNoRows) {
		return artifacts.ErrProducerNotFound
	}
	if err != nil {
		return err
	}
	if status == TaskPending || status == TaskQueued || status == TaskCancelled || runStatus == RunCancelled {
		return ErrArtifactProducerInactive
	}
	return nil
}

func insertArtifactOn(ctx context.Context, conn immediateConn, record artifacts.Record) error {
	var count, storageBytes int
	err := conn.QueryRowContext(ctx, `SELECT COUNT(*), COALESCE(SUM(inline_bytes), 0) FROM artifacts WHERE run_id = ?`,
		record.Producer.RunID).Scan(&count, &storageBytes)
	if err != nil {
		return err
	}
	content := record.Location.Content
	size := 0
	if content != nil {
		size = len(*content)
	}
	if count >= artifacts.MaxRecordsPerRun || storageBytes+size > maxInlineArtifactBytesPerRun {
		return artifacts.ErrLimit
	}
	metadata, err := json.Marshal(record.Metadata)
	if err != nil {
		return err
	}
	document, err := json.Marshal(record.Summary())
	if err != nil {
		return err
	}
	_, err = conn.ExecContext(ctx, `INSERT INTO artifacts
		(run_id, id, task_attempt_id, created_at, document, metadata, inline_content, inline_bytes)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?)`, record.Producer.RunID, record.ID,
		record.Producer.TaskAttemptID, record.CreatedAt, string(document), string(metadata), content, size)
	return err
}

type rowQueryer interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func getArtifactOn(ctx context.Context, q rowQueryer, runID, artifactID string) (artifacts.Record, error) {
	var document, metadata []byte
	var content sql.NullString
	err := q.QueryRowContext(ctx, `SELECT document, metadata, inline_content FROM artifacts WHERE run_id = ? AND id = ?`,
		runID, artifactID).Scan(&document, &metadata, &content)
	if errors.Is(err, sql.ErrNoRows) {
		return artifacts.Record{}, artifacts.ErrNotFound
	}
	if err != nil {
		return artifacts.Record{}, err
	}
	var record artifacts.Record
	if err := json.Unmarshal(document, &record); err != nil {
		return artifacts.Record{}, err
	}
	if err := json.Unmarshal(metadata, &record.Metadata); err != nil {
		return artifacts.Record{}, err
	}
	if content.Valid {
		record.Location.Content = &content.String
	}
	return record, nil
}

func (s *Store) GetArtifact(ctx context.Context, runID, artifactID string) (artifacts.Record, error) {
	return getArtifactOn(ctx, s.db, runID, artifactID)
}

// ListArtifacts returns metadata without reading inline payloads.
func (s *Store) ListArtifacts(ctx context.Context, runID string) ([]artifacts.Summary, error) {
	var exists bool
	if err := s.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM dag_runs WHERE id = ?)`, runID).Scan(&exists); err != nil {
		return nil, err
	}
	if !exists {
		return nil, sql.ErrNoRows
	}
	rows, err := s.db.QueryContext(ctx, `SELECT document FROM artifacts WHERE run_id = ? ORDER BY created_at, id`, runID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := make([]artifacts.Summary, 0)
	for rows.Next() {
		var document []byte
		if err := rows.Scan(&document); err != nil {
			return nil, err
		}
		var summary artifacts.Summary
		if err := json.Unmarshal(document, &summary); err != nil {
			return nil, err
		}
		result = append(result, summary)
	}
	return result, rows.Err()
}
