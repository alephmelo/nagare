package models

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"testing"
	"time"
)

func TestMigrateUnversionedDatabaseRetainsRunsAndAttempts(t *testing.T) {
	path := filepath.Join(t.TempDir(), "legacy.db")
	db, err := sql.Open("sqlite3", path)
	if err != nil {
		t.Fatal(err)
	}
	_, err = db.Exec(`
		CREATE TABLE dag_runs (id TEXT PRIMARY KEY, dag_id TEXT NOT NULL, status TEXT NOT NULL,
			exec_date DATETIME NOT NULL, created_at DATETIME NOT NULL, completed_at DATETIME);
		CREATE TABLE task_instances (id TEXT PRIMARY KEY, run_id TEXT NOT NULL REFERENCES dag_runs(id),
			task_id TEXT NOT NULL, status TEXT NOT NULL, output TEXT, created_at DATETIME NOT NULL, updated_at DATETIME NOT NULL);
		INSERT INTO dag_runs VALUES ('legacy', 'example', 'running',
			'2026-07-26 13:00:00-03:00', '2026-07-26 16:00:00+00:00', NULL);
		INSERT INTO task_instances VALUES ('legacy_step', 'legacy', 'step', 'queued', 'saved output',
			'2026-07-26 16:00:00+00:00', '2026-07-26 16:00:00+00:00')`)
	closeErr := db.Close()
	if err := errors.Join(err, closeErr); err != nil {
		t.Fatal(err)
	}

	for range 2 {
		store, err := NewStore(path)
		if err != nil {
			t.Fatal(err)
		}
		run, err := store.GetDagRun("legacy")
		if err != nil || run.TriggerType != "scheduled" || run.Inputs != nil || run.ExecDate.UTC().Hour() != 16 {
			t.Fatalf("migrated run = %+v, %v", run, err)
		}
		attempt, err := store.GetTaskInstance("legacy_step")
		if err != nil || attempt.Attempt != 1 || attempt.Status != TaskQueued || attempt.Output != "saved output" {
			t.Fatalf("migrated attempt = %+v, %v", attempt, err)
		}
		if err := store.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestImmediateTransactionRollsBackOnPanic(t *testing.T) {
	store := newTestStore(t)
	now := time.Now().UTC()
	record := DagRun{ID: "rollback", DAGID: "example", Status: RunRunning, ExecDate: now, CreatedAt: now}
	func() {
		defer func() {
			if recovered := recover(); recovered != "interrupted" {
				t.Fatalf("recovered = %v", recovered)
			}
		}()
		func() {
			conn, finish, err := store.beginImmediate()
			if err != nil {
				t.Fatal(err)
			}
			defer finish(&err)
			_, err = conn.ExecContext(context.Background(), `INSERT INTO dag_runs
				(id, dag_id, status, exec_date, created_at) VALUES (?, ?, ?, ?, ?)`,
				record.ID, record.DAGID, record.Status, record.ExecDate, record.CreatedAt)
			if err != nil {
				t.Fatal(err)
			}
			panic("interrupted")
		}()
	}()
	if _, err := store.GetDagRun(record.ID); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("incomplete transaction left a row: %v", err)
	}
	if err := store.CreateDagRun(&record); err != nil {
		t.Fatalf("subsequent write failed: %v", err)
	}
}
