package models

import (
	"context"
	"fmt"
)

const schemaVersion = 3

// InitSchema upgrades existing stores in one transaction. Databases created
// before versioning may already contain any of the legacy added columns.
func (s *Store) InitSchema() (err error) {
	conn, finish, err := s.beginImmediate()
	if err != nil {
		return err
	}
	defer finish(&err)
	ctx := context.Background()
	var version int
	if err := conn.QueryRowContext(ctx, "PRAGMA user_version").Scan(&version); err != nil {
		return err
	}
	switch {
	case version > schemaVersion:
		return fmt.Errorf("database schema version %d exceeds supported version %d", version, schemaVersion)
	case version == schemaVersion:
		return nil
	}
	if version < 1 {
		if err := upgradeUnversionedStore(ctx, conn); err != nil {
			return err
		}
	}
	if version < 2 {
		if err := createArtifactTable(ctx, conn); err != nil {
			return err
		}
	}
	if err := createEventTables(ctx, conn); err != nil {
		return err
	}
	_, err = conn.ExecContext(ctx, "PRAGMA user_version=3")
	return err
}

func upgradeUnversionedStore(ctx context.Context, conn immediateConn) error {
	dagRunsSchema := `
	CREATE TABLE IF NOT EXISTS dag_runs (
		id TEXT PRIMARY KEY,
		dag_id TEXT NOT NULL,
		status TEXT NOT NULL,
		exec_date DATETIME NOT NULL,
		trigger_type TEXT DEFAULT 'scheduled',
		conf TEXT DEFAULT '{}',
		created_at DATETIME NOT NULL,
		completed_at DATETIME
	);`

	taskInstancesSchema := `
	CREATE TABLE IF NOT EXISTS task_instances (
		id TEXT PRIMARY KEY,
		run_id TEXT NOT NULL,
		task_id TEXT NOT NULL,
		status TEXT NOT NULL,
		output TEXT,
		item_value TEXT,
		attempt INT NOT NULL DEFAULT 1,
		created_at DATETIME NOT NULL,
		updated_at DATETIME NOT NULL,
		started_at DATETIME,
		FOREIGN KEY(run_id) REFERENCES dag_runs(id)
	);`

	taskMetricsSchema := `
	CREATE TABLE IF NOT EXISTS task_metrics (
		task_instance_id  TEXT PRIMARY KEY,
		run_id            TEXT NOT NULL,
		dag_id            TEXT NOT NULL,
		task_id           TEXT NOT NULL,
		duration_ms       INTEGER NOT NULL DEFAULT 0,
		cpu_user_ms       INTEGER NOT NULL DEFAULT 0,
		cpu_system_ms     INTEGER NOT NULL DEFAULT 0,
		peak_memory_bytes INTEGER NOT NULL DEFAULT 0,
		exit_code         INTEGER NOT NULL DEFAULT 0,
		executor_type     TEXT NOT NULL DEFAULT 'local',
		created_at        DATETIME NOT NULL,
		FOREIGN KEY(task_instance_id) REFERENCES task_instances(id)
	);`

	mapSetupsSchema := `
	CREATE TABLE IF NOT EXISTS map_setups (
		parent_attempt_id   TEXT PRIMARY KEY,
		upstream_attempt_id TEXT NOT NULL,
		upstream_output     TEXT NOT NULL,
		started_at          DATETIME NOT NULL,
		FOREIGN KEY(parent_attempt_id) REFERENCES task_instances(id)
	);`

	cloudInstancesSchema := `
	CREATE TABLE IF NOT EXISTS cloud_instances (
		id              TEXT PRIMARY KEY,
		provider        TEXT NOT NULL,
		provider_id     TEXT NOT NULL,
		worker_id       TEXT NOT NULL DEFAULT '',
		pools           TEXT NOT NULL DEFAULT '[]',
		instance_type   TEXT NOT NULL DEFAULT '',
		region          TEXT NOT NULL DEFAULT '',
		status          TEXT NOT NULL DEFAULT 'provisioning',
		cost_per_hour   REAL NOT NULL DEFAULT 0,
		created_at      DATETIME NOT NULL,
		terminated_at   DATETIME
	);`

	dagStatesSchema := `
	CREATE TABLE IF NOT EXISTS dag_states (
		dag_id     TEXT PRIMARY KEY,
		paused     INTEGER NOT NULL DEFAULT 0,
		updated_at DATETIME NOT NULL
	);`

	for _, query := range []string{dagRunsSchema, taskInstancesSchema, taskMetricsSchema, mapSetupsSchema, cloudInstancesSchema, dagStatesSchema} {
		if _, err := conn.ExecContext(ctx, query); err != nil {
			return err
		}
	}

	if err := addMissingColumns(ctx, conn, "dag_runs", []columnMigration{
		{"trigger_type", "TEXT DEFAULT 'scheduled'"},
		{"conf", "TEXT DEFAULT '{}'"},
		{"inputs", "TEXT"},
	}); err != nil {
		return err
	}
	if err := addMissingColumns(ctx, conn, "task_instances", []columnMigration{
		{"attempt", "INT NOT NULL DEFAULT 1"},
		{"item_value", "TEXT"},
		{"started_at", "DATETIME"},
		{"manual_retry_of", "TEXT"},
		{"lifecycle_serialized_at", "INTEGER"},
		{"output_revision", "INTEGER NOT NULL DEFAULT 0"},
	}); err != nil {
		return err
	}

	// Expression indexes retain chronological queries for legacy timestamps
	// stored with offsets while allowing SQLite to use indexed ranges.
	statements := []string{
		`CREATE UNIQUE INDEX IF NOT EXISTS task_instances_logical_attempt ON task_instances(run_id, task_id, attempt)`,
		`CREATE INDEX IF NOT EXISTS task_instances_status ON task_instances(status, run_id)`,
		`CREATE INDEX IF NOT EXISTS task_instances_run_status ON task_instances(run_id, status)`,
		`CREATE INDEX IF NOT EXISTS dag_runs_created ON dag_runs(created_at DESC)`,
		`CREATE INDEX IF NOT EXISTS dag_runs_status_created ON dag_runs(status, julianday(created_at))`,
		`CREATE INDEX IF NOT EXISTS dag_runs_dag_status_created ON dag_runs(dag_id, status, created_at DESC)`,
		`CREATE INDEX IF NOT EXISTS dag_runs_scheduled ON dag_runs(dag_id, trigger_type, julianday(exec_date) DESC)`,
		`CREATE INDEX IF NOT EXISTS task_metrics_run ON task_metrics(run_id, created_at)`,
		`CREATE INDEX IF NOT EXISTS task_metrics_dag_created ON task_metrics(dag_id, julianday(created_at))`,
		`CREATE INDEX IF NOT EXISTS task_metrics_created ON task_metrics(julianday(created_at))`,
		`CREATE INDEX IF NOT EXISTS cloud_instances_status ON cloud_instances(status)`,
		`CREATE TRIGGER IF NOT EXISTS task_output_revision AFTER UPDATE OF output ON task_instances
			BEGIN UPDATE task_instances SET output_revision = output_revision + 1 WHERE id = NEW.id; END`,
	}
	for _, query := range statements {
		if _, err := conn.ExecContext(ctx, query); err != nil {
			return err
		}
	}
	return nil
}

type columnMigration struct{ name, declaration string }

func addMissingColumns(ctx context.Context, conn immediateConn, table string, columns []columnMigration) error {
	existing := make(map[string]bool)
	rows, err := conn.QueryContext(ctx, "SELECT name FROM pragma_table_info(?)", table)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return err
		}
		existing[name] = true
	}
	if err := rows.Err(); err != nil {
		return err
	}
	for _, column := range columns {
		if existing[column.name] {
			continue
		}
		// All names and declarations come from the migration constants.
		query := fmt.Sprintf("ALTER TABLE %s ADD COLUMN %s %s", table, column.name, column.declaration)
		if _, err := conn.ExecContext(ctx, query); err != nil {
			return fmt.Errorf("add %s.%s: %w", table, column.name, err)
		}
	}
	return nil
}
