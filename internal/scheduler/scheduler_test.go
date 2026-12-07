package scheduler

import (
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/alephmelo/nagare/internal/models"
	"github.com/alephmelo/nagare/internal/tasklifecycle"
)

func TestSchedulerLoadDAGs(t *testing.T) {
	store := openControlStore(t, filepath.Join(t.TempDir(), "scheduler.db"))

	sched := NewScheduler(store)

	// Create a temporary directory for test DAGs
	tmpDir := t.TempDir()
	yamlContent := []byte(`
id: my_test_dag
description: "Test DAG"
schedule: "0 0 * * *"
tasks:
  - id: t1
    type: command
    command: "echo test"
`)
	if err := os.WriteFile(filepath.Join(tmpDir, "test.yaml"), yamlContent, 0644); err != nil {
		t.Fatalf("failed to write test yaml: %v", err)
	}

	if err := sched.LoadDAGs(tmpDir); err != nil {
		t.Fatalf("LoadDAGs failed: %v", err)
	}

	if len(sched.dags) != 1 {
		t.Fatalf("expected 1 DAG to be loaded, got %d", len(sched.dags))
	}

	if _, ok := sched.dags["my_test_dag"]; !ok {
		t.Errorf("expected DAG 'my_test_dag' to be loaded into map")
	}
}

func TestSchedulerTick(t *testing.T) {
	store := openControlStore(t, filepath.Join(t.TempDir(), "scheduler.db"))

	sched := NewScheduler(store)

	// Inject a dummy DAG manually
	sched.dags["test_tick_dag"] = &models.DAGDef{
		ID:       "test_tick_dag",
		Schedule: "* * * * *", // Every minute
		Tasks: []models.TaskDef{
			{ID: "t1"},
			{ID: "t2", DependsOn: []string{"t1"}},
		},
	}
	// Artificially set last Exec to 1 minute ago so it triggers immediately
	sched.lastExec["test_tick_dag"] = time.Now().Add(-1 * time.Minute)

	if err := sched.Tick(); err != nil {
		t.Fatalf("Tick failed: %v", err)
	}

	// Verify a DagRun was created
	rows, _ := store.GetQueuedTasks() // This gives queued task instances
	// task t1 should be queued (no dependencies), t2 should be pending
	if len(rows) != 1 {
		t.Fatalf("expected 1 queued task (t1), got %d", len(rows))
	}
	if rows[0].TaskID != "t1" {
		t.Errorf("expected queued task to be t1, got %s", rows[0].TaskID)
	}
}

func TestSchedulerConcurrentAccess(t *testing.T) {
	store := openControlStore(t, filepath.Join(t.TempDir(), "scheduler.db"))
	sched := NewScheduler(store)
	dir := t.TempDir()
	path := filepath.Join(dir, "test.yaml")
	write := func(command string) error {
		source := fmt.Sprintf("id: hot_reload\nschedule: workflow_dispatch\ntasks:\n  - id: task\n    command: %s\n", command)
		temp := path + ".tmp"
		if err := os.WriteFile(temp, []byte(source), 0o600); err != nil {
			return err
		}
		return os.Rename(temp, path)
	}
	if err := write("echo initial"); err != nil {
		t.Fatal(err)
	}
	if err := sched.LoadDAGs(dir); err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for range 10 {
				snapshot := sched.GetDAGs()
				dag := snapshot["hot_reload"]
				if len(snapshot) != 1 || dag == nil || len(dag.Tasks) != 1 {
					t.Errorf("unexpected hot reload snapshot: %v", snapshot)
					return
				}
				delete(snapshot, "hot_reload") // Snapshots may be edited by callers.
				if err := sched.Tick(); err != nil {
					t.Errorf("tick during reload: %v", err)
					return
				}
			}
		}()
	}
	close(start)
	for i := range 10 {
		if err := write(fmt.Sprintf("echo update-%d", i)); err != nil {
			t.Error(err)
			break
		}
		if err := sched.LoadDAGs(dir); err != nil {
			t.Error(err)
			break
		}
	}
	wg.Wait()
	dag, ok := sched.GetDAG("hot_reload")
	if !ok || dag.Tasks[0].Command != "echo update-9" {
		t.Fatalf("final loaded DAG = %+v", dag)
	}
}

func TestSchedulerTriggerDAG(t *testing.T) {
	store := openControlStore(t, filepath.Join(t.TempDir(), "scheduler.db"))

	sched := NewScheduler(store)

	// Inject a dummy DAG manually
	sched.dags["dag1"] = &models.DAGDef{
		ID:       "dag1",
		Schedule: "* * * * *",
		Tasks: []models.TaskDef{
			{ID: "t1"},
		},
	}

	run, err := sched.TriggerDAG("dag1", "manual", nil)
	if err != nil {
		t.Fatalf("Failed to trigger DAG: %v", err)
	}
	if run == nil {
		t.Fatalf("Expected run to be returned")
	}

	// Verify a DagRun was created
	rows, _ := store.GetQueuedTasks()
	if len(rows) != 1 || rows[0].TaskID != "t1" {
		t.Fatalf("expected 1 queued task (t1)")
	}
}

func TestSchedulerRetryTask(t *testing.T) {
	store := openControlStore(t, filepath.Join(t.TempDir(), "scheduler.db"))

	sched := NewScheduler(store)
	sched.dags["some_dag"] = &models.DAGDef{
		ID: "some_dag", Tasks: []models.TaskDef{{ID: "t2", Type: "command"}},
	}

	now := time.Now()
	runID := "run_retry_test"

	// Seed a failed run
	run := &models.DagRun{
		ID:          runID,
		DAGID:       "some_dag",
		Status:      models.RunFailed,
		ExecDate:    now,
		TriggerType: "scheduled",
		CreatedAt:   now,
	}
	store.CreateDagRun(run)

	// Seed the first attempt (failed)
	ti := &models.TaskInstance{
		ID:        runID + "_t2_1",
		RunID:     runID,
		TaskID:    "t2",
		Status:    models.TaskFailed,
		Output:    "exit code 1: some error",
		Attempt:   1,
		CreatedAt: now,
		UpdatedAt: now,
	}
	store.CreateTaskInstance(ti)

	err := sched.RetryTask(runID, "t2")
	if err != nil {
		t.Fatalf("RetryTask failed: %v", err)
	}

	// Latest attempt should be queued (new attempt row was inserted)
	status, err := store.GetTaskStatus(runID, "t2")
	if err != nil {
		t.Fatalf("GetTaskStatus failed: %v", err)
	}
	if status != models.TaskQueued {
		t.Errorf("Expected latest attempt to be queued, got %v", status)
	}

	// Original failed attempt must still exist with its output intact
	attempts, err := store.GetTaskAttempts(runID, "t2")
	if err != nil {
		t.Fatalf("GetTaskAttempts failed: %v", err)
	}
	if len(attempts) != 2 {
		t.Fatalf("Expected 2 attempts after retry, got %d", len(attempts))
	}
	if attempts[0].Output != "exit code 1: some error" {
		t.Errorf("Original attempt output was overwritten: got %q", attempts[0].Output)
	}
	if attempts[1].Attempt != 2 {
		t.Errorf("New attempt should have attempt=2, got %d", attempts[1].Attempt)
	}

	// Verify Run is back online
	dbRun, _ := store.GetDagRun(runID)
	if dbRun.Status != models.RunRunning {
		t.Fatalf("Expected run to be reverted to running, got %v", dbRun.Status)
	}
}

func TestSchedulerAutoRetry(t *testing.T) {
	store := openControlStore(t, filepath.Join(t.TempDir(), "scheduler.db"))
	lifecycle := tasklifecycle.New(store)
	sched := NewSchedulerWithLifecycle(store, lifecycle)
	sched.dags["dag"] = &models.DAGDef{
		ID: "dag", Tasks: []models.TaskDef{{ID: "t1", Retries: 2, RetryDelaySeconds: 1}},
	}
	run, err := sched.TriggerDAG("dag", "manual", nil)
	if err != nil {
		t.Fatal(err)
	}
	now := run.CreatedAt
	for tries := 1; tries <= 3; tries++ {
		attempts, err := store.GetTaskAttempts(run.ID, "t1")
		if err != nil || len(attempts) != tries || attempts[tries-1].Status != models.TaskQueued {
			t.Fatalf("attempt %d = %+v, %v", tries, attempts, err)
		}
		id := attempts[tries-1].ID
		if disposition, err := lifecycle.Claim(id, now); err != nil || disposition != tasklifecycle.Applied {
			t.Fatalf("claim = %v, %v", disposition, err)
		}
		if disposition, err := lifecycle.Complete(tasklifecycle.Completion{AttemptID: id, Retries: 2, CompletedAt: now}); err != nil || disposition != tasklifecycle.Applied {
			t.Fatalf("complete = %v, %v", disposition, err)
		}
		if err := sched.evaluateRunsAt(now); err != nil {
			t.Fatal(err)
		}
		current, err := store.GetTaskAttempts(run.ID, "t1")
		if err != nil || len(current) != tries {
			t.Fatalf("attempt before delay = %+v, %v", current, err)
		}
		now = now.Add(time.Second)
		if err := sched.evaluateRunsAt(now); err != nil {
			t.Fatal(err)
		}
	}
	persisted, err := store.GetDagRun(run.ID)
	if err != nil || persisted.Status != models.RunFailed {
		t.Fatalf("run after exhausted retries = %+v, %v", persisted, err)
	}
}

func TestScheduler_CatchupTrue(t *testing.T) {
	store := openControlStore(t, filepath.Join(t.TempDir(), "scheduler.db"))

	sched := NewScheduler(store)

	catchup := true
	dagID := "catchup_true_dag"
	sched.dags[dagID] = &models.DAGDef{
		ID:       dagID,
		Schedule: "* * * * *", // Every minute
		Catchup:  &catchup,
		Tasks: []models.TaskDef{
			{ID: "t1"},
		},
	}

	// Set last exec to 3 minutes and 10 seconds ago
	now := time.Now()
	sched.lastExec[dagID] = now.Add(-190 * time.Second)

	if err := sched.Tick(); err != nil {
		t.Fatalf("Tick failed: %v", err)
	}

	runs, _ := store.GetActiveDagRuns()
	if len(runs) < 2 {
		t.Fatalf("Expected multiple runs for catchup=true, got %d", len(runs))
	}
}

func TestScheduler_CatchupFalse(t *testing.T) {
	store := openControlStore(t, filepath.Join(t.TempDir(), "scheduler.db"))

	sched := NewScheduler(store)

	catchup := false
	dagID := "catchup_false_dag"
	sched.dags[dagID] = &models.DAGDef{
		ID:       dagID,
		Schedule: "* * * * *", // Every minute
		Catchup:  &catchup,
		Tasks: []models.TaskDef{
			{ID: "t1"},
		},
	}

	// Set last exec to 3 minutes and 10 seconds ago
	now := time.Now()
	sched.lastExec[dagID] = now.Add(-190 * time.Second)

	if err := sched.Tick(); err != nil {
		t.Fatalf("Tick failed: %v", err)
	}

	runs, _ := store.GetActiveDagRuns()
	if len(runs) != 1 {
		t.Fatalf("Expected exactly 1 run for catchup=false, got %d", len(runs))
	}
}

func setSchedulerTaskState(store *models.Store, id string, status models.TaskStatus) error {
	attempt, err := store.GetTaskInstance(id)
	if err != nil {
		return err
	}
	applied, err := store.CompareAndSetTaskAttempt(id, attempt.Status, models.TaskAttemptMutation{
		Status: status, UpdatedAt: time.Now().UTC(),
	})
	if err == nil && !applied {
		return fmt.Errorf("test transition did not change attempt %s", id)
	}
	return err
}
