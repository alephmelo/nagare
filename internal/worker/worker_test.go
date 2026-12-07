package worker

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/alephmelo/nagare/internal/logbroker"
	"github.com/alephmelo/nagare/internal/models"
	"github.com/alephmelo/nagare/internal/tasklifecycle"
)

func TestWorkerPoolExecutesLegitimateBracketTaskID(t *testing.T) {
	store := newWorkerTestStore(t)

	dag := &models.DAGDef{
		ID: "bracket-dag",
		Tasks: []models.TaskDef{{
			ID: "foo[bar]", Command: "printf bracket-ok",
		}},
	}
	getDAG := func(id string) (*models.DAGDef, bool) {
		return dag, id == dag.ID
	}
	pool := NewPool(
		store,
		getDAG,
		func(string, string, map[string]string) (*models.DagRun, error) { return nil, nil },
		map[string]int{"default": 1},
		logbroker.NewBroker(),
	)
	now := time.Now().UTC()
	if err := store.CreateDagRun(&models.DagRun{
		ID: "run", DAGID: dag.ID, Status: models.RunRunning,
		ExecDate: now, TriggerType: "manual", CreatedAt: now,
	}); err != nil {
		t.Fatalf("CreateDagRun: %v", err)
	}
	if err := store.CreateTaskInstance(&models.TaskInstance{
		ID: "attempt", RunID: "run", TaskID: "foo[bar]",
		Status: models.TaskQueued, Attempt: 1, CreatedAt: now, UpdatedAt: now,
	}); err != nil {
		t.Fatalf("CreateTaskInstance: %v", err)
	}

	startPoolForTest(t, pool)
	if err := pool.Dispatch(); err != nil {
		t.Fatalf("Dispatch: %v", err)
	}
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		attempt, err := store.GetTaskInstance("attempt")
		if err != nil {
			t.Fatalf("GetTaskInstance: %v", err)
		}
		if attempt.Status == models.TaskSuccess {
			if !strings.Contains(attempt.Output, "bracket-ok") {
				t.Fatalf("output = %q, want bracket-ok", attempt.Output)
			}
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	attempt, _ := store.GetTaskInstance("attempt")
	t.Fatalf("bracket task status = %s, output = %q", attempt.Status, attempt.Output)
}

func TestWorkerPoolExecution(t *testing.T) {
	store := newWorkerTestStore(t)

	dags := make(map[string]*models.DAGDef)
	dags["test_dag"] = &models.DAGDef{
		ID: "test_dag",
		Tasks: []models.TaskDef{
			{ID: "t1", Command: "echo hi"},
		},
	}

	getDAG := func(id string) (*models.DAGDef, bool) {
		d, ok := dags[id]
		return d, ok
	}

	triggerDAG := func(id string, triggerType string, conf map[string]string) (*models.DagRun, error) {
		return &models.DagRun{ID: "dummy_run", DAGID: id}, nil
	}

	pool := NewPool(store, getDAG, triggerDAG, map[string]int{"default": 1}, logbroker.NewBroker())

	_ = store.CreateDagRun(&models.DagRun{
		ID:     "run_1",
		DAGID:  "test_dag",
		Status: models.RunRunning,
	})

	_ = store.CreateTaskInstance(&models.TaskInstance{
		ID:     "task_1",
		RunID:  "run_1",
		TaskID: "t1",
		Status: models.TaskQueued,
	})

	startPoolForTest(t, pool)

	// Dispatch the task
	if err := pool.Dispatch(); err != nil {
		t.Fatalf("Dispatch failed: %v", err)
	}

	waitForTaskStatus(t, store, "task_1", models.TaskSuccess)
}

func TestWorkerPoolTriggerDagExecution(t *testing.T) {
	store := newWorkerTestStore(t)

	dags := make(map[string]*models.DAGDef)
	dags["test_dag"] = &models.DAGDef{
		ID: "test_dag",
		Tasks: []models.TaskDef{
			{ID: "t1", Type: "trigger_dag", DagID: "downstream_dag"},
		},
	}

	getDAG := func(id string) (*models.DAGDef, bool) {
		d, ok := dags[id]
		return d, ok
	}

	triggered := make(chan string, 1)
	triggerDAG := func(id string, triggerType string, conf map[string]string) (*models.DagRun, error) {
		triggered <- id
		return &models.DagRun{ID: "downstream_run_1", DAGID: id, TriggerType: triggerType}, nil
	}

	pool := NewPool(store, getDAG, triggerDAG, map[string]int{"default": 0}, logbroker.NewBroker())

	_ = store.CreateDagRun(&models.DagRun{
		ID:     "run_1",
		DAGID:  "test_dag",
		Status: models.RunRunning,
	})

	_ = store.CreateTaskInstance(&models.TaskInstance{
		ID:     "task_1",
		RunID:  "run_1",
		TaskID: "t1",
		Status: models.TaskQueued,
	})

	startPoolForTest(t, pool)

	if err := pool.Dispatch(); err != nil {
		t.Fatalf("Dispatch failed: %v", err)
	}

	waitForTaskStatus(t, store, "task_1", models.TaskSuccess)
	select {
	case id := <-triggered:
		if id != "downstream_dag" {
			t.Errorf("triggered DAG %q, want downstream_dag", id)
		}
	default:
		t.Fatal("control plane did not trigger the downstream DAG")
	}
}

func TestWorkerPoolExecutionEnv(t *testing.T) {
	store := newWorkerTestStore(t)

	dags := make(map[string]*models.DAGDef)
	dags["test_dag"] = &models.DAGDef{
		ID: "test_dag",
		Tasks: []models.TaskDef{
			{
				ID:      "t1",
				Command: "bash -c 'if [ \"$TEST_ENV_VAR\" != \"secret_value\" ]; then exit 1; fi; if [ -z \"$NAGARE_EXECUTION_DATE\" ]; then exit 1; fi; if [ -z \"$NAGARE_SCHEDULED_TIME\" ]; then exit 1; fi'",
				Env: map[string]string{
					"TEST_ENV_VAR": "secret_value",
				},
			},
		},
	}

	getDAG := func(id string) (*models.DAGDef, bool) {
		d, ok := dags[id]
		return d, ok
	}

	triggerDAG := func(id string, triggerType string, conf map[string]string) (*models.DagRun, error) {
		return &models.DagRun{ID: "dummy_run", DAGID: id}, nil
	}

	pool := NewPool(store, getDAG, triggerDAG, map[string]int{"default": 1}, logbroker.NewBroker())

	_ = store.CreateDagRun(&models.DagRun{
		ID:     "run_1",
		DAGID:  "test_dag",
		Status: models.RunRunning,
	})

	_ = store.CreateTaskInstance(&models.TaskInstance{
		ID:     "task_1",
		RunID:  "run_1",
		TaskID: "t1",
		Status: models.TaskQueued,
	})

	startPoolForTest(t, pool)

	if err := pool.Dispatch(); err != nil {
		t.Fatalf("Dispatch failed: %v", err)
	}

	waitForTaskStatus(t, store, "task_1", models.TaskSuccess)
}

func TestWorkerPoolExecutionTimeout(t *testing.T) {
	store := newWorkerTestStore(t)

	dags := make(map[string]*models.DAGDef)
	dags["test_dag"] = &models.DAGDef{
		ID: "test_dag",
		Tasks: []models.TaskDef{
			{
				ID:             "t1",
				Command:        "exec sleep 10",
				TimeoutSeconds: 1,
			},
		},
	}

	getDAG := func(id string) (*models.DAGDef, bool) {
		d, ok := dags[id]
		return d, ok
	}

	triggerDAG := func(id string, triggerType string, conf map[string]string) (*models.DagRun, error) {
		return &models.DagRun{ID: "dummy_run", DAGID: id}, nil
	}

	pool := NewPool(store, getDAG, triggerDAG, map[string]int{"default": 1}, logbroker.NewBroker())

	_ = store.CreateDagRun(&models.DagRun{
		ID:     "run_1",
		DAGID:  "test_dag",
		Status: models.RunRunning,
	})

	_ = store.CreateTaskInstance(&models.TaskInstance{
		ID:     "task_1",
		RunID:  "run_1",
		TaskID: "t1",
		Status: models.TaskQueued,
	})

	startPoolForTest(t, pool)

	if err := pool.Dispatch(); err != nil {
		t.Fatalf("Dispatch failed: %v", err)
	}

	waitForTaskStatus(t, store, "task_1", models.TaskFailed)
}

func TestWorkerPoolMultipleQueues(t *testing.T) {
	store := newWorkerTestStore(t)

	dags := make(map[string]*models.DAGDef)
	dags["test_dag"] = &models.DAGDef{
		ID: "test_dag",
		Tasks: []models.TaskDef{
			{ID: "t_default", Command: "echo hi"},
			{ID: "t_custom", Command: "echo hi", Pool: "custom_pool"},
			{ID: "t_missing", Command: "echo hi", Pool: "missing_pool"},
		},
	}

	getDAG := func(id string) (*models.DAGDef, bool) {
		d, ok := dags[id]
		return d, ok
	}

	triggerDAG := func(id string, triggerType string, conf map[string]string) (*models.DagRun, error) {
		return &models.DagRun{ID: "dummy_run", DAGID: id}, nil
	}

	pool := NewPool(store, getDAG, triggerDAG, map[string]int{
		"default":     1,
		"custom_pool": 1,
	}, logbroker.NewBroker())

	_ = store.CreateDagRun(&models.DagRun{
		ID:     "run_1",
		DAGID:  "test_dag",
		Status: models.RunRunning,
	})

	_ = store.CreateTaskInstance(&models.TaskInstance{
		ID:     "task_default",
		RunID:  "run_1",
		TaskID: "t_default",
		Status: models.TaskQueued,
	})

	_ = store.CreateTaskInstance(&models.TaskInstance{
		ID:     "task_custom",
		RunID:  "run_1",
		TaskID: "t_custom",
		Status: models.TaskQueued,
	})

	_ = store.CreateTaskInstance(&models.TaskInstance{
		ID:     "task_missing",
		RunID:  "run_1",
		TaskID: "t_missing",
		Status: models.TaskQueued,
	})

	startPoolForTest(t, pool)

	if err := pool.Dispatch(); err != nil {
		t.Fatalf("Dispatch failed: %v", err)
	}

	waitForTaskStatus(t, store, "task_default", models.TaskSuccess)
	waitForTaskStatus(t, store, "task_custom", models.TaskSuccess)
	waitForTaskStatus(t, store, "task_missing", models.TaskFailed)
}

// TestWorkerStreamsOutputToBroker verifies that lines are published to the
// broker in real time and that the final output is persisted to the DB.
func TestWorkerStreamsOutputToBroker(t *testing.T) {
	store := newWorkerTestStore(t)

	dags := map[string]*models.DAGDef{
		"test_dag": {
			ID: "test_dag",
			Tasks: []models.TaskDef{
				{ID: "t1", Command: "echo line1; echo line2; echo line3"},
			},
		},
	}

	broker := logbroker.NewBroker()
	pool := NewPool(store, func(id string) (*models.DAGDef, bool) {
		d, ok := dags[id]
		return d, ok
	}, func(id, tt string, conf map[string]string) (*models.DagRun, error) {
		return &models.DagRun{ID: "dummy", DAGID: id}, nil
	}, map[string]int{"default": 1}, broker)

	_ = store.CreateDagRun(&models.DagRun{ID: "run_s1", DAGID: "test_dag", Status: models.RunRunning})
	_ = store.CreateTaskInstance(&models.TaskInstance{
		ID: "run_s1_t1", RunID: "run_s1", TaskID: "t1", Status: models.TaskQueued,
	})

	// Subscribe before dispatching so we don't miss any lines.
	ch, unsub := broker.Subscribe("run_s1_t1")
	defer unsub()

	startPoolForTest(t, pool)

	if err := pool.Dispatch(); err != nil {
		t.Fatalf("Dispatch: %v", err)
	}

	var received []string
	timeout := time.After(5 * time.Second)
	for len(received) < 3 {
		select {
		case line, ok := <-ch:
			if !ok {
				t.Fatalf("stream ended after %d lines", len(received))
			}
			received = append(received, line)
		case <-timeout:
			t.Fatalf("timed out receiving logs: %v", received)
		}
	}

	if len(received) != 3 {
		t.Fatalf("expected 3 streamed lines, got %d: %v", len(received), received)
	}

	// DB should contain the full concatenated output after completion.
	inst := waitForTaskStatus(t, store, "run_s1_t1", models.TaskSuccess)
	if !strings.Contains(inst.Output, "line1") || !strings.Contains(inst.Output, "line3") {
		t.Errorf("expected DB output to contain all lines, got: %q", inst.Output)
	}
}

// TestWorkerKillPreservesPartialOutput verifies that killing a running task
// saves whatever output was produced before the kill.
func TestWorkerKillPreservesPartialOutput(t *testing.T) {
	store := newWorkerTestStore(t)

	dags := map[string]*models.DAGDef{
		"test_dag": {
			ID: "test_dag",
			Tasks: []models.TaskDef{
				// Print a line, then sleep so we have time to kill it.
				{ID: "t1", Command: "echo partial_output; exec sleep 10"},
			},
		},
	}

	broker := logbroker.NewBroker()
	pool := NewPool(store, func(id string) (*models.DAGDef, bool) {
		d, ok := dags[id]
		return d, ok
	}, func(id, tt string, conf map[string]string) (*models.DagRun, error) {
		return &models.DagRun{ID: "dummy", DAGID: id}, nil
	}, map[string]int{"default": 1}, broker)

	_ = store.CreateDagRun(&models.DagRun{ID: "run_k1", DAGID: "test_dag", Status: models.RunRunning})
	_ = store.CreateTaskInstance(&models.TaskInstance{
		ID: "run_k1_t1", RunID: "run_k1", TaskID: "t1", Status: models.TaskQueued,
	})

	// Subscribe before dispatching to ensure we don't miss the first line.
	ch, unsub := broker.Subscribe("run_k1_t1")
	defer unsub()

	startPoolForTest(t, pool)

	if err := pool.Dispatch(); err != nil {
		t.Fatalf("Dispatch: %v", err)
	}

	// Wait until we receive the first line; this guarantees the process is running.
	select {
	case <-ch:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for first output line")
	}

	if err := pool.KillTask("run_k1_t1"); err != nil {
		t.Fatalf("KillTask: %v", err)
	}

	// Wait for the worker goroutine to finish the kill path and persist output.
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		inst, err := store.GetTaskInstance("run_k1_t1")
		if err == nil && inst.Status == models.TaskCancelled && strings.Contains(inst.Output, "partial_output") {
			return // success
		}
		time.Sleep(50 * time.Millisecond)
	}

	inst, _ := store.GetTaskInstance("run_k1_t1")
	if inst.Status != models.TaskCancelled {
		t.Errorf("expected cancelled status, got %s", inst.Status)
	}
	if !strings.Contains(inst.Output, "partial_output") {
		t.Errorf("expected partial output to be saved after kill, got: %q", inst.Output)
	}
}

func TestWorkerPreservesOutputWhenDurableCancellationWinsBeforeStop(t *testing.T) {
	store := newWorkerTestStore(t)
	allowExit := filepath.Join(t.TempDir(), "exit")
	dag := &models.DAGDef{ID: "test_dag", Tasks: []models.TaskDef{{
		ID: "task", Env: map[string]string{"ALLOW_EXIT": allowExit},
		Command: `printf 'ready\n'; while ! test -f "$ALLOW_EXIT"; do sleep 0.02; done; printf 'finished\n'`,
	}}}
	createWorkerBehaviorAttempt(t, store, "attempt")
	broker := logbroker.NewBroker()
	pool := NewPool(store, func(id string) (*models.DAGDef, bool) { return dag, id == dag.ID }, nil, map[string]int{"default": 1}, broker)
	lines, unsubscribe := broker.Subscribe("attempt")
	defer unsubscribe()
	startPoolForTest(t, pool)
	if err := pool.Dispatch(); err != nil {
		t.Fatal(err)
	}
	timeout := time.After(5 * time.Second)
	select {
	case line := <-lines:
		if line != "ready" {
			t.Fatalf("first output line = %q", line)
		}
	case <-timeout:
		t.Fatal("task did not start")
	}
	if disposition, err := tasklifecycle.New(store).CancelAttempt("attempt", time.Now()); err != nil || disposition != tasklifecycle.Applied {
		t.Fatalf("durable cancellation = %v, %v", disposition, err)
	}
	// Allow command completion before the scheduler's executor stop callback.
	if err := os.WriteFile(allowExit, nil, 0600); err != nil {
		t.Fatal(err)
	}
	for {
		select {
		case _, ok := <-lines:
			if ok {
				continue
			}
			attempt := waitForTaskStatus(t, store, "attempt", models.TaskCancelled)
			if attempt.Output != "ready\nfinished\n" {
				t.Fatalf("cancelled task output = %q", attempt.Output)
			}
			return
		case <-timeout:
			t.Fatal("task did not finish")
		}
	}
}

func newWorkerTestStore(t *testing.T) *models.Store {
	t.Helper()
	store, err := models.NewStore(filepath.Join(t.TempDir(), "worker.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := store.Close(); err != nil {
			t.Error(err)
		}
	})
	return store
}

func startPoolForTest(t *testing.T, pool *Pool) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	pool.Start(ctx)
	t.Cleanup(func() {
		cancel()
		if err := pool.Stop(); err != nil {
			t.Error(err)
		}
	})
}

func waitForTaskStatus(t *testing.T, store *models.Store, id string, want models.TaskStatus) *models.TaskInstance {
	t.Helper()
	deadline := time.NewTimer(5 * time.Second)
	defer deadline.Stop()
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	for {
		attempt, err := store.GetTaskInstance(id)
		if err != nil {
			t.Fatalf("read task %s: %v", id, err)
		}
		if attempt.Status == want {
			return attempt
		}
		select {
		case <-ticker.C:
		case <-deadline.C:
			t.Fatalf("task %s = %s, want %s", id, attempt.Status, want)
		}
	}
}
