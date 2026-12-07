package cluster_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alephmelo/nagare/internal/cluster"
	"github.com/alephmelo/nagare/internal/logbroker"
	"github.com/alephmelo/nagare/internal/models"
	"github.com/alephmelo/nagare/internal/tasklifecycle"
	"github.com/alephmelo/nagare/internal/worker"
)

// fakeMaster builds an httptest.Server simulating a Nagare master for remote worker tests.
// It exercises the protocol over HTTP against a real coordinator and database.
func fakeMaster(t *testing.T, dag *models.DAGDef) (*httptest.Server, *models.Store, *logbroker.Broker) {
	t.Helper()

	store := newTestStore(t)

	broker := logbroker.NewBroker()

	getDAG := func(id string) (*models.DAGDef, bool) {
		if dag != nil && id == dag.ID {
			return dag, true
		}
		return nil, false
	}

	coord := cluster.NewCoordinator(store, getDAG, 30*time.Second, "")
	coord.SetBroker(broker)

	srv := httptest.NewServer(coord.Handler())
	t.Cleanup(srv.Close)

	return srv, store, broker
}

// ----- RemoteWorker construction ---------------------------------------------

func TestRemoteWorker_NewWorker(t *testing.T) {
	srv, _, _ := fakeMaster(t, nil)

	w := cluster.NewRemoteWorker(cluster.RemoteWorkerConfig{
		MasterAddr:          srv.URL,
		WorkerID:            "rw1",
		Pools:               []string{"default"},
		MaxTasks:            2,
		Token:               "",
		PollInterval:        20 * time.Millisecond,
		HeartbeatInterval:   50 * time.Millisecond,
		CancelCheckInterval: 100 * time.Millisecond,
	})
	if w == nil {
		t.Fatal("expected non-nil RemoteWorker")
	}
}

// ----- registration ----------------------------------------------------------

func TestRemoteWorker_RegistersOnStart(t *testing.T) {
	srv, _, _ := fakeMaster(t, nil)

	w := cluster.NewRemoteWorker(cluster.RemoteWorkerConfig{
		MasterAddr:        srv.URL,
		WorkerID:          "rw1",
		Pools:             []string{"default"},
		MaxTasks:          2,
		PollInterval:      20 * time.Millisecond,
		HeartbeatInterval: 200 * time.Millisecond,
	})

	if err := w.Register(); err != nil {
		t.Fatalf("Register: %v", err)
	}

	workers := listWorkersFromServer(t, srv)
	if len(workers) != 1 || workers[0].WorkerID != "rw1" {
		t.Errorf("expected rw1 registered, got %v", workers)
	}
}

// ----- poll + execute + result loop ------------------------------------------

// TestRemoteWorker_ExecutesTask is the end-to-end test:
// a real task is queued on the fake master, the remote worker polls, executes,
// and reports back — all over real HTTP.
func TestRemoteWorker_ExecutesTask(t *testing.T) {
	dag := &models.DAGDef{
		ID:    "test_dag",
		Tasks: []models.TaskDef{{ID: "t1", Command: "echo remote_hello", Pool: "default"}},
	}
	srv, store, _ := fakeMaster(t, dag)

	_ = store.CreateDagRun(&models.DagRun{ID: "run_1", DAGID: "test_dag", Status: models.RunRunning})
	_ = store.CreateTaskInstance(&models.TaskInstance{
		ID: "task_1", RunID: "run_1", TaskID: "t1", Status: models.TaskQueued, Attempt: 1,
	})

	cfg := cluster.RemoteWorkerConfig{
		MasterAddr:          srv.URL,
		WorkerID:            "rw1",
		Pools:               []string{"default"},
		MaxTasks:            1,
		PollInterval:        20 * time.Millisecond,
		HeartbeatInterval:   200 * time.Millisecond,
		CancelCheckInterval: 100 * time.Millisecond,
	}
	rw := cluster.NewRemoteWorker(cfg)
	if err := rw.Register(); err != nil {
		t.Fatalf("Register: %v", err)
	}

	startRemoteWorker(t, rw)
	waitUntil(t, func() bool {
		status, err := store.GetTaskStatus("run_1", "t1")
		return err == nil && status == models.TaskSuccess
	})
}

func TestRemoteWorkerRetainsResultAcrossTemporaryMasterErrors(t *testing.T) {
	store := newTestStore(t)
	dag := &models.DAGDef{ID: "test_dag", Tasks: []models.TaskDef{{ID: "t1", Command: "echo finished"}}}
	coord := cluster.NewCoordinator(store, func(id string) (*models.DAGDef, bool) { return dag, id == dag.ID }, time.Minute, "")
	handler := coord.Handler()
	var resultPosts atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/workers/result" && resultPosts.Add(1) <= 5 {
			http.Error(w, "temporary store error", http.StatusInternalServerError)
			return
		}
		handler.ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)
	if err := store.CreateDagRun(&models.DagRun{ID: "run", DAGID: dag.ID, Status: models.RunRunning}); err != nil {
		t.Fatal(err)
	}
	if err := store.CreateTaskInstance(&models.TaskInstance{
		ID: "task", RunID: "run", TaskID: "t1", Status: models.TaskQueued, Attempt: 1,
	}); err != nil {
		t.Fatal(err)
	}
	rw := cluster.NewRemoteWorker(cluster.RemoteWorkerConfig{MasterAddr: srv.URL, MaxTasks: 1})
	if err := rw.Register(); err != nil {
		t.Fatal(err)
	}
	startRemoteWorker(t, rw)
	waitUntil(t, func() bool {
		attempt, err := store.GetTaskInstance("task")
		return err == nil && attempt.Status == models.TaskSuccess && attempt.Output == "finished\n"
	})
	if got := resultPosts.Load(); got != 6 {
		t.Errorf("result use recovered after %d requests, want six", got)
	}
}

// TestRemoteWorker_LogsForwardedToMaster verifies that log lines POSTed by the
// worker appear in the master's broker (enabling SSE streaming to the UI).
func TestRemoteWorker_LogsForwardedToMaster(t *testing.T) {
	dag := &models.DAGDef{
		ID:    "test_dag",
		Tasks: []models.TaskDef{{ID: "t1", Command: "echo logline1; echo logline2", Pool: "default"}},
	}
	srv, store, broker := fakeMaster(t, dag)

	_ = store.CreateDagRun(&models.DagRun{ID: "run_log", DAGID: "test_dag", Status: models.RunRunning})
	_ = store.CreateTaskInstance(&models.TaskInstance{
		ID: "task_log", RunID: "run_log", TaskID: "t1", Status: models.TaskQueued, Attempt: 1,
	})

	// Subscribe before execution to capture live lines.
	ch, unsub := broker.Subscribe("task_log")
	defer unsub()

	cfg := cluster.RemoteWorkerConfig{
		MasterAddr:          srv.URL,
		WorkerID:            "rw1",
		Pools:               []string{"default"},
		MaxTasks:            1,
		PollInterval:        20 * time.Millisecond,
		HeartbeatInterval:   200 * time.Millisecond,
		CancelCheckInterval: 100 * time.Millisecond,
	}
	rw := cluster.NewRemoteWorker(cfg)
	if err := rw.Register(); err != nil {
		t.Fatalf("Register: %v", err)
	}

	startRemoteWorker(t, rw)

	var received []string
	deadline := time.After(5 * time.Second)
	for len(received) < 2 {
		select {
		case line, ok := <-ch:
			if !ok {
				goto done
			}
			received = append(received, line)
		case <-deadline:
			t.Fatalf("timed out; got lines: %v", received)
		}
	}
done:
	for _, want := range []string{"logline1", "logline2"} {
		found := false
		for _, got := range received {
			if strings.Contains(got, want) {
				found = true
				break
			}
		}
		if !found {
			t.Errorf("expected %q in received lines %v", want, received)
		}
	}
}

// TestRemoteWorker_CancelDetected verifies that a remote worker stops executing
// a task when the master marks it cancelled.
func TestRemoteWorker_CancelDetected(t *testing.T) {
	dag := &models.DAGDef{
		ID: "test_dag",
		Tasks: []models.TaskDef{{
			ID: "t1", Command: `trap 'printf "stopped\n"; exit 0' TERM; printf 'ready\n'; sleep 30`,
		}},
	}
	srv, store, broker := fakeMaster(t, dag)
	if err := store.CreateDagRun(&models.DagRun{ID: "run_c", DAGID: dag.ID, Status: models.RunRunning}); err != nil {
		t.Fatal(err)
	}
	if err := store.CreateTaskInstance(&models.TaskInstance{
		ID: "task_c", RunID: "run_c", TaskID: "t1", Status: models.TaskQueued, Attempt: 1,
	}); err != nil {
		t.Fatal(err)
	}
	lines, unsubscribe := broker.Subscribe("task_c")
	defer unsubscribe()

	rw := cluster.NewRemoteWorker(cluster.RemoteWorkerConfig{
		MasterAddr: srv.URL, WorkerID: "rw1", MaxTasks: 1,
		PollInterval: 20 * time.Millisecond, CancelCheckInterval: 30 * time.Millisecond,
	})
	if err := rw.Register(); err != nil {
		t.Fatal(err)
	}
	startRemoteWorker(t, rw)
	select {
	case line := <-lines:
		if line != "ready" {
			t.Fatalf("unexpected first line: %q", line)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("worker never started the task")
	}

	if disposition, err := tasklifecycle.New(store).CancelAttempt("task_c", time.Now()); err != nil || disposition != tasklifecycle.Applied {
		t.Fatalf("cancel attempt: %v, %v", disposition, err)
	}
	waitUntil(t, func() bool {
		inst, err := store.GetTaskInstance("task_c")
		if err != nil || inst.Status != models.TaskCancelled || !strings.Contains(inst.Output, "stopped") {
			return false
		}
		workers := listWorkersFromServer(t, srv)
		return len(workers) == 1 && workers[0].ActiveTasks == 0
	})
}

func TestRemoteWorkerRegistersAgainAfterMasterRestart(t *testing.T) {
	store := newTestStore(t)
	first := cluster.NewCoordinator(store, nil, time.Minute, "")
	second := cluster.NewCoordinator(store, nil, time.Minute, "")
	var handler atomic.Value
	type handlerSnapshot struct{ http.Handler }
	handler.Store(handlerSnapshot{first.Handler()})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		handler.Load().(handlerSnapshot).ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)
	rw := cluster.NewRemoteWorker(cluster.RemoteWorkerConfig{
		MasterAddr: srv.URL, HeartbeatInterval: 20 * time.Millisecond,
	})
	if err := rw.Register(); err != nil {
		t.Fatal(err)
	}
	startRemoteWorker(t, rw)
	registered := first.ListWorkers()
	if len(registered) != 1 || registered[0].WorkerID == "" {
		t.Fatalf("expected a generated worker identity, got %v", registered)
	}
	handler.Store(handlerSnapshot{second.Handler()})
	waitUntil(t, func() bool {
		workers := second.ListWorkers()
		return len(workers) == 1 && workers[0].WorkerID == registered[0].WorkerID
	})
}

func TestRemoteOnlyPoolIsAvailableAfterLocalDispatch(t *testing.T) {
	store := newTestStore(t)
	dag := &models.DAGDef{ID: "remote-dag", Tasks: []models.TaskDef{
		{ID: "default-pool", Command: "true"},
		{ID: "remote-pool", Command: "true", Pool: "remote"},
	}}
	getDAG := func(id string) (*models.DAGDef, bool) { return dag, id == dag.ID }
	pool := worker.NewPool(store, getDAG, nil, map[string]int{"default": 0}, logbroker.NewBroker())
	pool.EnableRemotePools()
	if err := store.CreateDagRun(&models.DagRun{ID: "run", DAGID: dag.ID, Status: models.RunRunning}); err != nil {
		t.Fatal(err)
	}
	for _, task := range dag.Tasks {
		if err := store.CreateTaskInstance(&models.TaskInstance{
			ID: task.ID, RunID: "run", TaskID: task.ID, Status: models.TaskQueued, Attempt: 1,
		}); err != nil {
			t.Fatal(err)
		}
	}
	if err := pool.Dispatch(); err != nil {
		t.Fatal(err)
	}
	coord := cluster.NewCoordinator(store, getDAG, time.Minute, "")
	srv := httptest.NewServer(coord.Handler())
	t.Cleanup(srv.Close)
	rw := cluster.NewRemoteWorker(cluster.RemoteWorkerConfig{MasterAddr: srv.URL, Pools: []string{"default", "remote"}, MaxTasks: 1})
	if err := rw.Register(); err != nil {
		t.Fatal(err)
	}
	startRemoteWorker(t, rw)
	waitUntil(t, func() bool {
		for _, task := range dag.Tasks {
			inst, err := store.GetTaskInstance(task.ID)
			if err != nil || inst.Status != models.TaskSuccess {
				return false
			}
		}
		return true
	})
}

// TestRemoteWorker_TokenAuth verifies that a worker with the correct token
// can communicate with an auth-protected master.
func TestRemoteWorker_TokenAuth(t *testing.T) {
	store := newTestStore(t)

	coord := cluster.NewCoordinator(store, nil, 30*time.Second, "mytoken")
	srv := httptest.NewServer(coord.Handler())
	t.Cleanup(srv.Close)

	cfg := cluster.RemoteWorkerConfig{
		MasterAddr:        srv.URL,
		WorkerID:          "rw1",
		Pools:             []string{"default"},
		MaxTasks:          1,
		Token:             "mytoken",
		PollInterval:      20 * time.Millisecond,
		HeartbeatInterval: 200 * time.Millisecond,
	}
	rw := cluster.NewRemoteWorker(cfg)
	if err := rw.Register(); err != nil {
		t.Fatalf("Register with token: %v", err)
	}
}

func TestRemoteWorker_TokenAuth_Wrong(t *testing.T) {
	store := newTestStore(t)

	coord := cluster.NewCoordinator(store, nil, 30*time.Second, "mytoken")
	srv := httptest.NewServer(coord.Handler())
	t.Cleanup(srv.Close)

	cfg := cluster.RemoteWorkerConfig{
		MasterAddr:        srv.URL,
		WorkerID:          "rw1",
		Pools:             []string{"default"},
		MaxTasks:          1,
		Token:             "wrongtoken",
		PollInterval:      20 * time.Millisecond,
		HeartbeatInterval: 200 * time.Millisecond,
	}
	rw := cluster.NewRemoteWorker(cfg)
	if err := rw.Register(); err == nil {
		t.Fatal("expected error with wrong token, got nil")
	}
}

// ----- helpers ---------------------------------------------------------------

// listWorkersFromServer calls GET /api/workers on the test server and decodes.
func listWorkersFromServer(t *testing.T, srv *httptest.Server) []cluster.WorkerInfo {
	t.Helper()
	resp, err := http.Get(srv.URL + "/api/workers")
	if err != nil {
		t.Fatalf("GET /api/workers: %v", err)
	}
	defer resp.Body.Close()
	var workers []cluster.WorkerInfo
	json.NewDecoder(resp.Body).Decode(&workers)
	return workers
}

func startRemoteWorker(t *testing.T, rw *cluster.RemoteWorker) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		rw.Run(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Error("remote worker did not stop")
		}
	})
}

func waitUntil(t *testing.T, condition func() bool) {
	t.Helper()
	deadline := time.NewTimer(5 * time.Second)
	defer deadline.Stop()
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	for !condition() {
		select {
		case <-ticker.C:
		case <-deadline.C:
			t.Fatal("condition did not become true before deadline")
		}
	}
}
