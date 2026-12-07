package cluster_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/alephmelo/nagare/internal/autoscaler"
	"github.com/alephmelo/nagare/internal/cluster"
	"github.com/alephmelo/nagare/internal/config"
	"github.com/alephmelo/nagare/internal/logbroker"
	"github.com/alephmelo/nagare/internal/models"
)

// ----- helpers ---------------------------------------------------------------

func newTestStore(t *testing.T) *models.Store {
	t.Helper()
	store, err := models.NewStore(filepath.Join(t.TempDir(), "cluster.db"))
	if err != nil {
		t.Fatalf("create test store: %v", err)
	}
	t.Cleanup(func() {
		if err := store.Close(); err != nil {
			t.Errorf("close store: %v", err)
		}
	})
	return store
}

func newTestDag() *models.DAGDef {
	return &models.DAGDef{
		ID: "test_dag",
		Tasks: []models.TaskDef{
			{ID: "t1", Command: "echo hello", Pool: "default"},
		},
	}
}

func postJSON(t *testing.T, handler http.Handler, path string, body interface{}) *httptest.ResponseRecorder {
	t.Helper()
	b, _ := json.Marshal(body)
	req := httptest.NewRequest(http.MethodPost, path, bytes.NewReader(b))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)
	return w
}

func getJSON(t *testing.T, handler http.Handler, path string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, path, nil)
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)
	return w
}

// ----- registration ----------------------------------------------------------

func TestCoordinator_Register(t *testing.T) {
	store := newTestStore(t)
	coord := cluster.NewCoordinator(store, nil, 30*time.Second, "")
	mux := coord.Handler()

	reg := cluster.WorkerRegistration{
		WorkerID: "w1",
		Pools:    []string{"default"},
		Hostname: "host1",
		MaxTasks: 4,
	}
	w := postJSON(t, mux, "/api/workers/register", reg)
	if w.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", w.Code, w.Body.String())
	}

	workers := coord.ListWorkers()
	if len(workers) != 1 {
		t.Fatalf("expected 1 worker, got %d", len(workers))
	}
	if workers[0].WorkerID != "w1" {
		t.Errorf("expected worker_id w1, got %q", workers[0].WorkerID)
	}
	if workers[0].Status != "online" {
		t.Errorf("expected status online, got %q", workers[0].Status)
	}
}

func TestCoordinator_RegisterDuplicate(t *testing.T) {
	store := newTestStore(t)
	coord := cluster.NewCoordinator(store, nil, 30*time.Second, "")
	mux := coord.Handler()

	reg := cluster.WorkerRegistration{WorkerID: "w1", Pools: []string{"default"}, MaxTasks: 2}
	postJSON(t, mux, "/api/workers/register", reg)
	// Re-register (heartbeat semantics): should update, not duplicate.
	w := postJSON(t, mux, "/api/workers/register", reg)
	if w.Code != http.StatusOK {
		t.Fatalf("expected 200 on re-register, got %d", w.Code)
	}
	if len(coord.ListWorkers()) != 1 {
		t.Errorf("expected 1 worker after re-register, got %d", len(coord.ListWorkers()))
	}
}

// ----- heartbeat -------------------------------------------------------------

func TestCoordinator_Heartbeat(t *testing.T) {
	store := newTestStore(t)
	coord := cluster.NewCoordinator(store, nil, 30*time.Second, "")
	mux := coord.Handler()

	reg := cluster.WorkerRegistration{WorkerID: "w1", Pools: []string{"default"}, MaxTasks: 2}
	postJSON(t, mux, "/api/workers/register", reg)

	w := postJSON(t, mux, "/api/workers/heartbeat", cluster.WorkerRegistration{WorkerID: "w1"})
	if w.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", w.Code, w.Body.String())
	}
}

func TestCoordinator_OfflineAfterTimeout(t *testing.T) {
	store := newTestStore(t)
	coord := cluster.NewCoordinator(store, nil, 0, "")
	coord.Register(cluster.WorkerRegistration{WorkerID: "w1", Pools: []string{"default"}, MaxTasks: 1})

	coord.ExpireStaleWorkers()

	workers := coord.ListWorkers()
	if len(workers) == 0 {
		t.Fatal("expected worker to still exist (just offline), got 0")
	}
	if workers[0].Status != "offline" {
		t.Errorf("expected status offline after timeout, got %q", workers[0].Status)
	}
}

// ----- poll ------------------------------------------------------------------

func TestCoordinator_Poll_NoWork(t *testing.T) {
	store := newTestStore(t)
	coord := cluster.NewCoordinator(store, nil, 30*time.Second, "")
	mux := coord.Handler()

	coord.Register(cluster.WorkerRegistration{WorkerID: "w1", Pools: []string{"default"}, MaxTasks: 1})

	w := postJSON(t, mux, "/api/workers/poll", cluster.PollRequest{WorkerID: "w1", Pools: []string{"default"}})
	if w.Code != http.StatusNoContent {
		t.Fatalf("expected 204 when no work, got %d: %s", w.Code, w.Body.String())
	}
}

func TestCoordinator_Poll_AssignsMatchingTask(t *testing.T) {
	t.Setenv("NAGARE_API_KEY", "test-key")
	store := newTestStore(t)

	dag := newTestDag()
	getDAG := func(id string) (*models.DAGDef, bool) {
		if id == dag.ID {
			return dag, true
		}
		return nil, false
	}

	coord := cluster.NewCoordinator(store, getDAG, 30*time.Second, "")
	mux := coord.Handler()

	// Create a run and a queued task.
	_ = store.CreateDagRun(&models.DagRun{ID: "run_1", DAGID: "test_dag", Status: models.RunRunning})
	_ = store.CreateTaskInstance(&models.TaskInstance{
		ID: "task_1", RunID: "run_1", TaskID: "t1", Status: models.TaskQueued, Attempt: 1,
	})

	coord.Register(cluster.WorkerRegistration{WorkerID: "w1", Pools: []string{"default"}, MaxTasks: 1})

	w := postJSON(t, mux, "/api/workers/poll", cluster.PollRequest{WorkerID: "w1", Pools: []string{"default"}})
	if w.Code != http.StatusOK {
		t.Fatalf("expected 200 with task assignment, got %d: %s", w.Code, w.Body.String())
	}

	var assignment cluster.TaskAssignmentDTO
	if err := json.NewDecoder(w.Body).Decode(&assignment); err != nil {
		t.Fatalf("decode assignment: %v", err)
	}
	if assignment.TaskInstanceID != "task_1" {
		t.Errorf("expected task_instance_id task_1, got %q", assignment.TaskInstanceID)
	}
	if assignment.Command != "echo hello" {
		t.Errorf("expected command 'echo hello', got %q", assignment.Command)
	}

	for _, entry := range assignment.Env {
		if strings.HasPrefix(entry, "NAGARE_API_KEY=") || strings.HasPrefix(entry, "PATH=") {
			t.Errorf("assignment included a host environment key: %s", strings.SplitN(entry, "=", 2)[0])
		}
	}

	// Task should be marked running in DB.
	status, _ := store.GetTaskStatus("run_1", "t1")
	if status != models.TaskRunning {
		t.Errorf("expected task status running after poll, got %s", status)
	}
}

func TestCoordinator_Poll_IgnoresNonMatchingPool(t *testing.T) {
	store := newTestStore(t)

	dag := &models.DAGDef{
		ID:    "test_dag",
		Tasks: []models.TaskDef{{ID: "t1", Command: "echo hi", Pool: "gpu"}},
	}
	getDAG := func(id string) (*models.DAGDef, bool) {
		if id == dag.ID {
			return dag, true
		}
		return nil, false
	}

	coord := cluster.NewCoordinator(store, getDAG, 30*time.Second, "")
	mux := coord.Handler()

	_ = store.CreateDagRun(&models.DagRun{ID: "run_1", DAGID: "test_dag", Status: models.RunRunning})
	_ = store.CreateTaskInstance(&models.TaskInstance{
		ID: "task_1", RunID: "run_1", TaskID: "t1", Status: models.TaskQueued, Attempt: 1,
	})

	coord.Register(cluster.WorkerRegistration{WorkerID: "w1", Pools: []string{"default"}, MaxTasks: 1})

	// Worker serves "default" but task is in "gpu" pool — should get no work.
	w := postJSON(t, mux, "/api/workers/poll", cluster.PollRequest{WorkerID: "w1", Pools: []string{"default"}})
	if w.Code != http.StatusNoContent {
		t.Fatalf("expected 204 for pool mismatch, got %d", w.Code)
	}

	// Task must still be queued.
	status, _ := store.GetTaskStatus("run_1", "t1")
	if status != models.TaskQueued {
		t.Errorf("expected task still queued, got %s", status)
	}
}

// ----- result ----------------------------------------------------------------

func TestCoordinator_Results(t *testing.T) {
	for outcome, want := range map[string]models.TaskStatus{"success": models.TaskSuccess, "failed": models.TaskFailed} {
		t.Run(outcome, func(t *testing.T) {
			store, _, _, handler := remoteAttemptFixture(t, 1, 0)
			if code := postRemoteResult(t, handler, "owner", outcome, false); code != http.StatusOK {
				t.Fatalf("result HTTP status = %d, want 200", code)
			}
			requireAttemptStatus(t, store, want)
		})
	}
}

// ----- log streaming ---------------------------------------------------------

func TestCoordinator_Log_PublishesToBroker(t *testing.T) {
	_, _, coord, mux := remoteAttemptFixture(t, 1, 0)
	broker := logbroker.NewBroker()
	coord.SetBroker(broker)

	ch, unsub := broker.Subscribe("attempt")
	defer unsub()

	batch := cluster.LogBatch{
		TaskInstanceID: "attempt",
		WorkerID:       "owner",
		Lines:          []string{"line one", "line two"},
	}
	w := postJSON(t, mux, "/api/workers/log", batch)
	if w.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", w.Code, w.Body.String())
	}

	// Drain the two lines with a timeout.
	received := make([]string, 0, 2)
	deadline := time.After(2 * time.Second)
	for len(received) < 2 {
		select {
		case line, ok := <-ch:
			if !ok {
				goto done
			}
			received = append(received, line)
		case <-deadline:
			t.Fatalf("timed out waiting for log lines; got %v", received)
		}
	}
done:
	if len(received) != 2 || received[0] != "line one" || received[1] != "line two" {
		t.Errorf("unexpected log lines: %v", received)
	}
}

// ----- cancel detection ------------------------------------------------------

func TestCoordinator_CancelCheck_Cancelled(t *testing.T) {
	store := newTestStore(t)
	coord := cluster.NewCoordinator(store, nil, 30*time.Second, "")
	mux := coord.Handler()

	_ = store.CreateDagRun(&models.DagRun{ID: "run_1", DAGID: "test_dag", Status: models.RunRunning})
	_ = store.CreateTaskInstance(&models.TaskInstance{
		ID: "task_1", RunID: "run_1", TaskID: "t1", Status: models.TaskCancelled, Attempt: 1,
	})

	w := getJSON(t, mux, "/api/workers/tasks/task_1/cancel")
	if w.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", w.Code, w.Body.String())
	}
	var resp cluster.CancelCheck
	json.NewDecoder(w.Body).Decode(&resp)
	if !resp.Cancel {
		t.Error("expected cancel=true for a cancelled task")
	}
}

func TestCoordinator_CancelCheck_NotCancelled(t *testing.T) {
	store := newTestStore(t)
	coord := cluster.NewCoordinator(store, nil, 30*time.Second, "")
	mux := coord.Handler()

	_ = store.CreateDagRun(&models.DagRun{ID: "run_1", DAGID: "test_dag", Status: models.RunRunning})
	_ = store.CreateTaskInstance(&models.TaskInstance{
		ID: "task_1", RunID: "run_1", TaskID: "t1", Status: models.TaskRunning, Attempt: 1,
	})

	w := getJSON(t, mux, "/api/workers/tasks/task_1/cancel")
	if w.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", w.Code)
	}
	var resp cluster.CancelCheck
	json.NewDecoder(w.Body).Decode(&resp)
	if resp.Cancel {
		t.Error("expected cancel=false for a running task")
	}
}

// ----- auth middleware -------------------------------------------------------

func TestCoordinator_AuthMiddleware_Blocks(t *testing.T) {
	store := newTestStore(t)
	coord := cluster.NewCoordinator(store, nil, 30*time.Second, "supersecret")
	mux := coord.Handler()

	// No Authorization header → 401.
	reg := cluster.WorkerRegistration{WorkerID: "w1", Pools: []string{"default"}, MaxTasks: 1}
	w := postJSON(t, mux, "/api/workers/register", reg)
	if w.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 without auth, got %d", w.Code)
	}
}

func TestCoordinator_RequiresConfigurationForProtectedWorkerProtocol(t *testing.T) {
	coord := cluster.NewCoordinator(newTestStore(t), nil, time.Minute, "")
	coord.RequireWorkerToken()
	response := postJSON(t, coord.Handler(), "/api/workers/register", cluster.WorkerRegistration{WorkerID: "worker", MaxTasks: 1})
	if response.Code != http.StatusServiceUnavailable || len(coord.ListWorkers()) != 0 {
		t.Fatalf("registration status = %d, registered workers = %v", response.Code, coord.ListWorkers())
	}
}

func TestCoordinator_AuthMiddleware_Allows(t *testing.T) {
	store := newTestStore(t)
	coord := cluster.NewCoordinator(store, nil, 30*time.Second, "supersecret")
	mux := coord.Handler()

	reg := cluster.WorkerRegistration{WorkerID: "w1", Pools: []string{"default"}, MaxTasks: 1}
	b, _ := json.Marshal(reg)
	req := httptest.NewRequest(http.MethodPost, "/api/workers/register", bytes.NewReader(b))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer supersecret")
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("expected 200 with valid token, got %d: %s", w.Code, w.Body.String())
	}
}

// ----- GET /api/workers ------------------------------------------------------

func TestCoordinator_ListWorkers_HTTP(t *testing.T) {
	store := newTestStore(t)
	coord := cluster.NewCoordinator(store, nil, 30*time.Second, "")
	coord.Register(cluster.WorkerRegistration{WorkerID: "w1", Pools: []string{"default"}, MaxTasks: 2})
	coord.Register(cluster.WorkerRegistration{WorkerID: "w2", Pools: []string{"gpu"}, MaxTasks: 1})
	mux := coord.Handler()

	w := getJSON(t, mux, "/api/workers")
	if w.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", w.Code)
	}
	var workers []cluster.WorkerInfo
	if err := json.NewDecoder(w.Body).Decode(&workers); err != nil {
		t.Fatalf("decode workers: %v", err)
	}
	if len(workers) != 2 {
		t.Errorf("expected 2 workers, got %d", len(workers))
	}
}

// ---- PoolStats --------------------------------------------------------------

// TestCoordinator_PoolStats_Empty verifies the default pool is always present.
func TestCoordinator_PoolStats_Empty(t *testing.T) {
	store := newTestStore(t)
	coord := cluster.NewCoordinator(store, nil, 30*time.Second, "")

	stats := coord.PoolStats()
	if _, ok := stats["default"]; !ok {
		t.Error("expected 'default' pool to always be present in PoolStats")
	}
}

// TestCoordinator_PoolStats_CountsQueuedTasks verifies that queued tasks in the
// store appear as QueuedTasks in the corresponding pool.
func TestCoordinator_PoolStats_CountsQueuedTasks(t *testing.T) {
	store := newTestStore(t)

	dag := &models.DAGDef{
		ID:    "dag_pool_test",
		Tasks: []models.TaskDef{{ID: "t1", Command: "echo hi", Pool: "default"}},
	}
	getDAG := func(id string) (*models.DAGDef, bool) {
		if id == dag.ID {
			return dag, true
		}
		return nil, false
	}

	coord := cluster.NewCoordinator(store, getDAG, 30*time.Second, "")

	// Create a run + queued task instance in the "default" pool.
	_ = store.CreateDagRun(&models.DagRun{ID: "run_ps1", DAGID: "dag_pool_test", Status: models.RunRunning})
	_ = store.CreateTaskInstance(&models.TaskInstance{
		ID: "ti_ps1", RunID: "run_ps1", TaskID: "t1", Status: models.TaskQueued, Attempt: 1,
	})

	stats := coord.PoolStats()
	ps, ok := stats["default"]
	if !ok {
		t.Fatal("expected 'default' pool in PoolStats")
	}
	if ps.QueuedTasks != 1 {
		t.Errorf("expected QueuedTasks=1, got %d", ps.QueuedTasks)
	}
}

// TestCoordinator_PoolStats_CountsOnlineWorkers verifies that registered online
// workers contribute to ActiveWorkers per pool.
func TestCoordinator_PoolStats_CountsOnlineWorkers(t *testing.T) {
	store := newTestStore(t)
	coord := cluster.NewCoordinator(store, nil, 30*time.Second, "")

	coord.Register(cluster.WorkerRegistration{WorkerID: "wps1", Pools: []string{"default"}, MaxTasks: 2})
	coord.Register(cluster.WorkerRegistration{WorkerID: "wps2", Pools: []string{"default"}, MaxTasks: 2})
	coord.Register(cluster.WorkerRegistration{WorkerID: "wps3", Pools: []string{"gpu"}, MaxTasks: 1})

	stats := coord.PoolStats()

	defaultStats := stats["default"]
	if defaultStats.ActiveWorkers != 2 {
		t.Errorf("expected 2 active workers in 'default' pool, got %d", defaultStats.ActiveWorkers)
	}

	gpuStats, ok := stats["gpu"]
	if !ok {
		t.Fatal("expected 'gpu' pool in PoolStats")
	}
	if gpuStats.ActiveWorkers != 1 {
		t.Errorf("expected 1 active worker in 'gpu' pool, got %d", gpuStats.ActiveWorkers)
	}
}

// TestCoordinator_PoolStats_CloudWorkersTagged checks that cloud-managed workers
// are reflected in CloudWorkers count, not just ActiveWorkers.
func TestCoordinator_PoolStats_CloudWorkersTagged(t *testing.T) {
	store := newTestStore(t)

	// Wire up a minimal autoscaler with a provisioning instance.
	as, _ := autoscalerWithProvisioningInstance(t, "docker-cloud01", "default")

	coord := cluster.NewCoordinator(store, nil, 30*time.Second, "")
	coord.SetAutoscaler(as)

	// Register the cloud worker — this triggers TryClaimWorker internally.
	coord.Register(cluster.WorkerRegistration{
		WorkerID: "cloud-worker-001",
		Pools:    []string{"default"},
		MaxTasks: 2,
	})

	stats := coord.PoolStats()
	ps := stats["default"]
	if ps.CloudWorkers != 1 {
		t.Errorf("expected CloudWorkers=1 for cloud-managed worker, got %d", ps.CloudWorkers)
	}
}

// ---- Register with autoscaler tagging ---------------------------------------

// TestCoordinator_Register_TagsCloudWorker verifies that when an autoscaler is
// wired in and a provisioning instance exists for the worker's pool,
// Register marks the WorkerInfo as cloud-managed with the instance ID set.
func TestCoordinator_Register_TagsCloudWorker(t *testing.T) {
	store := newTestStore(t)

	as, _ := autoscalerWithProvisioningInstance(t, "docker-tag01", "default")

	coord := cluster.NewCoordinator(store, nil, 30*time.Second, "")
	coord.SetAutoscaler(as)

	coord.Register(cluster.WorkerRegistration{
		WorkerID: "cloud-reg-worker",
		Pools:    []string{"default"},
		MaxTasks: 2,
	})

	workers := coord.ListWorkers()
	if len(workers) != 1 {
		t.Fatalf("expected 1 worker, got %d", len(workers))
	}
	w := workers[0]
	if !w.IsCloudManaged {
		t.Error("expected IsCloudManaged=true for autoscaler-provisioned worker")
	}
	if w.CloudInstanceID != "docker-tag01" {
		t.Errorf("expected CloudInstanceID docker-tag01, got %q", w.CloudInstanceID)
	}
}

// TestCoordinator_Register_NoTagWithoutAutoscaler verifies that workers are
// not tagged as cloud-managed when no autoscaler is configured.
func TestCoordinator_Register_NoTagWithoutAutoscaler(t *testing.T) {
	store := newTestStore(t)
	coord := cluster.NewCoordinator(store, nil, 30*time.Second, "")
	// No SetAutoscaler call.

	coord.Register(cluster.WorkerRegistration{
		WorkerID: "plain-worker",
		Pools:    []string{"default"},
		MaxTasks: 2,
	})

	workers := coord.ListWorkers()
	if len(workers) != 1 {
		t.Fatalf("expected 1 worker, got %d", len(workers))
	}
	if workers[0].IsCloudManaged {
		t.Error("expected IsCloudManaged=false when no autoscaler is wired in")
	}
	if workers[0].CloudInstanceID != "" {
		t.Errorf("expected empty CloudInstanceID, got %q", workers[0].CloudInstanceID)
	}
}

// TestCoordinator_Register_PoolMismatchNotTagged ensures that a worker that
// registers for a pool with no matching provisioning instance is not tagged.
func TestCoordinator_Register_PoolMismatchNotTagged(t *testing.T) {
	store := newTestStore(t)

	as, _ := autoscalerWithProvisioningInstance(t, "docker-gpu01", "gpu")

	coord := cluster.NewCoordinator(store, nil, 30*time.Second, "")
	coord.SetAutoscaler(as)

	// Worker registers for "default" — no match.
	coord.Register(cluster.WorkerRegistration{
		WorkerID: "default-worker",
		Pools:    []string{"default"},
		MaxTasks: 2,
	})

	workers := coord.ListWorkers()
	if len(workers) != 1 {
		t.Fatalf("expected 1 worker, got %d", len(workers))
	}
	if workers[0].IsCloudManaged {
		t.Error("expected IsCloudManaged=false when pool does not match any provisioning instance")
	}
}

// TestCoordinator_ExpireStaleWorkers_NotifiesAutoscaler checks that when a
// cloud-managed worker goes stale, NotifyWorkerOffline is called on the
// autoscaler (and therefore the fake provider receives a SpinDown call).
func TestCoordinator_ExpireStaleWorkers_NotifiesAutoscaler(t *testing.T) {
	store := newTestStore(t)
	as, provider := autoscalerWithProvisioningInstance(t, "stub-stale01", "default")
	coord := cluster.NewCoordinator(store, nil, 0, "")
	coord.SetAutoscaler(as)
	coord.Register(cluster.WorkerRegistration{WorkerID: "stale-worker-id", Pools: []string{"default"}, MaxTasks: 1})
	coord.ExpireStaleWorkers()

	provider.mu.Lock()
	defer provider.mu.Unlock()
	if len(provider.spunDown) != 1 || provider.spunDown[0] != "cloud-stub-stale01" {
		t.Fatalf("expected the provisioned cloud resource to terminate, got %v", provider.spunDown)
	}
	if workers := coord.ListWorkers(); len(workers) != 1 || workers[0].Status != "offline" {
		t.Fatalf("expected registered worker to be offline, got %v", workers)
	}
}

func TestCoordinator_StaleCloudTeardownDoesNotBlockRegistrationOrStatus(t *testing.T) {
	store := newTestStore(t)
	coord := cluster.NewCoordinator(store, nil, 0, "")
	inst := autoscaler.WorkerInstance{
		ID: "stub-cloud01", ProviderID: "cloud-id", Pools: []string{"default"},
		Status: autoscaler.InstanceProvisioning, CreatedAt: time.Now(),
	}
	provider := &stubProvider{
		live: []autoscaler.WorkerInstance{inst}, spinDownStarted: make(chan struct{}), spinDownRelease: make(chan struct{}),
	}
	as := startProvisionedAutoscaler(t, provider, coord, inst)
	coord.SetAutoscaler(as)
	coord.Register(cluster.WorkerRegistration{WorkerID: "cloud-worker", Pools: []string{"default"}, MaxTasks: 1})

	expired := make(chan struct{})
	go func() {
		defer close(expired)
		coord.ExpireStaleWorkers()
	}()
	defer func() {
		close(provider.spinDownRelease)
		<-expired
	}()
	select {
	case <-provider.spinDownStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("provider did not receive a termination request")
	}

	responsive := make(chan struct{})
	go func() {
		defer close(responsive)
		coord.Register(cluster.WorkerRegistration{WorkerID: "other-worker", Pools: []string{"default"}, MaxTasks: 1})
		as.Status()
	}()
	select {
	case <-responsive:
	case <-time.After(5 * time.Second):
		t.Fatal("provider termination blocked a concurrent registration or status read")
	}
}

func autoscalerWithProvisioningInstance(t *testing.T, id, pool string) (*autoscaler.Autoscaler, *stubProvider) {
	t.Helper()
	instance := autoscaler.WorkerInstance{
		ID: id, ProviderID: "cloud-" + id, Pools: []string{pool}, Status: autoscaler.InstanceProvisioning, CreatedAt: time.Now(),
	}
	provider := &stubProvider{live: []autoscaler.WorkerInstance{instance}}
	return startProvisionedAutoscaler(t, provider, &stubStatsSource{}, instance), provider
}

func startProvisionedAutoscaler(t *testing.T, provider *stubProvider, stats autoscaler.StatsSource, instance autoscaler.WorkerInstance) *autoscaler.Autoscaler {
	t.Helper()
	instanceStore := autoscaler.NewStoreAdapter(newTestStore(t))
	if err := instanceStore.SaveInstance(instance); err != nil {
		t.Fatal(err)
	}
	cfg := config.AutoscalerConfig{Enabled: true, MaxCloudWorkers: 5}
	as := autoscaler.New(cfg, provider, stats, instanceStore, nil)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		as.Run(ctx, time.Hour, "", "")
	}()
	t.Cleanup(func() { cancel(); <-done })
	waitUntil(t, func() bool { return len(as.Status().Instances) == 1 })
	return as
}

// ---- Stubs for cluster tests that need autoscaler dependencies --------------

// stubProvider implements autoscaler.CloudProvider without real containers.
type stubProvider struct {
	mu              sync.Mutex
	spunDown        []string
	live            []autoscaler.WorkerInstance
	spinDownStarted chan struct{}
	spinDownRelease chan struct{}
}

func (p *stubProvider) Name() string { return "stub" }

func (p *stubProvider) SpinUp(_ context.Context, req autoscaler.SpinUpRequest) (autoscaler.WorkerInstance, error) {
	return autoscaler.WorkerInstance{
		ID:         req.InstanceID,
		ProviderID: "stub-" + req.InstanceID,
		Pools:      req.Pools,
		Status:     autoscaler.InstanceProvisioning,
		CreatedAt:  time.Now(),
	}, nil
}

func (p *stubProvider) SpinDown(ctx context.Context, providerID string) error {
	if p.spinDownStarted != nil {
		close(p.spinDownStarted)
		select {
		case <-p.spinDownRelease:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.spunDown = append(p.spunDown, providerID)
	return nil
}

func (p *stubProvider) List(_ context.Context) ([]autoscaler.WorkerInstance, error) {
	return p.live, nil
}

// stubStatsSource implements autoscaler.StatsSource with empty stats.
type stubStatsSource struct{}

func (s *stubStatsSource) PoolStats() map[string]autoscaler.PoolStats {
	return map[string]autoscaler.PoolStats{
		"default": {Pool: "default"},
	}
}

func (s *stubStatsSource) WorkerActiveTasks(_ string) int { return 0 }
