package cluster

import (
	"context"
	"crypto/subtle"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/alephmelo/nagare/internal/autoscaler"
	"github.com/alephmelo/nagare/internal/logbroker"
	"github.com/alephmelo/nagare/internal/models"
	"github.com/alephmelo/nagare/internal/tasklifecycle"
	"github.com/alephmelo/nagare/internal/worker"
)

type attemptLifecycle interface {
	Claim(string, time.Time) (tasklifecycle.Disposition, error)
	Complete(tasklifecycle.Completion) (tasklifecycle.Disposition, error)
	CancelAttempt(string, time.Time) (tasklifecycle.Disposition, error)
}

// Coordinator manages remote worker connections on the master node.
// It handles worker registration, task polling, result reporting,
// and log forwarding.
type Coordinator struct {
	store         *models.Store
	getDAG        func(string) (*models.DAGDef, bool)
	broker        *logbroker.Broker
	token         string
	requireToken  bool
	workerTimeout time.Duration // marks workers offline after this idle period
	mu            sync.RWMutex
	workers       map[string]*WorkerInfo // keyed by WorkerID
	lifecycle     attemptLifecycle
	assignments   map[string]*remoteAssignment

	// autoscaler is optional; when set, the coordinator notifies it on
	// worker registration and stale-worker expiry for cloud-managed workers.
	as *autoscaler.Autoscaler
}

// NewCoordinator creates a Coordinator. getDAG may be nil if only the HTTP
// handler is needed without task dispatch (e.g. in tests that don't poll).
func NewCoordinator(store *models.Store, getDAG func(string) (*models.DAGDef, bool), workerTimeout time.Duration, token string) *Coordinator {
	return NewCoordinatorWithLifecycle(
		store,
		tasklifecycle.New(store),
		getDAG,
		workerTimeout,
		token,
	)
}

// NewCoordinatorWithLifecycle creates a Coordinator using the provided
// task-attempt lifecycle.
func NewCoordinatorWithLifecycle(store *models.Store, lifecycle *tasklifecycle.Lifecycle, getDAG func(string) (*models.DAGDef, bool), workerTimeout time.Duration, token string) *Coordinator {
	return &Coordinator{
		store:         store,
		getDAG:        getDAG,
		token:         token,
		workerTimeout: workerTimeout,
		workers:       make(map[string]*WorkerInfo),
		lifecycle:     lifecycle,
		assignments:   make(map[string]*remoteAssignment),
	}
}

// SetBroker attaches a log broker so forwarded log lines are streamed to the UI.
func (c *Coordinator) SetBroker(b *logbroker.Broker) {
	c.broker = b
}

// RequireWorkerToken closes the remote worker protocol until a token has been
// configured. Call it before serving requests to an authenticated master.
func (c *Coordinator) RequireWorkerToken() {
	c.requireToken = true
}

// SetAutoscaler wires up an autoscaler so the coordinator can notify it when
// cloud workers come online or go stale.  Call this before starting the server.
func (c *Coordinator) SetAutoscaler(a *autoscaler.Autoscaler) {
	c.as = a
}

// WorkerActiveTasks returns the number of tasks currently executing on the
// named worker.  Returns 0 when the worker is unknown or offline.
// This implements autoscaler.StatsSource.
func (c *Coordinator) WorkerActiveTasks(workerID string) int {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if w := c.workers[workerID]; w != nil && w.Status == "online" {
		return w.ActiveTasks
	}
	return 0
}

// TryDrainWorker reserves a worker with no active assignments for termination.
// The returned callback reconciles the reservation with the provider result.
func (c *Coordinator) TryDrainWorker(id string) (func(bool), bool) {
	c.mu.Lock()
	w := c.workers[id]
	if w == nil || w.Status == "offline" {
		c.mu.Unlock()
		return func(bool) {}, true
	}
	if w.Status != "online" || w.ActiveTasks != 0 {
		c.mu.Unlock()
		return nil, false
	}
	w.Status = "draining"
	c.mu.Unlock()
	return func(terminated bool) {
		c.mu.Lock()
		defer c.mu.Unlock()
		if c.workers[id] != w || w.Status != "draining" {
			return
		}
		if terminated {
			w.Status = "offline"
			w.generation++
		} else {
			w.Status = "online"
		}
	}, true
}

// PoolStats returns a per-pool utilisation snapshot.  It counts queued tasks
// from the store and cross-references the registered online workers.
// This implements autoscaler.StatsSource.
func (c *Coordinator) PoolStats() map[string]autoscaler.PoolStats {
	queued, err := c.store.GetQueuedTasks()
	if err != nil {
		log.Printf("Coordinator.PoolStats: failed to query queued tasks: %v", err)
		queued = nil
	}

	// Count queued tasks per pool by resolving the task's pool from the DAG definition.
	queuedByPool := make(map[string]int)
	gpuByPool := make(map[string]bool)
	dagsByRun := make(map[string]*models.DAGDef)
	for _, ti := range queued {
		pool := "default"
		needsGPU := false
		if c.getDAG != nil {
			dag, loaded := dagsByRun[ti.RunID]
			if !loaded {
				if run, err := c.store.GetDagRunState(ti.RunID); err == nil {
					dag, _ = c.getDAG(run.DAGID)
				}
				dagsByRun[ti.RunID] = dag
			}
			if dag != nil {
				def := dag.FindTaskForInstance(ti.TaskID)
				if def != nil {
					if def.Type == "trigger_dag" {
						continue
					}
					if def.Pool != "" {
						pool = def.Pool
					}
					if def.Resources != nil {
						count, _ := strconv.Atoi(def.Resources.GPUs)
						needsGPU = def.Resources.GPUs == "all" || count > 0
					}
				}
			}
		}
		queuedByPool[pool]++
		gpuByPool[pool] = gpuByPool[pool] || needsGPU
	}

	// Count online workers per pool.
	c.mu.RLock()
	workersByPool := make(map[string]int)
	cloudByPool := make(map[string]int)
	for _, w := range c.workers {
		if w.Status != "online" {
			continue
		}
		for _, p := range w.Pools {
			workersByPool[p]++
			if w.IsCloudManaged {
				cloudByPool[p]++
			}
		}
	}
	c.mu.RUnlock()

	// Merge all known pools.
	allPools := make(map[string]struct{})
	for p := range queuedByPool {
		allPools[p] = struct{}{}
	}
	for p := range workersByPool {
		allPools[p] = struct{}{}
	}

	stats := make(map[string]autoscaler.PoolStats, len(allPools))
	for pool := range allPools {
		stats[pool] = autoscaler.PoolStats{
			Pool:          pool,
			QueuedTasks:   queuedByPool[pool],
			ActiveWorkers: workersByPool[pool],
			CloudWorkers:  cloudByPool[pool],
			NeedsGPU:      gpuByPool[pool],
		}
	}

	// Always include the "default" pool even when empty, so the autoscaler
	// has something to evaluate.
	if _, ok := stats["default"]; !ok {
		stats["default"] = autoscaler.PoolStats{Pool: "default"}
	}

	return stats
}

// Register upserts a worker registration (idempotent on re-register/heartbeat).
func (c *Coordinator) Register(reg WorkerRegistration) {
	if reg.WorkerID == "" {
		return
	}
	c.mu.Lock()

	existing, ok := c.workers[reg.WorkerID]
	if ok {
		// Update last-seen and pool list on re-register.
		existing.LastSeen = time.Now()
		if existing.Status != "draining" && !existing.IsCloudManaged {
			existing.Status = "online"
		}
		if len(reg.Pools) > 0 {
			existing.Pools = slices.Clone(reg.Pools)
		}
		if reg.MaxTasks > 0 {
			existing.MaxTasks = reg.MaxTasks
		}
		if reg.Hostname != "" {
			existing.Hostname = reg.Hostname
		}
		c.mu.Unlock()
		return
	}

	if len(reg.Pools) == 0 {
		reg.Pools = []string{"default"}
	}
	wi := &WorkerInfo{
		WorkerID: reg.WorkerID,
		Pools:    slices.Clone(reg.Pools),
		Hostname: reg.Hostname,
		MaxTasks: max(1, reg.MaxTasks),
		LastSeen: time.Now(),
		Status:   "online",
	}
	c.workers[reg.WorkerID] = wi
	c.mu.Unlock()

	// Check if this is an autoscaler-provisioned worker.
	if c.as != nil {
		instanceID, matched := c.as.InstanceIDForWorker(reg.WorkerID)
		if !matched {
			instanceID, matched = c.as.TryClaimWorker(reg.WorkerID, reg.Pools)
		}
		if matched {
			c.mu.Lock()
			if c.workers[reg.WorkerID] == wi {
				wi.IsCloudManaged = true
				wi.CloudInstanceID = instanceID
			}
			c.mu.Unlock()
			log.Printf("Cluster: cloud worker %s registered (instance=%s, pools=%v)", reg.WorkerID, instanceID, reg.Pools)
			return
		}
	}

	log.Printf("Cluster: worker %s registered (hostname=%s, pools=%v)", reg.WorkerID, reg.Hostname, reg.Pools)
}

// ListWorkers returns a snapshot of all known workers.
func (c *Coordinator) ListWorkers() []WorkerInfo {
	c.mu.RLock()
	defer c.mu.RUnlock()

	out := make([]WorkerInfo, 0, len(c.workers))
	for _, w := range c.workers {
		copy := *w
		copy.Pools = slices.Clone(w.Pools)
		out = append(out, copy)
	}
	return out
}

// ExpireStaleWorkers marks workers as offline if they haven't sent a heartbeat
// within the configured workerTimeout. Intended to be called on a schedule.
// Cloud-managed workers that go stale are also reported to the autoscaler so
// the underlying cloud resource can be terminated.
func (c *Coordinator) ExpireStaleWorkers() {
	c.ExpireStaleWorkersContext(context.Background())
}

// ExpireStaleWorkersContext performs worker expiry with a cancellable cloud
// teardown. Release the coordinator lock before completing attempts or
// notifying a provider.
func (c *Coordinator) ExpireStaleWorkersContext(ctx context.Context) {
	const replayWindow = 10 * time.Minute
	const offlineWorkerRetention = 30 * time.Minute
	now := time.Now()
	cutoff := now.Add(-c.workerTimeout)
	cloudInstances := make(map[string]struct{})
	expiredAssignments := make(map[string]string)

	c.mu.Lock()
	for id, w := range c.workers {
		if w.Status == "online" && w.LastSeen.Before(cutoff) {
			w.Status = "offline"
			w.generation++
			log.Printf("Cluster: worker %s marked offline (last seen %v ago)", w.WorkerID, time.Since(w.LastSeen))
		}
		if w.Status != "offline" {
			continue
		}
		if w.IsCloudManaged && w.CloudInstanceID != "" {
			cloudInstances[w.CloudInstanceID] = struct{}{}
		}
		if w.ActiveTasks == 0 && w.LastSeen.Before(now.Add(-offlineWorkerRetention)) {
			delete(c.workers, id)
		}
	}
	for id, assignment := range c.assignments {
		if !assignment.releasedAt.IsZero() {
			if now.Sub(assignment.releasedAt) > replayWindow {
				delete(c.assignments, id)
			}
			continue
		}
		if w := c.workers[assignment.workerID]; w == nil || w.Status == "offline" {
			assignment.expired = true
		}
		if assignment.expired {
			expiredAssignments[id] = assignment.workerID
		}
	}
	c.mu.Unlock()

	for id, workerID := range expiredAssignments {
		if err := c.failExpiredAssignment(id, workerID, now); err != nil {
			log.Printf("Cluster: recover task %s after worker expiry: %v", id, err)
		}
	}
	if c.as != nil {
		for id := range cloudInstances {
			c.as.NotifyWorkerOfflineContext(ctx, id)
		}
	}
}

// Handler returns an http.Handler that serves all /api/workers/* endpoints.
// It wraps every route with the token auth middleware when a token is configured.
func (c *Coordinator) Handler() http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("/api/workers/register", c.authMiddleware(c.handleRegister))
	mux.HandleFunc("/api/workers/heartbeat", c.authMiddleware(c.handleHeartbeat))
	mux.HandleFunc("/api/workers/poll", c.authMiddleware(c.handlePoll))
	mux.HandleFunc("/api/workers/result", c.authMiddleware(c.handleResult))
	mux.HandleFunc("/api/workers/log", c.authMiddleware(c.handleLog))
	mux.HandleFunc("/api/workers/tasks/{id}/cancel", c.authMiddleware(c.handleTaskCancel))
	mux.HandleFunc("/api/workers", c.authMiddleware(c.handleListWorkers))

	return mux
}

// ----- auth middleware -------------------------------------------------------

func (c *Coordinator) authMiddleware(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if c.token == "" {
			if c.requireToken {
				http.Error(w, "remote workers require a configured token", http.StatusServiceUnavailable)
				return
			}
			next(w, r)
			return
		}
		token, bearer := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		if !bearer || subtle.ConstantTimeCompare([]byte(token), []byte(c.token)) != 1 {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		next(w, r)
	}
}

// ----- HTTP handlers ---------------------------------------------------------

func (c *Coordinator) handleRegister(w http.ResponseWriter, r *http.Request) {
	if !requireMethod(w, r, http.MethodPost) {
		return
	}
	var reg WorkerRegistration
	if !decodeJSON(w, r, &reg) {
		return
	}
	if reg.WorkerID == "" {
		http.Error(w, "worker_id is required", http.StatusBadRequest)
		return
	}
	c.Register(reg)
	writeJSON(w, map[string]string{"status": "ok"})
}

func (c *Coordinator) handleHeartbeat(w http.ResponseWriter, r *http.Request) {
	if !requireMethod(w, r, http.MethodPost) {
		return
	}
	var reg WorkerRegistration
	if !decodeJSON(w, r, &reg) {
		return
	}
	c.mu.Lock()
	registered := c.workers[reg.WorkerID]
	if registered == nil || registered.Status == "offline" {
		c.mu.Unlock()
		http.Error(w, "worker must register", http.StatusNotFound)
		return
	}
	registered.LastSeen = time.Now()
	c.mu.Unlock()
	writeJSON(w, map[string]string{"status": "ok"})
}

// handlePoll is the hot path: a worker asks for a queued task matching its pools.
// The coordinator atomically claims the task (marks it running) and returns the
// full TaskAssignmentDTO. Returns 204 when there is no matching work.
func (c *Coordinator) handlePoll(w http.ResponseWriter, r *http.Request) {
	if !requireMethod(w, r, http.MethodPost) {
		return
	}
	var req PollRequest
	if !decodeJSON(w, r, &req) {
		return
	}
	if c.getDAG == nil {
		w.WriteHeader(http.StatusNoContent)
		return
	}

	c.mu.RLock()
	wi := c.workers[req.WorkerID]
	if wi == nil || wi.Status == "offline" {
		c.mu.RUnlock()
		http.Error(w, "worker must register", http.StatusNotFound)
		return
	}
	unavailable := wi.Status != "online" || wi.ActiveTasks >= wi.MaxTasks
	pools := wi.Pools
	c.mu.RUnlock()

	if unavailable {
		w.WriteHeader(http.StatusNoContent)
		return
	}

	queued, err := c.store.GetQueuedTasks()
	if err != nil {
		http.Error(w, "store error", http.StatusInternalServerError)
		return
	}

	runs := make(map[string]*models.DagRun)
	for _, ti := range queued {
		run, loaded := runs[ti.RunID]
		if !loaded {
			run, _ = c.store.GetDagRun(ti.RunID)
			runs[ti.RunID] = run
		}
		if run == nil {
			continue
		}
		dag, ok := c.getDAG(run.DAGID)
		if !ok {
			continue
		}

		taskDef := dag.FindTaskForInstance(ti.TaskID)
		if taskDef == nil || taskDef.Type == "trigger_dag" {
			continue
		}
		poolName := taskDef.Pool
		if poolName == "" {
			poolName = "default"
		}
		if !slices.Contains(pools, poolName) || (len(req.Pools) > 0 && !slices.Contains(req.Pools, poolName)) {
			continue
		}
		assignment, prepareErr := worker.PrepareTaskAssignment(run, ti, dag)
		if prepareErr != nil {
			// A malformed assignment still goes through the guarded attempt
			// lifecycle so it can fail deterministically in a remote-only pool.
			assignment = &worker.TaskAssignment{Retries: taskDef.Retries}
		}

		disposition, err := c.claimRemote(req.WorkerID, poolName, ti, assignment, time.Now())
		if errors.Is(err, errWorkerUnavailable) {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		if err != nil {
			http.Error(w, "store error", http.StatusInternalServerError)
			return
		}
		if disposition != tasklifecycle.Applied {
			continue
		}
		if prepareErr != nil {
			_, err := c.completeRemote(TaskResult{
				TaskInstanceID: ti.ID, WorkerID: req.WorkerID, Status: "failed", Output: prepareErr.Error(),
			}, time.Now())
			if err != nil {
				c.expireRemoteAssignment(ti.ID, req.WorkerID)
				http.Error(w, "store error", http.StatusInternalServerError)
				return
			}
			continue
		}

		w.Header().Set("Content-Type", "application/json")
		if writeErr := json.NewEncoder(w).Encode(assignment); writeErr != nil || r.Context().Err() != nil {
			c.expireRemoteAssignment(ti.ID, req.WorkerID)
		}
		return
	}

	w.WriteHeader(http.StatusNoContent)
}

func (c *Coordinator) handleResult(w http.ResponseWriter, r *http.Request) {
	if !requireMethod(w, r, http.MethodPost) {
		return
	}
	var res TaskResult
	if !decodeJSON(w, r, &res) {
		return
	}

	switch res.Status {
	case "success", "failed", "cancelled", "up_for_retry":
	default:
		http.Error(w, "unknown status", http.StatusBadRequest)
		return
	}

	completion, err := c.completeRemote(res, time.Now())
	if err != nil {
		switch {
		case errors.Is(err, errAttemptOwnership):
			http.Error(w, errAttemptOwnership.Error(), http.StatusForbidden)
		case finishedAssignmentError(err):
			http.Error(w, "task attempt has already finished", http.StatusConflict)
		default:
			http.Error(w, "store error", http.StatusInternalServerError)
		}
		return
	}

	// Persist resource metrics reported by the remote worker.
	if completion.disposition == tasklifecycle.Applied && (res.DurationMs > 0 || res.PeakMemoryBytes > 0) {
		if ti, err := c.store.GetTaskInstance(res.TaskInstanceID); err == nil {
			run, runErr := c.store.GetDagRun(ti.RunID)
			dagID := ""
			if runErr == nil {
				dagID = run.DAGID
			}
			m := &models.TaskMetrics{
				TaskInstanceID:  res.TaskInstanceID,
				RunID:           ti.RunID,
				DAGID:           dagID,
				TaskID:          ti.TaskID,
				DurationMs:      res.DurationMs,
				CpuUserMs:       res.CpuUserMs,
				CpuSystemMs:     res.CpuSystemMs,
				PeakMemoryBytes: res.PeakMemoryBytes,
				ExitCode:        res.ExitCode,
				ExecutorType:    res.ExecutorType,
				CreatedAt:       time.Now(),
			}
			if err := c.store.InsertTaskMetrics(m); err != nil {
				log.Printf("Cluster: warning: failed to persist metrics for task %s: %v", res.TaskInstanceID, err)
			}
		}
	}

	if completion.disposition == tasklifecycle.Applied {
		log.Printf("Cluster: task %s reported %s by remote worker", res.TaskInstanceID, res.Status)
	}
	writeJSON(w, map[string]string{"status": "ok"})
}

func (c *Coordinator) handleLog(w http.ResponseWriter, r *http.Request) {
	if !requireMethod(w, r, http.MethodPost) {
		return
	}
	var batch LogBatch
	if !decodeJSON(w, r, &batch) {
		return
	}
	ownership, err := c.findRemoteAssignment(batch.TaskInstanceID, batch.WorkerID)
	if err != nil {
		http.Error(w, errAttemptOwnership.Error(), http.StatusForbidden)
		return
	}
	ownership.mu.Lock()
	defer ownership.mu.Unlock()
	if !ownership.releasedAt.IsZero() {
		http.Error(w, "task attempt has already finished", http.StatusConflict)
		return
	}

	if c.broker != nil {
		for _, line := range batch.Lines {
			c.broker.Publish(batch.TaskInstanceID, line)
		}
	}

	writeJSON(w, map[string]string{"status": "ok"})
}

// handleTaskCancel handles GET /api/workers/tasks/{id}/cancel.
// Workers call this periodically to check whether the master has cancelled them.
func (c *Coordinator) handleTaskCancel(w http.ResponseWriter, r *http.Request) {
	if !requireMethod(w, r, http.MethodGet) {
		return
	}
	inst, err := c.store.GetTaskInstance(r.PathValue("id"))
	switch {
	case errors.Is(err, sql.ErrNoRows):
		http.Error(w, "task not found", http.StatusNotFound)
		return
	case err != nil:
		http.Error(w, "store error", http.StatusInternalServerError)
		return
	}

	writeJSON(w, CancelCheck{Cancel: inst.Status != models.TaskRunning})
}

func (c *Coordinator) handleListWorkers(w http.ResponseWriter, r *http.Request) {
	if !requireMethod(w, r, http.MethodGet) {
		return
	}
	workers := c.ListWorkers()
	if workers == nil {
		workers = []WorkerInfo{}
	}
	writeJSON(w, workers)
}

// ----- HTTP response helpers -------------------------------------------------

func requireMethod(w http.ResponseWriter, r *http.Request, method string) bool {
	if r.Method != method {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return false
	}
	return true
}

func decodeJSON(w http.ResponseWriter, r *http.Request, v interface{}) bool {
	maxBytes := int64(1 << 20)
	if r.URL.Path == "/api/workers/result" {
		// JSON escaping can expand each captured output byte by six.
		maxBytes = 6*worker.MaxTaskOutputBytes + (64 << 10)
	}
	r.Body = http.MaxBytesReader(w, r.Body, maxBytes)
	decoder := json.NewDecoder(r.Body)
	err := decoder.Decode(v)
	if err == nil {
		var extra json.RawMessage
		err = decoder.Decode(&extra)
		if errors.Is(err, io.EOF) {
			return true
		}
	}
	var excess *http.MaxBytesError
	if errors.As(err, &excess) {
		http.Error(w, "request body too large", http.StatusRequestEntityTooLarge)
		return false
	}
	http.Error(w, "invalid body", http.StatusBadRequest)
	return false
}

func writeJSON(w http.ResponseWriter, v interface{}) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(v) //nolint:errcheck
}
