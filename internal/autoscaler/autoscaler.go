package autoscaler

import (
	"context"
	"crypto/rand"
	"fmt"
	"log"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/alephmelo/nagare/internal/config"
	"github.com/alephmelo/nagare/internal/models"
)

// StatusSnapshot is a point-in-time view of the autoscaler's state, suitable
// for serialising to the /api/autoscaler/status API endpoint.
type StatusSnapshot struct {
	Enabled         bool                                  `json:"enabled"`
	Provider        string                                `json:"provider"`
	CloudWorkers    int                                   `json:"cloud_workers"`
	MaxCloudWorkers int                                   `json:"max_cloud_workers"`
	Pools           map[string]PoolStats                  `json:"pools"`
	Instances       []WorkerInstance                      `json:"instances"`
	PerDAGOverrides map[string]models.DAGAutoscalerConfig `json:"per_dag_overrides,omitempty"`
}

// InstanceStore is the persistence interface the autoscaler uses to durably
// record cloud instance lifecycle events.  A SQLite-backed implementation is
// provided by models.Store; a fake is used in tests.
type InstanceStore interface {
	// SaveInstance persists a new WorkerInstance row.
	SaveInstance(inst WorkerInstance) error
	// UpdateInstanceStatus updates the status column for an existing row.
	UpdateInstanceStatus(id string, status InstanceStatus) error
	// UpdateInstanceWorkerID stores the nagare worker ID that the spawned
	// process registered with after booting.
	UpdateInstanceWorkerID(id, workerID string) error
	// ListActiveInstances returns all instances that are not yet terminated.
	// Used on master startup to reconcile orphaned cloud resources.
	ListActiveInstances() ([]WorkerInstance, error)
	// TerminateInstance marks an instance as terminated.
	TerminateInstance(id string, terminatedAt time.Time) error
}

// StatsSource provides current queue-depth and worker-utilisation data.
// The Coordinator implements this interface.
type StatsSource interface {
	// PoolStats returns a map of pool name → current utilisation snapshot.
	PoolStats() map[string]PoolStats
	// WorkerActiveTasks returns the number of tasks currently executing on
	// the named nagare worker.  Returns 0 when the worker is unknown.
	WorkerActiveTasks(workerID string) int
}

// Autoscaler monitors worker pool queue depths and automatically provisions
// (scales up) or terminates (scales down) cloud workers in response to load.
//
// Scale-up logic (per pool, per tick):
//  1. QueuedTasks > effective ScaleUpThreshold (global or per-DAG minimum)
//  2. Total cloud instances < effective MaxCloudWorkers (global or per-DAG maximum)
//  3. Time since last scale-up for this pool > CooldownSecs
//
// Scale-down logic (per cloud instance, per tick):
//  1. Instance is in InstanceRunning state
//  2. The pool it serves has 0 queued tasks
//  3. The instance has been idle for at least ScaleDownIdleMins
//
// The Autoscaler never terminates locally-configured workers — only instances
// it has provisioned itself (tracked in a.instances).
type Autoscaler struct {
	cfg           config.AutoscalerConfig
	provider      CloudProvider
	statsSource   StatsSource
	instanceStore InstanceStore

	// activeDAGs returns the current set of loaded DAG definitions. The
	// autoscaler reads their Autoscaler overrides on every tick to apply
	// per-DAG scale-up thresholds and max-worker caps using
	// "most permissive wins" semantics. A nil func is treated as no overrides.
	activeDAGs func() map[string]*models.DAGDef

	mu          sync.RWMutex
	instances   map[string]*WorkerInstance // keyed by Nagare instance ID
	lastScaleUp map[string]time.Time       // pool name → last scale-up time
	idleSince   map[string]time.Time       // instance ID → first time seen idle
}

// New creates an Autoscaler.  Call Run to start the background tick loop.
//
// provider must not be nil when cfg.Enabled is true.
// statsSource must always be non-nil.
// instanceStore must always be non-nil.
// activeDAGs may be nil (treated as no per-DAG overrides).
func New(cfg config.AutoscalerConfig, provider CloudProvider, statsSource StatsSource, instanceStore InstanceStore, activeDAGs func() map[string]*models.DAGDef) *Autoscaler {
	return &Autoscaler{
		cfg:           cfg,
		provider:      provider,
		statsSource:   statsSource,
		instanceStore: instanceStore,
		activeDAGs:    activeDAGs,
		instances:     make(map[string]*WorkerInstance),
		lastScaleUp:   make(map[string]time.Time),
		idleSince:     make(map[string]time.Time),
	}
}

// NewProvider is a factory that returns the CloudProvider implementation
// corresponding to cfg.Provider.  Returns an error when the provider name is
// unsupported or when the underlying client cannot be initialised.
func NewProvider(cfg config.AutoscalerConfig) (CloudProvider, error) {
	switch cfg.Provider {
	case "docker":
		return NewDockerProvider(cfg.Docker)
	case "aws":
		return NewAWSProvider(cfg.AWS)
	default:
		return nil, fmt.Errorf("autoscaler: unknown provider %q (supported: docker, aws)", cfg.Provider)
	}
}

// Run starts the autoscaler background loop.  It ticks every tickInterval and
// blocks until ctx is cancelled.  masterAddr and token are passed through to
// SpinUpRequest so the spawned workers know how to register.
//
// Call Run in a goroutine from main.go.
func (a *Autoscaler) Run(ctx context.Context, tickInterval time.Duration, masterAddr, token string) {
	if !a.cfg.Enabled || a.provider == nil {
		log.Println("Autoscaler: disabled — no cloud workers will be provisioned")
		return
	}

	// Reconcile any instances left over from a previous master run.
	a.reconcile(ctx)

	ticker := time.NewTicker(tickInterval)
	defer ticker.Stop()

	log.Printf("Autoscaler: started (provider=%s, max=%d, threshold=%d, cooldown=%ds)",
		a.cfg.Provider, a.cfg.MaxCloudWorkers, a.cfg.ScaleUpThreshold, a.cfg.CooldownSecs)

	for {
		select {
		case <-ctx.Done():
			log.Println("Autoscaler: stopping")
			return
		case <-ticker.C:
			a.tick(ctx, masterAddr, token)
		}
	}
}

// tick is the core scaling decision loop.
func (a *Autoscaler) tick(ctx context.Context, masterAddr, token string) {
	if !a.cfg.Enabled || a.provider == nil {
		return
	}

	poolStats := a.statsSource.PoolStats()

	a.evaluateScaleUp(ctx, poolStats, masterAddr, token)
	a.evaluateScaleDown(ctx, poolStats)
}

// effectiveScaleParams returns the scale-up threshold and max-cloud-workers
// cap to use for a given tick, merging global config with any per-DAG
// overrides. Zero values in a DAGAutoscalerConfig mean "not set / use global".
//
// Resolution rules ("most permissive wins among overrides"):
//   - threshold: min(global, min of all non-zero per-DAG thresholds)
//     → the most eager DAG lowers the bar for everyone
//   - maxWorkers: min(global, max of all non-zero per-DAG maxWorkers)
//     → per-DAG overrides can only constrain below the global cap;
//     among multiple per-DAG values the largest (most permissive) wins
func (a *Autoscaler) effectiveScaleParams() (threshold, maxWorkers int) {
	threshold = a.cfg.ScaleUpThreshold
	maxWorkers = a.cfg.MaxCloudWorkers

	if a.activeDAGs == nil {
		return
	}

	bestThreshold := threshold // lowest non-zero DAG threshold seen
	bestMax := 0               // highest non-zero DAG max seen (0 = none set)

	for _, dag := range a.activeDAGs() {
		if dag.Autoscaler == nil {
			continue
		}
		if t := dag.Autoscaler.ScaleUpThreshold; t > 0 && t < bestThreshold {
			bestThreshold = t
		}
		if m := dag.Autoscaler.MaxCloudWorkers; m > 0 && m > bestMax {
			bestMax = m
		}
	}

	threshold = bestThreshold
	if bestMax > 0 {
		// Clamp to global ceiling.
		if bestMax < maxWorkers {
			maxWorkers = bestMax
		}
	}
	return
}

// evaluateScaleUp spins up a new worker for any pool whose queue depth exceeds
// the threshold, subject to the global cap and per-pool cooldown.
func (a *Autoscaler) evaluateScaleUp(ctx context.Context, poolStats map[string]PoolStats, masterAddr, token string) {
	threshold, maxWorkers := a.effectiveScaleParams()
	providerName := a.provider.Name()
	cooldown := time.Duration(a.cfg.CooldownSecs) * time.Second
	for pool, stats := range poolStats {
		if stats.QueuedTasks <= threshold || ctx.Err() != nil {
			continue
		}

		now := time.Now()
		a.mu.Lock()
		if len(a.instances) >= maxWorkers || now.Sub(a.lastScaleUp[pool]) < cooldown {
			a.mu.Unlock()
			continue
		}
		instanceID := generateInstanceID(providerName)
		placeholder := &WorkerInstance{
			ID: instanceID, Pools: []string{pool}, Status: InstanceProvisioning, CreatedAt: now,
		}
		// Reserve capacity and publish the placeholder before booting the
		// worker, which can register before SpinUp returns.
		a.instances[instanceID] = placeholder
		a.lastScaleUp[pool] = now
		a.mu.Unlock()

		log.Printf("Autoscaler: scaling up pool %s (queued=%d, threshold=%d) → instance %s",
			pool, stats.QueuedTasks, threshold, instanceID)
		req := SpinUpRequest{
			InstanceID: instanceID, Pools: []string{pool}, MasterAddr: masterAddr, Token: token, NeedsGPU: stats.NeedsGPU,
		}
		inst, err := a.provider.SpinUp(ctx, req)
		if err != nil {
			log.Printf("Autoscaler: SpinUp failed for pool %s: %v", pool, err)
			a.mu.Lock()
			delete(a.instances, instanceID)
			a.mu.Unlock()
			continue
		}

		// Merge any registration into the provider response and persist it
		// before releasing the lock. A later registration sees the saved row.
		a.mu.Lock()
		placeholder.ProviderID = inst.ProviderID
		placeholder.InstanceType = inst.InstanceType
		placeholder.Region = inst.Region
		placeholder.CostPerHour = inst.CostPerHour
		if err := a.instanceStore.SaveInstance(*placeholder); err != nil {
			log.Printf("Autoscaler: warning: failed to persist instance %s: %v", instanceID, err)
		}
		a.mu.Unlock()
	}
}

// evaluateScaleDown decides from snapshots, then reserves a termination before
// calling out to a provider. Neither coordinator calls nor provider I/O run
// under the autoscaler's instance lock.
func (a *Autoscaler) evaluateScaleDown(ctx context.Context, poolStats map[string]PoolStats) {
	const provisioningTimeout = 5 * time.Minute
	now := time.Now()
	idleThreshold := time.Duration(a.cfg.ScaleDownIdleMins) * time.Minute
	for _, inst := range a.instanceSnapshot() {
		if ctx.Err() != nil {
			return
		}
		switch inst.Status {
		case InstanceProvisioning:
			if inst.ProviderID != "" && now.Sub(inst.CreatedAt) >= provisioningTimeout {
				a.terminateInstance(ctx, inst, false)
			}
		case InstanceRunning:
			busy := false
			for _, pool := range inst.Pools {
				if poolStats[pool].QueuedTasks > 0 {
					busy = true
					break
				}
			}
			if !busy && inst.WorkerID != "" {
				busy = a.statsSource.WorkerActiveTasks(inst.WorkerID) > 0
			}
			if a.updateIdleTime(inst.ID, busy, now, idleThreshold) {
				a.terminateInstance(ctx, inst, true)
			}
		}
	}
}

func (a *Autoscaler) instanceSnapshot() []WorkerInstance {
	a.mu.RLock()
	defer a.mu.RUnlock()
	instances := make([]WorkerInstance, 0, len(a.instances))
	for _, inst := range a.instances {
		copy := *inst
		copy.Pools = slices.Clone(inst.Pools)
		instances = append(instances, copy)
	}
	return instances
}

func (a *Autoscaler) updateIdleTime(id string, busy bool, now time.Time, threshold time.Duration) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	inst := a.instances[id]
	if inst == nil || inst.Status != InstanceRunning || inst.ProviderID == "" {
		return false
	}
	if busy {
		delete(a.idleSince, id)
		return false
	}
	idleSince, seen := a.idleSince[id]
	if !seen {
		idleSince = now
		a.idleSince[id] = now
	}
	return now.Sub(idleSince) >= threshold
}

// idleWorkerDrainer is implemented when the stats source also controls remote
// dispatch. It closes the race between observing an idle worker and admitting
// new work while remote teardown is in flight.
type idleWorkerDrainer interface {
	TryDrainWorker(id string) (finish func(terminated bool), ok bool)
}

func (a *Autoscaler) terminateInstance(ctx context.Context, observed WorkerInstance, drainIdleWorker bool) {
	a.mu.Lock()
	inst := a.instances[observed.ID]
	if inst == nil || inst.Status != observed.Status || inst.WorkerID != observed.WorkerID ||
		inst.ProviderID != observed.ProviderID || inst.ProviderID == "" || inst.Status == InstanceDraining || a.provider == nil {
		a.mu.Unlock()
		return
	}
	inst.Status = InstanceDraining
	a.mu.Unlock()

	terminated := false
	defer func() {
		a.mu.Lock()
		defer a.mu.Unlock()
		if terminated {
			delete(a.instances, observed.ID)
			delete(a.idleSince, observed.ID)
		} else {
			inst.Status = observed.Status
			delete(a.idleSince, observed.ID)
		}
	}()

	if drainer, ok := a.statsSource.(idleWorkerDrainer); ok && drainIdleWorker && observed.WorkerID != "" {
		finish, reserved := drainer.TryDrainWorker(observed.WorkerID)
		if !reserved {
			return
		}
		defer func() { finish(terminated) }()
	}

	log.Printf("Autoscaler: terminating instance %s (provider=%s)", observed.ID, observed.ProviderID)
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	if err := a.provider.SpinDown(ctx, observed.ProviderID); err != nil {
		log.Printf("Autoscaler: SpinDown failed for instance %s: %v", observed.ID, err)
		return
	}
	terminated = true
	if err := a.instanceStore.TerminateInstance(observed.ID, time.Now()); err != nil {
		log.Printf("Autoscaler: warning: failed to mark instance %s terminated: %v", observed.ID, err)
	}
}

// TryClaimWorker attempts to correlate a newly-registered remote worker with
// one of the autoscaler's provisioning instances by matching pool membership.
// It returns the matched instance ID and true on success, or ("", false) when
// no provisioning instance for the given pools is found.
//
// The first matching provisioning instance is returned (FIFO order is not
// guaranteed for concurrent registrations).  This is a best-effort heuristic
// that works correctly in the common case where workers register sequentially.
//
// If a match is found the instance's status is immediately updated to Running
// and its WorkerID is set.
func (a *Autoscaler) TryClaimWorker(nagareWorkerID string, pools []string) (instanceID string, ok bool) {
	if !a.cfg.Enabled {
		return "", false
	}

	poolSet := make(map[string]struct{}, len(pools))
	for _, p := range pools {
		poolSet[p] = struct{}{}
	}

	a.mu.Lock()
	defer a.mu.Unlock()

	for id, inst := range a.instances {
		if inst.Status != InstanceProvisioning {
			continue
		}
		// Check if any of the instance's pools overlap with the worker's pools.
		for _, p := range inst.Pools {
			if _, match := poolSet[p]; match {
				a.markInstanceRunning(inst, nagareWorkerID)
				return id, true
			}
		}
	}
	return "", false
}

// InstanceIDForWorker looks up the autoscaler instance ID for a given nagare
// worker ID.  Returns ("", false) if the worker is not cloud-managed.
func (a *Autoscaler) InstanceIDForWorker(nagareWorkerID string) (string, bool) {
	a.mu.RLock()
	defer a.mu.RUnlock()
	for id, inst := range a.instances {
		if inst.WorkerID == nagareWorkerID {
			return id, true
		}
	}
	return "", false
}

// NotifyWorkerOnline is called by the Coordinator when a remote worker with
// the given nagareWorkerID successfully registers.  The autoscaler uses the
// workerID to correlate the remote worker with the cloud instance it
// provisioned.
func (a *Autoscaler) NotifyWorkerOnline(instanceID, nagareWorkerID string) {
	a.mu.Lock()
	defer a.mu.Unlock()

	inst := a.instances[instanceID]
	if inst != nil && inst.Status != InstanceDraining {
		a.markInstanceRunning(inst, nagareWorkerID)
	}
}

func (a *Autoscaler) markInstanceRunning(inst *WorkerInstance, workerID string) {
	inst.Status = InstanceRunning
	inst.WorkerID = workerID
	if inst.ProviderID == "" {
		// SpinUp has not returned yet. It will save this complete state.
		return
	}
	if err := a.instanceStore.SaveInstance(*inst); err != nil {
		log.Printf("Autoscaler: warning: failed to persist registration for %s: %v", inst.ID, err)
	}
}

// NotifyWorkerOffline terminates a cloud resource whose worker went offline.
func (a *Autoscaler) NotifyWorkerOffline(instanceID string) {
	a.NotifyWorkerOfflineContext(context.Background(), instanceID)
}

// NotifyWorkerOfflineContext propagates cancellation of the expiry loop to its
// provider call.
func (a *Autoscaler) NotifyWorkerOfflineContext(ctx context.Context, instanceID string) {
	a.mu.RLock()
	inst := a.instances[instanceID]
	if inst == nil {
		a.mu.RUnlock()
		return
	}
	observed := *inst
	a.mu.RUnlock()
	a.terminateInstance(ctx, observed, false)
}

// Status returns a point-in-time snapshot of the autoscaler's state.
// Safe to call concurrently.
func (a *Autoscaler) Status() StatusSnapshot {
	instances := a.instanceSnapshot()

	providerName := a.cfg.Provider
	if a.provider != nil {
		providerName = a.provider.Name()
	}

	// Collect per-DAG overrides from active DAGs that have an autoscaler block.
	var perDAGOverrides map[string]models.DAGAutoscalerConfig
	if a.activeDAGs != nil {
		for id, dag := range a.activeDAGs() {
			if dag.Autoscaler == nil {
				continue
			}
			if perDAGOverrides == nil {
				perDAGOverrides = make(map[string]models.DAGAutoscalerConfig)
			}
			perDAGOverrides[id] = *dag.Autoscaler
		}
	}

	return StatusSnapshot{
		Enabled:         a.cfg.Enabled,
		Provider:        providerName,
		CloudWorkers:    len(instances),
		MaxCloudWorkers: a.cfg.MaxCloudWorkers,
		Pools:           a.statsSource.PoolStats(),
		Instances:       instances,
		PerDAGOverrides: perDAGOverrides,
	}
}

// reconcile queries the cloud provider for instances that were created during
// a previous master run and re-populates the in-memory map.  Called once on
// startup.
//
// It cross-references the persistent store with the live provider state:
// instances that exist in the DB but are no longer alive in the provider are
// marked terminated so they don't count against the cloud cap.
func (a *Autoscaler) reconcile(ctx context.Context) {
	// Load what the persistent store thinks is active.
	stored, err := a.instanceStore.ListActiveInstances()
	if err != nil {
		log.Printf("Autoscaler: reconcile: failed to load instances from store: %v", err)
		return
	}
	if len(stored) == 0 {
		return
	}

	// Ask the provider which instances are actually alive right now.
	liveInstances, err := a.provider.List(ctx)
	if err != nil {
		log.Printf("Autoscaler: reconcile: provider.List failed (%v) — assuming all stored instances are still live", err)
		// Fall back to trusting the DB so we don't accidentally leak resources.
		a.mu.Lock()
		for _, inst := range stored {
			cp := inst
			a.instances[inst.ID] = &cp
		}
		a.mu.Unlock()
		log.Printf("Autoscaler: reconciled %d instances from previous run (unverified)", len(stored))
		return
	}

	// Build a set of live provider IDs for fast lookup.
	liveByProviderID := make(map[string]struct{}, len(liveInstances))
	for _, li := range liveInstances {
		liveByProviderID[li.ProviderID] = struct{}{}
	}

	a.mu.Lock()
	defer a.mu.Unlock()

	alive := 0
	for _, inst := range stored {
		if _, isLive := liveByProviderID[inst.ProviderID]; isLive {
			cp := inst
			a.instances[inst.ID] = &cp
			alive++
		} else {
			// The container no longer exists — mark it terminated in the DB so
			// it doesn't count against the cloud cap on future reconciles.
			log.Printf("Autoscaler: reconcile: instance %s (provider=%s) not found in provider — marking terminated", inst.ID, inst.ProviderID)
			if err := a.instanceStore.TerminateInstance(inst.ID, time.Now()); err != nil {
				log.Printf("Autoscaler: reconcile: warning: failed to terminate ghost instance %s: %v", inst.ID, err)
			}
		}
	}

	if alive > 0 {
		log.Printf("Autoscaler: reconciled %d live instances from previous run (%d ghosts terminated)", alive, len(stored)-alive)
	} else if len(stored) > 0 {
		log.Printf("Autoscaler: reconcile: all %d stored instances were ghosts — cloud cap reset to 0", len(stored))
	}
}

// generateInstanceID returns a random identifier in the provider namespace.
func generateInstanceID(provider string) string {
	return provider + "-" + strings.ToLower(rand.Text())
}
