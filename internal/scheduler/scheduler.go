package scheduler

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"sync"
	"sync/atomic"
	"time"

	"github.com/alephmelo/nagare/internal/config"
	"github.com/alephmelo/nagare/internal/logbroker"
	"github.com/alephmelo/nagare/internal/models"
	"github.com/alephmelo/nagare/internal/tasklifecycle"
	"github.com/robfig/cron/v3"
)

// Scheduler manages the ingestion of DAGs and the scheduling of runs
type Scheduler struct {
	store            *models.Store
	progressNotifier func()
	maxMapItems      int
	loadMu           sync.Mutex
	tickMu           sync.Mutex
	stopMu           sync.Mutex
	executorStops    stopRequests
	taskStopper      taskStopper
	sources          map[string]string
	dagFiles         map[string]cachedDAGFile
	webhooks         map[webhookRoute]*models.DAGDef
	cronSchedules    map[string]cron.Schedule
	broker           *logbroker.Broker
	mu               sync.RWMutex
	dags             map[string]*models.DAGDef
	lastExec         map[string]time.Time
	dagErrors        map[string]string
	pausedDAGs       map[string]bool // dag IDs that are paused; protected by mu
	lifecycle        attemptLifecycle
	runLocksMu       sync.Mutex
	runLocks         map[string]*runLock
	lastRunNumber    atomic.Int64
}

// RetryKindUnresolvedError means the scheduler cannot prove whether a persisted
// base task is worker-executed or scheduler-owned map setup work. Retrying such
// a task must fail closed because a queued successor is visible to workers.
type RetryKindUnresolvedError struct {
	RunID  string
	TaskID string
}

func (e *RetryKindUnresolvedError) Error() string {
	return fmt.Sprintf(
		"retry kind for task %s in run %s is unresolved without an exact DAG definition or durable map setup",
		e.TaskID,
		e.RunID,
	)
}

type attemptLifecycle interface {
	PromoteGuarded(
		models.TaskInstance,
		models.RunStatus,
		[]models.TaskInstance,
		time.Time,
	) (tasklifecycle.Disposition, error)
	StartSetupGuarded(
		models.TaskInstance,
		models.RunStatus,
		[]models.TaskInstance,
		models.MapSetup,
	) (tasklifecycle.Disposition, error)
	// StartSetup is reserved for quarantining a persisted task that has no
	// valid definition. Evaluator-authorized plan work must use guarded APIs.
	StartSetup(string, time.Time) (tasklifecycle.Disposition, error)
	Complete(tasklifecycle.Completion) (tasklifecycle.Disposition, error)
	CancelAttempt(string, time.Time) (tasklifecycle.Disposition, error)
	CancelCurrentAttempt(string, string, time.Time) (tasklifecycle.CurrentCancellation, error)
	RetryCurrent(string, string, time.Time) (tasklifecycle.Disposition, error)
	RetryCurrentPending(string, string, time.Time) (tasklifecycle.Disposition, error)
}

// SetBroker attaches a log broker so the scheduler can close map task streams
// when the parent task transitions to a terminal state.
func (s *Scheduler) SetBroker(b *logbroker.Broker) {
	s.broker = b
}

// NewScheduler creates a new scheduler instance
func NewScheduler(store *models.Store) *Scheduler {
	return NewSchedulerWithLifecycle(store, tasklifecycle.New(store))
}

// NewSchedulerWithLifecycle creates a scheduler using the authoritative
// lifecycle shared by all production attempt orchestrators.
func NewSchedulerWithLifecycle(store *models.Store, lifecycle *tasklifecycle.Lifecycle) *Scheduler {
	s := &Scheduler{
		store:       store,
		maxMapItems: config.DefaultMaxMapItems,
		runLocks:    make(map[string]*runLock),
		lifecycle:   lifecycle,
		dags:        make(map[string]*models.DAGDef),
		lastExec:    make(map[string]time.Time),
		dagErrors:   make(map[string]string),
		pausedDAGs:  make(map[string]bool),
	}

	// Load persisted paused states so they survive restarts.
	if paused, err := store.GetPausedDAGs(); err == nil {
		s.pausedDAGs = paused
	} else {
		log.Printf("Warning: could not load paused DAG states: %v", err)
	}

	return s
}

var schedulerCronParser = cron.NewParser(cron.Minute | cron.Hour | cron.Dom | cron.Month | cron.Dow | cron.Descriptor)

// Tick evaluates schedules and triggers new runs if necessary.
func (s *Scheduler) Tick() error {
	s.tickMu.Lock()
	defer s.tickMu.Unlock()
	now := time.Now()

	type scheduledRun struct {
		dag      *models.DAGDef
		execDate time.Time
	}
	var scheduledRuns []scheduledRun
	s.mu.Lock()
	for _, dag := range s.dags {
		if dag.Schedule == "" || dag.Schedule == "workflow_dispatch" {
			continue // Skip cron evaluation for manual DAGs
		}

		if s.pausedDAGs[dag.ID] {
			continue // Skip scheduling for paused DAGs
		}

		sched := s.cronSchedules[dag.ID]
		if sched == nil {
			var err error
			sched, err = schedulerCronParser.Parse(dag.Schedule)
			if err != nil {
				log.Printf("Invalid cron schedule for DAG %s: %v", dag.ID, err)
				continue
			}
		}

		lastRunTime := s.lastExec[dag.ID]
		nextRunTime := sched.Next(lastRunTime)

		// If it's time to run
		if now.After(nextRunTime) || now.Equal(nextRunTime) {
			log.Printf("Cron Triggering DAG %s", dag.ID)

			if dag.Catchup != nil && *dag.Catchup {
				// Catchup: stage a run for every missed interval. Materialize
				// it after releasing the DAG registry lock so creation can use
				// the same orchestration serialization as retries and cancels.
				currRunTime := nextRunTime
				for count := 0; count < 20 && !currRunTime.After(now); count++ {
					scheduledRuns = append(scheduledRuns, scheduledRun{dag: dag, execDate: currRunTime})
					currRunTime = sched.Next(currRunTime)
				}
			} else {
				// No catchup: trigger single run, advance lastExec to now
				scheduledRuns = append(scheduledRuns, scheduledRun{dag: dag, execDate: now})
			}
		}
	}
	s.mu.Unlock()

	failed := make(map[string]bool)
	for _, scheduled := range scheduledRuns {
		id := scheduled.dag.ID
		if failed[id] {
			continue
		}
		run, err := s.createRun(scheduled.dag, "scheduled", scheduled.execDate, nil)
		if err != nil {
			log.Printf("Cron failed to trigger %s at %v: %v", id, scheduled.execDate, err)
		}
		if run == nil {
			failed[id] = true
			continue
		}
		s.mu.Lock()
		s.lastExec[id] = scheduled.execDate
		s.mu.Unlock()
	}
	return s.Progress()
}

// SetProgressNotifier configures a non-blocking wakeup before the scheduler starts.
func (s *Scheduler) SetProgressNotifier(notify func()) { s.progressNotifier = notify }

// RequestProgress wakes the scheduler after an external event or run change.
func (s *Scheduler) RequestProgress() {
	if s.progressNotifier != nil {
		s.progressNotifier()
	}
}

// SetMaxMapItems caps the number of tasks materialized by one map.
func (s *Scheduler) SetMaxMapItems(limit int) {
	if limit > 0 {
		s.maxMapItems = limit
	}
}

// Progress reconciles tasks and run outcomes without reevaluating cron schedules.
func (s *Scheduler) Progress() error {
	promoteErr := s.PromotePendingTasks()
	resolved, waitErr := s.store.ReconcileEventWaits(context.Background(), time.Now().UTC())
	if resolved > 0 {
		s.RequestProgress()
	}
	return errors.Join(promoteErr, waitErr, s.evaluateRunCompletions(), s.flushExecutorStops())
}

func (s *Scheduler) evaluateRunCompletions() error {
	return s.evaluateRuns()
}

// PromotePendingTasks finds pending tasks and queues them if parents are successful
func (s *Scheduler) PromotePendingTasks() error {
	return s.promoteAndRecover()
}

// TriggerDAG forcefully instantiates a new run of a DAG manually bypassing cron
func (s *Scheduler) TriggerDAG(dagID string, triggerType string, conf map[string]string) (*models.DagRun, error) {
	return s.TriggerDAGWithInputs(dagID, triggerType, conf, nil)
}

// TriggerDAGWithInputs freezes the JSON inputs on the run when it is created.
func (s *Scheduler) TriggerDAGWithInputs(dagID, triggerType string, conf map[string]string, inputs json.RawMessage) (*models.DagRun, error) {
	dag, ok := s.GetDAG(dagID)
	if !ok {
		return nil, fmt.Errorf("DAG %s not found in memory map", dagID)
	}
	return s.createRunWithInputs(dag, triggerType, time.Now(), conf, inputs)
}

// TriggerDAGForAttempt triggers a child only while its exact parent attempt
// and run are running, serialized against scheduler cancellation.
func (s *Scheduler) TriggerDAGForAttempt(attemptID, dagID string) (*models.DagRun, error) {
	attempt, err := s.store.GetTaskInstance(attemptID)
	if err != nil {
		return nil, err
	}
	defer s.lockRun(attempt.RunID)()
	attempt, err = s.store.GetTaskInstance(attemptID)
	if err != nil {
		return nil, err
	}
	parent, err := s.store.GetDagRun(attempt.RunID)
	if err != nil {
		return nil, err
	}
	if attempt.Status != models.TaskRunning || parent.Status != models.RunRunning {
		return nil, fmt.Errorf("trigger attempt %s is no longer active", attemptID)
	}
	dag, ok := s.GetDAG(dagID)
	if !ok {
		return nil, fmt.Errorf("DAG %s not found", dagID)
	}
	parentDAG, ok := s.GetDAG(parent.DAGID)
	if !ok {
		return nil, fmt.Errorf("parent DAG %s is unavailable", parent.DAGID)
	}
	def := parentDAG.FindTask(attempt.TaskID)
	if def == nil || def.Type != "trigger_dag" || def.DagID != dagID {
		return nil, fmt.Errorf("trigger attempt %s no longer matches DAG %s", attemptID, dagID)
	}
	inputs, err := childInputs(parent.Inputs, def.ChildInputs)
	if err != nil {
		return nil, err
	}
	return s.createRunWithInputs(dag, "triggered", time.Now(), nil, inputs)
}

func (s *Scheduler) createRun(dag *models.DAGDef, triggerType string, execDate time.Time, conf map[string]string) (*models.DagRun, error) {
	return s.createRunWithInputs(dag, triggerType, execDate, conf, nil)
}

func (s *Scheduler) createRunWithInputs(dag *models.DAGDef, triggerType string, execDate time.Time, conf map[string]string, inputs json.RawMessage) (*models.DagRun, error) {
	now := time.Now().UTC()
	run := &models.DagRun{
		ID:          s.runID(dag.ID, now),
		DAGID:       dag.ID,
		Status:      models.RunRunning,
		ExecDate:    execDate.UTC(),
		TriggerType: triggerType,
		Conf:        conf,
		Inputs:      inputs,
		CreatedAt:   now,
	}

	defer s.lockRun(run.ID)()
	tasks := make([]models.TaskInstance, 0, len(dag.Tasks))
	for _, tDef := range dag.Tasks {
		tasks = append(tasks, models.TaskInstance{
			ID:        fmt.Sprintf("%s_%s", run.ID, tDef.ID),
			RunID:     run.ID,
			TaskID:    tDef.ID,
			Status:    models.TaskPending,
			Attempt:   1,
			CreatedAt: now,
			UpdatedAt: now,
		})
	}
	if err := s.store.CreateDagRunWithTasks(run, tasks); err != nil {
		return nil, fmt.Errorf("materialize DagRun %s: %w", dag.ID, err)
	}
	s.RequestProgress()
	if err := s.applyProgressionIntentLocked(
		run, dag, tasks, now, progressionInitialization,
	); err != nil {
		return run, fmt.Errorf("initialize DagRun %s: %w", run.ID, err)
	}

	return run, nil
}

func (s *Scheduler) runID(dagID string, now time.Time) string {
	for {
		previous := s.lastRunNumber.Load()
		next := max(previous+1, now.UnixNano())
		if s.lastRunNumber.CompareAndSwap(previous, next) {
			return fmt.Sprintf("%s_%d", dagID, next)
		}
	}
}

// RetryTask creates a new attempt for a failed/succeeded task rather than
// overwriting the existing row, preserving the full attempt history.
func (s *Scheduler) RetryTask(runID, taskID string) error {
	defer s.lockRun(runID)()

	resolvedTaskID, err := s.ResolveTaskID(runID, taskID)
	if err != nil {
		return err
	}
	taskID = resolvedTaskID

	attempts, err := s.store.GetTaskAttempts(runID, taskID)
	if err != nil {
		return fmt.Errorf("task %s not found in run %s: %w", taskID, runID, err)
	}
	if len(attempts) == 0 {
		return fmt.Errorf("task %s not found in run %s", taskID, runID)
	}
	current := attempts[len(attempts)-1]
	if (current.Status == models.TaskPending || current.Status == models.TaskQueued) &&
		(len(attempts) == 1 || current.Attempt <= 1) {
		return fmt.Errorf("cannot retry task %s from its initial %s attempt", taskID, current.Status)
	}

	pendingSuccessor, err := s.retryUsesPendingSuccessor(current)
	if err != nil {
		return fmt.Errorf("resolve retry kind for task %s: %w", taskID, err)
	}
	disposition, err := s.retryCurrentLocked(runID, taskID, pendingSuccessor, time.Now())
	if err != nil {
		return fmt.Errorf("failed creating new attempt for task %s: %w", taskID, err)
	}
	if disposition == tasklifecycle.AlreadyApplied {
		valid, reloadErr := s.hasRetrySuccessor(runID, taskID, pendingSuccessor)
		if reloadErr != nil {
			return fmt.Errorf("failed reloading retry for task %s: %w", taskID, reloadErr)
		}
		if !valid {
			status, statusErr := s.store.GetTaskStatus(runID, taskID)
			if statusErr != nil {
				return fmt.Errorf("failed reloading retry for task %s: %w", taskID, statusErr)
			}
			return fmt.Errorf("retry for task %s has authoritative status %s", taskID, status)
		}
	} else if disposition != tasklifecycle.Applied {
		return fmt.Errorf("retry for task %s returned unknown disposition %d", taskID, disposition)
	}

	// Also run on replay: the successor may have committed before a previous
	// status update failed.
	if err := s.progressRetryLocked(runID, time.Now().UTC(), true); err != nil {
		return fmt.Errorf("progress retried dag run %s: %w", runID, err)
	}

	s.RequestProgress()
	log.Printf("Staged retry for task %s on run %s", taskID, runID)
	return nil
}

// RetryTaskAutomatically retries only the exact up-for-retry observation that
// produced the scheduling decision. It intentionally uses the observation's
// due time as the lifecycle serialization time, so a later cancellation wins
// even if it races this method from another scheduler process.
func (s *Scheduler) RetryTaskAutomatically(expected models.TaskInstance, retryDelay time.Duration, now time.Time) error {
	defer s.lockRun(expected.RunID)()

	persisted, err := s.store.GetTaskInstance(expected.ID)
	if err != nil {
		return fmt.Errorf("reload automatic retry attempt %s: %w", expected.ID, err)
	}
	if !sameAutomaticRetryObservation(persisted, expected) {
		return nil
	}

	dueAt := expected.UpdatedAt.Add(retryDelay)
	if now.Before(dueAt) {
		return nil
	}

	attempts, err := s.store.GetTaskAttempts(expected.RunID, expected.TaskID)
	if err != nil {
		return fmt.Errorf("reload automatic retry history for task %s: %w", expected.TaskID, err)
	}
	if len(attempts) == 0 {
		return fmt.Errorf("automatic retry task %s has no attempts", expected.TaskID)
	}
	latest := attempts[len(attempts)-1]
	if latest.ID != expected.ID {
		// The observation is stale. In particular, never reinterpret a later
		// cancelled attempt as a fresh explicit retry.
		return nil
	}

	pendingSuccessor, err := s.retryUsesPendingSuccessor(*persisted)
	if err != nil {
		return fmt.Errorf("resolve automatic retry kind for task %s: %w", expected.TaskID, err)
	}
	disposition, err := s.retryCurrentLocked(expected.RunID, expected.TaskID, pendingSuccessor, dueAt)
	if err != nil {
		return fmt.Errorf("automatically retry task %s: %w", expected.TaskID, err)
	}
	if disposition == tasklifecycle.AlreadyApplied {
		valid, reloadErr := s.hasRetrySuccessor(expected.RunID, expected.TaskID, pendingSuccessor)
		if reloadErr != nil {
			return fmt.Errorf("reload automatic retry successor for task %s: %w", expected.TaskID, reloadErr)
		}
		if !valid {
			// A concurrent cancellation is an authoritative, successful no-op
			// for this stale automatic scheduling decision.
			return nil
		}
	} else if disposition != tasklifecycle.Applied {
		return fmt.Errorf("automatic retry for task %s returned unknown disposition %d", expected.TaskID, disposition)
	}

	if err := s.progressRetryLocked(expected.RunID, dueAt, false); err != nil {
		return fmt.Errorf("progress automatically retried dag run %s: %w", expected.RunID, err)
	}
	return nil
}

func (s *Scheduler) progressRetryLocked(runID string, now time.Time, manual bool) error {
	run, err := s.store.GetDagRun(runID)
	if err != nil {
		return err
	}
	s.mu.RLock()
	dag := s.dags[run.DAGID]
	s.mu.RUnlock()
	intent := progressionAutomaticRetry
	if manual {
		intent = progressionManualRetry
	}
	tasks, err := s.store.GetLatestTaskAttemptStates(runID)
	if err != nil {
		return err
	}
	return s.applyProgressionIntentLocked(run, dag, tasks, now, intent)
}

func sameAutomaticRetryObservation(persisted *models.TaskInstance, expected models.TaskInstance) bool {
	return persisted.ID == expected.ID &&
		persisted.RunID == expected.RunID &&
		persisted.TaskID == expected.TaskID &&
		persisted.Status == models.TaskUpForRetry &&
		expected.Status == models.TaskUpForRetry &&
		persisted.Attempt == expected.Attempt &&
		persisted.UpdatedAt.Equal(expected.UpdatedAt)
}

func (s *Scheduler) retryUsesPendingSuccessor(current models.TaskInstance) (bool, error) {
	run, err := s.store.GetDagRun(current.RunID)
	if err != nil {
		return false, err
	}
	s.mu.RLock()
	dag := s.dags[run.DAGID]
	s.mu.RUnlock()
	if dag != nil {
		// Exact lookup intentionally leaves mapped children as ordinary retry
		// attempts even though their public IDs are derived from a map parent.
		def := dag.FindTask(current.TaskID)
		if def != nil {
			return def.Type == "map" || def.Type == "wait_event" || def.When != nil, nil
		}
		if current.TaskID != models.BaseTaskID(current.TaskID) &&
			current.ItemValue != nil &&
			s.isStoredMapChild(dag, current.TaskID) {
			return false, nil
		}
		return false, &RetryKindUnresolvedError{
			RunID: current.RunID, TaskID: current.TaskID,
		}
	}

	provedMapParent, err := s.hasDurableMapSetupHistory(current)
	if err != nil {
		return false, err
	}
	if provedMapParent {
		return true, nil
	}
	if current.TaskID != models.BaseTaskID(current.TaskID) &&
		current.ItemValue != nil {
		return false, nil
	}
	return false, &RetryKindUnresolvedError{
		RunID: current.RunID, TaskID: current.TaskID,
	}
}

func (s *Scheduler) hasDurableMapSetupHistory(current models.TaskInstance) (bool, error) {
	attempts, err := s.store.GetTaskAttempts(current.RunID, current.TaskID)
	if err != nil {
		return false, err
	}
	for index := len(attempts) - 1; index >= 0; index-- {
		_, err := s.store.GetMapSetup(attempts[index].ID)
		switch {
		case err == nil:
			return true, nil
		case errors.Is(err, sql.ErrNoRows):
			continue
		default:
			return false, err
		}
	}
	return false, nil
}

func (s *Scheduler) cancelledAttemptOwnsMapChildren(
	current models.TaskInstance,
) (bool, error) {
	run, err := s.store.GetDagRun(current.RunID)
	if err != nil {
		return false, err
	}
	s.mu.RLock()
	dag := s.dags[run.DAGID]
	s.mu.RUnlock()
	if dag != nil {
		if def := dag.FindTask(current.TaskID); def != nil {
			return def.Type == "map" || def.Type == "wait_event" || def.When != nil, nil
		}
		if current.TaskID != models.BaseTaskID(current.TaskID) &&
			s.isStoredMapChild(dag, current.TaskID) {
			return false, nil
		}
	}
	return s.hasDurableMapSetupHistory(current)
}

func (s *Scheduler) retryCurrentLocked(
	runID, taskID string,
	pendingSuccessor bool,
	at time.Time,
) (tasklifecycle.Disposition, error) {
	if pendingSuccessor {
		return s.lifecycle.RetryCurrentPending(runID, taskID, at)
	}
	return s.lifecycle.RetryCurrent(runID, taskID, at)
}

func (s *Scheduler) hasRetrySuccessor(runID, taskID string, pendingSuccessor bool) (bool, error) {
	attempts, err := s.store.GetTaskAttempts(runID, taskID)
	if err != nil {
		return false, err
	}
	if len(attempts) < 2 {
		return false, nil
	}
	want := models.TaskQueued
	if pendingSuccessor {
		want = models.TaskPending
	}
	latest := attempts[len(attempts)-1]
	return latest.Attempt > 1 && latest.Status == want, nil
}
