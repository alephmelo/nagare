package scheduler

import (
	"errors"
	"fmt"
	"time"

	"github.com/alephmelo/nagare/internal/mapid"
	"github.com/alephmelo/nagare/internal/models"
	"github.com/alephmelo/nagare/internal/runprogression"
	"github.com/alephmelo/nagare/internal/tasklifecycle"
)

type progressionIntent uint8

const (
	progressionObserved progressionIntent = iota
	progressionInitialization
	progressionRecovery
	progressionAutomaticRetry
	progressionManualRetry
	progressionCancellation
)

func (s *Scheduler) promoteAndRecover() error {
	runIDs, err := s.store.GetPendingRunIDs()
	if err != nil {
		return err
	}
	for _, runID := range runIDs {
		if err := s.recoverPending(runID); err != nil {
			return err
		}
	}
	// A persisted setup is the only evidence that a running or legacy queued
	// attempt can be recovered as scheduler-owned map work.
	setups, err := s.store.GetRecoverableMapAttempts()
	if err != nil {
		return err
	}
	for _, attempt := range setups {
		if err := s.recoverMapSetup(attempt); err != nil {
			return err
		}
	}
	return nil
}

func (s *Scheduler) recoverPending(runID string) error {
	defer s.lockRun(runID)()
	run, err := s.store.GetDagRun(runID)
	if err != nil || run.Status != models.RunRunning {
		return err
	}
	tasks, err := s.store.GetLatestTaskAttemptStates(runID)
	if err != nil {
		return err
	}
	dag, ok := s.GetDAG(run.DAGID)
	if !ok {
		return nil
	}
	now := time.Now().UTC()
	if err := s.validateDefinition(dag); err != nil {
		if terminalErr := s.terminalizeUnresolvableRunLocked(runID, now); terminalErr != nil {
			return errors.Join(err, terminalErr)
		}
		return nil
	}
	undefined, err := s.detectUndefinedPersistedTasksLocked(dag, tasks)
	if err != nil {
		return err
	}
	if undefined {
		return s.terminalizeUnresolvableRunLocked(runID, now)
	}
	return s.applyProgressionIntentLocked(run, dag, tasks, now, progressionRecovery)
}

func (s *Scheduler) recoverMapSetup(attempt models.TaskInstance) error {
	defer s.lockRun(attempt.RunID)()
	run, dag, err := s.runAndDAG(attempt.RunID)
	if err != nil || run.Status != models.RunRunning {
		return nil
	}
	task := dag.FindTask(attempt.TaskID)
	if task == nil || task.Type != "map" {
		return nil
	}
	current, err := s.store.GetTaskInstance(attempt.ID)
	if err != nil {
		return err
	}
	resumable, err := s.mapSetupCanResume(*current)
	if err != nil || !resumable {
		return err
	}
	return s.reconcileMapParentLocked(*current, task)
}

func (s *Scheduler) runAndDAG(runID string) (*models.DagRun, *models.DAGDef, error) {
	run, err := s.store.GetDagRun(runID)
	if err != nil {
		return nil, nil, err
	}
	s.mu.RLock()
	dag := s.dags[run.DAGID]
	s.mu.RUnlock()
	if dag == nil {
		return run, nil, fmt.Errorf("DAG %s not found in memory", run.DAGID)
	}
	return run, dag, nil
}

func (s *Scheduler) isStoredMapChild(dag *models.DAGDef, taskID string) bool {
	publicID := PublicTaskID(taskID)
	parentID, ok := mapid.SplitChild(publicID)
	if !ok || dag.FindTask(publicID) != nil {
		return false
	}
	taskDef := dag.FindTask(parentID)
	return taskDef != nil && taskDef.Type == "map"
}

func (s *Scheduler) failInvalidDefinitionTaskLocked(task models.TaskInstance) error {
	now := time.Now().UTC()
	var disposition tasklifecycle.Disposition
	for stale := 0; stale < 4; stale++ {
		var err error
		disposition, err = s.lifecycle.StartSetup(task.ID, now)
		if err != nil {
			current, reloadErr := s.store.GetTaskInstance(task.ID)
			run, runErr := s.store.GetDagRun(task.RunID)
			if reloadErr == nil && runErr == nil &&
				(current.Status == models.TaskCancelled || run.Status != models.RunRunning) {
				return nil
			}
			return errors.Join(
				fmt.Errorf("quarantine undefined task %s: %w", task.ID, err),
				reloadErr,
				runErr,
			)
		}
		switch disposition {
		case tasklifecycle.Applied, tasklifecycle.AlreadyApplied:
			stale = 4
		case tasklifecycle.Stale:
			current, reloadErr := s.store.GetTaskInstance(task.ID)
			run, runErr := s.store.GetDagRun(task.RunID)
			if reloadErr == nil && runErr == nil &&
				(current.Status == models.TaskCancelled || run.Status != models.RunRunning) {
				return nil
			}
			if reloadErr != nil || runErr != nil {
				return errors.Join(reloadErr, runErr)
			}
			continue
		case tasklifecycle.Invalid:
			return fmt.Errorf(
				"quarantine undefined task %s returned invalid disposition",
				task.ID,
			)
		default:
			return fmt.Errorf(
				"quarantine undefined task %s returned unknown disposition %d",
				task.ID, disposition,
			)
		}
	}
	if disposition != tasklifecycle.Applied && disposition != tasklifecycle.AlreadyApplied {
		return fmt.Errorf("quarantine undefined task %s did not converge", task.ID)
	}
	disposition, err := s.lifecycle.Complete(tasklifecycle.Completion{
		AttemptID:   task.ID,
		Output:      "persisted task has no exact loaded DAG definition",
		CompletedAt: now,
	})
	if err != nil {
		current, reloadErr := s.store.GetTaskInstance(task.ID)
		run, runErr := s.store.GetDagRun(task.RunID)
		if reloadErr == nil && runErr == nil &&
			(current.Status == models.TaskCancelled || run.Status != models.RunRunning) {
			return nil
		}
		return fmt.Errorf("fail undefined task %s: %w", task.ID, err)
	}
	if disposition != tasklifecycle.Applied && disposition != tasklifecycle.AlreadyApplied {
		return fmt.Errorf(
			"fail undefined task %s returned disposition %d",
			task.ID, disposition,
		)
	}
	return nil
}

func (s *Scheduler) detectUndefinedPersistedTasksLocked(
	dag *models.DAGDef,
	tasks []models.TaskInstance,
) (bool, error) {
	undefined := false
	for _, task := range tasks {
		if dag.FindTask(task.TaskID) != nil || s.isStoredMapChild(dag, task.TaskID) {
			continue
		}
		undefined = true
		if task.Status == models.TaskPending {
			if err := s.failInvalidDefinitionTaskLocked(task); err != nil {
				return false, err
			}
		}
	}
	return undefined, nil
}

func exactAttempt(tasks []models.TaskInstance, attemptID string) (models.TaskInstance, bool) {
	for _, task := range tasks {
		if task.ID == attemptID {
			return task, true
		}
	}
	return models.TaskInstance{}, false
}

type automaticRetryCandidate struct {
	expected models.TaskInstance
	delay    time.Duration
	dueAt    time.Time
}

func (s *Scheduler) evaluateRuns() error {
	return s.evaluateRunsAt(time.Now().UTC())
}

func (s *Scheduler) evaluateRunsAt(now time.Time) error {
	runs, err := s.store.GetActiveDagRuns()
	if err != nil {
		return err
	}
	var evaluationErrs []error
	for _, observedRun := range runs {
		unlock := s.lockRun(observedRun.ID)
		retries, evaluationErr := s.evaluateRunLocked(observedRun, now)
		unlock()
		if evaluationErr != nil {
			evaluationErrs = append(evaluationErrs, evaluationErr)
		}

		for _, retry := range retries {
			if err := s.RetryTaskAutomatically(retry.expected, retry.delay, retry.dueAt); err != nil {
				evaluationErrs = append(evaluationErrs,
					fmt.Errorf("automatically retry attempt %s: %w", retry.expected.ID, err))
			}
		}
	}
	return errors.Join(evaluationErrs...)
}

// evaluateRunLocked revalidates an active-run observation and evaluates its
// latest task attempts as one serialized control-plane decision. Callers must
// hold the run lock.
func (s *Scheduler) evaluateRunLocked(observedRun models.DagRun, now time.Time) ([]automaticRetryCandidate, error) {
	run, err := s.store.GetDagRun(observedRun.ID)
	if err != nil {
		return nil, fmt.Errorf("reload run %s for evaluation: %w", observedRun.ID, err)
	}
	if run.Status != models.RunRunning {
		return nil, nil
	}

	s.mu.RLock()
	dag := s.dags[run.DAGID]
	s.mu.RUnlock()
	if dag == nil {
		err := s.terminalizeUnresolvableRunLocked(run.ID, now)
		return nil, errors.Join(
			fmt.Errorf("DAG %s not found in memory for run %s", run.DAGID, run.ID),
			err,
		)
	}
	if validationErr := s.validateDefinition(dag); validationErr != nil {
		err := s.terminalizeUnresolvableRunLocked(run.ID, now)
		return nil, errors.Join(
			fmt.Errorf("DAG %s is invalid for run %s: %w", run.DAGID, run.ID, validationErr),
			err,
		)
	}

	tasks, err := s.store.GetLatestTaskAttemptStates(run.ID)
	if err != nil {
		return nil, fmt.Errorf("load latest tasks for run %s: %w", run.ID, err)
	}
	quarantined, err := s.detectUndefinedPersistedTasksLocked(dag, tasks)
	if err != nil {
		return nil, fmt.Errorf("quarantine undefined tasks for run %s: %w", run.ID, err)
	}
	if quarantined {
		return nil, s.terminalizeUnresolvableRunLocked(run.ID, now)
	}
	changed, err := s.aggregateMapParentsLocked(dag, tasks)
	if err != nil {
		return nil, fmt.Errorf("aggregate maps for run %s: %w", run.ID, err)
	}
	if changed {
		tasks, err = s.store.GetLatestTaskAttemptStates(run.ID)
		if err != nil {
			return nil, fmt.Errorf("load latest tasks for run %s: %w", run.ID, err)
		}
	}
	projectedTasks := currentGenerationTasks(dag, tasks)

	var retries []automaticRetryCandidate
	for _, task := range projectedTasks {
		taskDef := taskDefinitionForStoredID(dag, task.TaskID)
		if task.Status == models.TaskUpForRetry {
			if taskDef != nil {
				delay := time.Duration(taskDef.RetryDelaySeconds) * time.Second
				dueAt := task.UpdatedAt.Add(delay)
				if !now.Before(dueAt) {
					retries = append(retries, automaticRetryCandidate{
						expected: task,
						delay:    delay,
						dueAt:    dueAt,
					})
				}
			}
		}
	}
	if err := s.applyProgressionLocked(run, dag, tasks, now); err != nil {
		return retries, err
	}
	return retries, nil
}

func (s *Scheduler) terminalizeUnresolvableRunLocked(runID string, now time.Time) error {
	const maxSnapshotMisses = 8
	for stale := 0; stale < maxSnapshotMisses; stale++ {
		run, err := s.store.GetDagRun(runID)
		if err != nil {
			return fmt.Errorf("reload unresolvable run %s: %w", runID, err)
		}
		tasks, err := s.store.GetLatestTaskAttemptStates(runID)
		if err != nil {
			return fmt.Errorf("load unresolvable run %s task snapshot: %w", runID, err)
		}
		desired := models.RunFailed
		for _, task := range tasks {
			if task.Status == models.TaskCancelled {
				desired = models.RunCancelled
				break
			}
		}
		if run.Status == desired {
			return nil
		}
		if run.Status != models.RunRunning && desired != models.RunCancelled {
			// Never replace an independently chosen terminal result with the
			// missing-definition fallback.
			return nil
		}
		applied, err := s.store.CompareAndSetDagRunStatusForTaskSnapshot(
			run.ID, run.Status, desired, now, tasks,
		)
		if err != nil {
			return fmt.Errorf("terminalize unresolvable run %s: %w", runID, err)
		}
		if applied {
			return nil
		}
	}
	return fmt.Errorf(
		"terminalize unresolvable run %s did not converge after %d stale snapshots",
		runID, maxSnapshotMisses,
	)
}

func progressionInput(run *models.DagRun, dag *models.DAGDef, tasks []models.TaskInstance) runprogression.Input {
	input := runprogression.Input{RunStatus: run.Status}
	if dag != nil {
		fields := inputObject(run.Inputs)
		for _, definition := range dag.Tasks {
			skip := false
			if condition := definition.When; condition != nil && condition.Equals != nil {
				value, exists := inputString(fields, condition.Input)
				skip = !exists || value != *condition.Equals
			}
			input.Definitions = append(input.Definitions, runprogression.TaskDefinition{
				ID: definition.ID, DependsOn: definition.DependsOn, Skip: skip,
			})
		}
	}
	for _, task := range tasks {
		input.Attempts = append(input.Attempts, runprogression.AttemptSnapshot{
			ID: task.ID, TaskID: task.TaskID, Attempt: task.Attempt, Status: task.Status,
		})
	}
	return input
}

func (s *Scheduler) applyProgressionLocked(run *models.DagRun, dag *models.DAGDef, tasks []models.TaskInstance, now time.Time) error {
	return s.applyProgressionIntentLocked(run, dag, tasks, now, progressionObserved)
}

func (s *Scheduler) applyProgressionIntentLocked(
	run *models.DagRun,
	dag *models.DAGDef,
	observedTasks []models.TaskInstance,
	now time.Time,
	intent progressionIntent,
) error {
	const (
		maxSnapshotMisses      = 4
		maxReconciliationSteps = 4096
	)
	snapshotMisses := 0
	for step := 0; step < maxReconciliationSteps; step++ {
		input := progressionInput(run, dag, observedTasks)
		input.AllowCancelledReopen = intent == progressionManualRetry
		input.AllowChainRootPromotion =
			intent == progressionInitialization || intent == progressionRecovery
		plan := runprogression.Evaluate(input)
		desired := plan.DesiredRunStatus
		if intent == progressionCancellation {
			cancelled := models.RunCancelled
			desired = &cancelled
		}
		if desired != nil {
			if *desired == run.Status {
				return nil
			}
			applied, err := s.store.CompareAndSetDagRunStatusForTaskSnapshot(
				run.ID, run.Status, *desired, now, observedTasks,
			)
			if err != nil {
				return fmt.Errorf("transition run %s progression: %w", run.ID, err)
			}
			if !applied {
				snapshotMisses++
				if snapshotMisses >= maxSnapshotMisses {
					return fmt.Errorf(
						"run %s progression did not converge after %d stale snapshots",
						run.ID, snapshotMisses,
					)
				}
				var reloadErr error
				run, dag, observedTasks, reloadErr = s.reloadProgressionSnapshotLocked(run.ID)
				if reloadErr != nil {
					return reloadErr
				}
				continue
			}
			run.Status = *desired
			snapshotMisses = 0
			if *desired != models.RunRunning {
				return nil
			}
			var reloadErr error
			run, dag, observedTasks, reloadErr = s.reloadProgressionSnapshotLocked(run.ID)
			if reloadErr != nil {
				return reloadErr
			}
			continue
		}

		if len(plan.PromoteAttemptIDs)+len(plan.SkipAttemptIDs) == 0 || intent == progressionCancellation {
			return nil
		}
		disposition, err := s.applyTaskPlan(run, dag, plan, observedTasks, now)
		if err != nil {
			return fmt.Errorf("apply progression for run %s: %w", run.ID, err)
		}

		switch disposition {
		case tasklifecycle.Applied, tasklifecycle.AlreadyApplied:
			snapshotMisses = 0
		case tasklifecycle.Stale:
			snapshotMisses++
			if snapshotMisses >= maxSnapshotMisses {
				return fmt.Errorf(
					"run %s progression did not converge after %d stale snapshots",
					run.ID, snapshotMisses,
				)
			}
		case tasklifecycle.Invalid:
			return fmt.Errorf(
				"%w: run %s",
				errGuardedActionRejected, run.ID,
			)
		default:
			return fmt.Errorf(
				"progression for run %s returned unknown disposition %d",
				run.ID, disposition,
			)
		}
		var reloadErr error
		run, dag, observedTasks, reloadErr = s.reloadProgressionSnapshotLocked(run.ID)
		if reloadErr != nil {
			return reloadErr
		}
	}
	return fmt.Errorf(
		"run %s progression exceeded %d reconciliation steps",
		run.ID, maxReconciliationSteps,
	)
}

func (s *Scheduler) applyTaskPlan(run *models.DagRun, dag *models.DAGDef, plan runprogression.Plan, observed []models.TaskInstance, now time.Time) (tasklifecycle.Disposition, error) {
	if len(plan.SkipAttemptIDs) > 0 {
		result, err := s.store.FinishPendingAttemptsForRunSnapshot(run.ID, plan.SkipAttemptIDs, observed,
			models.TaskSkipped, "task condition or dependency was skipped", now)
		return progressionDisposition(result, err)
	}
	attemptID := plan.PromoteAttemptIDs[0]
	target, ok := exactAttempt(observed, attemptID)
	if !ok {
		return 0, fmt.Errorf("progression selected missing attempt %s", attemptID)
	}
	def := dag.FindTask(target.TaskID)
	if def == nil {
		return 0, fmt.Errorf("progression selected attempt %s without an exact definition", attemptID)
	}
	switch def.Type {
	case "map":
		setup, err := s.mapSetupForPromotionLocked(target, def, observed, now)
		if err != nil {
			return 0, fmt.Errorf("derive map setup for %s: %w", target.ID, err)
		}
		disposition, err := s.lifecycle.StartSetupGuarded(target, run.Status, observed, setup)
		if err == nil && (disposition == tasklifecycle.Applied || disposition == tasklifecycle.AlreadyApplied) {
			err = s.reconcileOwnedMapParentLocked(target, def, setup)
		}
		return disposition, err
	case "wait_event":
		return s.startEventWait(run, target, def.WaitFor, observed, now)
	default:
		return s.promoteReadyTasksLocked(run, dag, target, plan.PromoteAttemptIDs, observed, now)
	}
}

type batchPromoter interface {
	PromoteBatchGuarded(string, []string, models.RunStatus, []models.TaskInstance, time.Time) (tasklifecycle.Disposition, error)
}

func (s *Scheduler) promoteReadyTasksLocked(run *models.DagRun, dag *models.DAGDef, target models.TaskInstance, ready []string, observed []models.TaskInstance, at time.Time) (tasklifecycle.Disposition, error) {
	batch, ok := s.lifecycle.(batchPromoter)
	if !ok || len(ready) == 1 {
		return s.lifecycle.PromoteGuarded(target, run.Status, observed, at)
	}
	byID := make(map[string]string, len(observed))
	for _, task := range observed {
		byID[task.ID] = task.TaskID
	}
	count := 1
	for _, id := range ready[1:] {
		def := dag.FindTask(byID[id])
		if def == nil || def.Type == "map" || def.Type == "wait_event" {
			break
		}
		count++
	}
	return batch.PromoteBatchGuarded(run.ID, ready[:count], run.Status, observed, at)
}

func (s *Scheduler) reloadProgressionSnapshotLocked(
	runID string,
) (*models.DagRun, *models.DAGDef, []models.TaskInstance, error) {
	run, err := s.store.GetDagRun(runID)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("reload run %s progression: %w", runID, err)
	}
	tasks, err := s.store.GetLatestTaskAttemptStates(runID)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("reload run %s task snapshot: %w", runID, err)
	}
	s.mu.RLock()
	dag := s.dags[run.DAGID]
	s.mu.RUnlock()
	return run, dag, tasks, nil
}
