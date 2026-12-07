package scheduler

import (
	"errors"
	"fmt"
	"time"

	"github.com/alephmelo/nagare/internal/models"
	"github.com/alephmelo/nagare/internal/tasklifecycle"
)

type taskStopper interface {
	KillTask(string) error
}

type stopRequests []string

func (r *stopRequests) KillTask(id string) error {
	*r = append(*r, id)
	return nil
}

// SetTaskStopper configures the local executor stop hook before scheduling.
func (s *Scheduler) SetTaskStopper(stopper taskStopper) { s.taskStopper = stopper }

func (s *Scheduler) noteExecutorStop(id string) {
	s.stopMu.Lock()
	s.executorStops = append(s.executorStops, id)
	s.stopMu.Unlock()
}

func (s *Scheduler) flushExecutorStops() error {
	s.stopMu.Lock()
	stops := s.executorStops
	s.executorStops = nil
	s.stopMu.Unlock()
	return s.stopTasks(stops, s.taskStopper)
}

func (s *Scheduler) stopTasks(stops stopRequests, stopper taskStopper) error {
	var errs []error
	for _, id := range uniqueStopIDs(stops) {
		if stopper != nil {
			if err := stopper.KillTask(id); err != nil {
				errs = append(errs, fmt.Errorf("stop cancelled attempt %s: %w", id, err))
			}
		}
		s.closeMapStream(id)
	}
	return errors.Join(errs...)
}

func uniqueStopIDs(stops stopRequests) []string {
	seen := make(map[string]bool, len(stops))
	ids := make([]string, 0, len(stops))
	for _, id := range stops {
		if !seen[id] {
			seen[id] = true
			ids = append(ids, id)
		}
	}
	return ids
}

// CancelTask resolves a public logical task to its exact current persisted
// attempt. Replays retry the same exact local stop after durable authorization.
func (s *Scheduler) CancelTask(runID, taskID string, pool taskStopper) error {
	var stops stopRequests
	unlock := s.lockRun(runID)
	err := s.cancelTaskLocked(runID, taskID, &stops)
	unlock()
	return errors.Join(err, s.stopTasks(stops, pool))
}

func (s *Scheduler) cancelTaskLocked(runID, taskID string, pool taskStopper) error {
	durableErr, followupErr := s.cancelTaskLockedDetailed(runID, taskID, pool)
	if durableErr == nil {
		durableErr = s.cancelRunPeersLocked(runID, pool)
	}
	if durableErr == nil {
		if progressErr := s.progressCancellationLocked(runID, time.Now().UTC()); progressErr != nil {
			durableErr = fmt.Errorf("progress cancelled task run %s: %w", runID, progressErr)
		}
	}
	return errors.Join(durableErr, followupErr)
}

func (s *Scheduler) cancelTaskLockedDetailed(runID, taskID string, pool taskStopper) (durableErr, followupErr error) {
	resolvedTaskID, err := s.ResolveTaskID(runID, taskID)
	if err != nil {
		return fmt.Errorf("resolve task %s: %w", taskID, err), nil
	}
	taskID = resolvedTaskID
	result, err := s.lifecycle.CancelCurrentAttempt(runID, taskID, time.Now())
	if err != nil {
		return fmt.Errorf("durably cancel task %s: %w", taskID, err), nil
	}
	if result.Disposition != tasklifecycle.Applied && result.Disposition != tasklifecycle.AlreadyApplied {
		return fmt.Errorf("cancel task %s returned unknown disposition %d", taskID, result.Disposition), nil
	}

	var durableErrs []error
	var followupErrs []error
	attempt, readErr := s.store.GetTaskInstance(result.AttemptID)
	if readErr != nil {
		followupErrs = append(followupErrs,
			fmt.Errorf("reload cancelled attempt %s: %w", result.AttemptID, readErr))
	} else if attempt.Status != models.TaskCancelled {
		followupErrs = append(followupErrs,
			fmt.Errorf("cancelled attempt %s has authoritative status %s", result.AttemptID, attempt.Status))
	} else {
		isMapParent, mapErr := s.cancelledAttemptOwnsMapChildren(*attempt)
		if mapErr != nil {
			durableErrs = append(durableErrs,
				fmt.Errorf("resolve mapped children for cancelled attempt %s: %w", result.AttemptID, mapErr))
		} else if isMapParent {
			cascadeDurableErr, cascadeFollowupErr := s.cancelMapChildrenLocked(
				runID, taskID, attempt.Attempt, pool,
			)
			if cascadeDurableErr != nil {
				durableErrs = append(durableErrs,
					fmt.Errorf("cancel mapped children for attempt %s: %w", result.AttemptID, cascadeDurableErr))
			}
			if cascadeFollowupErr != nil {
				followupErrs = append(followupErrs,
					fmt.Errorf("stop mapped children for attempt %s: %w", result.AttemptID, cascadeFollowupErr))
			}
		}
	}
	if pool != nil {
		if stopErr := pool.KillTask(result.AttemptID); stopErr != nil {
			followupErrs = append(followupErrs,
				fmt.Errorf("stop cancelled attempt %s: %w", result.AttemptID, stopErr))
		}
	}
	return errors.Join(durableErrs...), errors.Join(followupErrs...)
}

// A task cancellation terminalizes its run. Cancel all current peers before
// that transition so their executors do not continue on a cancelled run.
func (s *Scheduler) cancelRunPeersLocked(runID string, pool taskStopper) error {
	run, err := s.store.GetDagRun(runID)
	if err != nil {
		return err
	}
	tasks, err := s.store.GetLatestTaskAttemptStates(runID)
	if err != nil {
		return err
	}
	if dag, ok := s.GetDAG(run.DAGID); ok {
		tasks = currentGenerationTasks(dag, tasks)
	}
	var errs []error
	for _, task := range tasks {
		switch task.Status {
		case models.TaskPending, models.TaskQueued, models.TaskRunning, models.TaskWaiting, models.TaskUpForRetry, models.TaskCancelled:
			durableErr, followupErr := s.cancelPersistedAttemptLockedDetailed(task, pool)
			errs = append(errs, durableErr, followupErr)
		}
	}
	return errors.Join(errs...)
}

// cancelPersistedAttemptLockedDetailed is the DAG-independent cancellation
// path used by whole-run cancellation. The caller has already selected the
// exact latest persisted attempt, so no public-ID or DAG resolution is needed.
func (s *Scheduler) cancelPersistedAttemptLockedDetailed(attempt models.TaskInstance, pool taskStopper) (durableErr, followupErr error) {
	disposition, err := s.lifecycle.CancelAttempt(attempt.ID, time.Now())
	if err != nil {
		return fmt.Errorf("durably cancel exact attempt %s: %w", attempt.ID, err), nil
	}
	if disposition != tasklifecycle.Applied && disposition != tasklifecycle.AlreadyApplied {
		return fmt.Errorf("cancel exact attempt %s returned unknown disposition %d", attempt.ID, disposition), nil
	}
	persisted, err := s.store.GetTaskInstance(attempt.ID)
	if err != nil {
		followupErr = fmt.Errorf("reload cancelled exact attempt %s: %w", attempt.ID, err)
	} else if persisted.Status != models.TaskCancelled {
		followupErr = fmt.Errorf(
			"cancelled exact attempt %s has authoritative status %s", attempt.ID, persisted.Status,
		)
	}
	if pool != nil {
		if err := pool.KillTask(attempt.ID); err != nil {
			followupErr = errors.Join(followupErr,
				fmt.Errorf("stop cancelled exact attempt %s: %w", attempt.ID, err))
		}
	}
	return nil, followupErr
}

// KillDagRun cancels the latest current attempt of every logical task. It
// converges to a fixed point before terminalizing the run so map reconciliation
// cannot materialize a child after the cancellation enumeration has passed.
func (s *Scheduler) KillDagRun(runID string, pool taskStopper) error {
	var stops stopRequests
	unlock := s.lockRun(runID)
	err := s.killDagRunLocked(runID, &stops)
	unlock()
	return errors.Join(err, s.stopTasks(stops, pool))
}

func (s *Scheduler) killDagRunLocked(runID string, pool taskStopper) error {
	const maxCancellationPasses = 4096
	processed := make(map[string]struct{})
	var durableErrs []error
	var followupErrs []error
	for pass := 0; pass < maxCancellationPasses; pass++ {
		tasks, err := s.store.GetLatestTaskAttemptStates(runID)
		if err != nil {
			durableErrs = append(durableErrs, err)
			break
		}

		processedThisPass := false
		activeRemaining := false
		for _, ti := range tasks {
			switch ti.Status {
			case models.TaskPending, models.TaskQueued, models.TaskRunning, models.TaskWaiting, models.TaskUpForRetry:
				activeRemaining = true
			case models.TaskCancelled:
			default:
				continue
			}
			if _, seen := processed[ti.ID]; seen {
				continue
			}
			processed[ti.ID] = struct{}{}
			processedThisPass = true
			durableErr, followupErr := s.cancelPersistedAttemptLockedDetailed(ti, pool)
			if durableErr != nil {
				durableErrs = append(durableErrs, fmt.Errorf("cancel task %s: %w", ti.TaskID, durableErr))
			}
			if followupErr != nil {
				followupErrs = append(followupErrs, fmt.Errorf("finish cancelling task %s: %w", ti.TaskID, followupErr))
			}
		}

		if processedThisPass {
			// Re-read even after successful writes: another scheduler may have
			// materialized a child from an observation made before its parent
			// cancellation committed.
			continue
		}
		if len(durableErrs) != 0 {
			break
		}
		if activeRemaining {
			durableErrs = append(durableErrs,
				fmt.Errorf("dag run %s cancellation left an active processed attempt", runID))
			break
		}

		run, err := s.store.GetDagRun(runID)
		if err != nil {
			durableErrs = append(durableErrs, err)
			break
		}
		if run.Status == models.RunCancelled {
			return errors.Join(errors.Join(durableErrs...), errors.Join(followupErrs...))
		}
		applied, err := s.store.CompareAndSetDagRunStatusForTaskSnapshot(
			runID,
			run.Status,
			models.RunCancelled,
			time.Now().UTC(),
			tasks,
		)
		if err != nil {
			durableErrs = append(durableErrs,
				fmt.Errorf("progress cancelled dag run %s: %w", runID, err))
			break
		}
		if applied {
			return errors.Join(errors.Join(durableErrs...), errors.Join(followupErrs...))
		}
	}
	if len(durableErrs) == 0 {
		durableErrs = append(durableErrs, fmt.Errorf(
			"dag run %s cancellation did not converge after %d passes",
			runID,
			maxCancellationPasses,
		))
	}
	return errors.Join(errors.Join(durableErrs...), errors.Join(followupErrs...))
}

func (s *Scheduler) progressCancellationLocked(runID string, now time.Time) error {
	run, err := s.store.GetDagRun(runID)
	if err != nil {
		return err
	}
	s.mu.RLock()
	dag := s.dags[run.DAGID]
	s.mu.RUnlock()
	tasks, err := s.store.GetLatestTaskAttemptStates(runID)
	if err != nil {
		return err
	}
	return s.applyProgressionIntentLocked(
		run, dag, tasks, now, progressionCancellation,
	)
}
