package cluster

import (
	"errors"
	"slices"
	"sync"
	"time"

	"github.com/alephmelo/nagare/internal/models"
	"github.com/alephmelo/nagare/internal/tasklifecycle"
	"github.com/alephmelo/nagare/internal/worker"
)

var (
	errAttemptOwnership  = errors.New("task attempt is not owned by worker")
	errWorkerUnavailable = errors.New("worker unavailable for assignment")
)

type remoteAssignment struct {
	workerID string
	retries  int
	mu       sync.Mutex // Orders log forwarding with completion and expiry.

	// Written while holding both mu and Coordinator.mu. Either lock suffices
	// for reads, including pruning the completed-result replay window.
	releasedAt time.Time
	expired    bool // Coordinator.mu protects expiry across worker re-registration.
}

type remoteCompletion struct {
	disposition tasklifecycle.Disposition
}

func (c *Coordinator) claimRemote(workerID, poolName string, ti models.TaskInstance, assignment *worker.TaskAssignment, claimedAt time.Time) (tasklifecycle.Disposition, error) {
	c.mu.Lock()
	registered := c.workers[workerID]
	if registered == nil || registered.Status != "online" || registered.ActiveTasks >= registered.MaxTasks || !slices.Contains(registered.Pools, poolName) {
		c.mu.Unlock()
		return tasklifecycle.Stale, errWorkerUnavailable
	}
	registered.ActiveTasks++
	generation := registered.generation
	c.mu.Unlock()

	disposition, err := c.lifecycle.Claim(ti.ID, claimedAt)
	c.mu.Lock()
	if err != nil || disposition != tasklifecycle.Applied {
		registered.ActiveTasks--
		c.mu.Unlock()
		return disposition, err
	}
	expired := registered.Status != "online" || registered.generation != generation
	c.assignments[ti.ID] = &remoteAssignment{workerID: workerID, retries: assignment.Retries, expired: expired}
	c.mu.Unlock()
	if expired {
		// Expiry can race the database claim. Settle the attempt rather than
		// handing an assignment to an offline worker.
		if err := c.failExpiredAssignment(ti.ID, workerID, time.Now()); err != nil {
			return tasklifecycle.Stale, err
		}
		return tasklifecycle.Stale, errWorkerUnavailable
	}
	return disposition, nil
}

func (c *Coordinator) expireRemoteAssignment(attemptID, workerID string) {
	c.mu.Lock()
	if assignment := c.assignments[attemptID]; assignment != nil && assignment.workerID == workerID {
		assignment.expired = true
	}
	c.mu.Unlock()
}

func (c *Coordinator) findRemoteAssignment(attemptID, workerID string) (*remoteAssignment, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	ownership := c.assignments[attemptID]
	if ownership == nil || workerID == "" || ownership.workerID != workerID {
		return nil, errAttemptOwnership
	}
	return ownership, nil
}

func (c *Coordinator) completeRemote(result TaskResult, completedAt time.Time) (remoteCompletion, error) {
	return c.finishRemote(result, completedAt, true)
}

func (c *Coordinator) finishRemote(result TaskResult, completedAt time.Time, preserveCancelledOutput bool) (remoteCompletion, error) {
	ownership, err := c.findRemoteAssignment(result.TaskInstanceID, result.WorkerID)
	if err != nil {
		return remoteCompletion{}, err
	}
	ownership.mu.Lock()
	defer ownership.mu.Unlock()
	if !ownership.releasedAt.IsZero() {
		return remoteCompletion{disposition: tasklifecycle.AlreadyApplied}, nil
	}

	var disposition tasklifecycle.Disposition
	if result.Status == "cancelled" {
		disposition, err = c.lifecycle.CancelAttempt(result.TaskInstanceID, completedAt)
	} else {
		disposition, err = c.lifecycle.Complete(tasklifecycle.Completion{
			AttemptID: result.TaskInstanceID, Succeeded: result.Status == "success",
			Output: worker.LimitTaskOutput(result.Output), TimedOut: result.TimedOut,
			Retries: ownership.retries, CompletedAt: completedAt,
		})
	}
	if err == nil && preserveCancelledOutput && (result.Status == "cancelled" || disposition == tasklifecycle.AlreadyApplied) {
		err = worker.SaveCancelledOutput(c.store, result.TaskInstanceID, result.Output)
	}
	if err != nil && !finishedAssignmentError(err) {
		return remoteCompletion{}, err
	}

	c.mu.Lock()
	if registered := c.workers[ownership.workerID]; registered != nil && registered.ActiveTasks > 0 {
		registered.ActiveTasks--
	}
	ownership.releasedAt = completedAt
	c.mu.Unlock()
	if c.broker != nil {
		c.broker.Close(result.TaskInstanceID)
		c.broker.Cleanup(result.TaskInstanceID)
	}
	return remoteCompletion{disposition: disposition}, err
}

func finishedAssignmentError(err error) bool {
	var conflict *tasklifecycle.ConflictError
	var invalid *tasklifecycle.InvalidTransitionError
	var missing *tasklifecycle.MissingAttemptError
	return errors.As(err, &conflict) || errors.As(err, &invalid) || errors.As(err, &missing)
}

func (c *Coordinator) failExpiredAssignment(attemptID, workerID string, completedAt time.Time) error {
	_, err := c.finishRemote(TaskResult{
		TaskInstanceID: attemptID,
		WorkerID:       workerID,
		Status:         "failed",
		Output:         "Remote worker assignment expired",
	}, completedAt, false)
	return err
}
