package scheduler

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/alephmelo/nagare/internal/mapid"
	"github.com/alephmelo/nagare/internal/models"
	"github.com/alephmelo/nagare/internal/tasklifecycle"
)

var (
	errMapSetupNotOwned      = errors.New("map setup is not scheduler-owned")
	errGuardedActionRejected = errors.New("guarded progression action rejected")
)

func (s *Scheduler) mapSetupCanResume(task models.TaskInstance) (bool, error) {
	setup, err := s.store.GetMapSetup(task.ID)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if task.Status == models.TaskRunning {
		return task.StartedAt != nil && task.StartedAt.Equal(setup.StartedAt), nil
	}
	return task.Status == models.TaskQueued, nil
}

func (s *Scheduler) reconcileMapParentLocked(parent models.TaskInstance, taskDef *models.TaskDef) error {
	setup, err := s.store.GetMapSetup(parent.ID)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	owned := parent.Status == models.TaskRunning
	for stale := 0; stale < 4; stale++ {
		run, err := s.store.GetDagRun(parent.RunID)
		if err != nil {
			return err
		}
		tasks, err := s.store.GetLatestTaskAttemptStates(parent.RunID)
		if err != nil {
			return err
		}
		current, ok := exactAttempt(tasks, parent.ID)
		if !ok || current.TaskID != parent.TaskID || current.Attempt != parent.Attempt {
			return fmt.Errorf("map parent %s is no longer the current exact attempt", parent.ID)
		}
		parent = current
		if parent.Status == models.TaskRunning {
			owned = true
			break
		}
		disposition, err := s.lifecycle.StartSetupGuarded(parent, run.Status, tasks, *setup)
		if err != nil {
			return fmt.Errorf("resume map setup %s: %w", parent.ID, err)
		}
		switch disposition {
		case tasklifecycle.Applied, tasklifecycle.AlreadyApplied:
			owned = true
			stale = 4
		case tasklifecycle.Stale:
			continue
		case tasklifecycle.Invalid:
			return fmt.Errorf(
				"%w: resume map setup %s was invalid",
				errGuardedActionRejected, parent.ID,
			)
		default:
			return fmt.Errorf("resume map setup %s returned unknown disposition %d", parent.ID, disposition)
		}
	}
	if !owned {
		return fmt.Errorf("resume map setup %s did not converge after stale snapshots", parent.ID)
	}
	return s.reconcileOwnedMapParentLocked(parent, taskDef, *setup)
}

func (s *Scheduler) reconcileOwnedMapParentLocked(
	parent models.TaskInstance,
	taskDef *models.TaskDef,
	setup models.MapSetup,
) error {
	var err error
	parent, err = s.reloadOwnedMapSetup(parent.ID, setup)
	if errors.Is(err, errMapSetupNotOwned) {
		return nil
	}
	if err != nil {
		return s.failMapParentLocked(parent, taskDef, err)
	}
	items, err := s.decodeMapItems(setup.UpstreamOutput)
	if err != nil {
		return s.failMapParentLocked(parent, taskDef, err)
	}
	if err := s.validateBoundUpstream(parent.RunID, taskDef, setup); err != nil {
		return s.failMapParentLocked(parent, taskDef, err)
	}
	if err := s.reconcileMapChildrenLocked(parent, items); err != nil {
		if errors.Is(err, errGuardedActionRejected) {
			return err
		}
		return s.failMapParentLocked(parent, taskDef, err)
	}

	if len(items) == 0 {
		disposition, err := s.lifecycle.Complete(tasklifecycle.Completion{
			AttemptID: parent.ID, Succeeded: true, CompletedAt: time.Now().UTC(),
		})
		if err != nil {
			return err
		}
		if disposition == tasklifecycle.Applied {
			s.closeMapStream(parent.ID)
		}
	}
	return nil
}

func (s *Scheduler) mapSetupForPromotionLocked(
	parent models.TaskInstance,
	taskDef *models.TaskDef,
	observedTasks []models.TaskInstance,
	now time.Time,
) (models.MapSetup, error) {
	var upstream models.TaskInstance
	found := false
	for _, attempt := range observedTasks {
		if attempt.TaskID != taskDef.MapOver {
			continue
		}
		if !found || attempt.Attempt > upstream.Attempt ||
			(attempt.Attempt == upstream.Attempt && attempt.ID < upstream.ID) {
			upstream = attempt
			found = true
		}
	}
	if !found {
		return models.MapSetup{}, fmt.Errorf("map source %s has no current attempt", taskDef.MapOver)
	}
	if upstream.Status != models.TaskSuccess {
		return models.MapSetup{}, fmt.Errorf("map source %s is %s, not success", upstream.ID, upstream.Status)
	}

	persistedSource, err := s.store.GetTaskInstance(upstream.ID)
	if err != nil {
		return models.MapSetup{}, fmt.Errorf("load map source %s: %w", upstream.ID, err)
	}

	setup := models.MapSetup{
		ParentAttemptID:   parent.ID,
		UpstreamAttemptID: upstream.ID,
		UpstreamOutput:    persistedSource.Output,
		StartedAt:         now.UTC(),
	}
	persisted, err := s.store.GetMapSetup(parent.ID)
	if errors.Is(err, sql.ErrNoRows) {
		return setup, nil
	}
	if err != nil {
		return models.MapSetup{}, fmt.Errorf("load map setup %s: %w", parent.ID, err)
	}
	if persisted.ParentAttemptID != setup.ParentAttemptID ||
		persisted.UpstreamAttemptID != setup.UpstreamAttemptID ||
		persisted.UpstreamOutput != setup.UpstreamOutput {
		return models.MapSetup{}, fmt.Errorf(
			"map setup %s conflicts with the evaluator-observed upstream attempt",
			parent.ID,
		)
	}
	return *persisted, nil
}

func (s *Scheduler) reloadOwnedMapSetup(parentID string, setup models.MapSetup) (models.TaskInstance, error) {
	parent, err := s.store.GetTaskInstance(parentID)
	if err != nil {
		return models.TaskInstance{}, err
	}
	if parent.Status != models.TaskRunning {
		return *parent, fmt.Errorf("map parent %s is %s after setup claim", parent.ID, parent.Status)
	}
	if parent.StartedAt == nil || !parent.StartedAt.Equal(setup.StartedAt) {
		return *parent, fmt.Errorf("%w: map parent %s has a different ownership watermark", errMapSetupNotOwned, parent.ID)
	}
	return *parent, nil
}

func (s *Scheduler) decodeMapItems(output string) ([]string, error) {
	var items []string
	if err := json.Unmarshal([]byte(output), &items); err != nil {
		return nil, fmt.Errorf("failed to parse map_over JSON array: %w", err)
	}
	if items == nil {
		return nil, errors.New("map_over output must be a JSON array")
	}
	if len(items) > s.maxMapItems {
		return nil, fmt.Errorf("map_over produced %d items and exceeds the limit of %d", len(items), s.maxMapItems)
	}
	return items, nil
}

func (s *Scheduler) validateBoundUpstream(runID string, taskDef *models.TaskDef, setup models.MapSetup) error {
	upstream, err := s.store.GetTaskInstance(setup.UpstreamAttemptID)
	if err != nil {
		return fmt.Errorf("reload bound map source %s: %w", setup.UpstreamAttemptID, err)
	}
	if upstream.RunID != runID || upstream.TaskID != taskDef.MapOver {
		return fmt.Errorf("map setup source %s does not belong to %s/%s", upstream.ID, runID, taskDef.MapOver)
	}
	if upstream.Status != models.TaskSuccess {
		return fmt.Errorf("bound map source %s changed to %s", upstream.ID, upstream.Status)
	}
	if upstream.Output != setup.UpstreamOutput {
		return fmt.Errorf("bound map source %s output changed after setup", upstream.ID)
	}
	return nil
}

func expectedMapChildren(parent models.TaskInstance, items []string) map[string]string {
	expected := make(map[string]string, len(items))
	for index, item := range items {
		publicID := fmt.Sprintf("%s[%d]", parent.TaskID, index)
		expected[mapid.WithGeneration(publicID, parent.Attempt)] = item
	}
	return expected
}

func (s *Scheduler) reconcileMapChildrenLocked(parent models.TaskInstance, items []string) error {
	expected := expectedMapChildren(parent, items)
	now := time.Now().UTC()
	children := make([]models.TaskInstance, 0, len(items))
	for index, item := range items {
		taskID := mapid.WithGeneration(fmt.Sprintf("%s[%d]", parent.TaskID, index), parent.Attempt)
		children = append(children, models.TaskInstance{
			ID:    mapChildAttemptID(parent.RunID, taskID, 1),
			RunID: parent.RunID, TaskID: taskID, ItemValue: &item, Attempt: 1,
			CreatedAt: now,
		})
	}
	for misses := 0; misses < 8; misses++ {
		tasks, err := s.store.GetLatestTaskAttemptStates(parent.RunID)
		if err != nil {
			return err
		}
		if err := validateMapChildren(parent, expected, tasks); err != nil {
			return err
		}
		result, err := s.store.EnsureAndPromoteMapChildren(parent, tasks, children, now)
		if err != nil {
			return err
		}
		switch result {
		case models.GuardedTaskPromotionApplied, models.GuardedTaskPromotionAlreadyApplied:
			return nil
		case models.GuardedTaskPromotionStale:
			continue
		default:
			return fmt.Errorf("%w: map parent %s no longer owns child materialization", errGuardedActionRejected, parent.ID)
		}
	}
	return fmt.Errorf("%w: map parent %s snapshot did not converge", errGuardedActionRejected, parent.ID)
}

func validateMapChildren(parent models.TaskInstance, expected map[string]string, tasks []models.TaskInstance) error {
	for _, task := range tasks {
		if !belongsToMapGeneration(task.TaskID, parent.TaskID, parent.Attempt) {
			continue
		}
		item, ok := expected[task.TaskID]
		if !ok {
			return fmt.Errorf("unexpected map child %s for parent %s generation %d", task.TaskID, parent.ID, parent.Attempt)
		}
		if task.ItemValue == nil || *task.ItemValue != item {
			return fmt.Errorf("map child %s has conflicting item value", task.TaskID)
		}
		if task.ID != mapChildAttemptID(parent.RunID, task.TaskID, task.Attempt) {
			return fmt.Errorf("map child %s has conflicting attempt identity %s", task.TaskID, task.ID)
		}
	}
	return nil
}

func mapChildAttemptID(runID, taskID string, attempt int) string {
	if attempt <= 1 {
		return runID + "_" + taskID
	}
	return fmt.Sprintf("%s_%s_%d", runID, taskID, attempt)
}

func (s *Scheduler) failMapParentLocked(parent models.TaskInstance, taskDef *models.TaskDef, setupErr error) error {
	cancelErr, stopErr := s.cancelMapChildrenLocked(parent.RunID, parent.TaskID, parent.Attempt, nil)
	_, completeErr := s.lifecycle.Complete(tasklifecycle.Completion{
		AttemptID:   parent.ID,
		Output:      setupErr.Error(),
		Retries:     taskDef.Retries,
		CompletedAt: time.Now().UTC(),
	})
	return errors.Join(setupErr, cancelErr, stopErr, completeErr)
}

// cancelMapChildrenLocked durably cancels every latest child in one exact map
// generation, then requests an exact local stop. Callers must hold the run lock.
func (s *Scheduler) cancelMapChildrenLocked(runID, parentID string, generation int, pool taskStopper) (durableErr, followupErr error) {
	tasks, err := s.store.GetLatestTaskAttemptStates(runID)
	if err != nil {
		return err, nil
	}
	var durableErrs []error
	var followupErrs []error
	for _, task := range tasks {
		if !belongsToMapGeneration(task.TaskID, parentID, generation) {
			continue
		}
		switch task.Status {
		case models.TaskPending, models.TaskQueued, models.TaskRunning, models.TaskWaiting, models.TaskUpForRetry, models.TaskCancelled:
			disposition, err := s.lifecycle.CancelAttempt(task.ID, time.Now().UTC())
			if err != nil {
				durableErrs = append(durableErrs, fmt.Errorf("cancel mapped instance %s: %w", task.ID, err))
				continue
			}
			if disposition != tasklifecycle.Applied && disposition != tasklifecycle.AlreadyApplied {
				durableErrs = append(durableErrs,
					fmt.Errorf("cancel mapped instance %s returned unknown disposition %d", task.ID, disposition))
				continue
			}
			if pool == nil {
				s.noteExecutorStop(task.ID)
			} else {
				if err := pool.KillTask(task.ID); err != nil {
					followupErrs = append(followupErrs, fmt.Errorf("stop mapped instance %s: %w", task.ID, err))
				}
			}
		}
	}
	return errors.Join(durableErrs...), errors.Join(followupErrs...)
}

func (s *Scheduler) aggregateMapParentsLocked(dag *models.DAGDef, tasks []models.TaskInstance) (bool, error) {
	changed := false
	for _, parent := range tasks {
		taskDef := dag.FindTask(parent.TaskID)
		if taskDef == nil || taskDef.Type != "map" || taskDef.ID != parent.TaskID || parent.Status != models.TaskRunning {
			continue
		}
		setup, err := s.store.GetMapSetup(parent.ID)
		if errors.Is(err, sql.ErrNoRows) {
			continue
		}
		if err != nil {
			return changed, err
		}
		if parent.StartedAt == nil || !parent.StartedAt.Equal(setup.StartedAt) {
			continue
		}
		items, err := s.decodeMapItems(setup.UpstreamOutput)
		if err != nil {
			return changed, s.failMapParentLocked(parent, taskDef, err)
		}
		expected := expectedMapChildren(parent, items)
		children := make(map[string]models.TaskInstance, len(expected))
		for _, task := range tasks {
			if !belongsToMapGeneration(task.TaskID, parent.TaskID, parent.Attempt) {
				continue
			}
			if _, ok := expected[task.TaskID]; !ok {
				return changed, s.failMapParentLocked(parent, taskDef, fmt.Errorf("unexpected map child %s", task.TaskID))
			}
			children[task.TaskID] = task
		}
		if len(children) != len(expected) {
			continue
		}

		allSuccess := true
		anyFailed := false
		for taskID, item := range expected {
			child := children[taskID]
			if child.ItemValue == nil || *child.ItemValue != item {
				return changed, s.failMapParentLocked(parent, taskDef, fmt.Errorf("map child %s has conflicting item value", taskID))
			}
			if child.ID != mapChildAttemptID(parent.RunID, child.TaskID, child.Attempt) {
				return changed, s.failMapParentLocked(parent, taskDef, fmt.Errorf("map child %s has conflicting attempt identity %s", taskID, child.ID))
			}
			switch child.Status {
			case models.TaskSuccess:
			case models.TaskFailed, models.TaskCancelled:
				anyFailed = true
			default:
				allSuccess = false
			}
		}
		if !anyFailed && !allSuccess {
			continue
		}
		if anyFailed {
			durableErr, followupErr := s.cancelMapChildrenLocked(parent.RunID, parent.TaskID, parent.Attempt, nil)
			if err := errors.Join(durableErr, followupErr); err != nil {
				return changed, fmt.Errorf("cancel active siblings for failed map parent %s: %w", parent.ID, err)
			}
		}
		disposition, err := s.lifecycle.Complete(tasklifecycle.Completion{
			AttemptID:   parent.ID,
			Succeeded:   allSuccess && !anyFailed,
			Output:      mapCompletionOutput(anyFailed),
			Retries:     taskDef.Retries,
			CompletedAt: time.Now().UTC(),
		})
		if err != nil {
			return changed, err
		}
		if disposition == tasklifecycle.Applied {
			changed = true
			s.closeMapStream(parent.ID)
		}
	}
	return changed, nil
}

func mapCompletionOutput(failed bool) string {
	if failed {
		return "one or more mapped children failed or were cancelled"
	}
	return ""
}

func (s *Scheduler) closeMapStream(attemptID string) {
	if s.broker != nil {
		s.broker.Close(attemptID)
		s.broker.Cleanup(attemptID)
	}
}

func currentGenerationTasks(dag *models.DAGDef, tasks []models.TaskInstance) []models.TaskInstance {
	parentGenerations := make(map[string]int)
	for _, task := range tasks {
		taskDef := dag.FindTask(task.TaskID)
		if taskDef != nil && taskDef.Type == "map" && taskDef.ID == task.TaskID {
			parentGenerations[task.TaskID] = task.Attempt
		}
	}
	current := make([]models.TaskInstance, 0, len(tasks))
	for _, task := range tasks {
		if dag.FindTask(task.TaskID) != nil {
			current = append(current, task)
			continue
		}
		publicID := PublicTaskID(task.TaskID)
		parentID, isChild := mapid.SplitChild(publicID)
		taskDef := dag.FindTask(parentID)
		if !isChild || taskDef == nil || taskDef.Type != "map" {
			current = append(current, task)
			continue
		}
		generation, ok := parentGenerations[parentID]
		if ok && belongsToMapGeneration(task.TaskID, parentID, generation) {
			current = append(current, task)
		}
	}
	return current
}

func taskDefinitionForStoredID(dag *models.DAGDef, taskID string) *models.TaskDef {
	if taskDef := dag.FindTask(taskID); taskDef != nil {
		return taskDef
	}
	publicID := PublicTaskID(taskID)
	parentID, ok := mapid.SplitChild(publicID)
	if !ok {
		return nil
	}
	taskDef := dag.FindTask(parentID)
	if taskDef == nil || taskDef.Type != "map" {
		return nil
	}
	return taskDef
}
