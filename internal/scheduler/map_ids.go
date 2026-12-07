package scheduler

import (
	"database/sql"
	"errors"
	"fmt"
	"strings"

	"github.com/alephmelo/nagare/internal/mapid"
	"github.com/alephmelo/nagare/internal/models"
)

// PublicTaskID removes scheduler-only map-generation storage metadata.
func PublicTaskID(taskID string) string { return mapid.Public(taskID) }

func belongsToMapGeneration(taskID, parentID string, generation int) bool {
	publicID := PublicTaskID(taskID)
	childParent, ok := mapid.SplitChild(publicID)
	return ok && childParent == parentID && taskID == mapid.WithGeneration(publicID, generation)
}

// ResolveTaskID maps a public map-child identity to the current parent
// generation without interpreting bracketed or @g-suffixed ordinary IDs.
func (s *Scheduler) ResolveTaskID(runID, taskID string) (string, error) {
	publicID := PublicTaskID(taskID)
	parentID, isChild := mapid.SplitChild(publicID)
	if !isChild {
		return taskID, nil
	}

	run, err := s.store.GetDagRun(runID)
	if err != nil {
		return "", err
	}
	s.mu.RLock()
	dag := s.dags[run.DAGID]
	s.mu.RUnlock()
	if dag == nil {
		return "", fmt.Errorf("DAG %s not found for run %s", run.DAGID, runID)
	}

	// An exact DAG task definition always wins over scheduler interpretation.
	if dag.FindTask(publicID) != nil {
		return taskID, nil
	}
	parentDef := dag.FindTask(parentID)
	if parentDef == nil || parentDef.Type != "map" {
		return taskID, nil
	}

	parents, err := s.store.GetTaskAttempts(runID, parentID)
	if err != nil {
		return "", err
	}
	if len(parents) == 0 {
		return "", fmt.Errorf("map parent %s not found in run %s", parentID, runID)
	}
	return mapid.WithGeneration(publicID, parents[len(parents)-1].Attempt), nil
}

// ProjectTaskInstance returns a copy with scheduler-only storage identities
// translated back to their stable public forms.
func ProjectTaskInstance(task models.TaskInstance) models.TaskInstance {
	publicID := PublicTaskID(task.TaskID)
	if publicID == task.TaskID {
		return task
	}
	storagePrefix := task.RunID + "_" + task.TaskID
	if strings.HasPrefix(task.ID, storagePrefix) {
		task.ID = task.RunID + "_" + publicID + strings.TrimPrefix(task.ID, storagePrefix)
	}
	task.TaskID = publicID
	return task
}

// ResolveTaskInstanceID maps a projected current-attempt identity back to its
// persisted identity. Raw storage IDs remain accepted for compatibility.
func (s *Scheduler) ResolveTaskInstanceID(runID, instanceID string) (string, error) {
	tasks, err := s.store.GetAllTaskAttemptsByRun(runID)
	if err != nil {
		return "", err
	}
	var historical []models.TaskInstance
	for _, task := range tasks {
		if ProjectTaskInstance(task).ID != instanceID {
			continue
		}
		historical = append(historical, task)
		publicID := PublicTaskID(task.TaskID)
		resolvedID, resolveErr := s.ResolveTaskID(runID, publicID)
		if resolveErr != nil || resolvedID != task.TaskID {
			continue
		}
		// Current-generation projections win over colliding obsolete raw IDs.
		return task.ID, nil
	}
	if len(historical) == 1 {
		return historical[0].ID, nil
	}
	if len(historical) > 1 {
		return "", fmt.Errorf("projected task instance ID %q is ambiguous in run %s", instanceID, runID)
	}
	if task, err := s.store.GetTaskInstance(instanceID); err == nil {
		if task.RunID != runID {
			return "", sql.ErrNoRows
		}
		return instanceID, nil
	} else if !errors.Is(err, sql.ErrNoRows) {
		return "", err
	}
	return "", sql.ErrNoRows
}
