package scheduler

import (
	"encoding/json"
	"fmt"
	"time"

	"github.com/alephmelo/nagare/internal/events"
	"github.com/alephmelo/nagare/internal/models"
	"github.com/alephmelo/nagare/internal/tasklifecycle"
)

func (s *Scheduler) startEventWait(run *models.DagRun, target models.TaskInstance, def *models.EventWaitDef, snapshot []models.TaskInstance, now time.Time) (tasklifecycle.Disposition, error) {
	correlation := def.CorrelationKey
	if def.CorrelationInput != "" {
		correlation, _ = inputString(inputObject(run.Inputs), def.CorrelationInput)
	}
	if err := events.ValidateSelector(def.Source, def.Kind, correlation); err != nil {
		result, storeErr := s.store.FinishPendingAttemptsForRunSnapshot(run.ID, []string{target.ID}, snapshot,
			models.TaskFailed, "event wait requires a valid correlation key", now)
		return progressionDisposition(result, storeErr)
	}
	result, err := s.store.StartEventWait(target, snapshot, events.Binding{
		Source: def.Source, Kind: def.Kind, CorrelationKey: correlation,
		ExpiresAt: now.Add(time.Duration(def.ExpiresAfterSeconds) * time.Second),
		OnTimeout: def.OnExpiry,
	}, now)
	if result == models.GuardedTaskSetupApplied {
		s.RequestProgress()
	}
	return progressionDisposition(result, err)
}

func progressionDisposition(result models.GuardedTaskPromotionResult, err error) (tasklifecycle.Disposition, error) {
	if err != nil {
		return 0, err
	}
	switch result {
	case models.GuardedTaskPromotionApplied:
		return tasklifecycle.Applied, nil
	case models.GuardedTaskPromotionAlreadyApplied:
		return tasklifecycle.AlreadyApplied, nil
	case models.GuardedTaskPromotionStale:
		return tasklifecycle.Stale, nil
	case models.GuardedTaskPromotionInvalid:
		return tasklifecycle.Invalid, nil
	default:
		return 0, fmt.Errorf("unknown scheduler progression result %d", result)
	}
}

func inputObject(raw json.RawMessage) map[string]json.RawMessage {
	if len(raw) == 0 {
		return nil
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		return nil
	}
	return fields
}

func inputString(fields map[string]json.RawMessage, key string) (string, bool) {
	var value *string
	if err := json.Unmarshal(fields[key], &value); err != nil || value == nil {
		return "", false
	}
	return *value, true
}

func childInputs(raw json.RawMessage, mapping map[string]string) (json.RawMessage, error) {
	if len(mapping) == 0 {
		return nil, nil
	}
	parent := inputObject(raw)
	selected := make(map[string]json.RawMessage, len(mapping))
	for name, from := range mapping {
		value, ok := parent[from]
		if !ok {
			return nil, fmt.Errorf("missing parent run input %q for child input %q", from, name)
		}
		selected[name] = value
	}
	return json.Marshal(selected)
}
