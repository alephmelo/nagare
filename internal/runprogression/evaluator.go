// Package runprogression contains the run-level dependency and terminal-state
// policy. It is deliberately pure: callers load snapshots and apply the plan.
package runprogression

import (
	"sort"

	"github.com/alephmelo/nagare/internal/models"
)

type TaskDefinition struct {
	ID        string
	DependsOn []string
	Skip      bool // Condition evaluated against immutable inputs.
}

type AttemptSnapshot struct {
	ID      string
	TaskID  string
	Attempt int
	Status  models.TaskStatus
}

type Input struct {
	RunStatus models.RunStatus
	// AllowCancelledReopen is reserved for an explicit manual retry. It only
	// takes effect when Attempts proves that a durable current retry successor
	// exists; ordinary and automatic reconciliation must leave it false. When
	// definitions are unavailable, this authorization applies to every
	// non-running terminal status because no authoritative task state exists
	// from which to derive a more specific transition.
	AllowCancelledReopen bool
	// AllowChainRootPromotion is reserved for run initialization and its
	// recovery. It lets Evaluate queue pending roots that feed dependency
	// chains after every static attempt has been durably materialized.
	// Ordinary reconciliation must leave it false.
	AllowChainRootPromotion bool
	Definitions             []TaskDefinition
	Attempts                []AttemptSnapshot
}

type Plan struct {
	PromoteAttemptIDs []string
	SkipAttemptIDs    []string
	DesiredRunStatus  *models.RunStatus
}

// Evaluate returns a canonical, replay-safe progression plan.
func Evaluate(input Input) Plan {
	definitions := make(map[string]TaskDefinition, len(input.Definitions))
	for _, definition := range input.Definitions {
		definitions[definition.ID] = definition
	}

	plan := Plan{}
	if len(definitions) == 0 {
		plan.DesiredRunStatus = deriveDefinitionlessRunStatus(
			input.RunStatus,
			input.AllowCancelledReopen,
			latestAttempts(input.Attempts, nil),
		)
		return plan
	}

	latest := latestAttempts(input.Attempts, definitions)
	desiredRunStatus, terminal := deriveRunStatus(
		input.RunStatus,
		input.AllowCancelledReopen,
		definitions,
		latest,
	)
	plan.DesiredRunStatus = desiredRunStatus
	if terminal {
		return plan
	}

	requiredPredecessors := make(map[string]struct{})
	for _, definition := range definitions {
		for _, predecessorID := range definition.DependsOn {
			requiredPredecessors[predecessorID] = struct{}{}
		}
	}

	promotions := make(map[string]struct{})
	for taskID, definition := range definitions {
		attempt, exists := latest[taskID]
		if !exists || attempt.Status != models.TaskPending {
			continue
		}
		// Chain roots are normally outside ordinary dependency progression.
		// Initialization opts in only after all static attempts are durable,
		// preventing a blocked downstream check from also reporting its pending
		// prerequisite as newly runnable. Independent roots remain valid
		// ordinary progression candidates.
		if len(definition.DependsOn) == 0 {
			if _, initializesChain := requiredPredecessors[taskID]; initializesChain &&
				!input.AllowChainRootPromotion {
				continue
			}
		}
		ready, blocked := dependencyReadiness(definition.DependsOn, latest)
		switch {
		case blocked || (ready && definition.Skip):
			plan.SkipAttemptIDs = append(plan.SkipAttemptIDs, attempt.ID)
		case ready:
			promotions[attempt.ID] = struct{}{}
		}
	}

	for attemptID := range promotions {
		plan.PromoteAttemptIDs = append(plan.PromoteAttemptIDs, attemptID)
	}
	sort.Strings(plan.PromoteAttemptIDs)
	sort.Strings(plan.SkipAttemptIDs)
	return plan
}

func dependencyReadiness(dependencies []string, latest map[string]AttemptSnapshot) (ready, skipped bool) {
	ready = true
	for _, id := range dependencies {
		switch latest[id].Status {
		case models.TaskSkipped:
			return false, true
		case models.TaskSuccess:
		default:
			ready = false
		}
	}
	return ready, false
}

func latestAttempts(
	attempts []AttemptSnapshot,
	authoritativeDefinitions map[string]TaskDefinition,
) map[string]AttemptSnapshot {
	latest := make(map[string]AttemptSnapshot, len(attempts))
	for _, attempt := range attempts {
		if authoritativeDefinitions != nil {
			if _, authoritative := authoritativeDefinitions[attempt.TaskID]; !authoritative {
				continue
			}
		}
		current, exists := latest[attempt.TaskID]
		if !exists || attempt.Attempt > current.Attempt ||
			(attempt.Attempt == current.Attempt && attempt.ID < current.ID) {
			latest[attempt.TaskID] = attempt
		}
	}
	return latest
}

func deriveDefinitionlessRunStatus(
	current models.RunStatus,
	allowManualReopen bool,
	latest map[string]AttemptSnapshot,
) *models.RunStatus {
	if current == models.RunRunning ||
		!allowManualReopen ||
		!hasDurableRetrySuccessor(latest) {
		return nil
	}

	running := models.RunRunning
	return &running
}

func deriveRunStatus(
	current models.RunStatus,
	allowCancelledReopen bool,
	definitions map[string]TaskDefinition,
	latest map[string]AttemptSnapshot,
) (*models.RunStatus, bool) {
	if current == models.RunCancelled &&
		(!allowCancelledReopen || !hasDurableRetrySuccessor(latest)) {
		return nil, true
	}

	allSuccess := true
	anyFailed := false
	anyCancelled := false
	for taskID := range definitions {
		attempt, exists := latest[taskID]
		if !exists {
			allSuccess = false
			continue
		}
		switch attempt.Status {
		case models.TaskSuccess, models.TaskSkipped:
		case models.TaskFailed:
			allSuccess = false
			anyFailed = true
		case models.TaskCancelled:
			allSuccess = false
			anyCancelled = true
		default:
			allSuccess = false
		}
	}

	var desired models.RunStatus
	switch {
	case anyCancelled:
		desired = models.RunCancelled
	case anyFailed:
		desired = models.RunFailed
	case allSuccess:
		desired = models.RunSuccess
	case current != models.RunRunning:
		desired = models.RunRunning
	default:
		return nil, false
	}

	terminal := desired != models.RunRunning
	if desired == current {
		return nil, terminal
	}
	return &desired, terminal
}

func hasDurableRetrySuccessor(latest map[string]AttemptSnapshot) bool {
	for _, attempt := range latest {
		if attempt.Attempt <= 1 {
			continue
		}
		switch attempt.Status {
		case models.TaskPending, models.TaskQueued, models.TaskRunning, models.TaskWaiting:
			return true
		}
	}
	return false
}
