package models

import (
	"fmt"
	"strings"

	"github.com/alephmelo/nagare/internal/events"
)

// EventWaitDef declares an exact event match. The correlation key may be a
// literal or a string field from the run's immutable inputs.
type EventWaitDef struct {
	Source              string `yaml:"source" json:"source"`
	Kind                string `yaml:"kind" json:"kind"`
	CorrelationKey      string `yaml:"correlation_key,omitempty" json:"correlation_key,omitempty"`
	CorrelationInput    string `yaml:"correlation_input,omitempty" json:"correlation_input,omitempty"`
	ExpiresAfterSeconds int    `yaml:"expires_after_seconds,omitempty" json:"expires_after_seconds,omitempty"`
	OnExpiry            string `yaml:"on_expiry,omitempty" json:"on_expiry,omitempty"`
}

func (def *EventWaitDef) validate(task TaskDef) error {
	if def == nil {
		return fmt.Errorf("task %s: wait_for is required", task.ID)
	}
	correlation := def.CorrelationKey
	if def.CorrelationInput != "" {
		correlation = "run-input"
	}
	if err := events.ValidateSelector(def.Source, def.Kind, correlation); err != nil {
		return fmt.Errorf("task %s: %w", task.ID, err)
	}
	if (def.CorrelationKey == "") == (def.CorrelationInput == "") ||
		len(def.CorrelationInput) > 256 {
		return fmt.Errorf("task %s: wait_for requires exactly one correlation key or input", task.ID)
	}
	if def.ExpiresAfterSeconds <= 0 || def.ExpiresAfterSeconds > 365*24*3600 ||
		(def.OnExpiry != "" && def.OnExpiry != "failed" && def.OnExpiry != "skipped") {
		return fmt.Errorf("task %s: invalid event wait expiry", task.ID)
	}
	if task.Command != "" || task.Image != "" || task.Pool != "" ||
		task.TimeoutSeconds != 0 || task.Retries != 0 || task.StaticItem != nil {
		return fmt.Errorf("task %s: wait_event runs in the scheduler and does not take executor settings", task.ID)
	}
	return nil
}

// InputCondition compares a top-level string input to an exact value.
type InputCondition struct {
	Input  string  `yaml:"input" json:"input"`
	Equals *string `yaml:"equals" json:"equals"`
}

// WebhookEventDef maps the authenticated JSON object's string fields to a
// durable event. Event webhooks do not create a new run.
type WebhookEventDef struct {
	Source           string `yaml:"source" json:"source"`
	Kind             string `yaml:"kind" json:"kind"`
	CorrelationField string `yaml:"correlation_field" json:"correlation_field"`
	IdempotencyField string `yaml:"idempotency_field" json:"idempotency_field"`
}

func (def *WebhookEventDef) validate(dagID string) error {
	if err := events.ValidateSelector(def.Source, def.Kind, "webhook"); err != nil {
		return fmt.Errorf("DAG %s: %w", dagID, err)
	}
	if !validEventField(def.CorrelationField) || !validEventField(def.IdempotencyField) {
		return fmt.Errorf("DAG %s: event webhook requires source, kind, correlation_field, and idempotency_field", dagID)
	}
	return nil
}

func validEventField(value string) bool {
	return value != "" && strings.TrimSpace(value) == value && len(value) <= 128
}
