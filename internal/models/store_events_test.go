package models

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/alephmelo/nagare/internal/events"
)

func TestDurableEventsResumeExactWaitsAcrossRestartAndReplay(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "workflow.db")
	store := openEventStore(t, path)
	defer func() { _ = store.Close() }()

	now := time.Date(2026, 9, 15, 11, 0, 0, 0, time.UTC)
	event := events.Event{
		Source: "ci", Kind: "build.finished", CorrelationKey: "release/42",
		IdempotencyKey: "delivery-1", Payload: json.RawMessage(`{"revision":"abc","passed":true}`),
	}
	first, created, err := store.IngestEvent(ctx, event, now)
	if err != nil || !created || first.ID == 0 {
		t.Fatalf("ingest before wait = %+v, created %v, %v", first, created, err)
	}

	binding := events.Binding{
		Source: event.Source, Kind: event.Kind, CorrelationKey: event.CorrelationKey,
		ExpiresAt: now.Add(30 * time.Minute),
	}
	firstAttempt := startEventWait(t, store, "workflow-1", binding, now.Add(time.Minute))
	secondAttempt := startEventWait(t, store, "workflow-2", binding, now.Add(2*time.Minute))
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store = openEventStore(t, path)

	reconcileEvents(t, store, now.Add(3*time.Minute), 1)
	assertEventWait(t, store, firstAttempt, TaskSuccess, &first.ID)
	assertEventWait(t, store, secondAttempt, TaskWaiting, nil)

	event.Payload = json.RawMessage(`{ "passed": true, "revision": "abc" }`)
	replay, created, err := store.IngestEvent(ctx, event, now.Add(4*time.Minute))
	if err != nil || created || replay.ID != first.ID || !replay.ObservedAt.Equal(first.ObservedAt) {
		t.Fatalf("replayed receipt = %+v, created %v, %v", replay, created, err)
	}
	reconcileEvents(t, store, now.Add(4*time.Minute), 0)
	event.Payload = json.RawMessage(`{"revision":"abc","passed":false}`)
	if _, _, err := store.IngestEvent(ctx, event, now.Add(5*time.Minute)); !errors.Is(err, events.ErrConflict) {
		t.Fatalf("conflicting replay = %v", err)
	}
	event.IdempotencyKey = "delivery-2"
	second, created, err := store.IngestEvent(ctx, event, now.Add(6*time.Minute))
	if err != nil || !created || second.ID == first.ID {
		t.Fatalf("ingest after wait = %+v, created %v, %v", second, created, err)
	}
	reconcileEvents(t, store, now.Add(6*time.Minute), 1)
	assertEventWait(t, store, secondAttempt, TaskSuccess, &second.ID)
}

func TestDurableEventWaitDeadlineDistinguishesOnTimeAndLateReceipts(t *testing.T) {
	store := openEventStore(t, filepath.Join(t.TempDir(), "workflow.db"))
	defer store.Close()
	now := time.Date(2026, 9, 15, 11, 0, 0, 0, time.UTC)
	deadline := now.Add(time.Minute)
	binding := events.Binding{
		Source: "ci", Kind: "build.finished", CorrelationKey: "late-release",
		ExpiresAt: deadline, OnTimeout: events.TimeoutSkipped,
	}
	late := startEventWait(t, store, "workflow-late", binding, now)
	binding.CorrelationKey = "on-time-release"
	onTime := startEventWait(t, store, "workflow-on-time", binding, now)

	input := events.Event{
		Source: "ci", Kind: "build.finished", CorrelationKey: binding.CorrelationKey,
		IdempotencyKey: "on-time",
	}
	onTimeEvent, _, err := store.IngestEvent(t.Context(), input, deadline)
	if err != nil {
		t.Fatal(err)
	}
	input.CorrelationKey, input.IdempotencyKey = "late-release", "late"
	if _, _, err := store.IngestEvent(t.Context(), input, deadline.Add(time.Nanosecond)); err != nil {
		t.Fatal(err)
	}
	reconcileEvents(t, store, deadline.Add(time.Minute), 2)
	assertEventWait(t, store, onTime, TaskSuccess, &onTimeEvent.ID)
	assertEventWait(t, store, late, TaskSkipped, nil)
	reconcileEvents(t, store, deadline.Add(2*time.Minute), 0)
}

func TestCancellingEventWaitLeavesEventAvailableForAnActiveRun(t *testing.T) {
	store := openEventStore(t, filepath.Join(t.TempDir(), "workflow.db"))
	defer store.Close()
	now := time.Date(2026, 9, 15, 11, 0, 0, 0, time.UTC)
	binding := events.Binding{
		Source: "ci", Kind: "build.finished", CorrelationKey: "release/42",
		ExpiresAt: now.Add(time.Hour),
	}
	cancelled := startEventWait(t, store, "cancelled-workflow", binding, now)
	result, err := store.CancelCurrentTaskAttempt(cancelled.RunID, cancelled.TaskID, now.Add(time.Minute))
	if err != nil || !result.Applied {
		t.Fatalf("cancel wait = %+v, %v", result, err)
	}
	record, _, err := store.IngestEvent(t.Context(), events.Event{
		Source: binding.Source, Kind: binding.Kind, CorrelationKey: binding.CorrelationKey,
		IdempotencyKey: "after-cancellation",
	}, now.Add(2*time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	reconcileEvents(t, store, now.Add(3*time.Minute), 0)
	assertEventWait(t, store, cancelled, TaskCancelled, nil)

	next := startEventWait(t, store, "active-workflow", binding, now.Add(4*time.Minute))
	reconcileEvents(t, store, now.Add(5*time.Minute), 1)
	assertEventWait(t, store, next, TaskSuccess, &record.ID)
}

func TestConcurrentEventReplaysAndReconciliationResumeOnlyOneWait(t *testing.T) {
	store := openEventStore(t, filepath.Join(t.TempDir(), "workflow.db"))
	defer store.Close()
	now := time.Date(2026, 9, 15, 11, 0, 0, 0, time.UTC)
	binding := events.Binding{Source: "ci", Kind: "build.finished",
		CorrelationKey: "release/42", ExpiresAt: now.Add(time.Hour)}
	first := startEventWait(t, store, "workflow-1", binding, now)
	second := startEventWait(t, store, "workflow-2", binding, now.Add(time.Minute))
	candidate := events.Event{Source: binding.Source, Kind: binding.Kind,
		CorrelationKey: binding.CorrelationKey, IdempotencyKey: "delivery-1"}
	ctx := t.Context()
	type receipt struct {
		record  events.Event
		created bool
		err     error
	}
	received := make(chan receipt, 4)
	for range cap(received) {
		go func() {
			event, created, err := store.IngestEvent(ctx, candidate, now.Add(2*time.Minute))
			received <- receipt{event, created, err}
		}()
	}

	var eventID int64
	created := 0
	for range cap(received) {
		receipt := <-received
		if receipt.err != nil {
			t.Fatal(receipt.err)
		}
		if eventID != 0 && receipt.record.ID != eventID {
			t.Fatalf("replay returned different event IDs: %d and %d", receipt.record.ID, eventID)
		}
		eventID = receipt.record.ID
		if receipt.created {
			created++
		}
	}
	if created != 1 {
		t.Fatalf("created %d events, want 1", created)
	}

	type reconciliation struct {
		count int
		err   error
	}
	reconciled := make(chan reconciliation, 2)
	for range cap(reconciled) {
		go func() {
			count, err := store.ReconcileEventWaits(ctx, now.Add(3*time.Minute))
			reconciled <- reconciliation{count, err}
		}()
	}
	resumed := 0
	for range cap(reconciled) {
		result := <-reconciled
		if result.err != nil {
			t.Fatal(result.err)
		}
		resumed += result.count
	}
	if resumed != 1 {
		t.Fatalf("resumed %d wait attempts, want 1", resumed)
	}
	assertEventWait(t, store, first, TaskSuccess, &eventID)
	assertEventWait(t, store, second, TaskWaiting, nil)
}

func openEventStore(t *testing.T, path string) *Store {
	t.Helper()
	store, err := NewStore(path)
	if err != nil {
		t.Fatal(err)
	}
	return store
}

func startEventWait(t *testing.T, store *Store, runID string, binding events.Binding, now time.Time) TaskInstance {
	t.Helper()
	createRunProgressionRun(t, store, runID, RunRunning, now)
	attempt := TaskInstance{
		ID: runID + "_build-event", RunID: runID, TaskID: "build-event", Status: TaskPending,
		Attempt: 1, CreatedAt: now, UpdatedAt: now,
	}
	if err := store.CreateTaskInstance(&attempt); err != nil {
		t.Fatal(err)
	}
	snapshot, err := store.GetLatestTaskAttemptStates(runID)
	if err != nil {
		t.Fatal(err)
	}
	applied, err := store.StartEventWait(attempt, snapshot, binding, now)
	if err != nil || applied != GuardedTaskSetupApplied {
		t.Fatalf("start wait = %v, %v", applied, err)
	}
	return attempt
}

func reconcileEvents(t *testing.T, store *Store, now time.Time, want int) {
	t.Helper()
	count, err := store.ReconcileEventWaits(t.Context(), now)
	if err != nil || count != want {
		t.Fatalf("reconcile changed %d, want %d: %v", count, want, err)
	}
}

func assertEventWait(t *testing.T, store *Store, attempt TaskInstance, status TaskStatus, eventID *int64) {
	t.Helper()
	current, err := store.GetTaskInstance(attempt.ID)
	if err != nil || current.Status != status {
		t.Fatalf("attempt %s = %+v, want %s: %v", attempt.ID, current, status, err)
	}
	waits, err := store.ListEventWaits(context.Background(), attempt.RunID)
	if err != nil {
		t.Fatal(err)
	}
	wait, exists := waits[attempt.ID]
	if !exists {
		t.Fatalf("missing wait for %s", attempt.ID)
	}
	if status == TaskWaiting {
		if wait.CompletedAt != nil || wait.Outcome != "" {
			t.Fatalf("waiting attempt has a completion: %+v", wait)
		}
	} else if wait.CompletedAt == nil || wait.Outcome != string(status) {
		t.Fatalf("wait result = %+v, want %s", wait, status)
	}
	if eventID == nil {
		if wait.EventID != nil {
			t.Fatalf("attempt %s consumed an event: %v", attempt.ID, *wait.EventID)
		}
		return
	}
	if wait.EventID == nil || *wait.EventID != *eventID || current.Output != fmt.Sprintf(`{"event_id":%d}`, *eventID) {
		t.Fatalf("attempt %s did not record event %d: %+v (%q)", attempt.ID, *eventID, wait, current.Output)
	}
}
