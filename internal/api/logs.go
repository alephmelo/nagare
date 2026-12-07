package api

import (
	"errors"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/alephmelo/nagare/internal/models"
)

// handleTaskLogs serves persisted output for completed attempts and streams
// live output for queued and running attempts on the same endpoint.
func (s *Server) handleTaskLogs(w http.ResponseWriter, r *http.Request) {
	runID, attemptID := r.PathValue("runID"), r.PathValue("taskID")
	if r.URL.Query().Get("exact") != "true" && s.scheduler != nil {
		resolved, err := s.scheduler.ResolveTaskInstanceID(runID, attemptID)
		if err != nil {
			http.Error(w, "Task not found", http.StatusNotFound)
			return
		}
		attemptID = resolved
	}
	inst, err := s.store.GetTaskInstance(attemptID)
	if err != nil || inst.RunID != runID {
		http.Error(w, "Task not found", http.StatusNotFound)
		return
	}

	var live <-chan string
	if s.broker != nil && streamsLiveLogs(inst.Status) {
		lines, unsubscribe := s.broker.Subscribe(attemptID)
		defer unsubscribe()
		// If completion raced the subscription and reclaimed broker state, the
		// durable output is already available here.
		inst, err = s.store.GetTaskInstance(attemptID)
		if err != nil {
			http.Error(w, "Task not found", http.StatusNotFound)
			return
		}
		if streamsLiveLogs(inst.Status) {
			live = lines
		}
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	controller := http.NewResponseController(w)
	writeFrame := func(frame string) error {
		_ = controller.SetWriteDeadline(time.Now().Add(10 * time.Second))
		if _, err := io.WriteString(w, frame); err != nil {
			return err
		}
		err := controller.Flush()
		if errors.Is(err, http.ErrNotSupported) {
			return nil
		}
		return err
	}
	sendLine := func(line string) error {
		// Prefix every line so each stays in the SSE data field.
		line = strings.ReplaceAll(strings.ReplaceAll(line, "\r\n", "\n"), "\r", "\n")
		return writeFrame("data: " + strings.ReplaceAll(line, "\n", "\ndata: ") + "\n\n")
	}

	const finished = "event: done\ndata: {}\n\n"
	if live == nil {
		output := strings.TrimSuffix(inst.Output, "\n")
		if inst.Output != "" {
			for line := range strings.SplitSeq(output, "\n") {
				if err := sendLine(strings.TrimSuffix(line, "\r")); err != nil {
					return
				}
			}
		}
		_ = writeFrame(finished)
		return
	}

	if err := writeFrame(": connected\n\n"); err != nil {
		return
	}
	heartbeat := time.NewTicker(15 * time.Second)
	defer heartbeat.Stop()
	for {
		select {
		case line, ok := <-live:
			if !ok {
				_ = writeFrame(finished)
				return
			}
			if err := sendLine(line); err != nil {
				return
			}
		case <-heartbeat.C:
			if err := writeFrame(": heartbeat\n\n"); err != nil {
				return
			}
		case <-r.Context().Done():
			return
		}
	}
}

func streamsLiveLogs(status models.TaskStatus) bool {
	return status == models.TaskRunning || status == models.TaskQueued
}
