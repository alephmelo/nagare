package cluster

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/alephmelo/nagare/internal/worker"
)

// RemoteWorkerConfig holds all configuration for a worker node.
type RemoteWorkerConfig struct {
	MasterAddr          string        // e.g. "http://192.168.1.10:8080"
	WorkerID            string        // Generated on startup when empty
	Pools               []string      // Pool names this worker serves
	Hostname            string        // OS hostname (filled automatically if empty)
	MaxTasks            int           // Concurrent task slots
	Token               string        // Shared secret (empty = no auth)
	PollInterval        time.Duration // How often to ask master for work
	HeartbeatInterval   time.Duration // How often to send heartbeat
	CancelCheckInterval time.Duration // How often running tasks check for cancel
}

// RemoteWorker registers, polls, and reports task results over HTTP.
type RemoteWorker struct {
	cfg        RemoteWorkerConfig
	httpClient *http.Client
	slots      chan struct{}
	pollWake   chan struct{}
}

func NewRemoteWorker(cfg RemoteWorkerConfig) *RemoteWorker {
	if cfg.Hostname == "" {
		cfg.Hostname, _ = os.Hostname()
	}
	if cfg.WorkerID == "" {
		cfg.WorkerID = strings.ToLower(rand.Text())
	}
	cfg.MasterAddr = strings.TrimRight(cfg.MasterAddr, "/")
	if cfg.MaxTasks <= 0 {
		cfg.MaxTasks = 4
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = 2 * time.Second
	}
	if cfg.HeartbeatInterval <= 0 {
		cfg.HeartbeatInterval = 10 * time.Second
	}
	if cfg.CancelCheckInterval <= 0 {
		cfg.CancelCheckInterval = 5 * time.Second
	}

	return &RemoteWorker{
		cfg:        cfg,
		httpClient: &http.Client{Timeout: 30 * time.Second},
		slots:      make(chan struct{}, cfg.MaxTasks),
		pollWake:   make(chan struct{}, 1),
	}
}

func (rw *RemoteWorker) Register() error {
	return rw.RegisterContext(context.Background())
}

// RegisterContext sends a WorkerRegistration to the master.
func (rw *RemoteWorker) RegisterContext(ctx context.Context) error {
	reg := WorkerRegistration{
		WorkerID: rw.cfg.WorkerID,
		Pools:    rw.cfg.Pools,
		Hostname: rw.cfg.Hostname,
		MaxTasks: rw.cfg.MaxTasks,
	}
	resp, err := rw.post(ctx, "/api/workers/register", reg)
	if err != nil {
		return fmt.Errorf("register: %w", err)
	}
	closeResponse(resp)
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("register: master returned %d", resp.StatusCode)
	}
	log.Printf("RemoteWorker %s: registered with master %s (pools=%v)", rw.cfg.WorkerID, rw.cfg.MasterAddr, rw.cfg.Pools)
	return nil
}

// Run polls the master and waits for active tasks to stop on cancellation.
func (rw *RemoteWorker) Run(ctx context.Context) {
	var work sync.WaitGroup
	work.Add(1)
	go func() {
		defer work.Done()
		rw.heartbeatLoop(ctx)
	}()
	rw.pollLoop(ctx, &work)
	work.Wait()
}

// PollOnce polls the master once and asynchronously executes any assignment.
func (rw *RemoteWorker) PollOnce() error {
	_, err := rw.pollOnce(context.Background(), nil)
	return err
}

func (rw *RemoteWorker) pollOnce(ctx context.Context, work *sync.WaitGroup) (bool, error) {
	select {
	case rw.slots <- struct{}{}:
	default:
		return false, nil
	}
	assigned := false
	defer func() {
		if !assigned {
			<-rw.slots
		}
	}()

	req := PollRequest{WorkerID: rw.cfg.WorkerID, Pools: rw.cfg.Pools}
	resp, err := rw.post(ctx, "/api/workers/poll", req)
	if err != nil {
		return false, fmt.Errorf("poll: %w", err)
	}
	defer closeResponse(resp)
	switch resp.StatusCode {
	case http.StatusNoContent:
		return false, nil
	case http.StatusNotFound, http.StatusGone:
		return false, rw.RegisterContext(ctx)
	case http.StatusOK:
	default:
		return false, fmt.Errorf("poll: unexpected status %d", resp.StatusCode)
	}

	var assignment TaskAssignmentDTO
	if err := json.NewDecoder(resp.Body).Decode(&assignment); err != nil {
		return false, fmt.Errorf("poll: decode assignment: %w", err)
	}
	if work != nil {
		work.Add(1)
	}
	assigned = true
	go func() {
		if work != nil {
			defer work.Done()
		}
		defer func() {
			<-rw.slots
			select {
			case rw.pollWake <- struct{}{}:
			default:
			}
		}()
		rw.executeAssignment(ctx, assignment)
	}()
	return true, nil
}

func (rw *RemoteWorker) pollLoop(ctx context.Context, work *sync.WaitGroup) {
	ticker := time.NewTicker(rw.cfg.PollInterval)
	defer ticker.Stop()
	for ctx.Err() == nil {
		for ctx.Err() == nil {
			assigned, err := rw.pollOnce(ctx, work)
			if err != nil && ctx.Err() == nil {
				log.Printf("RemoteWorker %s: poll error: %v", rw.cfg.WorkerID, err)
			}
			if !assigned {
				break
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		case <-rw.pollWake:
		}
	}
}

func (rw *RemoteWorker) heartbeatLoop(ctx context.Context) {
	ticker := time.NewTicker(rw.cfg.HeartbeatInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := rw.heartbeat(ctx); err != nil && ctx.Err() == nil {
				log.Printf("RemoteWorker %s: heartbeat error: %v", rw.cfg.WorkerID, err)
			}
		}
	}
}

func (rw *RemoteWorker) heartbeat(ctx context.Context) error {
	resp, err := rw.post(ctx, "/api/workers/heartbeat", WorkerRegistration{WorkerID: rw.cfg.WorkerID})
	if err != nil {
		return err
	}
	closeResponse(resp)
	switch resp.StatusCode {
	case http.StatusOK:
		return nil
	case http.StatusNotFound, http.StatusGone:
		return rw.RegisterContext(ctx)
	default:
		return fmt.Errorf("master returned %d", resp.StatusCode)
	}
}

func (rw *RemoteWorker) executeAssignment(ctx context.Context, assignment TaskAssignmentDTO) {
	id := assignment.TaskInstanceID
	log.Printf("RemoteWorker %s: executing task %s", rw.cfg.WorkerID, id)

	taskCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	cancelCheckDone := make(chan struct{})
	go func() {
		defer close(cancelCheckDone)
		rw.cancelCheckLoop(taskCtx, cancel, id)
	}()

	logs := remoteLogBuffer{}
	flushLogs := func(ctx context.Context) {
		lines := logs.take()
		if len(lines) == 0 {
			return
		}
		flushCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		payload := LogBatch{TaskInstanceID: id, WorkerID: rw.cfg.WorkerID, Lines: lines}
		resp, err := rw.post(flushCtx, "/api/workers/log", payload)
		if err != nil {
			if ctx.Err() == nil {
				log.Printf("RemoteWorker %s: log flush error: %v", rw.cfg.WorkerID, err)
			}
			return
		}
		closeResponse(resp)
		if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusConflict {
			log.Printf("RemoteWorker %s: log flush returned HTTP %d", rw.cfg.WorkerID, resp.StatusCode)
		}
	}

	logDone := make(chan struct{})
	go func() {
		defer close(logDone)
		ticker := time.NewTicker(200 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				flushLogs(taskCtx)
			case <-taskCtx.Done():
				return
			}
		}
	}()

	var result worker.RunResult
	var runErr error
	if assignment.Command == "" {
		runErr = errors.New("no command configured for task")
	} else {
		result, runErr = worker.NewExecutor(&assignment).Run(taskCtx, &assignment, logs.append, nil)
		if runErr == nil {
			runErr = taskCtx.Err()
		}
	}

	cancel()
	<-cancelCheckDone
	<-logDone

	// Flush final logs after execution, including a task stopped at shutdown.
	finalCtx, cancelFinal := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancelFinal()
	flushLogs(finalCtx)

	status := "success"
	if runErr != nil {
		status = "failed"
		checkCtx, cancelCheck := context.WithTimeout(finalCtx, time.Second)
		cancelled, err := rw.getCancelStatus(checkCtx, id)
		cancelCheck()
		if err == nil && cancelled {
			status = "cancelled"
		}
	}

	taskResult := TaskResult{
		TaskInstanceID:  id,
		WorkerID:        rw.cfg.WorkerID,
		Status:          status,
		Output:          worker.FormatExecutionOutput(result, runErr, assignment.TimeoutSecs),
		TimedOut:        result.TimedOut,
		DurationMs:      result.DurationMs,
		CpuUserMs:       result.CpuUserMs,
		CpuSystemMs:     result.CpuSystemMs,
		PeakMemoryBytes: result.PeakMemoryBytes,
		ExitCode:        result.ExitCode,
		ExecutorType:    result.ExecutorType,
	}
	err := rw.reportResult(ctx, taskResult)
	if ctx.Err() != nil && errors.Is(err, ctx.Err()) {
		shutdownCtx, cancelReport := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
		err = rw.reportResult(shutdownCtx, taskResult)
		cancelReport()
	}
	if err != nil {
		log.Printf("RemoteWorker %s: report task %s: %v", rw.cfg.WorkerID, id, err)
		return
	}
	log.Printf("RemoteWorker %s: task %s completed with status %s", rw.cfg.WorkerID, id, status)
}

// remoteLogBuffer bounds lines awaiting a live flush. Attempt output is
// retained independently by the executor for the final result.
type remoteLogBuffer struct {
	mu      sync.Mutex
	lines   []string
	size    int
	dropped bool
}

func (b *remoteLogBuffer) append(line string) {
	const maxBatchBytes = 128 << 10
	b.mu.Lock()
	defer b.mu.Unlock()
	n := len(line) + 4
	if b.size+n <= maxBatchBytes {
		b.lines = append(b.lines, line)
		b.size += n
	} else {
		b.dropped = true
	}
}

func (b *remoteLogBuffer) take() []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	lines := b.lines
	if b.dropped {
		lines = append(lines, "[nagare] some live output was omitted")
	}
	b.lines = nil
	b.size = 0
	b.dropped = false
	return lines
}

func (rw *RemoteWorker) reportResult(ctx context.Context, result TaskResult) error {
	// Keep the slot occupied while the master still owns this assignment.
	// A temporary transport or storage failure must not discard the result.
	delay := 200 * time.Millisecond
	var lastErr error
	for ctx.Err() == nil {
		postCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		resp, err := rw.post(postCtx, "/api/workers/result", result)
		if err == nil {
			closeResponse(resp)
		}
		cancel()
		if err == nil {
			if resp.StatusCode == http.StatusOK {
				return nil
			}
			err = fmt.Errorf("master returned HTTP %d", resp.StatusCode)
			if resp.StatusCode < 500 && resp.StatusCode != http.StatusTooManyRequests && resp.StatusCode != http.StatusRequestTimeout {
				return err
			}
		}
		lastErr = err
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return errors.Join(lastErr, ctx.Err())
		case <-timer.C:
		}
		delay = min(5*time.Second, delay+200*time.Millisecond)
	}
	return errors.Join(lastErr, ctx.Err())
}

func (rw *RemoteWorker) cancelCheckLoop(ctx context.Context, cancel context.CancelFunc, id string) {
	ticker := time.NewTicker(rw.cfg.CancelCheckInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			cancelled, err := rw.getCancelStatus(ctx, id)
			if err == nil && cancelled {
				log.Printf("RemoteWorker %s: task %s cancelled by master", rw.cfg.WorkerID, id)
				cancel()
				return
			}
		}
	}
}

func (rw *RemoteWorker) getCancelStatus(ctx context.Context, taskInstanceID string) (bool, error) {
	path := "/api/workers/tasks/" + url.PathEscape(taskInstanceID) + "/cancel"
	resp, err := rw.request(ctx, http.MethodGet, path, nil)
	if err != nil {
		return false, err
	}
	defer closeResponse(resp)
	if resp.StatusCode == http.StatusNotFound || resp.StatusCode == http.StatusGone {
		return true, nil
	}
	if resp.StatusCode != http.StatusOK {
		return false, fmt.Errorf("cancel check: master returned %d", resp.StatusCode)
	}
	var check CancelCheck
	if err := json.NewDecoder(resp.Body).Decode(&check); err != nil {
		return false, err
	}
	return check.Cancel, nil
}

func (rw *RemoteWorker) post(ctx context.Context, path string, body any) (*http.Response, error) {
	b, err := json.Marshal(body)
	if err != nil {
		return nil, err
	}
	return rw.request(ctx, http.MethodPost, path, bytes.NewReader(b))
}

func (rw *RemoteWorker) request(ctx context.Context, method, path string, body io.Reader) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, method, rw.cfg.MasterAddr+path, body)
	if err != nil {
		return nil, err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if rw.cfg.Token != "" {
		req.Header.Set("Authorization", "Bearer "+rw.cfg.Token)
	}
	return rw.httpClient.Do(req)
}

func closeResponse(resp *http.Response) {
	_, _ = io.CopyN(io.Discard, resp.Body, 4<<10)
	_ = resp.Body.Close()
}
