package worker

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"os/exec"
	"regexp"
	"runtime"
	"strings"
	"syscall"
	"time"

	"github.com/alephmelo/nagare/internal/models"
)

// TaskAssignment holds everything a worker needs to execute a task, whether
// it runs locally or on a remote node.
type TaskAssignment struct {
	TaskInstanceID string   `json:"task_instance_id"`
	RunID          string   `json:"run_id"`
	Command        string   `json:"command"`
	Env            []string `json:"env"`
	TimeoutSecs    int      `json:"timeout_secs"`
	Retries        int      `json:"retries"`
	Attempt        int      `json:"attempt"`

	// Container executor fields — only populated when the task specifies an image.
	Image          string               `json:"image,omitempty"`
	Workdir        string               `json:"workdir,omitempty"`
	Volumes        []string             `json:"volumes,omitempty"`
	Resources      *models.ResourcesDef `json:"resources,omitempty"`
	NetworkMode    string               `json:"network_mode,omitempty"`
	ReadOnlyRootFS bool                 `json:"read_only_rootfs,omitempty"`
}

var envNamePattern = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

// PrepareTaskAssignment resolves a task definition and the explicit environment
// a task can use on any execution backend.
//
// Returns an error if the task definition cannot be found in the DAG.
func PrepareTaskAssignment(run *models.DagRun, ti models.TaskInstance, dag *models.DAGDef) (*TaskAssignment, error) {
	taskDef := dag.FindTaskForInstance(ti.TaskID)
	if taskDef == nil {
		return nil, fmt.Errorf("task definition %q not found in DAG %q", ti.TaskID, dag.ID)
	}

	item := ti.ItemValue
	if item == nil {
		item = taskDef.StaticItem
	}
	if item != nil && strings.Contains(taskDef.Command, "{{item}}") {
		return nil, fmt.Errorf("task %q: replace {{item}} with a quoted \"$NAGARE_MAP_ITEM\" expansion", ti.TaskID)
	}

	vars := make(map[string]string, len(run.Conf)+len(taskDef.Env)+3)
	maps.Copy(vars, run.Conf)
	maps.Copy(vars, taskDef.Env)
	execDateStr := run.ExecDate.Format(time.RFC3339)
	vars["NAGARE_EXECUTION_DATE"] = execDateStr
	vars["NAGARE_SCHEDULED_TIME"] = execDateStr
	if item != nil {
		vars["NAGARE_MAP_ITEM"] = *item
	}

	env := make([]string, 0, len(vars))
	for name, value := range vars {
		if !envNamePattern.MatchString(name) || strings.ContainsRune(value, 0) {
			return nil, fmt.Errorf("task %q: invalid environment entry %q", ti.TaskID, name)
		}
		env = append(env, name+"="+value)
	}

	return &TaskAssignment{
		TaskInstanceID: ti.ID,
		RunID:          ti.RunID,
		Command:        taskDef.Command,
		Env:            env,
		TimeoutSecs:    taskDef.TimeoutSeconds,
		Retries:        taskDef.Retries,
		Attempt:        ti.Attempt,
		Image:          taskDef.Image,
		Workdir:        taskDef.Workdir,
		Volumes:        taskDef.Volumes,
		Resources:      taskDef.Resources,
		NetworkMode:    taskDef.NetworkMode,
		ReadOnlyRootFS: taskDef.ReadOnlyRootFS,
	}, nil
}

// RunResult is returned by RunCommand after a command finishes.
type RunResult struct {
	Output          string
	TimedOut        bool
	DurationMs      int64
	CpuUserMs       int64
	CpuSystemMs     int64
	PeakMemoryBytes int64
	ExitCode        int
	ExecutorType    string // "local" or "docker"
}

const (
	outputDrainGracePeriod  = time.Second
	processTerminationGrace = 2 * time.Second
)

func terminateLocalProcessGroup(cmd *exec.Cmd) error {
	group := -cmd.Process.Pid
	if err := syscall.Kill(group, syscall.SIGTERM); err != nil {
		if errors.Is(err, syscall.ESRCH) {
			return os.ErrProcessDone
		}
		return cmd.Process.Kill()
	}

	grace := time.NewTimer(processTerminationGrace)
	defer grace.Stop()
	check := time.NewTicker(20 * time.Millisecond)
	defer check.Stop()
	for {
		select {
		case <-check.C:
			if errors.Is(syscall.Kill(group, 0), syscall.ESRCH) {
				return nil
			}
		case <-grace.C:
			if err := syscall.Kill(group, syscall.SIGKILL); err != nil && !errors.Is(err, syscall.ESRCH) {
				return cmd.Process.Kill()
			}
			return nil
		}
	}
}

// RunCommand executes cmdStr in a shell subprocess, optionally bounded by
// timeoutSecs (0 = no timeout beyond the parent ctx). extraEnv augments the
// minimal local environment.
//
// onLine, if non-nil, is called synchronously for each line of combined
// stdout+stderr output as it arrives.
//
// onStart, if non-nil, is called with the started *exec.Cmd immediately after
// cmd.Start() succeeds. The caller can use this to register the process for
// external kills.
//
// Returns a RunResult and any execution error.
func RunCommand(ctx context.Context, cmdStr string, extraEnv []string, timeoutSecs int, onLine func(string), onStart func(*exec.Cmd, *os.File)) (RunResult, error) {
	var cmdCtx context.Context
	var cancel context.CancelFunc

	if timeoutSecs > 0 {
		cmdCtx, cancel = context.WithTimeout(ctx, time.Duration(timeoutSecs)*time.Second)
	} else {
		cmdCtx, cancel = context.WithCancel(ctx)
	}
	defer cancel()

	cmd := exec.CommandContext(cmdCtx, "/bin/sh", "-c", cmdStr)

	// Place the child in its own process group so that killing the group also
	// terminates any subprocesses spawned by the shell command.
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}

	cmd.Env = append(hostEnvironment([]string{"PATH", "HOME", "TMPDIR", "LANG", "LC_ALL", "LC_CTYPE", "TZ"}), extraEnv...)

	// Use an os.Pipe so both stdout and stderr flow into a single *os.File.
	// Because cmd.Stdout is an *os.File, exec does NOT start an internal copy
	// goroutine; cmd.Wait() returns as soon as the process exits.
	pr, pw, pipeErr := os.Pipe()
	if pipeErr != nil {
		return RunResult{}, pipeErr
	}
	cmd.Stdout = pw
	cmd.Stderr = pw
	cmd.Cancel = func() error {
		return terminateLocalProcessGroup(cmd)
	}

	startTime := time.Now()

	if err := cmd.Start(); err != nil {
		pw.Close()
		pr.Close()
		return RunResult{}, err
	}

	// Close the write end in the parent — the child holds its own inherited copy.
	pw.Close()

	// Notify caller that the process has started (for kill registration).
	if onStart != nil {
		onStart(cmd, pr)
	}

	var output string
	var outputErr error
	scanDone := make(chan struct{})
	go func() {
		defer close(scanDone)
		output, outputErr = readTaskOutput(pr, onLine)
	}()

	runErr := cmd.Wait()
	durationMs := time.Since(startTime).Milliseconds()

	// The shell can exit while output is still buffered in the pipe. Give the
	// scanner a bounded opportunity to drain it before closing the reader.
	// The bound prevents a detached descendant that inherited stdout from
	// keeping task completion open indefinitely.
	drainTimer := time.NewTimer(outputDrainGracePeriod)
	select {
	case <-scanDone:
		drainTimer.Stop()
	case <-drainTimer.C:
		pr.Close()
		<-scanDone
	}
	pr.Close()

	result := RunResult{
		Output:       output,
		TimedOut:     cmdCtx.Err() == context.DeadlineExceeded,
		DurationMs:   durationMs,
		ExecutorType: "local",
	}

	// Extract post-exit resource usage from ProcessState.
	if cmd.ProcessState != nil {
		result.ExitCode = cmd.ProcessState.ExitCode()
		if rusage, ok := cmd.ProcessState.SysUsage().(*syscall.Rusage); ok {
			userNs := cmd.ProcessState.UserTime().Nanoseconds()
			sysNs := cmd.ProcessState.SystemTime().Nanoseconds()
			result.CpuUserMs = userNs / int64(time.Millisecond)
			result.CpuSystemMs = sysNs / int64(time.Millisecond)
			// MaxRSS is bytes on macOS/BSD, kilobytes on Linux.
			if runtime.GOOS == "linux" {
				result.PeakMemoryBytes = rusage.Maxrss * 1024
			} else {
				result.PeakMemoryBytes = rusage.Maxrss
			}
		}
	}

	if outputErr != nil && !errors.Is(outputErr, os.ErrClosed) {
		runErr = errors.Join(runErr, fmt.Errorf("read task output: %w", outputErr))
	}
	return result, runErr
}
