package worker

import (
	"context"
	"os"
	"os/exec"
	"strings"
)

// LocalExecutor runs a task as a local OS subprocess via "sh -c".
// It is the default executor when no container image is specified.
type LocalExecutor struct {
	hostEnvNames []string
}

func hostEnvironment(names []string) []string {
	env := make([]string, 0, len(names))
	for _, name := range names {
		if !envNamePattern.MatchString(name) || strings.HasPrefix(name, "NAGARE_") || strings.HasPrefix(name, "AWS_") {
			continue
		}
		if value, ok := os.LookupEnv(name); ok {
			env = append(env, name+"="+value)
		}
	}
	return env
}

// Run executes the task command in a local shell subprocess.
// It satisfies the Executor interface.
func (e *LocalExecutor) Run(ctx context.Context, assignment *TaskAssignment, onLine func(string), onCancel func(cancelFn func())) (RunResult, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	env := append(hostEnvironment(e.hostEnvNames), assignment.Env...)
	return RunCommand(
		ctx,
		assignment.Command,
		env,
		assignment.TimeoutSecs,
		onLine,
		func(*exec.Cmd, *os.File) {
			if onCancel != nil {
				onCancel(cancel)
			}
		},
	)
}
