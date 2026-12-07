package worker

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/alephmelo/nagare/internal/models"
)

// MaxTaskOutputBytes bounds the output stored inline with an attempt.
const MaxTaskOutputBytes = 1 << 20

const outputTruncationNotice = "\n[nagare] output truncated\n"

// LimitTaskOutput bounds output received from an executor or remote worker.
func LimitTaskOutput(output string) string {
	if len(output) <= MaxTaskOutputBytes {
		return output
	}
	end := MaxTaskOutputBytes - len(outputTruncationNotice)
	for end > 0 && !utf8.RuneStart(output[end]) {
		end--
	}
	return output[:end] + outputTruncationNotice
}

// FormatExecutionOutput gives local and remote tasks the same failure and timeout
// diagnostics while keeping the persisted result within the output limit.
func FormatExecutionOutput(result RunResult, err error, timeoutSecs int) string {
	output := result.Output
	if err != nil && strings.TrimSpace(output) == "" {
		output = err.Error()
	}
	if result.TimedOut {
		output = fmt.Sprintf("Task timed out after %d seconds\nOutput: %s", timeoutSecs, output)
	}
	return LimitTaskOutput(output)
}

// SaveCancelledOutput records the executor's final output after a cancellation
// has won the lifecycle transition. It preserves any existing output prefix.
func SaveCancelledOutput(store *models.Store, id, output string) error {
	if output == "" {
		return nil
	}
	attempt, err := store.GetTaskInstance(id)
	if err != nil {
		return err
	}
	if attempt.Status != models.TaskCancelled || attempt.Output == output {
		return nil
	}
	_, err = store.CompareAndSetTaskAttempt(id, models.TaskCancelled, models.TaskAttemptMutation{
		Status: models.TaskCancelled, Output: LimitTaskOutput(attempt.Output + output),
		SetOutput: true, UpdatedAt: time.Now(),
	})
	return err
}

func readTaskOutput(r io.Reader, onLine func(string)) (string, error) {
	// ReadLine breaks exceptionally long lines into bounded fragments. Continue
	// draining after the inline output fills so the task can finish writing.
	reader := bufio.NewReaderSize(r, 64<<10)
	var output strings.Builder
	for {
		line, more, err := reader.ReadLine()
		if err != nil {
			if errors.Is(err, io.EOF) {
				err = nil
			}
			return LimitTaskOutput(output.String()), err
		}
		if room := MaxTaskOutputBytes + 1 - output.Len(); room > 0 {
			output.Write(line[:min(room, len(line))])
			if !more && room > len(line) {
				output.WriteByte('\n')
			}
		}
		if onLine != nil {
			onLine(string(line))
		}
	}
}
