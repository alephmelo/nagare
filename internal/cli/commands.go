package cli

import (
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/url"
	"os"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"
)

var commands = map[string]bool{
	"dags": true, "trigger": true, "pause": true, "activate": true,
	"runs": true, "run": true, "tasks": true, "logs": true,
	"retry": true, "kill": true, "stats": true, "workers": true,
	"inputs": true, "artifacts": true, "publish-artifact": true,
}

// IsCommand reports whether name is a known CLI subcommand.
func IsCommand(name string) bool {
	return commands[name]
}

// Run dispatches the given subcommand. args[0] is the subcommand name.
func Run(args []string) {
	if err := run(args, os.Stdout, os.Stderr); err != nil {
		fmt.Fprintf(os.Stderr, "Error: %v\n", err)
		os.Exit(1)
	}
}

// run is the complete command entry point with caller-provided streams.
func run(args []string, out, stderr io.Writer) error {
	if len(args) == 0 || !IsCommand(args[0]) {
		printUsage(stderr)
		return fmt.Errorf("a Nagare command is required")
	}

	// Global flags parsed from the tail of every subcommand.
	fs := flag.NewFlagSet("nagare", flag.ContinueOnError)
	fs.SetOutput(stderr)
	apiURL := fs.String("api", envOr("NAGARE_API_URL", "http://localhost:8080"), "Nagare API base URL")
	apiKey := fs.String("api-key", os.Getenv("NAGARE_API_KEY"), "API key for authentication")
	jsonOut := fs.Bool("json", false, "Output raw JSON instead of formatted tables")

	cmd := args[0]
	// Add command-specific flags before parsing.
	var dagFilter, statusFilter *string
	var limitFlag *int
	var inputFile *string
	switch cmd {
	case "runs":
		dagFilter = fs.String("dag", "", "Filter by DAG ID")
		statusFilter = fs.String("status", "", "Filter by status (running, success, failed)")
		limitFlag = fs.Int("limit", 20, "Maximum number of runs to show")
	case "trigger":
		inputFile = fs.String("inputs", "", "Path to a JSON file with immutable run inputs")
	}

	positional, err := parseInterspersedFlags(fs, args[1:])
	if err == flag.ErrHelp {
		return nil
	}
	if err != nil {
		return err
	}

	client := NewClient(*apiURL, *apiKey)

	switch cmd {
	case "dags":
		err = cmdDags(client, out, *jsonOut)
	case "trigger":
		err = requireArgs(positional, 1, "trigger <dag_id>")
		if err == nil {
			err = cmdTrigger(client, out, positional[0], *inputFile, *jsonOut)
		}
	case "pause":
		err = requireArgs(positional, 1, "pause <dag_id>")
		if err == nil {
			err = cmdPause(client, out, positional[0])
		}
	case "activate":
		err = requireArgs(positional, 1, "activate <dag_id>")
		if err == nil {
			err = cmdActivate(client, out, positional[0])
		}
	case "runs":
		err = cmdRuns(client, out, *dagFilter, *statusFilter, *limitFlag, *jsonOut)
	case "run":
		err = requireArgs(positional, 1, "run <run_id>")
		if err == nil {
			err = cmdRun(client, out, positional[0], *jsonOut)
		}
	case "tasks":
		err = requireArgs(positional, 1, "tasks <run_id>")
		if err == nil {
			err = cmdTasks(client, out, positional[0], *jsonOut)
		}
	case "logs":
		err = requireArgs(positional, 2, "logs <run_id> <task_instance_id>")
		if err == nil {
			err = cmdLogs(client, out, positional[0], positional[1])
		}
	case "retry":
		err = requireArgs(positional, 2, "retry <run_id> <task_id>")
		if err == nil {
			err = cmdRetry(client, out, positional[0], positional[1])
		}
	case "kill":
		if len(positional) == 1 {
			err = cmdKillRun(client, out, positional[0])
		} else if len(positional) == 2 {
			err = cmdKillTask(client, out, positional[0], positional[1])
		} else {
			err = fmt.Errorf("usage: nagare kill <run_id> [task_id]")
		}
	case "stats":
		err = cmdStats(client, out, *jsonOut)
	case "workers":
		err = cmdWorkers(client, out, *jsonOut)
	case "inputs":
		err = requireArgs(positional, 1, "inputs <run_id>")
		if err == nil {
			err = cmdInputs(client, out, positional[0])
		}
	case "artifacts":
		err = cmdArtifacts(client, out, positional)
	case "publish-artifact":
		err = requireArgs(positional, 2, "publish-artifact <run_id> <json_file>")
		if err == nil {
			err = cmdPublishArtifact(client, out, positional[0], positional[1])
		}
	}
	return err
}

type boolFlag interface {
	IsBoolFlag() bool
}

// parseInterspersedFlags lets Flags appear before or after positional args
// and keeps each declared non-boolean flag with its separate value.
func parseInterspersedFlags(fs *flag.FlagSet, args []string) ([]string, error) {
	var values, positional []string
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if arg == "--" {
			positional = append(positional, args[i+1:]...)
			break
		}
		if arg == "-" || !strings.HasPrefix(arg, "-") {
			positional = append(positional, arg)
			continue
		}
		values = append(values, arg)
		name, _, combined := strings.Cut(strings.TrimLeft(arg, "-"), "=")
		if f := fs.Lookup(name); !combined && f != nil && i+1 < len(args) {
			boolean, isBool := f.Value.(boolFlag)
			if !isBool || !boolean.IsBoolFlag() {
				i++
				values = append(values, args[i])
			}
		}
	}
	return positional, fs.Parse(values)
}

func requireArgs(positional []string, n int, usage string) error {
	if len(positional) != n {
		return fmt.Errorf("usage: nagare %s", usage)
	}
	return nil
}

func printUsage(out io.Writer) {
	_, _ = fmt.Fprint(out, `Nagare CLI — manage DAGs and runs from the terminal

Usage:
  nagare <command> [arguments] [flags]

Commands:
  dags                         List all loaded DAGs
  trigger <dag_id>             Trigger a manual DAG run (--inputs FILE supplies JSON)
  pause <dag_id>               Pause a DAG's schedule
  activate <dag_id>            Resume a paused DAG
  runs [--dag=X] [--status=X]  List recent runs
  run <run_id>                 Show details of a single run
  tasks <run_id>               List tasks for a run
  logs <run_id> <task_id>      Stream task logs
  retry <run_id> <task_id>     Retry a failed task
  kill <run_id> [task_id]      Kill a run or a specific task
  stats                        Show system statistics
  workers                      List connected workers
  inputs <run_id>              Show immutable run inputs
  artifacts <run_id> [id]      List artifacts or show one artifact
  publish-artifact <run_id> <file>  Publish an Artifact v1 JSON record

Global Flags:
  --api <url>      API base URL (default: $NAGARE_API_URL or http://localhost:8080)
  --api-key <key>  API key      (default: $NAGARE_API_KEY)
  --json           Output raw JSON
`)
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func dagPath(id string) string { return "/api/dags/" + url.PathEscape(id) }
func runPath(id string) string { return "/api/runs/" + url.PathEscape(id) }

// ----- Commands --------------------------------------------------------------

func cmdDags(c *Client, out io.Writer, jsonOut bool) error {
	data, err := c.Get("/api/dags")
	if err != nil {
		return err
	}
	if jsonOut {
		_, err := fmt.Fprintln(out, string(data)) //nolint:gosec // G705: print the requested JSON verbatim to the CLI output.
		return err
	}

	var dags []struct {
		ID       string `json:"id"`
		Schedule string `json:"schedule"`
		Paused   bool   `json:"Paused"`
		Tasks    []struct {
			ID string `json:"id"`
		} `json:"tasks"`
	}
	if err := json.Unmarshal(data, &dags); err != nil {
		return fmt.Errorf("parsing response: %w", err)
	}

	w := tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
	_, _ = fmt.Fprintln(w, "DAG ID\tSCHEDULE\tTASKS\tSTATUS")
	for _, d := range dags {
		status := "active"
		if d.Paused {
			status = "paused"
		}
		schedule := d.Schedule
		if schedule == "" {
			schedule = "manual"
		}
		_, _ = fmt.Fprintf(w, "%s\t%s\t%d\t%s\n", d.ID, schedule, len(d.Tasks), status)
	}
	return w.Flush()
}

func cmdTrigger(c *Client, out io.Writer, dagID, inputFile string, jsonOut bool) error {
	var body any
	if inputFile != "" {
		input, err := readJSONFile(inputFile, 1<<20)
		if err != nil {
			return err
		}
		body = map[string]json.RawMessage{"inputs": input}
	}
	data, err := c.Post(dagPath(dagID)+"/runs", body)
	if err != nil {
		return err
	}
	if jsonOut {
		_, err := fmt.Fprintln(out, string(data)) //nolint:gosec // G705: print the requested JSON verbatim to the CLI output.
		return err
	}

	var run struct {
		ID string `json:"ID"`
	}
	if err := json.Unmarshal(data, &run); err != nil {
		return fmt.Errorf("parsing response: %w", err)
	}
	fmt.Fprintf(out, "Triggered DAG %s → run %s\n", dagID, run.ID)
	return nil
}

func cmdPause(c *Client, out io.Writer, dagID string) error {
	_, err := c.Post(dagPath(dagID)+"/pause", nil)
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "Paused DAG %s\n", dagID)
	return nil
}

func cmdActivate(c *Client, out io.Writer, dagID string) error {
	_, err := c.Post(dagPath(dagID)+"/activate", nil)
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "Activated DAG %s\n", dagID)
	return nil
}

func cmdRuns(c *Client, out io.Writer, dagFilter, statusFilter string, limit int, jsonOut bool) error {
	query := url.Values{"limit": {strconv.Itoa(limit)}}
	if dagFilter != "" {
		query.Set("dag_id", dagFilter)
	}
	if statusFilter != "" {
		query.Set("status", statusFilter)
	}
	data, err := c.Get("/api/runs?" + query.Encode())
	if err != nil {
		return err
	}
	if jsonOut {
		_, err := fmt.Fprintln(out, string(data)) //nolint:gosec // G705: print the requested JSON verbatim to the CLI output.
		return err
	}

	var resp struct {
		Data []struct {
			ID          string `json:"ID"`
			DAGID       string `json:"DAGID"`
			Status      string `json:"Status"`
			TriggerType string `json:"TriggerType"`
			CreatedAt   string `json:"CreatedAt"`
		} `json:"data"`
		Total int `json:"total"`
	}
	if err := json.Unmarshal(data, &resp); err != nil {
		return fmt.Errorf("parsing response: %w", err)
	}

	w := tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
	_, _ = fmt.Fprintln(w, "RUN ID\tDAG\tSTATUS\tTRIGGER\tCREATED")
	for _, r := range resp.Data {
		created := formatTime(r.CreatedAt)
		_, _ = fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%s\n", r.ID, r.DAGID, r.Status, r.TriggerType, created)
	}
	_ = w.Flush()
	fmt.Fprintf(out, "\nShowing %d of %d total runs\n", len(resp.Data), resp.Total)
	return nil
}

func cmdRun(c *Client, out io.Writer, runID string, jsonOut bool) error {
	data, err := c.Get(runPath(runID))
	if err != nil {
		return err
	}
	if jsonOut {
		_, err := fmt.Fprintln(out, string(data)) //nolint:gosec // G705: print the requested JSON verbatim to the CLI output.
		return err
	}

	var run struct {
		ID          string `json:"ID"`
		DAGID       string `json:"DAGID"`
		Status      string `json:"Status"`
		TriggerType string `json:"TriggerType"`
		CreatedAt   string `json:"CreatedAt"`
		CompletedAt string `json:"CompletedAt"`
	}
	if err := json.Unmarshal(data, &run); err != nil {
		return fmt.Errorf("parsing response: %w", err)
	}

	fmt.Fprintf(out, "Run:       %s\n", run.ID)
	fmt.Fprintf(out, "DAG:       %s\n", run.DAGID)
	fmt.Fprintf(out, "Status:    %s\n", run.Status)
	fmt.Fprintf(out, "Trigger:   %s\n", run.TriggerType)
	fmt.Fprintf(out, "Created:   %s\n", formatTime(run.CreatedAt))
	if run.CompletedAt != "" {
		fmt.Fprintf(out, "Completed: %s\n", formatTime(run.CompletedAt))
	}
	return nil
}

func cmdTasks(c *Client, out io.Writer, runID string, jsonOut bool) error {
	data, err := c.Get(runPath(runID) + "/tasks")
	if err != nil {
		return err
	}
	if jsonOut {
		_, err := fmt.Fprintln(out, string(data)) //nolint:gosec // G705: print the requested JSON verbatim to the CLI output.
		return err
	}

	var tasks []struct {
		ID        string `json:"ID"`
		TaskID    string `json:"TaskID"`
		Status    string `json:"Status"`
		Attempt   int    `json:"Attempt"`
		Command   string `json:"Command"`
		CreatedAt string `json:"CreatedAt"`
	}
	if err := json.Unmarshal(data, &tasks); err != nil {
		return fmt.Errorf("parsing response: %w", err)
	}

	w := tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
	_, _ = fmt.Fprintln(w, "INSTANCE ID\tTASK\tSTATUS\tATTEMPT\tCOMMAND")
	for _, t := range tasks {
		cmd := t.Command
		if len(cmd) > 50 {
			cmd = cmd[:47] + "..."
		}
		_, _ = fmt.Fprintf(w, "%s\t%s\t%s\t%d\t%s\n", t.ID, t.TaskID, t.Status, t.Attempt, cmd)
	}
	return w.Flush()
}

func cmdLogs(c *Client, out io.Writer, runID, taskID string) error {
	path := runPath(runID) + "/tasks/" + url.PathEscape(taskID) + "/logs"
	return c.streamSSE(path, func(line string) error {
		_, err := fmt.Fprintln(out, line) //nolint:gosec // G705: log text is written to the CLI output.
		return err
	})
}

func cmdRetry(c *Client, out io.Writer, runID, taskID string) error {
	_, err := c.Post(runPath(runID)+"/tasks/"+url.PathEscape(taskID)+"/retry", nil)
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "Queued retry for task %s in run %s\n", taskID, runID)
	return nil
}

func cmdKillRun(c *Client, out io.Writer, runID string) error {
	_, err := c.Post(runPath(runID)+"/kill", nil)
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "Killed run %s\n", runID)
	return nil
}

func cmdKillTask(c *Client, out io.Writer, runID, taskID string) error {
	_, err := c.Post(runPath(runID)+"/tasks/"+url.PathEscape(taskID)+"/kill", nil)
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "Killed task %s in run %s\n", taskID, runID)
	return nil
}

func cmdStats(c *Client, out io.Writer, jsonOut bool) error {
	data, err := c.Get("/api/stats")
	if err != nil {
		return err
	}
	if jsonOut {
		_, err := fmt.Fprintln(out, string(data)) //nolint:gosec // G705: print the requested JSON verbatim to the CLI output.
		return err
	}

	var stats map[string]interface{}
	if err := json.Unmarshal(data, &stats); err != nil {
		return fmt.Errorf("parsing response: %w", err)
	}

	w := tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
	for k, v := range stats {
		_, _ = fmt.Fprintf(w, "%s\t%v\n", k, v)
	}
	return w.Flush()
}

func cmdWorkers(c *Client, out io.Writer, jsonOut bool) error {
	data, err := c.Get("/api/workers")
	if err != nil {
		return err
	}
	if jsonOut {
		_, err := fmt.Fprintln(out, string(data)) //nolint:gosec // G705: print the requested JSON verbatim to the CLI output.
		return err
	}

	var workers []struct {
		WorkerID    string   `json:"worker_id"`
		Hostname    string   `json:"hostname"`
		Pools       []string `json:"pools"`
		Status      string   `json:"status"`
		ActiveTasks int      `json:"active_tasks"`
		MaxTasks    int      `json:"max_tasks"`
	}
	if err := json.Unmarshal(data, &workers); err != nil {
		return fmt.Errorf("parsing response: %w", err)
	}

	if len(workers) == 0 {
		_, err := fmt.Fprintln(out, "No workers connected")
		return err
	}

	w := tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
	_, _ = fmt.Fprintln(w, "WORKER ID\tHOSTNAME\tPOOLS\tSTATUS\tTASKS")
	for _, wk := range workers {
		pools := strings.Join(wk.Pools, ",")
		_, _ = fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%d/%d\n", wk.WorkerID, wk.Hostname, pools, wk.Status, wk.ActiveTasks, wk.MaxTasks)
	}
	return w.Flush()
}

// ----- Helpers ---------------------------------------------------------------

func formatTime(raw string) string {
	for _, layout := range []string{time.RFC3339Nano, time.RFC3339, "2006-01-02T15:04:05Z", "2006-01-02 15:04:05"} {
		if t, err := time.Parse(layout, raw); err == nil {
			return t.Local().Format("2006-01-02 15:04:05")
		}
	}
	return raw
}
