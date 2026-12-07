package models

import (
	"bytes"
	"fmt"
	"io"
	"maps"
	"math"
	"path"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/alephmelo/nagare/internal/mapid"
	"github.com/itchyny/gojq"
	"github.com/robfig/cron/v3"
	"gopkg.in/yaml.v3"
)

var (
	reservedMapGenerationID = regexp.MustCompile(`^.+\[[0-9]+\]@g([2-9]|[1-9][0-9]+)$`)
	workflowID              = regexp.MustCompile(`^[A-Za-z0-9_.:@\[\]-]+$`)
	memoryLimit             = regexp.MustCompile(`(?i)^\d+[bkmg]?$`)
	webhookPath             = regexp.MustCompile(`^/api/webhooks/[A-Za-z0-9_.~-]+(?:/[A-Za-z0-9_.~-]+)*$`)
	httpToken               = regexp.MustCompile("^[!#$%&'*+.^_`|~0-9A-Za-z-]+$")
	environmentName         = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)
	cronParser              = cron.NewParser(cron.Minute | cron.Hour | cron.Dom | cron.Month | cron.Dow | cron.Descriptor)
)

// ResourcesDef declares CPU, memory, and GPU limits for a container task.
// Values mirror Docker's --cpus, --memory, and --gpus flags.
//
//	cpus:   "2.0"          # fractional CPU count, e.g. "0.5", "4"
//	memory: "512m"         # size with suffix b/k/m/g (case-insensitive)
//	gpus:   "all"          # "all" or a non-negative integer string
//	pids_limit: 256        # maximum processes inside the container
type ResourcesDef struct {
	CPUs      string `yaml:"cpus,omitempty"`
	Memory    string `yaml:"memory,omitempty"`
	GPUs      string `yaml:"gpus,omitempty"`
	PidsLimit int    `yaml:"pids_limit,omitempty"`
}

// DAGAutoscalerConfig holds per-DAG autoscaler overrides. Zero values mean
// "use the global autoscaler config". Both fields use "most permissive wins"
// semantics when multiple DAGs with overrides are active on the same pool:
// the lowest ScaleUpThreshold and highest MaxCloudWorkers across all active
// DAGs are applied.
type DAGAutoscalerConfig struct {
	// ScaleUpThreshold overrides the global scale_up_threshold for this DAG's
	// tasks. The autoscaler will provision a new worker when the pool's queue
	// depth exceeds this value. Zero means "use global config".
	ScaleUpThreshold int `yaml:"scale_up_threshold,omitempty"`
	// MaxCloudWorkers caps the total number of cloud workers that may be
	// running when this DAG's tasks are the reason for scaling. Zero means
	// "use global config".
	MaxCloudWorkers int `yaml:"max_cloud_workers,omitempty"`
}

// TaskDef defines a unit of work within a DAG
type TaskDef struct {
	ID                string            `yaml:"id"`
	Type              string            `yaml:"type"`               // e.g. "command" or "trigger_dag" or "map"
	MapOver           string            `yaml:"map_over,omitempty"` // For "map" tasks
	Pool              string            `yaml:"pool,omitempty"`     // Specific worker queue to run on
	DagID             string            `yaml:"dag_id,omitempty"`   // For "trigger_dag" tasks
	Command           string            `yaml:"command,omitempty"`
	Env               map[string]string `yaml:"env,omitempty"`
	Retries           int               `yaml:"retries,omitempty"`
	RetryDelaySeconds int               `yaml:"retry_delay_seconds,omitempty"`
	TimeoutSeconds    int               `yaml:"timeout_seconds,omitempty"`
	DependsOn         []string          `yaml:"depends_on"`
	WithItems         []string          `yaml:"with_items,omitempty"`
	StaticItem        *string           `yaml:"-" json:"-"` // Value set when expanding with_items.
	WaitFor           *EventWaitDef     `yaml:"wait_for,omitempty"`
	When              *InputCondition   `yaml:"when,omitempty"`
	ChildInputs       map[string]string `yaml:"child_inputs,omitempty"` // Child input name to parent input name.

	// Container executor fields — only used when Image is non-empty.
	Image          string        `yaml:"image,omitempty"`   // Docker image, e.g. "python:3.12-slim"
	Workdir        string        `yaml:"workdir,omitempty"` // Working directory inside the container
	Volumes        []string      `yaml:"volumes,omitempty"` // Bind mounts: "host_path:container_path[:ro]"
	Resources      *ResourcesDef `yaml:"resources,omitempty"`
	NetworkMode    string        `yaml:"network_mode,omitempty"`     // "default" or "none"
	ReadOnlyRootFS bool          `yaml:"read_only_rootfs,omitempty"` // Prevent writes to the container's root filesystem.
}

// TriggerDef defines an ad-hoc event trigger for the DAG
type TriggerDef struct {
	Type            string            `yaml:"type"`                                             // e.g. "webhook"
	Path            string            `yaml:"path,omitempty"`                                   // e.g. "/api/webhooks/github"
	Method          string            `yaml:"method,omitempty"`                                 // e.g. "POST"
	Secret          string            `yaml:"secret,omitempty" json:"-"`                        // Legacy inline HMAC secret.
	SecretEnv       string            `yaml:"secret_env,omitempty" json:"secret_env,omitempty"` // Host environment variable holding the HMAC secret.
	SignatureHeader string            `yaml:"signature_header,omitempty"`                       // header carrying the signature (default: X-Hub-Signature-256)
	Event           *WebhookEventDef  `yaml:"event,omitempty"`
	ExtractPayload  map[string]string `yaml:"extract_payload,omitempty"` // jq queries mapped to env-var names
}

// RequestMethod returns the configured webhook method, defaulting to POST.
func (t *TriggerDef) RequestMethod() string {
	if t.Method == "" {
		return "POST"
	}
	return t.Method
}

// ValidWebhookEnvKey reports whether an input may be projected into a task's environment.
func ValidWebhookEnvKey(key string) bool {
	if !environmentName.MatchString(key) {
		return false
	}
	key = strings.ToUpper(key)
	for _, prefix := range []string{"NAGARE_", "SWARM_", "LD_", "DYLD_", "BASH_FUNC_", "GIT_CONFIG_"} {
		if strings.HasPrefix(key, prefix) {
			return false
		}
	}
	switch key {
	case "PATH", "HOME", "IFS", "ENV", "BASH_ENV", "SHELLOPTS", "BASHOPTS", "CDPATH", "GLOBIGNORE", "PS4",
		"NODE_OPTIONS", "NODE_PATH", "PYTHONPATH", "PYTHONHOME", "PYTHONSTARTUP", "RUBYOPT", "RUBYLIB",
		"PERL5OPT", "PERL5LIB", "LUA_INIT", "RUSTC_WRAPPER", "JAVA_TOOL_OPTIONS", "JDK_JAVA_OPTIONS", "_JAVA_OPTIONS",
		"GIT_CONFIG", "GIT_SSH", "GIT_SSH_COMMAND", "GIT_EXEC_PATH", "CODEX_BIN":
		return false
	}
	return true
}

func (t *TriggerDef) validate(dagID string) error {
	if t.Type != "webhook" {
		return fmt.Errorf("unsupported trigger type %q for DAG %s; expected webhook", t.Type, dagID)
	}
	if !webhookPath.MatchString(t.Path) || path.Clean(t.Path) != t.Path {
		return fmt.Errorf("webhook trigger for DAG %s must specify a canonical path under /api/webhooks/", dagID)
	}
	if !httpToken.MatchString(t.RequestMethod()) {
		return fmt.Errorf("invalid webhook method for DAG %s", dagID)
	}
	if t.SignatureHeader != "" && !httpToken.MatchString(t.SignatureHeader) {
		return fmt.Errorf("invalid webhook signature_header for DAG %s", dagID)
	}
	if t.SecretEnv != "" && (!environmentName.MatchString(t.SecretEnv) || t.Secret != "") {
		return fmt.Errorf("webhook secret_env for DAG %s must be an environment variable name and used without secret", dagID)
	}
	if t.Event != nil {
		if len(t.ExtractPayload) > 0 {
			return fmt.Errorf("event webhook for DAG %s cannot project a run environment", dagID)
		}
		return t.Event.validate(dagID)
	}
	for _, key := range slices.Sorted(maps.Keys(t.ExtractPayload)) {
		if !ValidWebhookEnvKey(key) {
			return fmt.Errorf("invalid webhook extract_payload environment variable %q for DAG %s", key, dagID)
		}
		query, err := gojq.Parse(t.ExtractPayload[key])
		if err != nil {
			return fmt.Errorf("invalid webhook extract_payload query for %s in DAG %s: %w", key, dagID, err)
		}
		if _, err := gojq.Compile(query); err != nil {
			return fmt.Errorf("compile webhook extract_payload query for %s in DAG %s: %w", key, dagID, err)
		}
	}
	return nil
}

// DAGDef defines the workflow graph of Tasks
type DAGDef struct {
	ID          string               `yaml:"id"`
	Description string               `yaml:"description"`
	Schedule    string               `yaml:"schedule"`             // Cron expression
	Catchup     *bool                `yaml:"catchup,omitempty"`    // Controls backfill behavior
	Trigger     *TriggerDef          `yaml:"trigger,omitempty"`    // Event-driven trigger
	Autoscaler  *DAGAutoscalerConfig `yaml:"autoscaler,omitempty"` // Per-DAG autoscaler overrides
	Tasks       []TaskDef            `yaml:"tasks"`
	taskIndex   map[string]int
}

// BaseTaskID resolves the parent name of a stored or public map-child ID.
func BaseTaskID(taskID string) string {
	if parent, ok := mapid.SplitChild(mapid.Public(taskID)); ok {
		return parent
	}
	return taskID
}

// FindTask returns the TaskDef matching the given base ID, or nil.
func (d *DAGDef) FindTask(baseID string) *TaskDef {
	if index, ok := d.taskIndex[baseID]; ok && index < len(d.Tasks) && d.Tasks[index].ID == baseID {
		return &d.Tasks[index]
	}
	for i := range d.Tasks {
		if d.Tasks[i].ID == baseID {
			return &d.Tasks[i]
		}
	}
	return nil
}

// FindTaskForInstance resolves an exact task definition first, then falls back
// to the numeric map-child syntax used by expanded instances.
func (d *DAGDef) FindTaskForInstance(taskID string) *TaskDef {
	if task := d.FindTask(taskID); task != nil {
		return task
	}
	return d.FindTask(BaseTaskID(taskID))
}

// TaskPool returns the pool name for a given task ID, defaulting to "default".
func (d *DAGDef) TaskPool(taskID string) string {
	if td := d.FindTaskForInstance(taskID); td != nil && td.Pool != "" {
		return td.Pool
	}
	return "default"
}

func ParseDAG(data []byte) (*DAGDef, error) {
	return ParseDAGWithItemLimit(data, 0)
}

// ParseDAGWithItemLimit also bounds each with_items expansion. Zero disables the limit.
func ParseDAGWithItemLimit(data []byte, maxItems int) (*DAGDef, error) {
	var dag DAGDef
	decoder := yaml.NewDecoder(bytes.NewReader(data))
	decoder.KnownFields(true)
	if err := decoder.Decode(&dag); err != nil {
		return nil, err
	}
	var extra yaml.Node
	if err := decoder.Decode(&extra); err != io.EOF {
		if err != nil {
			return nil, err
		}
		return nil, fmt.Errorf("expected one DAG document per file")
	}
	if dag.Trigger != nil {
		dag.Trigger.Method = dag.Trigger.RequestMethod()
	}

	// Expand Tasks with WithItems
	var expandedTasks []TaskDef

	// Track expansions: map[original_task_id][]new_task_ids
	expansions := make(map[string][]string)

	for _, t := range dag.Tasks {
		if len(t.WithItems) > 0 {
			if maxItems > 0 && len(t.WithItems) > maxItems {
				return nil, fmt.Errorf("task %s: with_items has %d items, exceeding max_map_items (%d)", t.ID, len(t.WithItems), maxItems)
			}
			newIDs := make([]string, 0, len(t.WithItems))
			for index, item := range t.WithItems {
				clone := t
				clone.ID = fmt.Sprintf("%s_%s", t.ID, item)
				if !validWorkflowID(clone.ID) || reservedMapGenerationID.MatchString(clone.ID) {
					clone.ID = fmt.Sprintf("%s[%d]", t.ID, index)
				}
				clone.StaticItem = &item
				clone.WithItems = nil
				clone.Env = maps.Clone(t.Env)
				clone.ChildInputs = maps.Clone(t.ChildInputs)
				clone.Volumes = slices.Clone(t.Volumes)
				if t.Resources != nil {
					resources := *t.Resources
					clone.Resources = &resources
				}

				expandedTasks = append(expandedTasks, clone)
				newIDs = append(newIDs, clone.ID)
			}
			expansions[t.ID] = newIDs
		} else {
			expandedTasks = append(expandedTasks, t)
		}
	}

	for i := range expandedTasks {
		var newDeps []string
		for _, dep := range expandedTasks[i].DependsOn {
			if expandedNewIDs, found := expansions[dep]; found {
				newDeps = append(newDeps, expandedNewIDs...)
			} else {
				newDeps = append(newDeps, dep)
			}
		}

		if expandedTasks[i].Type == "map" && expandedTasks[i].MapOver != "" {
			// Auto-inject MapOver as dependency if not implicitly there
			foundDep := false
			for _, d := range newDeps {
				if d == expandedTasks[i].MapOver {
					foundDep = true
				}
			}
			if !foundDep {
				newDeps = append(newDeps, expandedTasks[i].MapOver)
			}
		}

		expandedTasks[i].DependsOn = newDeps
	}

	dag.Tasks = expandedTasks
	dag.taskIndex = make(map[string]int, len(expandedTasks))
	for i, task := range expandedTasks {
		if _, ok := dag.taskIndex[task.ID]; !ok {
			dag.taskIndex[task.ID] = i
		}
	}

	return &dag, nil
}

// Validate checks the schedule, trigger, and dependency graph of the DAG.
func (d *DAGDef) Validate() error {
	if d.ID == "" {
		return fmt.Errorf("DAG ID cannot be empty")
	}
	if !validWorkflowID(d.ID) {
		return fmt.Errorf("invalid DAG ID %q", d.ID)
	}

	if len(d.Tasks) == 0 {
		return fmt.Errorf("DAG %s has no tasks defined", d.ID)
	}

	if d.Schedule != "" && d.Schedule != "workflow_dispatch" {
		if _, err := cronParser.Parse(d.Schedule); err != nil {
			return fmt.Errorf("invalid cron schedule %q for DAG %s: %w", d.Schedule, d.ID, err)
		}
	}
	if d.Trigger != nil {
		if err := d.Trigger.validate(d.ID); err != nil {
			return err
		}
	}
	if d.Autoscaler != nil && (d.Autoscaler.ScaleUpThreshold < 0 || d.Autoscaler.MaxCloudWorkers < 0) {
		return fmt.Errorf("DAG %s autoscaler overrides must be non-negative", d.ID)
	}

	taskMap := make(map[string][]string, len(d.Tasks))
	for _, t := range d.Tasks {
		if t.ID == "" {
			return fmt.Errorf("DAG %s contains a task with an empty ID", d.ID)
		}
		if !validWorkflowID(t.ID) {
			return fmt.Errorf("DAG %s contains an invalid task ID %q", d.ID, t.ID)
		}
		if reservedMapGenerationID.MatchString(t.ID) {
			return fmt.Errorf("task ID %q uses the reserved map-generation namespace", t.ID)
		}
		if _, exists := taskMap[t.ID]; exists {
			return fmt.Errorf("DAG %s contains duplicate task ID: %s", d.ID, t.ID)
		}
		if err := validateTask(t); err != nil {
			return err
		}
		dependencies := t.DependsOn
		if t.Type == "map" && !slices.Contains(dependencies, t.MapOver) {
			dependencies = append(slices.Clone(dependencies), t.MapOver)
		}
		taskMap[t.ID] = dependencies
	}

	for _, t := range d.Tasks {
		for _, dep := range taskMap[t.ID] {
			if dep == t.ID {
				return fmt.Errorf("task %s depends on itself", t.ID)
			}
			if _, exists := taskMap[dep]; !exists {
				return fmt.Errorf("task %s depends on unknown task %s", t.ID, dep)
			}
		}
	}

	// Detect Circular Dependencies using DFS state: 0=unvisited, 1=visiting, 2=visited
	state := make(map[string]int)
	var hasCycle func(taskID string) bool
	hasCycle = func(taskID string) bool {
		if state[taskID] == 1 {
			return true // Cycle detected
		}
		if state[taskID] == 2 {
			return false // Already verified clean
		}

		state[taskID] = 1 // Mark as visiting

		for _, dep := range taskMap[taskID] {
			if hasCycle(dep) {
				return true
			}
		}

		state[taskID] = 2 // Mark as completed
		return false
	}

	for _, t := range d.Tasks {
		if hasCycle(t.ID) {
			return fmt.Errorf("circular dependency detected involving task %s", t.ID)
		}
	}

	return nil
}

func validWorkflowID(id string) bool {
	return id != "." && id != ".." && workflowID.MatchString(id)
}

func validateTask(t TaskDef) error {
	switch t.Type {
	case "", "command": // An omitted type defaults to command execution.
	case "map":
		if t.MapOver == "" {
			return fmt.Errorf("task %s is type 'map' but missing 'map_over' property", t.ID)
		}
	case "wait_event":
		if err := t.WaitFor.validate(t); err != nil {
			return err
		}
	case "trigger_dag":
		if !validWorkflowID(t.DagID) {
			return fmt.Errorf("task %s: a valid 'dag_id' is required for type 'trigger_dag'", t.ID)
		}
	default:
		return fmt.Errorf("task %s: unsupported task type %q", t.ID, t.Type)
	}
	if t.WaitFor != nil && t.Type != "wait_event" {
		return fmt.Errorf("task %s: wait_for requires type wait_event", t.ID)
	}
	if len(t.ChildInputs) > 0 && t.Type != "trigger_dag" {
		return fmt.Errorf("task %s: child_inputs requires type trigger_dag", t.ID)
	}
	if t.When != nil && (t.When.Input == "" || t.When.Equals == nil) {
		return fmt.Errorf("task %s: when requires input and equals", t.ID)
	}
	if (t.Type == "map" || t.StaticItem != nil) && strings.Contains(t.Command, "{{item}}") {
		return fmt.Errorf("task %s: use the quoted $NAGARE_MAP_ITEM environment variable instead of {{item}}", t.ID)
	}
	if t.Retries < 0 || t.RetryDelaySeconds < 0 || t.TimeoutSeconds < 0 {
		return fmt.Errorf("task %s: retries, retry_delay_seconds, and timeout_seconds must be non-negative", t.ID)
	}
	if t.Image != "" {
		if t.Type == "trigger_dag" {
			return fmt.Errorf("task %s: 'image' cannot be used with type 'trigger_dag'", t.ID)
		}
		if t.Command == "" {
			return fmt.Errorf("task %s: 'command' is required when 'image' is set", t.ID)
		}
	}
	if t.Resources != nil {
		if t.Image == "" {
			return fmt.Errorf("task %s: 'resources' requires 'image' to be set", t.ID)
		}
		if err := validateResources(t.ID, t.Resources); err != nil {
			return err
		}
	}
	if len(t.Volumes) > 0 && t.Image == "" {
		return fmt.Errorf("task %s: 'volumes' requires 'image' to be set", t.ID)
	}
	if t.Workdir != "" && t.Image == "" {
		return fmt.Errorf("task %s: 'workdir' requires 'image' to be set", t.ID)
	}
	if (t.NetworkMode != "" || t.ReadOnlyRootFS) && t.Image == "" {
		return fmt.Errorf("task %s: 'network_mode' and 'read_only_rootfs' require 'image' to be set", t.ID)
	}
	if t.NetworkMode != "" && t.NetworkMode != "default" && t.NetworkMode != "none" {
		return fmt.Errorf("task %s: network_mode must be \"default\" or \"none\"", t.ID)
	}
	for _, vol := range t.Volumes {
		if err := validateVolume(t.ID, vol); err != nil {
			return err
		}
	}
	return nil
}

// validateResources checks that resource limit values are well-formed.
func validateResources(taskID string, r *ResourcesDef) error {
	if r.PidsLimit < 0 {
		return fmt.Errorf("task %s: resources.pids_limit must be non-negative", taskID)
	}
	if r.CPUs != "" {
		v, err := strconv.ParseFloat(r.CPUs, 64)
		if err != nil || v <= 0 || math.IsNaN(v) || math.IsInf(v, 0) {
			return fmt.Errorf("task %s: resources.cpus must be a positive number (got %q)", taskID, r.CPUs)
		}
	}
	if r.Memory != "" {
		if !memoryLimit.MatchString(r.Memory) {
			return fmt.Errorf("task %s: resources.memory must be a number with optional suffix b/k/m/g (got %q)", taskID, r.Memory)
		}
	}
	if r.GPUs != "" {
		if r.GPUs != "all" {
			v, err := strconv.Atoi(r.GPUs)
			if err != nil || v < 0 {
				return fmt.Errorf("task %s: resources.gpus must be \"all\" or a non-negative integer (got %q)", taskID, r.GPUs)
			}
		}
	}
	return nil
}

// validateVolume checks that a volume mount string has the expected format.
func validateVolume(taskID, vol string) error {
	parts := strings.Split(vol, ":")
	if len(parts) < 2 || len(parts) > 3 {
		return fmt.Errorf("task %s: invalid volume %q — expected host_path:container_path[:ro|rw]", taskID, vol)
	}
	if parts[0] == "" || parts[1] == "" {
		return fmt.Errorf("task %s: invalid volume %q — host and container paths must be non-empty", taskID, vol)
	}
	if len(parts) == 3 && parts[2] != "ro" && parts[2] != "rw" {
		return fmt.Errorf("task %s: invalid volume mode %q — must be 'ro' or 'rw'", taskID, parts[2])
	}
	return nil
}
