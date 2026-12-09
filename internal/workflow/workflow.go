package workflow

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"gopkg.in/yaml.v3"

	"freud/internal/cron"
)

const (
	RuntimePython  = "python"
	RuntimeJS      = "js"
	RuntimeShell   = "shell"
	RuntimeSubflow = "subflow"

	WhenOnSuccess = "on_success"
	WhenOnFailure = "on_failure"
	WhenAlways    = "always"
)

// Workflow represents a parsed YAML pipeline definition.
type Workflow struct {
	Name        string   `yaml:"name"`
	Cron        string   `yaml:"cron,omitempty"`
	Concurrency int      `yaml:"concurrency,omitempty"`
	Include     []string `yaml:"include,omitempty"`
	Tasks       []Task   `yaml:"tasks"`
	BaseDir     string   `yaml:"-"`
}

// WorkflowEntry describes a workflow YAML file discovered in a flows directory.
type WorkflowEntry struct {
	FileName string
	FilePath string
	RawYAML  string
	Workflow *Workflow
	ParseErr error
}

// Task represents a single unit of execution within a workflow.
type Task struct {
	ID           string            `yaml:"id"`
	Runtime      string            `yaml:"runtime,omitempty"`
	Image        string            `yaml:"image,omitempty"`
	Flow         string            `yaml:"flow,omitempty"`
	Wait         *bool             `yaml:"wait,omitempty"`
	When         string            `yaml:"when,omitempty"`
	If           string            `yaml:"if,omitempty"`
	Timeout      string            `yaml:"timeout,omitempty"`
	Retries      int               `yaml:"retries,omitempty"`
	RetryDelay   string            `yaml:"retry_delay,omitempty"`
	Dependencies []string          `yaml:"dependencies,omitempty"`
	Include      []string          `yaml:"include,omitempty"`
	DependsOn    []string          `yaml:"depends_on,omitempty"`
	Env          map[string]string `yaml:"env,omitempty"`
	Outputs      TaskOutputs       `yaml:"outputs,omitempty"`
	Script       string            `yaml:"script,omitempty"`
	BaseDir      string            `yaml:"-"`
}

// ShouldWait returns true if a subflow task should block until the child workflow completes.
func (t Task) ShouldWait() bool {
	return t.Wait == nil || *t.Wait
}

// NormalizedWhen returns the effective trigger rule ("on_success", "on_failure", or "always").
func (t Task) NormalizedWhen() string {
	w := strings.ToLower(strings.TrimSpace(t.When))
	if w == "" {
		return WhenOnSuccess
	}
	return w
}

// TimeoutDuration parses the configured task timeout (0 if unset).
func (t Task) TimeoutDuration() time.Duration {
	if strings.TrimSpace(t.Timeout) == "" {
		return 0
	}
	d, err := time.ParseDuration(strings.TrimSpace(t.Timeout))
	if err != nil || d <= 0 {
		return 0
	}
	return d
}

// RetryDelayDuration parses the configured retry delay (0 if unset).
func (t Task) RetryDelayDuration() time.Duration {
	if strings.TrimSpace(t.RetryDelay) == "" {
		return 0
	}
	d, err := time.ParseDuration(strings.TrimSpace(t.RetryDelay))
	if err != nil || d < 0 {
		return 0
	}
	return d
}

// ParseFile reads and validates a workflow YAML file from disk.
func ParseFile(path string) (*Workflow, error) {
	absPath, err := filepath.Abs(path)
	if err != nil {
		return nil, fmt.Errorf("resolve workflow path %q: %w", path, err)
	}
	data, err := os.ReadFile(absPath)
	if err != nil {
		return nil, fmt.Errorf("read workflow file %q: %w", path, err)
	}
	wf, err := Parse(data)
	if err != nil {
		return nil, err
	}
	wf.BaseDir = filepath.Dir(absPath)
	return wf, nil
}

// Parse unmarshals YAML bytes into a Workflow and validates its structure and DAG.
func Parse(data []byte) (*Workflow, error) {
	var wf Workflow
	if err := yaml.Unmarshal(data, &wf); err != nil {
		return nil, fmt.Errorf("parse workflow YAML: %w", err)
	}
	if wf.BaseDir == "" {
		wf.BaseDir = "."
	}
	if err := wf.Validate(); err != nil {
		return nil, err
	}
	return &wf, nil
}

// Validate checks workflow fields, task definitions, references, and dependency cycles.
func (w *Workflow) Validate() error {
	if strings.TrimSpace(w.Name) == "" {
		return fmt.Errorf("workflow name must not be empty")
	}
	w.Cron = strings.TrimSpace(w.Cron)
	if w.Cron != "" {
		if err := cron.Validate(w.Cron); err != nil {
			return fmt.Errorf("workflow %q: %w", w.Name, err)
		}
	}
	if w.Concurrency < 0 {
		return fmt.Errorf("workflow %q concurrency must be >= 0", w.Name)
	}
	if len(w.Tasks) == 0 {
		return fmt.Errorf("workflow %q must define at least one task", w.Name)
	}
	if err := validateIncludePaths(w.Include); err != nil {
		return fmt.Errorf("workflow %q: %w", w.Name, err)
	}

	taskByID := make(map[string]Task, len(w.Tasks))
	for i := range w.Tasks {
		t := &w.Tasks[i]
		if err := validateTaskID(t.ID); err != nil {
			return fmt.Errorf("task at index %d: %w", i, err)
		}
		if _, exists := taskByID[t.ID]; exists {
			return fmt.Errorf("duplicate task id %q", t.ID)
		}

		t.Flow = strings.TrimSpace(t.Flow)
		t.Image = strings.TrimSpace(t.Image)
		t.When = strings.ToLower(strings.TrimSpace(t.When))
		t.If = strings.TrimSpace(t.If)
		t.Timeout = strings.TrimSpace(t.Timeout)
		t.RetryDelay = strings.TrimSpace(t.RetryDelay)
		if strings.ContainsAny(t.Image, " \t\r\n") {
			return fmt.Errorf("task %q image %q must not contain whitespace", t.ID, t.Image)
		}
		if t.When != "" && t.When != WhenOnSuccess && t.When != WhenOnFailure && t.When != WhenAlways {
			return fmt.Errorf("task %q has unsupported when %q (supported: %q, %q, %q)", t.ID, t.When, WhenOnSuccess, WhenOnFailure, WhenAlways)
		}
		if t.Retries < 0 {
			return fmt.Errorf("task %q retries must be >= 0", t.ID)
		}
		if t.Timeout != "" {
			d, err := time.ParseDuration(t.Timeout)
			if err != nil || d <= 0 {
				return fmt.Errorf("task %q has invalid timeout %q: must be positive Go duration (e.g. \"30s\", \"5m\")", t.ID, t.Timeout)
			}
		}
		if t.RetryDelay != "" {
			d, err := time.ParseDuration(t.RetryDelay)
			if err != nil || d < 0 {
				return fmt.Errorf("task %q has invalid retry_delay %q: must be non-negative Go duration (e.g. \"5s\", \"1m\")", t.ID, t.RetryDelay)
			}
		}
		if t.If != "" {
			if err := ValidateCondition(t.If); err != nil {
				return fmt.Errorf("task %q has invalid if expression: %w", t.ID, err)
			}
		}

		if t.Flow != "" {
			if t.Flow == w.Name {
				return fmt.Errorf("task %q cannot invoke its own workflow %q", t.ID, t.Flow)
			}
			if t.Runtime != "" && t.Runtime != RuntimeSubflow {
				return fmt.Errorf("task %q with flow %q cannot also set runtime %q", t.ID, t.Flow, t.Runtime)
			}
			if t.Image != "" || len(t.Dependencies) > 0 || len(t.Include) > 0 || strings.TrimSpace(t.Script) != "" {
				return fmt.Errorf("task %q with flow %q cannot set image, dependencies, include, or script", t.ID, t.Flow)
			}
			if !t.Outputs.IsEmpty() {
				return fmt.Errorf("task %q with flow %q cannot set outputs", t.ID, t.Flow)
			}
			t.Runtime = RuntimeSubflow
			taskByID[t.ID] = *t
			continue
		}

		if t.Wait != nil {
			return fmt.Errorf("task %q wait option is only supported with flow", t.ID)
		}
		if t.Runtime == RuntimeSubflow {
			return fmt.Errorf("task %q with runtime %q must specify flow", t.ID, t.Runtime)
		}

		if t.Runtime == "" {
			if t.Image == "" {
				return fmt.Errorf("task %q must specify either runtime, image, or flow", t.ID)
			}
			t.Runtime = RuntimeShell
		}

		switch t.Runtime {
		case RuntimePython, RuntimeJS:
		case RuntimeShell:
			if t.Image == "" {
				return fmt.Errorf("task %q with runtime %q must specify an image", t.ID, t.Runtime)
			}
			if len(t.Dependencies) > 0 {
				return fmt.Errorf("task %q with runtime %q does not support dependencies", t.ID, t.Runtime)
			}
		default:
			return fmt.Errorf(
				"task %q has unsupported runtime %q (supported: %q, %q, %q, %q)",
				t.ID, t.Runtime, RuntimePython, RuntimeJS, RuntimeShell, RuntimeSubflow,
			)
		}

		for j, pkg := range t.Dependencies {
			trimmed := strings.TrimSpace(pkg)
			if trimmed == "" || strings.ContainsAny(trimmed, "\r\n") {
				return fmt.Errorf("task %q dependency at index %d is invalid", t.ID, j)
			}
			t.Dependencies[j] = trimmed
		}

		if err := validateIncludePaths(t.Include); err != nil {
			return fmt.Errorf("task %q: %w", t.ID, err)
		}

		if err := normalizeAndValidateTaskOutputs(t.ID, &t.Outputs); err != nil {
			return err
		}

		if strings.TrimSpace(t.Script) == "" {
			return fmt.Errorf("task %q script must not be empty", t.ID)
		}
		taskByID[t.ID] = *t
	}

	for _, t := range w.Tasks {
		for _, dep := range t.DependsOn {
			if dep == t.ID {
				return fmt.Errorf("task %q cannot depend on itself", t.ID)
			}
			if _, ok := taskByID[dep]; !ok {
				return fmt.Errorf("task %q depends on unknown task %q", t.ID, dep)
			}
		}
	}

	if _, err := w.TopologicalOrder(); err != nil {
		return err
	}
	if err := validateTaskOutputReferences(w); err != nil {
		return err
	}
	return nil
}

// TopologicalOrder returns tasks ordered such that every dependency runs before its dependents.
// It returns an error if a cycle exists in the dependency graph.
func (w *Workflow) TopologicalOrder() ([]Task, error) {
	taskByID := make(map[string]Task, len(w.Tasks))
	inDegree := make(map[string]int, len(w.Tasks))
	dependents := make(map[string][]string, len(w.Tasks))

	for _, t := range w.Tasks {
		taskByID[t.ID] = t
		inDegree[t.ID] = 0
	}

	for _, t := range w.Tasks {
		seenDeps := make(map[string]struct{}, len(t.DependsOn))
		for _, dep := range t.DependsOn {
			if _, dup := seenDeps[dep]; dup {
				continue
			}
			seenDeps[dep] = struct{}{}
			inDegree[t.ID]++
			dependents[dep] = append(dependents[dep], t.ID)
		}
	}

	queue := make([]string, 0, len(w.Tasks))
	for _, t := range w.Tasks {
		if inDegree[t.ID] == 0 {
			queue = append(queue, t.ID)
		}
	}

	ordered := make([]Task, 0, len(w.Tasks))
	for len(queue) > 0 {
		currID := queue[0]
		queue = queue[1:]
		ordered = append(ordered, taskByID[currID])

		for _, nextID := range dependents[currID] {
			inDegree[nextID]--
			if inDegree[nextID] == 0 {
				queue = append(queue, nextID)
			}
		}
	}

	if len(ordered) != len(w.Tasks) {
		var cyclic []string
		for _, t := range w.Tasks {
			if inDegree[t.ID] > 0 {
				cyclic = append(cyclic, t.ID)
			}
		}
		return nil, fmt.Errorf("dependency cycle detected involving tasks: %s", strings.Join(cyclic, ", "))
	}

	return ordered, nil
}

func validateTaskID(id string) error {
	if strings.TrimSpace(id) == "" {
		return fmt.Errorf("task id must not be empty")
	}
	if id == "." || id == ".." {
		return fmt.Errorf("invalid task id %q", id)
	}
	if strings.ContainsAny(id, "/\\ \t\r\n") {
		return fmt.Errorf("task id %q must not contain whitespace or path separators", id)
	}
	return nil
}

func validateIncludePaths(paths []string) error {
	for i, raw := range paths {
		trimmed := strings.TrimSpace(raw)
		if trimmed == "" || strings.ContainsAny(trimmed, "\r\n") {
			return fmt.Errorf("include path at index %d is empty", i)
		}
		if filepath.IsAbs(trimmed) || strings.HasPrefix(trimmed, "/") || strings.HasPrefix(trimmed, "\\") {
			return fmt.Errorf("include path %q must be relative", raw)
		}
		clean := filepath.ToSlash(filepath.Clean(trimmed))
		if clean == "." || clean == ".." || strings.HasPrefix(clean, "../") {
			return fmt.Errorf("include path %q must stay inside the workflow directory", raw)
		}
		paths[i] = clean
	}
	return nil
}

// LoadDir scans a directory for .yaml/.yml workflow files, returning sorted entries.
// Individual parse errors are captured in WorkflowEntry.ParseErr so callers can display them.
func LoadDir(dir string) ([]WorkflowEntry, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("read flows directory %q: %w", dir, err)
	}

	var result []WorkflowEntry
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		ext := strings.ToLower(filepath.Ext(entry.Name()))
		if ext != ".yaml" && ext != ".yml" {
			continue
		}

		fullPath := filepath.Join(dir, entry.Name())
		rawBytes, readErr := os.ReadFile(fullPath)
		item := WorkflowEntry{
			FileName: entry.Name(),
			FilePath: fullPath,
			RawYAML:  string(rawBytes),
		}
		if readErr != nil {
			item.ParseErr = readErr
		} else {
			wf, parseErr := Parse(rawBytes)
			if parseErr != nil {
				item.ParseErr = parseErr
			} else {
				absPath, absErr := filepath.Abs(fullPath)
				if absErr == nil {
					wf.BaseDir = filepath.Dir(absPath)
				}
				item.Workflow = wf
			}
		}
		result = append(result, item)
	}

	sort.Slice(result, func(i, j int) bool {
		return result[i].FileName < result[j].FileName
	})
	return result, nil
}

// FindByName locates and parses a workflow by its `name` field inside flowsDir.
func FindByName(flowsDir, flowName string) (*Workflow, error) {
	entries, err := LoadDir(flowsDir)
	if err != nil {
		return nil, err
	}

	var matched *Workflow
	for _, entry := range entries {
		if entry.ParseErr != nil || entry.Workflow == nil {
			continue
		}
		if entry.Workflow.Name == flowName {
			if matched != nil {
				return nil, fmt.Errorf("duplicate workflow name %q found in %q", flowName, flowsDir)
			}
			matched = entry.Workflow
		}
	}
	if matched == nil {
		return nil, fmt.Errorf("subflow %q not found in %q", flowName, flowsDir)
	}
	return matched, nil
}
