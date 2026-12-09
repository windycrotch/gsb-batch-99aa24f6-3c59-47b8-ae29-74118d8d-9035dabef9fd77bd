package workflow

import (
	"encoding/json"
	"fmt"
	"path"
	"regexp"
	"sort"
	"strings"
)

const containerWorkspaceRoot = "/workspace"

// TaskOutputs declares scalar variables and workspace files produced by a task.
type TaskOutputs struct {
	Vars  []string          `yaml:"vars,omitempty" json:"vars,omitempty"`
	Files map[string]string `yaml:"files,omitempty" json:"files,omitempty"`
}

// IsEmpty reports whether no vars or files are configured.
func (o TaskOutputs) IsEmpty() bool {
	return len(o.Vars) == 0 && len(o.Files) == 0
}

// TaskOutputValues holds resolved scalar vars and file paths produced by a completed task run.
type TaskOutputValues struct {
	Vars  map[string]string `json:"vars,omitempty"`
	Files map[string]string `json:"files,omitempty"`
}

// OutputEntry is a sorted key/value item from TaskOutputValues.
type OutputEntry struct {
	Kind  string
	Key   string
	Value string
}

// DecodeTaskOutputValues decodes serialized outputs JSON if non-empty and containing at least one entry.
func DecodeTaskOutputValues(rawJSON string) *TaskOutputValues {
	if strings.TrimSpace(rawJSON) == "" {
		return nil
	}
	var vals TaskOutputValues
	if err := json.Unmarshal([]byte(rawJSON), &vals); err != nil {
		return nil
	}
	if len(vals.Vars) == 0 && len(vals.Files) == 0 {
		return nil
	}
	return &vals
}

// SortedEntries returns all var and file outputs sorted deterministically by key.
func (v *TaskOutputValues) SortedEntries() []OutputEntry {
	if v == nil {
		return nil
	}
	out := make([]OutputEntry, 0, len(v.Vars)+len(v.Files))
	appendSorted := func(kind string, m map[string]string) {
		if len(m) == 0 {
			return
		}
		keys := make([]string, 0, len(m))
		for k := range m {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			out = append(out, OutputEntry{Kind: kind, Key: k, Value: m[k]})
		}
	}
	appendSorted("var", v.Vars)
	appendSorted("file", v.Files)
	return out
}

// OutputRef identifies a task output reference found inside `env` or `if` expressions.
type OutputRef struct {
	TaskID string
	Kind   string // "vars" or "files"
	Key    string
	Raw    string
}

var (
	bracedOutputRe = regexp.MustCompile(`\$\{\s*outputs\.([A-Za-z0-9_-]+)\.(vars|files)\.([A-Za-z0-9_-]+)\s*\}`)
	curlyOutputRe  = regexp.MustCompile(`\{\{\s*outputs\.([A-Za-z0-9_-]+)\.(vars|files)\.([A-Za-z0-9_-]+)\s*\}\}`)
	bareOutputRe   = regexp.MustCompile(`(?:^|[^A-Za-z0-9_.])outputs\.([A-Za-z0-9_-]+)\.(vars|files)\.([A-Za-z0-9_-]+)(?:$|[^A-Za-z0-9_.])`)
)

func validateOutputIdentifier(name string) error {
	if !isIdentifier(name) {
		return fmt.Errorf("output name %q must start with A-Z/a-z/_ and contain only letters, digits, or _", name)
	}
	return nil
}

// NormalizeWorkspaceFilePath resolves a declared output file path to an in-container
// "/workspace/..." path and a clean relative path under hostWorkspace.
func NormalizeWorkspaceFilePath(raw string) (containerPath, relWorkspacePath string, err error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || strings.ContainsRune(trimmed, 0) {
		return "", "", fmt.Errorf("output file path must not be empty")
	}
	slash := strings.ReplaceAll(trimmed, "\\", "/")

	var rel string
	if strings.HasPrefix(slash, "/") {
		cleanAbs := path.Clean(slash)
		if cleanAbs == containerWorkspaceRoot {
			return "", "", fmt.Errorf("output file path %q must point to a file inside %s, not the root directory", raw, containerWorkspaceRoot)
		}
		prefix := containerWorkspaceRoot + "/"
		if !strings.HasPrefix(cleanAbs, prefix) {
			return "", "", fmt.Errorf("output file path %q must reside inside %s", raw, containerWorkspaceRoot)
		}
		rel = strings.TrimPrefix(cleanAbs, prefix)
	} else {
		cleanRel := path.Clean(slash)
		if cleanRel == "." || cleanRel == ".." || strings.HasPrefix(cleanRel, "../") || strings.HasPrefix(cleanRel, "/") {
			return "", "", fmt.Errorf("output file path %q must stay inside %s", raw, containerWorkspaceRoot)
		}
		rel = cleanRel
	}

	return containerWorkspaceRoot + "/" + rel, rel, nil
}

func normalizeAndValidateTaskOutputs(taskID string, out *TaskOutputs) error {
	if out.IsEmpty() {
		return nil
	}

	seenVars := make(map[string]struct{}, len(out.Vars))
	cleanVars := make([]string, 0, len(out.Vars))
	for _, rawName := range out.Vars {
		name := strings.TrimSpace(rawName)
		if err := validateOutputIdentifier(name); err != nil {
			return fmt.Errorf("task %q outputs.vars: %w", taskID, err)
		}
		if _, dup := seenVars[name]; dup {
			return fmt.Errorf("task %q outputs.vars contains duplicate key %q", taskID, name)
		}
		seenVars[name] = struct{}{}
		cleanVars = append(cleanVars, name)
	}
	out.Vars = cleanVars

	if len(out.Files) > 0 {
		cleanFiles := make(map[string]string, len(out.Files))
		for rawKey, rawPath := range out.Files {
			key := strings.TrimSpace(rawKey)
			if err := validateOutputIdentifier(key); err != nil {
				return fmt.Errorf("task %q outputs.files: %w", taskID, err)
			}
			if _, dup := cleanFiles[key]; dup {
				return fmt.Errorf("task %q outputs.files contains duplicate key %q", taskID, key)
			}
			containerPath, _, err := NormalizeWorkspaceFilePath(rawPath)
			if err != nil {
				return fmt.Errorf("task %q outputs.files[%q]: %w", taskID, key, err)
			}
			cleanFiles[key] = containerPath
		}
		out.Files = cleanFiles
	}

	return nil
}

// ExtractOutputRefs finds all outputs.<task>.<vars|files>.<key> references in s.
func ExtractOutputRefs(s string) []OutputRef {
	if !strings.Contains(s, "outputs.") {
		return nil
	}
	var refs []OutputRef
	seen := make(map[string]struct{})
	addRef := func(taskID, kind, key, raw string) {
		sig := taskID + "." + kind + "." + key
		if _, ok := seen[sig]; ok {
			return
		}
		seen[sig] = struct{}{}
		refs = append(refs, OutputRef{
			TaskID: taskID,
			Kind:   kind,
			Key:    key,
			Raw:    raw,
		})
	}

	for _, re := range []*regexp.Regexp{bracedOutputRe, curlyOutputRe, bareOutputRe} {
		for _, m := range re.FindAllStringSubmatch(s, -1) {
			if len(m) >= 4 {
				addRef(m[1], m[2], m[3], m[0])
			}
		}
	}
	return refs
}

// LookupOutputValue resolves (taskID, kind, key) against task outputs, falling back to declared file paths.
func LookupOutputValue(outputsByTask map[string]*TaskOutputValues, taskID, kind, key string) (string, bool) {
	if outputsByTask == nil {
		return "", false
	}
	vals := outputsByTask[taskID]
	if vals == nil {
		return "", false
	}
	switch kind {
	case "vars":
		v, ok := vals.Vars[key]
		return v, ok
	case "files":
		v, ok := vals.Files[key]
		return v, ok
	default:
		return "", false
	}
}

// ResolveOutputRefs substitutes ${outputs.<task>.(vars|files).<key>} and {{ outputs.<task>.(vars|files).<key> }}
// in a single pass so output values themselves are never re-expanded.
func ResolveOutputRefs(input string, outputsByTask map[string]*TaskOutputValues) string {
	if !strings.Contains(input, "outputs.") {
		return input
	}

	replaceOne := func(s string, re *regexp.Regexp) string {
		locs := re.FindAllStringSubmatchIndex(s, -1)
		if len(locs) == 0 {
			return s
		}
		var sb strings.Builder
		last := 0
		for _, loc := range locs {
			sb.WriteString(s[last:loc[0]])
			taskID := s[loc[2]:loc[3]]
			kind := s[loc[4]:loc[5]]
			key := s[loc[6]:loc[7]]
			val, ok := LookupOutputValue(outputsByTask, taskID, kind, key)
			if ok {
				sb.WriteString(val)
			}
			last = loc[1]
		}
		sb.WriteString(s[last:])
		return sb.String()
	}

	// Replace ${...} first, then {{ ... }} cleanly in separate passes over remaining tokens.
	out := replaceOne(input, bracedOutputRe)
	out = replaceOne(out, curlyOutputRe)
	return out
}

func validateTaskOutputReferences(wf *Workflow) error {
	ancestors := computeTransitiveAncestors(wf)

	taskByID := make(map[string]Task, len(wf.Tasks))
	for _, t := range wf.Tasks {
		taskByID[t.ID] = t
	}

	for _, t := range wf.Tasks {
		var sources []string
		if t.If != "" {
			sources = append(sources, t.If)
		}
		envKeys := make([]string, 0, len(t.Env))
		for k := range t.Env {
			envKeys = append(envKeys, k)
		}
		sort.Strings(envKeys)
		for _, k := range envKeys {
			sources = append(sources, t.Env[k])
		}

		for _, src := range sources {
			for _, ref := range ExtractOutputRefs(src) {
				if ref.TaskID == t.ID {
					return fmt.Errorf("task %q cannot reference its own outputs", t.ID)
				}
				upstream, exists := taskByID[ref.TaskID]
				if !exists {
					return fmt.Errorf("task %q references outputs of unknown task %q", t.ID, ref.TaskID)
				}
				if !ancestors[t.ID][ref.TaskID] {
					return fmt.Errorf("task %q references outputs of %q, which is not in its depends_on chain", t.ID, ref.TaskID)
				}
				switch ref.Kind {
				case "vars":
					if !containsString(upstream.Outputs.Vars, ref.Key) {
						return fmt.Errorf("task %q references undeclared output var %q on task %q", t.ID, ref.Key, ref.TaskID)
					}
				case "files":
					if _, ok := upstream.Outputs.Files[ref.Key]; !ok {
						return fmt.Errorf("task %q references undeclared output file %q on task %q", t.ID, ref.Key, ref.TaskID)
					}
				}
			}
		}
	}
	return nil
}

func computeTransitiveAncestors(wf *Workflow) map[string]map[string]bool {
	directDeps := make(map[string][]string, len(wf.Tasks))
	for _, t := range wf.Tasks {
		directDeps[t.ID] = t.DependsOn
	}

	ancestors := make(map[string]map[string]bool, len(wf.Tasks))
	var visit func(id string, seen map[string]bool, acc map[string]bool)
	visit = func(id string, seen map[string]bool, acc map[string]bool) {
		for _, dep := range directDeps[id] {
			if seen[dep] {
				continue
			}
			seen[dep] = true
			acc[dep] = true
			visit(dep, seen, acc)
		}
	}

	for _, t := range wf.Tasks {
		acc := make(map[string]bool)
		visit(t.ID, make(map[string]bool), acc)
		ancestors[t.ID] = acc
	}
	return ancestors
}

func containsString(list []string, target string) bool {
	for _, item := range list {
		if item == target {
			return true
		}
	}
	return false
}
