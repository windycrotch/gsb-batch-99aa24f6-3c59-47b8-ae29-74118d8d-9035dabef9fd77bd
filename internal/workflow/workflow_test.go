package workflow

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestParseAndTopologicalOrder(t *testing.T) {
	yamlData := `
name: test-pipeline
tasks:
  - id: second
    runtime: js
    depends_on: [first]
    script: console.log("second")
  - id: first
    runtime: python
    script: print("first")
  - id: third
    runtime: python
    depends_on: [first, second]
    script: print("third")
`
	wf, err := Parse([]byte(yamlData))
	if err != nil {
		t.Fatalf("unexpected parse error: %v", err)
	}

	ordered, err := wf.TopologicalOrder()
	if err != nil {
		t.Fatalf("unexpected topological order error: %v", err)
	}

	if len(ordered) != 3 {
		t.Fatalf("expected 3 tasks, got %d", len(ordered))
	}
	if ordered[0].ID != "first" || ordered[1].ID != "second" || ordered[2].ID != "third" {
		t.Fatalf("unexpected order: %s, %s, %s", ordered[0].ID, ordered[1].ID, ordered[2].ID)
	}
}

func TestParseValidationErrors(t *testing.T) {
	cases := []struct {
		name    string
		yaml    string
		wantErr string
	}{
		{
			name:    "empty name",
			yaml:    "name: \"\"\ntasks:\n  - id: a\n    runtime: python\n    script: print(1)\n",
			wantErr: "workflow name",
		},
		{
			name:    "no tasks",
			yaml:    "name: empty\ntasks: []\n",
			wantErr: "at least one task",
		},
		{
			name:    "duplicate task id",
			yaml:    "name: dup\ntasks:\n  - id: a\n    runtime: python\n    script: print(1)\n  - id: a\n    runtime: js\n    script: console.log(1)\n",
			wantErr: "duplicate task id",
		},
		{
			name:    "unsupported runtime",
			yaml:    "name: bad-rt\ntasks:\n  - id: a\n    runtime: ruby\n    script: puts 1\n",
			wantErr: "unsupported runtime",
		},
		{
			name:    "unknown dependency",
			yaml:    "name: missing-dep\ntasks:\n  - id: a\n    runtime: python\n    depends_on: [missing]\n    script: print(1)\n",
			wantErr: "unknown task",
		},
		{
			name:    "self dependency",
			yaml:    "name: self-dep\ntasks:\n  - id: a\n    runtime: python\n    depends_on: [a]\n    script: print(1)\n",
			wantErr: "cannot depend on itself",
		},
		{
			name:    "missing runtime and image",
			yaml:    "name: missing-both\ntasks:\n  - id: a\n    script: echo 1\n",
			wantErr: "must specify either runtime, image, or flow",
		},
		{
			name:    "shell runtime without image",
			yaml:    "name: shell-no-img\ntasks:\n  - id: a\n    runtime: shell\n    script: echo 1\n",
			wantErr: "must specify an image",
		},
		{
			name:    "image with whitespace",
			yaml:    "name: bad-img\ntasks:\n  - id: a\n    runtime: python\n    image: \"python:3.13 slim\"\n    script: print(1)\n",
			wantErr: "must not contain whitespace",
		},
		{
			name:    "shell runtime with dependencies",
			yaml:    "name: shell-deps\ntasks:\n  - id: a\n    runtime: shell\n    image: alpine:3.20\n    dependencies: [curl]\n    script: echo 1\n",
			wantErr: "does not support dependencies",
		},
		{
			name:    "empty dependency entry",
			yaml:    "name: empty-dep\ntasks:\n  - id: a\n    runtime: python\n    dependencies: [\"   \"]\n    script: print(1)\n",
			wantErr: "dependency at index 0 is invalid",
		},
		{
			name:    "absolute include path",
			yaml:    "name: abs-inc\ninclude: [/etc/passwd]\ntasks:\n  - id: a\n    runtime: python\n    script: print(1)\n",
			wantErr: "must be relative",
		},
		{
			name:    "traversal include path",
			yaml:    "name: trav-inc\ntasks:\n  - id: a\n    runtime: python\n    include: [../secret.py]\n    script: print(1)\n",
			wantErr: "must stay inside",
		},
		{
			name:    "empty include path",
			yaml:    "name: empty-inc\ntasks:\n  - id: a\n    runtime: python\n    include: [\"  \"]\n    script: print(1)\n",
			wantErr: "include path at index 0 is empty",
		},
		{
			name: "cycle detection",
			yaml: `name: cycle
tasks:
  - id: a
    runtime: python
    depends_on: [b]
    script: print("a")
  - id: b
    runtime: js
    depends_on: [a]
    script: console.log("b")
`,
			wantErr: "dependency cycle detected",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Parse([]byte(tc.yaml))
			if err == nil {
				t.Fatalf("expected error containing %q, got nil", tc.wantErr)
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("expected error containing %q, got %q", tc.wantErr, err.Error())
			}
		})
	}
}

func TestParseCustomImages(t *testing.T) {
	yamlData := `
name: custom-images
tasks:
  - id: py
    runtime: python
    image: python:3.13-slim
    script: print("ok")
  - id: sh_only
    image: alpine:3.20
    depends_on: [py]
    script: echo "ok"
`
	wf, err := Parse([]byte(yamlData))
	if err != nil {
		t.Fatalf("unexpected parse error: %v", err)
	}
	if wf.Tasks[0].Image != "python:3.13-slim" || wf.Tasks[0].Runtime != RuntimePython {
		t.Fatalf("unexpected first task: %+v", wf.Tasks[0])
	}
	if wf.Tasks[1].Image != "alpine:3.20" || wf.Tasks[1].Runtime != RuntimeShell {
		t.Fatalf("unexpected second task: %+v", wf.Tasks[1])
	}
}

func TestParseCronValidation(t *testing.T) {
	valid := "name: cron-ok\ncron: \"*/10 * * * *\"\ntasks:\n  - id: t1\n    runtime: python\n    script: print(1)\n"
	wf, err := Parse([]byte(valid))
	if err != nil {
		t.Fatalf("unexpected error for valid cron: %v", err)
	}
	if wf.Cron != "*/10 * * * *" {
		t.Fatalf("expected cron preserved, got %q", wf.Cron)
	}

	invalid := "name: cron-bad\ncron: \"99 * * * *\"\ntasks:\n  - id: t1\n    runtime: python\n    script: print(1)\n"
	if _, err := Parse([]byte(invalid)); err == nil {
		t.Fatalf("expected error for invalid cron")
	}
}

func TestParseFlowsDir(t *testing.T) {
	flowsDir := filepath.Join("..", "..", "flows")
	entries, err := LoadDir(flowsDir)
	if err != nil {
		t.Fatalf("LoadDir failed: %v", err)
	}
	if len(entries) < 3 {
		t.Fatalf("expected at least 3 flows in %s, got %d", flowsDir, len(entries))
	}
	for _, entry := range entries {
		if entry.ParseErr != nil {
			t.Fatalf("flow %q failed to parse: %v", entry.FileName, entry.ParseErr)
		}
		if entry.Workflow == nil {
			t.Fatalf("flow %q returned nil workflow", entry.FileName)
		}
	}
}

func TestParseSubflowValidationAndFindByName(t *testing.T) {
	valid := `
name: parent-flow
tasks:
  - id: call_child
    flow: child-flow
    wait: false
    env:
      FOO: bar
`
	wf, err := Parse([]byte(valid))
	if err != nil {
		t.Fatalf("unexpected parse error: %v", err)
	}
	if wf.Tasks[0].Runtime != RuntimeSubflow || wf.Tasks[0].ShouldWait() {
		t.Fatalf("unexpected subflow task: %+v", wf.Tasks[0])
	}

	invalidCases := []struct {
		name string
		yaml string
		want string
	}{
		{
			name: "self call",
			yaml: "name: loop\ntasks:\n  - id: a\n    flow: loop\n",
			want: "cannot invoke its own workflow",
		},
		{
			name: "flow with script",
			yaml: "name: bad\ntasks:\n  - id: a\n    flow: other\n    script: echo 1\n",
			want: "cannot set image, dependencies, include, or script",
		},
		{
			name: "wait without flow",
			yaml: "name: bad\ntasks:\n  - id: a\n    runtime: python\n    wait: true\n    script: print(1)\n",
			want: "wait option is only supported with flow",
		},
	}
	for _, tc := range invalidCases {
		if _, err := Parse([]byte(tc.yaml)); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Fatalf("%s: expected error containing %q, got %v", tc.name, tc.want, err)
		}
	}

	dir := t.TempDir()
	childYAML := "name: child-flow\ntasks:\n  - id: t1\n    runtime: python\n    script: print(1)\n"
	if err := os.WriteFile(filepath.Join(dir, "child.yaml"), []byte(childYAML), 0o644); err != nil {
		t.Fatalf("write child: %v", err)
	}
	found, err := FindByName(dir, "child-flow")
	if err != nil || found.Name != "child-flow" {
		t.Fatalf("FindByName failed: %+v, err=%v", found, err)
	}
	if _, err := FindByName(dir, "missing-flow"); err == nil {
		t.Fatalf("expected error for missing subflow")
	}
}

func TestDAGFieldsAndConditionValidation(t *testing.T) {
	validYAML := `
name: advanced-dag
concurrency: 3
tasks:
  - id: a
    runtime: python
    timeout: "2m"
    retries: 2
    retry_delay: "50ms"
    if: "(${ENV_NAME} == 'prod' || MODE == 'staging') && !${DRY_RUN}"
    script: print(1)
  - id: b
    runtime: shell
    image: alpine:3.20
    depends_on: [a]
    when: on_failure
    script: echo fail
  - id: c
    runtime: js
    depends_on: [a]
    when: always
    script: console.log(1)
`
	wf, err := Parse([]byte(validYAML))
	if err != nil {
		t.Fatalf("expected valid advanced DAG, got %v", err)
	}
	if wf.Concurrency != 3 || wf.Tasks[0].Retries != 2 || wf.Tasks[1].NormalizedWhen() != WhenOnFailure {
		t.Fatalf("unexpected parsed fields: %+v", wf)
	}

	invalidCases := []struct {
		name string
		yaml string
		want string
	}{
		{"negative concurrency", "name: bad\nconcurrency: -1\ntasks:\n  - id: a\n    runtime: python\n    script: print(1)\n", "concurrency"},
		{"bad when", "name: bad\ntasks:\n  - id: a\n    runtime: python\n    when: maybe\n    script: print(1)\n", "unsupported when"},
		{"negative retries", "name: bad\ntasks:\n  - id: a\n    runtime: python\n    retries: -1\n    script: print(1)\n", "retries"},
		{"invalid timeout", "name: bad\ntasks:\n  - id: a\n    runtime: python\n    timeout: 0s\n    script: print(1)\n", "invalid timeout"},
		{"invalid retry_delay", "name: bad\ntasks:\n  - id: a\n    runtime: python\n    retry_delay: -1s\n    script: print(1)\n", "invalid retry_delay"},
		{"bad if syntax", "name: bad\ntasks:\n  - id: a\n    runtime: python\n    if: \"'unterminated\"\n    script: print(1)\n", "invalid if expression"},
		{"bad if op", "name: bad\ntasks:\n  - id: a\n    runtime: python\n    if: \"A ==\"\n    script: print(1)\n", "invalid if expression"},
	}
	for _, tc := range invalidCases {
		if _, err := Parse([]byte(tc.yaml)); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Fatalf("%s: expected error containing %q, got %v", tc.name, tc.want, err)
		}
	}

	env := map[string]string{
		"ENV_NAME": "prod",
		"MODE":     "dev",
		"DRY_RUN":  "false",
		"FLAG":     "1",
		"OFF":      "no",
	}
	condCases := []struct {
		expr string
		want bool
	}{
		{"", true},
		{"${ENV_NAME} == 'prod'", true},
		{"${ENV_NAME} != 'dev'", true},
		{"MODE == 'prod'", false},
		{"(${ENV_NAME} == 'prod' || MODE == 'staging') && !${DRY_RUN}", true},
		{"${MISSING_VAR} == ''", true},
		{"${FLAG}", true},
		{"${OFF}", false},
		{"!${OFF} && !${MISSING_VAR}", true},
	}
	for _, tc := range condCases {
		got, err := EvalCondition(tc.expr, env)
		if err != nil || got != tc.want {
			t.Fatalf("EvalCondition(%q) = (%v, %v), want %v", tc.expr, got, err, tc.want)
		}
	}
}

func TestTaskOutputsValidationAndConditionOperators(t *testing.T) {
	validYAML := `
name: orders-pipeline
tasks:
  - id: extract
    runtime: python
    outputs:
      vars: [row_count, status]
      files:
        orders: data/orders.csv
        summary: /workspace/data/summary.json
    script: print(1)
  - id: transform
    runtime: python
    depends_on: [extract]
    env:
      INPUT_FILE: "{{ outputs.extract.files.orders }}"
      EXTRACT_STATUS: "${outputs.extract.vars.status}"
    script: print(2)
  - id: notify
    runtime: python
    depends_on: [transform]
    if: "{{ outputs.extract.vars.row_count }} > 0 && outputs.extract.vars.status == 'ok'"
    env:
      ROW_COUNT: "{{ outputs.extract.vars.row_count }}"
    script: print(3)
`
	wf, err := Parse([]byte(validYAML))
	if err != nil {
		t.Fatalf("expected valid outputs workflow, got %v", err)
	}
	if got := wf.Tasks[0].Outputs.Files["orders"]; got != "/workspace/data/orders.csv" {
		t.Fatalf("expected normalized /workspace path, got %q", got)
	}

	invalidCases := []struct {
		name string
		yaml string
		want string
	}{
		{
			name: "non ancestor reference",
			yaml: "name: bad\ntasks:\n  - id: a\n    runtime: python\n    outputs:\n      vars: [cnt]\n    script: print(1)\n  - id: b\n    runtime: python\n    env:\n      X: \"{{ outputs.a.vars.cnt }}\"\n    script: print(2)\n",
			want: "not in its depends_on chain",
		},
		{
			name: "undeclared var reference",
			yaml: "name: bad\ntasks:\n  - id: a\n    runtime: python\n    outputs:\n      vars: [cnt]\n    script: print(1)\n  - id: b\n    runtime: python\n    depends_on: [a]\n    if: \"${outputs.a.vars.missing} > 0\"\n    script: print(2)\n",
			want: "undeclared output var",
		},
		{
			name: "undeclared file reference",
			yaml: "name: bad\ntasks:\n  - id: a\n    runtime: python\n    script: print(1)\n  - id: b\n    runtime: python\n    depends_on: [a]\n    env:\n      F: \"{{ outputs.a.files.orders }}\"\n    script: print(2)\n",
			want: "undeclared output file",
		},
		{
			name: "outside workspace file",
			yaml: "name: bad\ntasks:\n  - id: a\n    runtime: python\n    outputs:\n      files:\n        bad: /etc/passwd\n    script: print(1)\n",
			want: "must reside inside /workspace",
		},
		{
			name: "traversal file path",
			yaml: "name: bad\ntasks:\n  - id: a\n    runtime: python\n    outputs:\n      files:\n        bad: ../secret.txt\n    script: print(1)\n",
			want: "must stay inside /workspace",
		},
		{
			name: "subflow outputs disallowed",
			yaml: "name: bad\ntasks:\n  - id: a\n    flow: child\n    outputs:\n      vars: [cnt]\n",
			want: "cannot set outputs",
		},
	}
	for _, tc := range invalidCases {
		if _, err := Parse([]byte(tc.yaml)); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Fatalf("%s: expected error containing %q, got %v", tc.name, tc.want, err)
		}
	}

	outs := map[string]*TaskOutputValues{
		"extract": {
			Vars:  map[string]string{"row_count": "1842", "score": "9.5", "zero": "0"},
			Files: map[string]string{"orders": "/workspace/data/orders.csv"},
		},
	}
	env := map[string]string{"THRESHOLD": "100"}
	okCases := []struct {
		expr string
		want bool
	}{
		{`"{{ outputs.extract.vars.row_count }}" > 0`, true},
		{`{{ outputs.extract.vars.row_count }} > ${THRESHOLD}`, true},
		{`outputs.extract.vars.row_count >= 1842 && outputs.extract.vars.score > 9.1`, true},
		{`${outputs.extract.vars.zero} > 0`, false},
		{`${outputs.extract.vars.zero} <= 0 && ${outputs.extract.vars.row_count} < 2000`, true},
		{`${outputs.extract.vars.missing} > 0`, false},
	}
	for _, tc := range okCases {
		got, err := EvalConditionWithOutputs(tc.expr, env, outs)
		if err != nil || got != tc.want {
			t.Fatalf("EvalConditionWithOutputs(%q) = (%v, %v), want %v", tc.expr, got, err, tc.want)
		}
	}
	if _, err := EvalConditionWithOutputs(`${outputs.extract.files.orders} > 0`, env, outs); err == nil {
		t.Fatalf("expected error comparing non-numeric string with '>'")
	}
}
