package workflow

// SpecMarkdown documents Freud's YAML workflow schema and runtime behavior for agents and users.
const SpecMarkdown = `# Freud Workflow YAML Specification

Workflows are YAML files stored in the configured flows directory (` + "`flows/`" + `).

## Top-Level Fields

- ` + "`name`" + ` (string, **required**): Non-empty unique workflow identifier.
- ` + "`cron`" + ` (string, optional): Standard 5-field cron expression or macro (` + "`@hourly`" + `, ` + "`@daily`" + `, ` + "`@weekly`" + `, etc.). Triggers automatically when scheduler is enabled.
- ` + "`concurrency`" + ` (int, optional, default ` + "`0`" + `): Max concurrent ready tasks executed in parallel within a single run (` + "`0`" + ` = unlimited).
- ` + "`include`" + ` (list of strings, optional): Relative file or directory paths inside the project/includes directory mounted read-only under ` + "`/includes`" + ` inside every task container. Cannot traverse outside (` + "`..`" + ` rejected).
- ` + "`tasks`" + ` (list of Task, **required**, at least 1): Execution steps scheduled concurrently once their ` + "`depends_on`" + ` dependencies complete.

## Task Fields

- ` + "`id`" + ` (string, **required**): Unique within workflow; non-empty; no whitespace, ` + "`/`" + `, ` + "`\\`" + `, ` + "`.`" + `, or ` + "`..`" + `.
- ` + "`depends_on`" + ` (list of strings, optional): Upstream task IDs that must complete before this task evaluates/runs. Graph must be acyclic.
- ` + "`when`" + ` (string, optional, default ` + "`\"on_success\"`" + `): Trigger rule — ` + "`\"on_success\"`" + ` (all ` + "`depends_on`" + ` succeeded, no workflow failure), ` + "`\"on_failure\"`" + ` (runs when a dependency failed, or after workflow failure if ` + "`depends_on`" + ` is empty), or ` + "`\"always\"`" + ` (runs once ` + "`depends_on`" + ` finish regardless of ` + "`SUCCESS`" + `/` + "`FAILED`" + `/` + "`SKIPPED`" + `). Non-matching tasks are marked ` + "`SKIPPED`" + `.
- ` + "`if`" + ` (string, optional): Conditional expression evaluated against resolved task env and upstream outputs. Supports ` + "`==`" + `, ` + "`!=`" + `, ` + "`>`" + `, ` + "`<`" + `, ` + "`>=`" + `, ` + "`<=`" + `, ` + "`&&`" + `, ` + "`||`" + `, ` + "`!`" + `, parentheses, ` + "`${VAR}`" + ` / bare env names, ` + "`${outputs.<task>.(vars|files).<key>}`" + ` / ` + "`{{ outputs.<task>.(vars|files).<key> }}`" + `, quoted strings, and truthy checks (` + "`\"\"`" + `, ` + "`\"0\"`" + `, ` + "`\"false\"`" + `, ` + "`\"no\"`" + `, ` + "`\"off\"`" + ` are false). False conditions mark the task (and downstream ` + "`on_success`" + ` tasks) ` + "`SKIPPED`" + `.
- ` + "`timeout`" + ` (string, optional): Positive Go duration per attempt (e.g. ` + "`\"30s\"`" + `, ` + "`\"5m\"`" + `). Stops and removes the container on timeout.
- ` + "`retries`" + ` (int, optional, default ` + "`0`" + `): Number of extra retry attempts after a failure/timeout (` + "`>= 0`" + `).
- ` + "`retry_delay`" + ` (string, optional): Non-negative Go duration to wait between retry attempts (e.g. ` + "`\"5s\"`" + `).

### Container Tasks
- ` + "`runtime`" + ` (string): ` + "`\"python\"`" + `, ` + "`\"js\"`" + `, or ` + "`\"shell\"`" + ` (defaults to ` + "`\"shell\"`" + ` if omitted when ` + "`image`" + ` is set).
- ` + "`image`" + ` (string, optional for ` + "`python`" + `/` + "`js`" + `; **required** for ` + "`shell`" + `): Docker image tag (no whitespace).
- ` + "`dependencies`" + ` (list of strings, optional for ` + "`python`" + `/` + "`js`" + `; **not supported** on ` + "`shell`" + `): Packages installed and cached into ` + "`orchestrator-cache:*`" + ` layers.
- ` + "`include`" + ` (list of strings, optional): Per-task relative paths mounted read-only at ` + "`/includes`" + `.
- ` + "`env`" + ` (map<string,string>, optional): Task environment overrides. Supports referencing ` + "`.env`" + `/per-run variables via ` + "`${VAR}`" + ` and upstream task outputs via ` + "`${outputs.<task>.vars.<key>}`" + `, ` + "`${outputs.<task>.files.<key>}`" + `, or ` + "`{{ outputs.<task>.(vars|files).<key> }}`" + `.
- ` + "`outputs`" + ` (object, optional): Declares task outputs enforced upon zero exit (` + "`vars: [key1, ...]`" + ` read from flat JSON written to ` + "`$FREUD_OUTPUTS_FILE`" + `, max 64 KiB, scalars only; ` + "`files: {alias: /workspace/path}`" + ` verified on disk inside ` + "`/workspace`" + `). Not intended for secrets — persisted in DB and shown in UI/API/MCP.
- ` + "`script`" + ` (string, **required** for container tasks): Script body written to ` + "`/workspace/.scripts/<task_id>.(py|ts|sh)`" + `.

### Subflow Tasks (mutually exclusive with container fields except ` + "`id`" + `, ` + "`depends_on`" + `, ` + "`when`" + `, ` + "`if`" + `, ` + "`env`" + `)
- ` + "`flow`" + ` (string, **required** for subflow): Name of target workflow (` + "`Workflow.Name`" + `) to invoke.
- ` + "`wait`" + ` (bool, optional, default ` + "`true`" + `): Wait for child workflow completion; ` + "`false`" + ` triggers fire-and-forget.

## Runtime Environment Inside Containers

- Working directory: ` + "`/workspace`" + ` (shared across tasks within the same run ID).
- Outputs file: ` + "`FREUD_OUTPUTS_FILE`" + ` points to a per-task JSON file (` + "`/workspace/.freud/outputs/<task_id>.json`" + `), safe for parallel DAG branches and automatically cleared before retries. Write flat ` + "`{\"key\": scalar}`" + ` JSON there for ` + "`outputs.vars`" + `.
- Includes mount: ` + "`/includes`" + ` (read-only). ` + "`PYTHONPATH`" + ` includes ` + "`/includes`" + ` for Python tasks.
- Base environment: All keys from loaded ` + "`.env`" + ` file(s) are injected into task containers (values are never logged).
- Per-run overrides: Callers may pass temporary ` + "`env`" + ` parameters per execution (CLI ` + "`-e/--env`" + `, Dream UI, REST API ` + "`{\"env\": ...}`" + `, MCP ` + "`run_flow`" + `). Precedence: ` + "`.env`" + ` < task ` + "`env:`" + ` < per-run ` + "`env`" + ` (and ` + "`${VAR}`" + ` inside task ` + "`env:`" + ` resolves against merged ` + "`.env`" + ` + per-run ` + "`env`" + `).

## Example

` + "```yaml" + `
name: my-pipeline
cron: "0 */6 * * *"
include:
  - includes/shared.py
tasks:
  - id: extract
    runtime: python
    dependencies: [pydantic, pyyaml]
    env:
      TARGET_ENV: "${ENV_NAME}"
    script: |
      from shared import helper
      print(helper())

  - id: transform
    runtime: js
    depends_on: [extract]
    dependencies: [lodash-es]
    script: |
      console.log("transform step")
` + "```" + `
`
