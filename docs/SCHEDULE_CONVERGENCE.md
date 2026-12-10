# Schedule Convergence: reschedule → online/offline → recovery

This document describes the converging state machine behind
`ds_update_schedule_cron` and `ds_release_workflow`, the failure semantics it
exposes, and how to reproduce every acceptance scenario locally without a real
DolphinScheduler (DS) instance.

## 1. Why a state machine is needed

A cron change against raw DS is a multi-step sequence:

1. read the schedule (its `releaseState` and version);
2. take it `OFFLINE` (DS refuses to edit an `ONLINE` schedule);
3. `PUT` the new schedule JSON;
4. bring it back `ONLINE` if it was online before;
5. read it back to confirm.

Each step can fail independently. The previous implementation had three
convergence holes:

- a failed re-online left the schedule `OFFLINE` while the tool still returned
  `"status": "updated"`;
- taking a workflow offline cascades its schedules offline (real DS behaviour),
  but re-onlining the workflow did not reliably restore them;
- two callers editing the same schedule interleaved their
  offline/update/online calls and could overwrite each other from stale state.

## 2. Guarantees

`dolphin_mcp_pilot/schedule_ops.py` turns the sequence into one serializable
transaction per schedule (and per workflow).

### 2.1 Final state converges to the pre-call state

After a successful reschedule the schedule's release state equals its state
before the call, unless the caller explicitly passes `auto_online=False` (in
which case it ends `OFFLINE`). The final state is always read back from the
backend and checked against the intended state — it is never assumed.

### 2.2 Truthful, stage-annotated results

Every result contains:

| Field | Meaning |
| --- | --- |
| `success` | Verified against the backend; `false` on any unconverged step. |
| `failure_stage` | `read_state` / `offline` / `update` / `restore_online` / `verify`. |
| `outcome` | Machine-readable outcome, e.g. `rescheduled`, `written_not_restored`, `write_lost`, `write_state_unknown`. |
| `write_outcome` | `committed`, `not_committed` or `commit_unknown` (see 2.3). |
| `release_state` | Actual final state read back from DS (`null` if unknowable). |
| `stages` | Per-stage `ok/failed/skipped` result, detail and elapsed time. |
| `transient_failures` | Transport errors that were retried/reconciled. |

A cron that was written but whose re-online failed returns
`success=false, outcome="written_not_restored"` — never a false success.

### 2.3 Distinguishing "written but not restored" from "not written"

A `PUT` can time out either before or after the backend commits. The tool
never retries the mutating `PUT` (a blind retry could double-apply). Instead,
after a transport failure it reads the schedule back and reconciles:

- the schedule `version` advanced **or** the new cron is visible →
  `write_outcome="committed"`;
- version unchanged and the old cron is still present →
  `write_outcome="not_committed"`;
- the reconciliation read itself fails → `write_outcome="commit_unknown"`,
  and the result makes clear the final state could not be determined.

Recovery reads use a relaxed timeout floor so a tight caller timeout on the
write cannot turn an observable outcome into "unknown".

### 2.4 Concurrency

A process-local, per-entity lock serializes operations on the same
`schedule_id` (and the same workflow code for release). Two concurrent
reschedules therefore run as two complete, non-overlapping
offline/update/online triples. The final cron is always exactly one of the
two requested crons — never a hybrid — and each write lands exactly once.

### 2.5 Idempotent transport retries

Reads (`GET`), schedule offline/online and workflow release are idempotent and
get bounded transport-level retries (`DS_IDEMPOTENT_ATTEMPTS`, default 2).
DS error envelopes are not retried — the backend answered and the caller's
failure logic handles them.

## 3. Simulated DolphinScheduler backend

`dolphin_mcp_pilot/sim/` is an in-process, threaded HTTP server implementing
the DS subset the lifecycle tools use, with DS-shaped
`{"code", "msg", "data"}` envelopes and DS-correct rules:

- a schedule can only be modified while `OFFLINE`;
- taking a workflow `OFFLINE` cascades its schedules to `OFFLINE`;
- a schedule can only go `ONLINE` while its workflow is `ONLINE`.

Fault injection (`FaultRule`) supports `api_error`, `http_500`,
`timeout_no_commit` (hangs before applying state) and `timeout_commit`
(applies the mutation, then hangs). Every state change is recorded in an
audit log used by the tests to assert call ordering.

## 4. Acceptance coverage

`tests/schedule_convergence/test_schedule_convergence.py` runs entirely
against the simulator through the real urllib HTTP client:

1. normal reschedule keeps an online schedule online; offline stays offline;
2. re-online failure after a successful write, plus manual recovery;
3. workflow offline → online restores and verifies the associated schedule;
4. concurrent reschedules serialize with no clobbering;
5. timeout after commit vs before commit, and the committed-vs-lost distinction;
6. 50 consecutive reschedules without workflow/schedule state contradiction;
7. P95/P99 latency budget against the local mock;
8. transient read failures retried; persistent failures surfaced honestly;
9. the mutating `PUT` is never retried, only reconciled.

Run them with:

```bash
python -m pytest tests/schedule_convergence/ -v
```

A no-pytest, narrative reproduction of the same scenarios:

```bash
python scripts/demo_schedule_convergence.py
```

## 5. Tunables (environment variables)

| Variable | Default | Effect |
| --- | --- | --- |
| `DS_RESCHEDULE_ONLINE_ATTEMPTS` | `2` | Re-online attempts after a write. |
| `DS_RESCHEDULE_BACKOFF` | `0.05` | Seconds between retries. |
| `DS_IDEMPOTENT_ATTEMPTS` | `2` | Transport retries for idempotent reads/actions. |
| `DS_API_TIMEOUT` | `120` | Default per-call HTTP timeout (seconds). |
