#!/usr/bin/env python3
# Copyright 2026 iFLYTEK CO., LTD.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Converging state machine for schedule reschedule and workflow release.

The raw DolphinScheduler API makes "change cron" a multi-step dance
(read → offline → PUT → re-online) and every step can fail independently.
Naive sequencing leaves the schedule stuck OFFLINE while still reporting
success, cannot tell a timed-out-but-committed write apart from a lost one,
and lets two concurrent callers overwrite each other from stale state.

This module turns that dance into one serializable, auditable transaction per
schedule (and per workflow):

* a process-local, per-key lock serializes concurrent operations on the same
  schedule/workflow, so two reschedules can never interleave their
  offline/update/online writes;
* every API call is classified into *transport failure* (timeout / 5xx /
  connection) or *DS API failure* (non-zero code) and recorded as a stage;
* after a transport failure on the write, a read-back reconciliation decides
  whether the write actually committed (``version`` advanced or the new cron
  is visible) — this is what distinguishes "written but not restored online"
  from "not written at all";
* the final state is always read back from the backend and the returned
  ``success`` flag reflects reality, never aspiration.

The module only depends on :mod:`dolphin_mcp_pilot.client`, so it runs
unchanged against the real DS API and the local simulator.
"""

from __future__ import annotations

import os
import threading
import time
import urllib.error
from dataclasses import dataclass
from typing import Any, Callable

from .client import ds_get, ds_post, ds_put
from .utils import resolve_project_code

# ---------------------------------------------------------------- constants
STAGE_READ = "read_state"
STAGE_OFFLINE = "offline"
STAGE_UPDATE = "update"
STAGE_RESTORE = "restore_online"
STAGE_RELEASE = "workflow_release"
STAGE_VERIFY = "verify"

# write_outcome values
WRITE_COMMITTED = "committed"
WRITE_NOT_COMMITTED = "not_committed"
WRITE_UNKNOWN = "commit_unknown"

ONLINE = "ONLINE"
OFFLINE = "OFFLINE"


class TransportFailure(Exception):
    """A request that never produced a DS envelope (timeout/5xx/network)."""

    def __init__(self, operation: str, kind: str, detail: str):
        super().__init__(f"{operation} transport failure ({kind}): {detail}")
        self.operation = operation
        self.kind = kind
        self.detail = detail


def _online_attempts() -> int:
    try:
        return max(1, int(os.environ.get("DS_RESCHEDULE_ONLINE_ATTEMPTS", "2")))
    except ValueError:
        return 2


def _online_backoff() -> float:
    try:
        return max(0.0, float(os.environ.get("DS_RESCHEDULE_BACKOFF", "0.05")))
    except ValueError:
        return 0.05


def _recovery_timeout(timeout: float | None) -> float | None:
    """Timeout for post-failure diagnostic reads.

    A caller's tight request timeout bounds each *mutating* attempt; but a
    reconciliation read that decides committed-vs-lost must not be strangled
    by the same short budget, otherwise an observable outcome degrades into
    "unknown". Give recovery reads a floor of 2 seconds (the global default
    still applies when no per-request timeout was given).
    """
    if timeout is None:
        return None
    return max(2.0, float(timeout))


# ------------------------------------------------------------- concurrency
class _KeyedLocks:
    """Locks created lazily per entity key and retained for reuse."""

    def __init__(self) -> None:
        self._registry_lock = threading.Lock()
        self._locks: dict[tuple[Any, ...], threading.Lock] = {}

    def get(self, key: tuple[Any, ...]) -> threading.Lock:
        with self._registry_lock:
            lock = self._locks.get(key)
            if lock is None:
                lock = threading.Lock()
                self._locks[key] = lock
            return lock


_ENTITY_LOCKS = _KeyedLocks()


def _schedule_lock(project_code: int, schedule_id: int) -> threading.Lock:
    return _ENTITY_LOCKS.get(("schedule", project_code, schedule_id))


def _workflow_lock(project_code: int, workflow_code: int) -> threading.Lock:
    return _ENTITY_LOCKS.get(("workflow", project_code, workflow_code))


# ------------------------------------------------------------- transport
def classify_transport_error(exc: BaseException) -> str:
    """Map a urllib exception to a stable machine-readable kind."""
    if isinstance(exc, urllib.error.HTTPError):
        return f"http_{exc.code}"
    if isinstance(exc, TimeoutError):
        return "timeout"
    reason = getattr(exc, "reason", exc)
    if isinstance(reason, TimeoutError) or "timed out" in str(reason).lower():
        return "timeout"
    if isinstance(exc, urllib.error.URLError):
        return "connection_error"
    return "transport_error"


def _request(
    operation: str, fn: Callable[..., dict], *args: Any, **kwargs: Any
) -> dict:
    """Call a client function, converting transport errors to TransportFailure."""
    try:
        return fn(*args, **kwargs)
    except (urllib.error.URLError, TimeoutError, OSError) as exc:
        raise TransportFailure(
            operation, classify_transport_error(exc), str(exc)
        ) from exc


def _request_idempotent(
    operation: str,
    fn: Callable[..., dict],
    *args: Any,
    attempts: int | None = None,
    **kwargs: Any,
) -> dict:
    """Call an idempotent endpoint (GET / online / offline) with bounded retries.

    Only *transport* failures are retried — a DS error envelope means the
    backend answered and must be handled by the caller. Mutating PUT calls
    never go through this helper because their retries could double-apply.
    """
    tries = attempts if attempts is not None else _idempotent_attempts()
    last_exc: TransportFailure | None = None
    for attempt in range(1, max(1, tries) + 1):
        try:
            return _request(operation, fn, *args, **kwargs)
        except TransportFailure as exc:
            last_exc = exc
            if attempt < tries:
                time.sleep(_online_backoff())
    assert last_exc is not None
    raise last_exc


def _idempotent_attempts() -> int:
    try:
        return max(1, int(os.environ.get("DS_IDEMPOTENT_ATTEMPTS", "2")))
    except ValueError:
        return 2


def _check_code(result: dict, action: str) -> None:
    """Raise a plain RuntimeError with the DS message on non-zero codes."""
    if result.get("code") != 0:
        raise RuntimeError(
            f"{action} rejected by backend: code={result.get('code')} "
            f"msg={result.get('msg', 'unknown')}"
        )


# ------------------------------------------------------------- DS reads
def _extract_schedule_items(result: dict) -> list[dict]:
    data = result.get("data", {})
    if isinstance(data, list):
        return data
    if isinstance(data, dict):
        return data.get("totalList", []) or []
    return []


def read_schedule(
    project_code: int, schedule_id: int, timeout: float | None = None
) -> dict:
    """Fetch one schedule by id (paged scan, same shape DS exposes).

    Raises KeyError when the schedule does not exist, TransportFailure on
    transport problems.
    """
    for page_size in (10, 500):
        result = _request_idempotent(
            "list_schedules",
            ds_get,
            f"/projects/{project_code}/schedules?pageNo=1&pageSize={page_size}"
            "&processDefinitionCode=0",
            timeout=timeout,
        )
        _check_code(result, "list schedules")
        for item in _extract_schedule_items(result):
            if item.get("id") == schedule_id:
                return item
    raise KeyError(f"schedule_id={schedule_id} not found")


def list_workflow_schedules(
    project_code: int, workflow_code: int, timeout: float | None = None
) -> list[dict]:
    result = _request_idempotent(
        "list_schedules",
        ds_get,
        f"/projects/{project_code}/schedules?pageNo=1&pageSize=100"
        f"&processDefinitionCode={workflow_code}",
        timeout=timeout,
    )
    _check_code(result, "list schedules")
    items = _extract_schedule_items(result)
    # DS query params are advisory; keep the client-side filter as a guarantee.
    return [s for s in items if s.get("processDefinitionCode") == workflow_code]


# ------------------------------------------------------------- result type
@dataclass
class StageRecord:
    stage: str
    result: str  # "ok" | "failed" | "skipped"
    detail: str = ""
    elapsed_ms: float = 0.0

    def as_dict(self) -> dict[str, Any]:
        return {
            "stage": self.stage,
            "result": self.result,
            "detail": self.detail,
            "elapsed_ms": round(self.elapsed_ms, 3),
        }


@dataclass
class Reconciliation:
    """Outcome of a read-back after an uncertain write."""

    known: bool
    written: bool | None = None
    release_state: str | None = None
    cron: str | None = None
    version: int | None = None
    error: str | None = None


def reconcile_write(
    project_code: int,
    schedule_id: int,
    pre_version: int | None,
    new_cron: str,
    timeout: float | None = None,
) -> Reconciliation:
    """Read the schedule back to decide whether an uncertain PUT committed."""
    try:
        current = read_schedule(project_code, schedule_id, timeout=timeout)
    except TransportFailure as exc:
        return Reconciliation(known=False, error=str(exc))
    except (KeyError, RuntimeError) as exc:
        return Reconciliation(known=False, error=str(exc))

    version = current.get("version")
    cron = current.get("crontab")
    written = (pre_version is not None and version is not None
               and version > pre_version) or cron == new_cron
    return Reconciliation(
        known=True,
        written=written,
        release_state=current.get("releaseState", OFFLINE),
        cron=cron,
        version=version,
    )


def _safe_read(
    project_code: int, schedule_id: int, timeout: float | None
) -> dict | None:
    try:
        return read_schedule(
            project_code, schedule_id, timeout=_recovery_timeout(timeout)
        )
    except Exception:
        return None


def _resolve_project_with_retry(
    project_name: str, timeout: float | None
) -> int:
    """Resolve a project code, retrying only transport-level failures."""
    tries = _idempotent_attempts()
    last_exc: Exception | None = None
    for attempt in range(1, max(1, tries) + 1):
        try:
            return resolve_project_code(project_name, timeout=timeout)
        except (urllib.error.URLError, TimeoutError, OSError) as exc:
            last_exc = exc
            if attempt < tries:
                time.sleep(_online_backoff())
    assert last_exc is not None
    raise last_exc


# ------------------------------------------------------------- reschedule
def reschedule_cron(
    project_name: str,
    schedule_id: int,
    cron: str,
    start_time: str = "",
    end_time: str = "",
    auto_online: bool = True,
    timeout: float | None = None,
) -> dict[str, Any]:
    """Run the full reschedule transaction and return a truthful result.

    Contract:
      * on success the schedule's final release state equals its pre-call
        state (unless ``auto_online=False``, in which case it ends OFFLINE);
      * every failure is reported with ``success=False``, the failed
        ``failure_stage``, the reconciled ``write_outcome`` and the actual
        final state read back from the backend;
      * concurrent calls for one schedule are serialized, so writes cannot
        interleave or clobber each other.
    """
    import json

    started = time.monotonic()
    stages: list[StageRecord] = []
    transient_failures: list[str] = []

    def finish(**fields: Any) -> dict[str, Any]:
        fields.setdefault("stages", [s.as_dict() for s in stages])
        fields.setdefault("transient_failures", list(transient_failures))
        fields.setdefault("elapsed_ms", round((time.monotonic() - started) * 1000, 3))
        fields.setdefault("schedule_id", schedule_id)
        fields.setdefault("new_cron", cron)
        return fields

    # Resolve project outside the entity lock (distinct key space).
    try:
        project_code = _resolve_project_with_retry(project_name, timeout)
    except Exception as exc:  # noqa: BLE001 - surfaced, not swallowed
        stages.append(StageRecord(STAGE_READ, "failed", str(exc)))
        return finish(
            success=False,
            previous_state=None,
            intended_state=None,
            release_state=None,
            cron_applied=False,
            write_outcome=WRITE_UNKNOWN,
            failure_stage=STAGE_READ,
            failure_reason=f"project resolution failed: {exc}",
            outcome="failed_before_schedule_access",
        )

    with _schedule_lock(project_code, schedule_id):
        # 1) read current state ------------------------------------------------
        t0 = time.monotonic()
        try:
            sched = read_schedule(project_code, schedule_id, timeout=timeout)
        except TransportFailure as exc:
            stages.append(
                StageRecord(STAGE_READ, "failed", str(exc),
                            (time.monotonic() - t0) * 1000)
            )
            return finish(
                success=False,
                previous_state=None,
                intended_state=None,
                release_state=None,
                cron_applied=False,
                write_outcome=WRITE_UNKNOWN,
                failure_stage=STAGE_READ,
                failure_reason=str(exc),
                outcome="state_unknown",
            )
        except (KeyError, RuntimeError) as exc:
            stages.append(
                StageRecord(STAGE_READ, "failed", str(exc),
                            (time.monotonic() - t0) * 1000)
            )
            return finish(
                success=False,
                previous_state=None,
                intended_state=None,
                release_state=None,
                cron_applied=False,
                write_outcome=WRITE_NOT_COMMITTED,
                failure_stage=STAGE_READ,
                failure_reason=str(exc),
                outcome="schedule_not_found",
            )

        previous_state = sched.get("releaseState", OFFLINE)
        pre_version = sched.get("version")
        final_start = start_time or sched.get("startTime") or time.strftime(
            "%Y-%m-%d 00:00:00"
        )
        final_end = end_time or sched.get("endTime") or "2030-12-31 23:59:59"
        intended_state = ONLINE if (auto_online and previous_state == ONLINE) \
            else OFFLINE
        stages.append(
            StageRecord(
                STAGE_READ, "ok",
                f"previous_state={previous_state} version={pre_version}",
                (time.monotonic() - t0) * 1000,
            )
        )

        # 2) offline if required ------------------------------------------------
        if previous_state == ONLINE:
            t0 = time.monotonic()
            try:
                # Offline is idempotent: a retried call converges to OFFLINE.
                result = _request_idempotent(
                    "offline_schedule",
                    ds_post,
                    f"/projects/{project_code}/schedules/{schedule_id}/offline",
                    timeout=timeout,
                )
                _check_code(result, "offline schedule")
                stages.append(
                    StageRecord(STAGE_OFFLINE, "ok", "",
                                (time.monotonic() - t0) * 1000)
                )
            except TransportFailure as exc:
                # The call may still have landed; read back to find out.
                current = _safe_read(project_code, schedule_id, timeout)
                elapsed = (time.monotonic() - t0) * 1000
                if current is None:
                    stages.append(StageRecord(STAGE_OFFLINE, "failed",
                                              str(exc), elapsed))
                    return finish(
                        success=False,
                        previous_state=previous_state,
                        intended_state=intended_state,
                        release_state=None,
                        cron_applied=False,
                        write_outcome=WRITE_UNKNOWN,
                        failure_stage=STAGE_OFFLINE,
                        failure_reason=str(exc),
                        outcome="state_unknown",
                    )
                if current.get("releaseState") != OFFLINE:
                    stages.append(StageRecord(STAGE_OFFLINE, "failed",
                                              str(exc), elapsed))
                    return finish(
                        success=False,
                        previous_state=previous_state,
                        intended_state=intended_state,
                        release_state=current.get("releaseState"),
                        cron_applied=False,
                        write_outcome=WRITE_NOT_COMMITTED,
                        failure_stage=STAGE_OFFLINE,
                        failure_reason=str(exc),
                        outcome="still_online_write_skipped",
                    )
                transient_failures.append(str(exc))
                stages.append(StageRecord(
                    STAGE_OFFLINE, "ok",
                    f"offline confirmed via read-back after {exc.kind}",
                    elapsed,
                ))
            except RuntimeError as exc:
                current = _safe_read(project_code, schedule_id, timeout)
                stages.append(StageRecord(
                    STAGE_OFFLINE, "failed", str(exc),
                    (time.monotonic() - t0) * 1000,
                ))
                return finish(
                    success=False,
                    previous_state=previous_state,
                    intended_state=intended_state,
                    release_state=(current or {}).get("releaseState"),
                    cron_applied=False,
                    write_outcome=WRITE_NOT_COMMITTED,
                    failure_stage=STAGE_OFFLINE,
                    failure_reason=str(exc),
                    outcome="offline_rejected",
                )

        # 3) PUT the new cron ---------------------------------------------------
        schedule_json = json.dumps(
            {
                "startTime": final_start,
                "endTime": final_end,
                "crontab": cron,
                "timezoneId": sched.get("timezoneId", "Asia/Shanghai"),
            }
        )
        t0 = time.monotonic()
        write_committed: bool | None = None
        try:
            result = _request(
                "update_schedule",
                ds_put,
                f"/projects/{project_code}/schedules/{schedule_id}",
                data={
                    "schedule": schedule_json,
                    "warningType": "NONE",
                    "warningGroupId": 0,
                    "failureStrategy": "END",
                    "workerGroup": "default",
                    "processInstancePriority": "MEDIUM",
                },
                timeout=timeout,
            )
            _check_code(result, "update schedule")
            write_committed = True
            stages.append(StageRecord(STAGE_UPDATE, "ok", "",
                                      (time.monotonic() - t0) * 1000))
        except TransportFailure as exc:
            reconciliation = reconcile_write(
                project_code, schedule_id, pre_version, cron,
                timeout=_recovery_timeout(timeout),
            )
            elapsed = (time.monotonic() - t0) * 1000
            if not reconciliation.known:
                stages.append(StageRecord(STAGE_UPDATE, "failed",
                                          str(exc), elapsed))
                return finish(
                    success=False,
                    previous_state=previous_state,
                    intended_state=intended_state,
                    release_state=None,
                    cron_applied=False,
                    write_outcome=WRITE_UNKNOWN,
                    failure_stage=STAGE_UPDATE,
                    failure_reason=(
                        f"{exc}; reconciliation read also failed: "
                        f"{reconciliation.error}"
                    ),
                    outcome="write_state_unknown",
                )
            write_committed = bool(reconciliation.written)
            stages.append(StageRecord(
                STAGE_UPDATE,
                "ok" if write_committed else "failed",
                f"transport {exc.kind}; reconciled committed={write_committed}",
                elapsed,
            ))
            transient_failures.append(str(exc))
            if not write_committed:
                # Nothing changed on the backend. Best-effort restore of the
                # pre-call online state, then report the failure honestly.
                restore_info = _restore_online(
                    project_code, schedule_id, intended_state, timeout,
                    stages, transient_failures,
                )
                final_state = _verify_state(
                    project_code, schedule_id, timeout, stages
                )
                return finish(
                    success=False,
                    previous_state=previous_state,
                    intended_state=intended_state,
                    release_state=final_state,
                    cron_applied=False,
                    write_outcome=WRITE_NOT_COMMITTED,
                    failure_stage=STAGE_UPDATE,
                    failure_reason=str(exc),
                    outcome="write_lost"
                    if restore_info == "not_needed"
                    else f"write_lost_restore_{restore_info}",
                )
        except RuntimeError as exc:
            # DS rejected the write; it definitely did not commit.
            stages.append(StageRecord(STAGE_UPDATE, "failed", str(exc),
                                      (time.monotonic() - t0) * 1000))
            restore_info = _restore_online(
                project_code, schedule_id, intended_state, timeout,
                stages, transient_failures,
            )
            final_state = _verify_state(
                project_code, schedule_id, timeout, stages
            )
            return finish(
                success=False,
                previous_state=previous_state,
                intended_state=intended_state,
                release_state=final_state,
                cron_applied=False,
                write_outcome=WRITE_NOT_COMMITTED,
                failure_stage=STAGE_UPDATE,
                failure_reason=str(exc),
                outcome="write_rejected"
                if restore_info == "not_needed"
                else f"write_rejected_restore_{restore_info}",
            )

        # 4) restore online state ----------------------------------------------
        restore_info = _restore_online(
            project_code, schedule_id, intended_state, timeout,
            stages, transient_failures,
        )

        # 5) verify against the backend ----------------------------------------
        final_schedule = _verify_state_record(
            project_code, schedule_id, timeout, stages
        )
        final_state = (final_schedule or {}).get("releaseState")
        final_cron = (final_schedule or {}).get("crontab")
        cron_applied = final_cron == cron
        state_matches = final_state == intended_state

        if state_matches and cron_applied and write_committed:
            outcome = "rescheduled"
            success = True
            failure_stage = None
            failure_reason = None
        elif write_committed and final_state != ONLINE and intended_state == ONLINE:
            outcome = "written_not_restored"
            success = False
            failure_stage = STAGE_RESTORE
            failure_reason = (
                "cron updated but schedule could not be brought back online"
            )
        elif final_schedule is None:
            outcome = "state_unknown"
            success = False
            failure_stage = STAGE_VERIFY
            failure_reason = "final verification read failed"
        else:
            outcome = "unexpected_final_state"
            success = False
            failure_stage = STAGE_VERIFY
            failure_reason = (
                f"final state {final_state} != intended {intended_state} "
                f"or cron mismatch (applied={cron_applied})"
            )

        return finish(
            success=success,
            previous_state=previous_state,
            intended_state=intended_state,
            release_state=final_state,
            start_time=final_start,
            end_time=final_end,
            cron_applied=cron_applied,
            write_outcome=WRITE_COMMITTED if write_committed else WRITE_UNKNOWN,
            failure_stage=failure_stage,
            failure_reason=failure_reason,
            restore=restore_info,
            outcome=outcome,
        )


def _restore_online(
    project_code: int,
    schedule_id: int,
    intended_state: str,
    timeout: float | None,
    stages: list[StageRecord],
    transient_failures: list[str],
) -> str:
    """Best-effort re-online with bounded retries. Returns a status string."""
    if intended_state != ONLINE:
        stages.append(StageRecord(STAGE_RESTORE, "skipped",
                                  f"intended_state={intended_state}"))
        return "not_needed"

    t0 = time.monotonic()
    attempts = _online_attempts()
    restore_timeout = _recovery_timeout(timeout)
    last_error = ""
    for attempt in range(1, attempts + 1):
        try:
            result = _request(
                "online_schedule",
                ds_post,
                f"/projects/{project_code}/schedules/{schedule_id}/online",
                timeout=restore_timeout,
            )
            if result.get("code") == 0:
                stages.append(StageRecord(
                    STAGE_RESTORE, "ok", f"attempt={attempt}",
                    (time.monotonic() - t0) * 1000,
                ))
                return "restored"
            last_error = (
                f"code={result.get('code')} msg={result.get('msg', 'unknown')}"
            )
        except TransportFailure as exc:
            last_error = str(exc)
            transient_failures.append(str(exc))
        if attempt < attempts:
            time.sleep(_online_backoff())

    stages.append(StageRecord(
        STAGE_RESTORE, "failed",
        f"exhausted {attempts} attempts: {last_error}",
        (time.monotonic() - t0) * 1000,
    ))
    return "failed"


def _verify_state_record(
    project_code: int,
    schedule_id: int,
    timeout: float | None,
    stages: list[StageRecord],
) -> dict | None:
    t0 = time.monotonic()
    current = _safe_read(project_code, schedule_id, timeout)
    if current is None:
        # one retry before declaring the final state unknowable
        time.sleep(_online_backoff())
        current = _safe_read(project_code, schedule_id, timeout)
    stages.append(StageRecord(
        STAGE_VERIFY,
        "ok" if current is not None else "failed",
        "" if current is not None else "verification reads failed",
        (time.monotonic() - t0) * 1000,
    ))
    return current


def _verify_state(
    project_code: int,
    schedule_id: int,
    timeout: float | None,
    stages: list[StageRecord],
) -> str | None:
    record = _verify_state_record(project_code, schedule_id, timeout, stages)
    return (record or {}).get("releaseState")


# ------------------------------------------------------------- workflow release
def release_workflow(
    project_name: str,
    workflow_code: int,
    online: bool,
    auto_online_schedule: bool = True,
    timeout: float | None = None,
) -> dict[str, Any]:
    """Release a workflow and converge its associated schedules.

    Going offline cascades schedules offline (DS behaviour). Going online
    re-activates every associated schedule and verifies the result. The
    returned ``success`` reflects the real final state of the workflow and
    all its schedules.
    """
    started = time.monotonic()
    stages: list[StageRecord] = []
    transient_failures: list[str] = []

    def finish(**fields: Any) -> dict[str, Any]:
        fields.setdefault("stages", [s.as_dict() for s in stages])
        fields.setdefault("transient_failures", list(transient_failures))
        fields.setdefault("elapsed_ms",
                          round((time.monotonic() - started) * 1000, 3))
        fields.setdefault("workflow_code", workflow_code)
        return fields

    try:
        project_code = _resolve_project_with_retry(project_name, timeout)
    except Exception as exc:  # noqa: BLE001
        stages.append(StageRecord(STAGE_READ, "failed", str(exc)))
        return finish(
            success=False,
            releaseState=None,
            failure_stage=STAGE_READ,
            failure_reason=f"project resolution failed: {exc}",
            schedule_results=[],
        )

    with _workflow_lock(project_code, workflow_code):
        state = ONLINE if online else OFFLINE

        # snapshot schedules before the release so the intent is explicit
        try:
            before = list_workflow_schedules(
                project_code, workflow_code, timeout=timeout
            )
        except TransportFailure as exc:
            stages.append(StageRecord(STAGE_READ, "failed", str(exc)))
            return finish(
                success=False,
                releaseState=None,
                failure_stage=STAGE_READ,
                failure_reason=str(exc),
                schedule_results=[],
            )

        t0 = time.monotonic()
        try:
            # Releasing to an explicit state is idempotent in DS.
            result = _request_idempotent(
                "workflow_release",
                ds_post,
                f"/projects/{project_code}/process-definition/"
                f"{workflow_code}/release",
                data={"releaseState": state},
                timeout=timeout,
            )
            _check_code(result, "update release state")
            stages.append(StageRecord(STAGE_RELEASE, "ok", state,
                                      (time.monotonic() - t0) * 1000))
        except TransportFailure as exc:
            stages.append(StageRecord(STAGE_RELEASE, "failed", str(exc),
                                      (time.monotonic() - t0) * 1000))
            wf = _safe_read_workflow(project_code, workflow_code, timeout)
            return finish(
                success=False,
                releaseState=(wf or {}).get("releaseState"),
                failure_stage=STAGE_RELEASE,
                failure_reason=str(exc),
                schedule_results=[],
                outcome="release_transport_failure",
            )
        except RuntimeError as exc:
            stages.append(StageRecord(STAGE_RELEASE, "failed", str(exc),
                                      (time.monotonic() - t0) * 1000))
            return finish(
                success=False,
                releaseState=None,
                failure_stage=STAGE_RELEASE,
                failure_reason=str(exc),
                schedule_results=[],
                outcome="release_rejected",
            )

        schedule_results: list[dict[str, Any]] = []
        if online and auto_online_schedule and before:
            for sched in before:
                sid = sched.get("id")
                schedule_results.append(
                    _bring_schedule_online(
                        project_code, sid, timeout, transient_failures
                    )
                )
        elif not online:
            # record the cascade the backend applied
            for sched in before:
                schedule_results.append(
                    {
                        "schedule_id": sched.get("id"),
                        "release_state": OFFLINE,
                        "action": "cascaded_offline_with_workflow",
                        "success": True,
                    }
                )

        # verify final workflow state
        wf = _safe_read_workflow(project_code, workflow_code, timeout)
        stages.append(StageRecord(
            STAGE_VERIFY,
            "ok" if wf is not None else "failed",
            f"workflow_release_state={(wf or {}).get('releaseState')}",
        ))

        # verify final schedule states from the backend, not from assumptions
        try:
            after = list_workflow_schedules(
                project_code, workflow_code, timeout=timeout
            )
        except TransportFailure as exc:
            return finish(
                success=False,
                releaseState=(wf or {}).get("releaseState"),
                failure_stage=STAGE_VERIFY,
                failure_reason=str(exc),
                schedule_results=schedule_results,
                outcome="schedule_state_unknown",
            )
        after_by_id = {s.get("id"): s for s in after}
        for entry in schedule_results:
            actual = after_by_id.get(entry["schedule_id"])
            entry["verified_release_state"] = (
                actual.get("releaseState") if actual else None
            )

        wf_ok = wf is not None and wf.get("releaseState") == state
        if online and auto_online_schedule and before:
            sched_ok = all(
                e.get("verified_release_state") == ONLINE
                for e in schedule_results
            )
        else:
            sched_ok = all(
                e.get("verified_release_state") == OFFLINE
                for e in schedule_results
            ) if not online else True

        success = bool(wf_ok and sched_ok)
        return finish(
            success=success,
            releaseState=state if wf_ok else (wf or {}).get("releaseState"),
            failure_stage=None if success else STAGE_VERIFY,
            failure_reason=None
            if success
            else "workflow or schedule did not converge to the intended state",
            schedule_results=schedule_results,
            outcome="released" if success else "inconsistent_final_state",
        )


def _bring_schedule_online(
    project_code: int,
    schedule_id: int,
    timeout: float | None,
    transient_failures: list[str],
) -> dict[str, Any]:
    """Activate one schedule (idempotent read-check + bounded retries)."""
    attempts = _online_attempts()
    last_error = ""
    for attempt in range(1, attempts + 1):
        try:
            current = read_schedule(project_code, schedule_id, timeout=timeout)
            if current.get("releaseState") == ONLINE:
                return {
                    "schedule_id": schedule_id,
                    "release_state": ONLINE,
                    "action": "already_online",
                    "success": True,
                }
            result = _request(
                "online_schedule",
                ds_post,
                f"/projects/{project_code}/schedules/{schedule_id}/online",
                timeout=timeout,
            )
            if result.get("code") == 0:
                return {
                    "schedule_id": schedule_id,
                    "release_state": ONLINE,
                    "action": f"activated_attempt_{attempt}",
                    "success": True,
                }
            last_error = (
                f"code={result.get('code')} msg={result.get('msg', 'unknown')}"
            )
        except TransportFailure as exc:
            last_error = str(exc)
            transient_failures.append(str(exc))
        except (KeyError, RuntimeError) as exc:
            last_error = str(exc)
        if attempt < attempts:
            time.sleep(_online_backoff())

    return {
        "schedule_id": schedule_id,
        "release_state": OFFLINE,
        "action": "activation_failed",
        "success": False,
        "error": last_error,
    }


def _safe_read_workflow(
    project_code: int, workflow_code: int, timeout: float | None
) -> dict | None:
    try:
        result = _request_idempotent(
            "list_workflows",
            ds_get,
            f"/projects/{project_code}/process-definition?pageNo=1&pageSize=100",
            timeout=_recovery_timeout(timeout),
        )
        if result.get("code") != 0:
            return None
        items = (result.get("data") or {}).get("totalList", []) or []
        for item in items:
            if item.get("code") == workflow_code:
                return item
    except TransportFailure:
        return None
    return None
