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

"""Thread-safe in-memory mock of the DolphinScheduler data model and rules.

Only the endpoints exercised by schedule/workflow lifecycle tooling are
modelled. State is kept in plain dictionaries and guarded by an RLock so the
HTTP layer (threads) and test assertions share one consistent view.
"""

from __future__ import annotations

import json
import threading
import time
import urllib.parse
from dataclasses import dataclass, field
from typing import Any

# DS-compatible error codes (mirror of common ApiStatus values).
CODE_OK = 0
CODE_INTERNAL_ERROR = 10000
CODE_SCHEDULE_STATE_NOT_ALLOWED = 10014
CODE_PROCESS_DEFINE_STATE_NOT_ALLOWED = 10013
CODE_NOT_FOUND = 10002

DEFAULT_PROJECT = "sandbox"
DEFAULT_PROJECT_CODE = 1
DEFAULT_WORKFLOW_CODE = 1001


class MockDSError(Exception):
    """Raised inside the mock for HTTP-status-level failures (5xx etc.)."""

    def __init__(self, status: int, payload: dict[str, Any] | None = None):
        super().__init__(f"mock HTTP {status}")
        self.status = status
        self.payload = payload if payload is not None else {
            "code": CODE_INTERNAL_ERROR,
            "msg": f"mock injected HTTP {status}",
            "data": None,
        }


@dataclass
class FaultRule:
    """A scoped, auto-expiring fault injection rule.

    Attributes:
        operation: logical operation name, one of
            ``login|workflow_release|schedule_list|schedule_offline|
            schedule_update|schedule_online|schedule_create``.
        action: ``api_error`` (DS error envelope), ``http_500``,
            ``timeout_no_commit`` (hang *before* applying state) or
            ``timeout_commit`` (apply state, then hang).
        times: remaining triggers; the rule is removed once exhausted.
        schedule_id: when set, the rule only matches this schedule.
        code/msg: payload for ``api_error``.
        delay: seconds the handler sleeps for timeout-style actions.
    """

    operation: str
    action: str = "api_error"
    times: int = 1
    schedule_id: int | None = None
    code: int = CODE_INTERNAL_ERROR
    msg: str = "injected fault"
    delay: float = 0.6
    # For timeout_commit: delay before applying the mutation. Kept small by
    # default so "commit lands first, response is lost" stays deterministic;
    # tests can widen it to model a slow write.
    pre_commit_delay: float = 0.0

    def matches(self, operation: str, schedule_id: int | None) -> bool:
        if self.operation != operation:
            return False
        if self.schedule_id is not None and self.schedule_id != schedule_id:
            return False
        return True


@dataclass
class AuditEntry:
    seq: int
    operation: str
    detail: dict[str, Any]
    at: float = field(default_factory=time.monotonic)


class MockDSBackend:
    """In-memory DS state machine with fault injection."""

    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._next_schedule_id = 1
        self._audit_seq = 0
        self.audit: list[AuditEntry] = []
        self.faults: list[FaultRule] = []
        self.reset()

    # ------------------------------------------------------------------ state
    def reset(self) -> None:
        """Reset to the canonical seed dataset (one project + one workflow)."""
        with self._lock:
            self.projects: dict[int, dict[str, Any]] = {
                DEFAULT_PROJECT_CODE: {
                    "code": DEFAULT_PROJECT_CODE,
                    "name": DEFAULT_PROJECT,
                }
            }
            self.workflows: dict[int, dict[str, Any]] = {
                DEFAULT_WORKFLOW_CODE: {
                    "code": DEFAULT_WORKFLOW_CODE,
                    "name": "demo_workflow",
                    "projectCode": DEFAULT_PROJECT_CODE,
                    "releaseState": "ONLINE",
                }
            }
            # keyed by schedule id
            self.schedules: dict[int, dict[str, Any]] = {}
            self._next_schedule_id = 1
            self._audit_seq = 0
            self.audit = []
            self.faults = []

    def seed_schedule(
        self,
        workflow_code: int = DEFAULT_WORKFLOW_CODE,
        cron: str = "0 0 6 * * ? *",
        release_state: str = "ONLINE",
    ) -> dict[str, Any]:
        """Create a schedule directly (test helper), returning its record."""
        with self._lock:
            return self._create_schedule(workflow_code, cron, release_state)

    # ------------------------------------------------------------ fault hooks
    def add_fault(self, rule: FaultRule) -> FaultRule:
        with self._lock:
            self.faults.append(rule)
            return rule

    def clear_faults(self) -> None:
        with self._lock:
            self.faults = []

    def _consume_fault(
        self, operation: str, schedule_id: int | None
    ) -> FaultRule | None:
        """Atomically take the first matching rule, decrementing its quota."""
        for rule in self.faults:
            if rule.matches(operation, schedule_id):
                rule.times -= 1
                if rule.times <= 0:
                    self.faults.remove(rule)
                return rule
        return None

    def _apply_fault(self, operation: str, schedule_id: int | None) -> None:
        rule = self._consume_fault(operation, schedule_id)
        if rule is None:
            return
        if rule.action == "api_error":
            raise MockDSError(
                200,
                {"code": rule.code, "msg": rule.msg, "data": None},
            )
        if rule.action == "http_500":
            raise MockDSError(500)
        if rule.action in ("timeout_commit", "timeout_no_commit"):
            time.sleep(rule.delay)
            raise MockDSError(
                599,
                {
                    "code": CODE_INTERNAL_ERROR,
                    "msg": f"injected timeout ({rule.action})",
                    "data": None,
                },
            )
        raise MockDSError(500, {"code": CODE_INTERNAL_ERROR,
                               "msg": f"unknown fault action {rule.action}"})

    def _audit(self, operation: str, **detail: Any) -> None:
        self._audit_seq += 1
        self.audit.append(
            AuditEntry(seq=self._audit_seq, operation=operation, detail=detail)
        )

    def audit_operations(self) -> list[str]:
        with self._lock:
            return [e.operation for e in self.audit]

    def audit_tail(self, n: int) -> list[AuditEntry]:
        with self._lock:
            return list(self.audit[-n:])

    # ------------------------------------------------------------- primitives
    def _project_code(self, project_name: str) -> int:
        for p in self.projects.values():
            if p["name"] == project_name:
                return p["code"]
        raise MockDSError(
            200, {"code": CODE_NOT_FOUND, "msg": "project not found", "data": None}
        )

    def _get_schedule(self, schedule_id: int) -> dict[str, Any]:
        sched = self.schedules.get(schedule_id)
        if sched is None:
            raise MockDSError(
                200,
                {"code": CODE_NOT_FOUND, "msg": "schedule does not exist",
                 "data": None},
            )
        return sched

    def _create_schedule(
        self, workflow_code: int, cron: str, release_state: str
    ) -> dict[str, Any]:
        sid = self._next_schedule_id
        self._next_schedule_id += 1
        record = {
            "id": sid,
            "processDefinitionCode": workflow_code,
            "crontab": cron,
            "releaseState": release_state,
            "startTime": "2026-01-01 00:00:00",
            "endTime": "2030-12-31 23:59:59",
            "timezoneId": "Asia/Shanghai",
            "version": 1,
            "updateCount": 0,
        }
        self.schedules[sid] = record
        return record

    # -------------------------------------------------------------- HTTP-ish API
    def login(self) -> str:
        # login faults are useful to prove orchestration surfaces stage failures
        self._apply_fault("login", None)
        return "mock-session"

    def list_projects(self) -> list[dict[str, Any]]:
        with self._lock:
            self._apply_fault("project_list", None)
            self._audit("project_list")
            return [dict(p) for p in self.projects.values()]

    def release_workflow(self, workflow_code: int, state: str) -> dict[str, Any]:
        with self._lock:
            self._apply_fault("workflow_release", None)
            wf = self.workflows.get(workflow_code)
            if wf is None:
                raise MockDSError(
                    200,
                    {"code": CODE_NOT_FOUND, "msg": "workflow not found",
                     "data": None},
                )
            wf["releaseState"] = state
            # DS cascades: an offline workflow forces its schedules offline.
            if state == "OFFLINE":
                for sched in self.schedules.values():
                    if (
                        sched["processDefinitionCode"] == workflow_code
                        and sched["releaseState"] == "ONLINE"
                    ):
                        sched["releaseState"] = "OFFLINE"
            self._audit(
                "workflow_release",
                workflow_code=workflow_code,
                releaseState=state,
            )
            return dict(wf)

    def list_schedules(
        self, process_definition_code: int | None = None
    ) -> list[dict[str, Any]]:
        with self._lock:
            self._apply_fault("schedule_list", None)
            self._audit(
                "schedule_list",
                processDefinitionCode=process_definition_code or 0,
            )
            items = [
                dict(s)
                for s in self.schedules.values()
                if process_definition_code in (None, 0)
                or s["processDefinitionCode"] == process_definition_code
            ]
            return items

    def create_schedule(
        self, workflow_code: int, schedule_json: str
    ) -> dict[str, Any]:
        with self._lock:
            self._apply_fault("schedule_create", None)
            payload = json.loads(schedule_json)
            wf = self.workflows.get(workflow_code)
            if wf is None:
                raise MockDSError(
                    200,
                    {"code": CODE_NOT_FOUND, "msg": "workflow not found",
                     "data": None},
                )
            record = self._create_schedule(workflow_code, payload["crontab"],
                                           "OFFLINE")
            record["startTime"] = payload.get("startTime", record["startTime"])
            record["endTime"] = payload.get("endTime", record["endTime"])
            self._audit(
                "schedule_create",
                schedule_id=record["id"],
                workflow_code=workflow_code,
            )
            return dict(record)

    def offline_schedule(self, schedule_id: int) -> dict[str, Any]:
        with self._lock:
            self._apply_fault("schedule_offline", schedule_id)
            sched = self._get_schedule(schedule_id)
            sched["releaseState"] = "OFFLINE"
            self._audit("schedule_offline", schedule_id=schedule_id)
            return dict(sched)

    def update_schedule(self, schedule_id: int, schedule_json: str) -> dict[str, Any]:
        # Any post-commit/pre-fault wait is deferred until after the lock is
        # released, otherwise a hanging update would block the reconciliation
        # reads that are meant to observe whether the write landed.
        pending_delay: float | None = None
        pending_kind: str | None = None
        with self._lock:
            sched = self._get_schedule(schedule_id)
            # A timeout_commit fault applies the mutation *before* failing:
            # the client observes a transport error but the write landed.
            rule = self._consume_fault("schedule_update", schedule_id)
            if rule is not None and rule.action == "timeout_commit":
                if rule.pre_commit_delay:
                    time.sleep(rule.pre_commit_delay)
                self._mutate_schedule(sched, schedule_json)
                self._audit(
                    "schedule_update_commit",
                    schedule_id=schedule_id,
                    version=sched["version"],
                    cron=sched["crontab"],
                )
                pending_delay = rule.delay
                pending_kind = "timeout_commit"
            elif rule is not None and rule.action == "timeout_no_commit":
                # Fail before any state change; the wait happens lock-free.
                pending_delay = rule.delay
                pending_kind = "timeout_no_commit"
            elif rule is not None:
                # Instant faults (api_error/http_500) are fine inside the lock.
                self.faults.append(rule)
                self._apply_fault("schedule_update", schedule_id)
            else:
                # DS rejects edits against an ONLINE schedule.
                if sched["releaseState"] != "OFFLINE":
                    raise MockDSError(
                        200,
                        {
                            "code": CODE_SCHEDULE_STATE_NOT_ALLOWED,
                            "msg": "schedule is online, offline it first",
                            "data": None,
                        },
                    )
                self._mutate_schedule(sched, schedule_json)
                self._audit(
                    "schedule_update",
                    schedule_id=schedule_id,
                    version=sched["version"],
                    cron=sched["crontab"],
                )
                return dict(sched)

        if pending_delay is not None:
            time.sleep(pending_delay)
            raise MockDSError(
                599,
                {
                    "code": CODE_INTERNAL_ERROR,
                    "msg": f"injected timeout ({pending_kind})",
                    "data": None,
                },
            )
        # Defensive: unreachable under current fault routing.
        raise MockDSError(500)

    @staticmethod
    def _mutate_schedule(sched: dict[str, Any], schedule_json: str) -> None:
        payload = json.loads(schedule_json)
        sched["crontab"] = payload["crontab"]
        sched["startTime"] = payload.get("startTime", sched["startTime"])
        sched["endTime"] = payload.get("endTime", sched["endTime"])
        if "timezoneId" in payload:
            sched["timezoneId"] = payload["timezoneId"]
        sched["version"] += 1
        sched["updateCount"] += 1

    def online_schedule(self, schedule_id: int) -> dict[str, Any]:
        with self._lock:
            self._apply_fault("schedule_online", schedule_id)
            sched = self._get_schedule(schedule_id)
            wf = self.workflows.get(sched["processDefinitionCode"])
            if wf is None or wf["releaseState"] != "ONLINE":
                raise MockDSError(
                    200,
                    {
                        "code": CODE_PROCESS_DEFINE_STATE_NOT_ALLOWED,
                        "msg": "workflow must be online before schedule online",
                        "data": None,
                    },
                )
            sched["releaseState"] = "ONLINE"
            self._audit("schedule_online", schedule_id=schedule_id)
            return dict(sched)

    # ----------------------------------------------------------- test helpers
    def snapshot_schedule(self, schedule_id: int) -> dict[str, Any]:
        with self._lock:
            return dict(self._get_schedule(schedule_id))

    def snapshot_workflow(self, workflow_code: int) -> dict[str, Any]:
        with self._lock:
            wf = self.workflows.get(workflow_code)
            if wf is None:
                raise KeyError(workflow_code)
            return dict(wf)


def parse_qs(qs: str) -> dict[str, str]:
    parsed = urllib.parse.parse_qs(qs)
    return {k: v[0] for k, v in parsed.items()}
