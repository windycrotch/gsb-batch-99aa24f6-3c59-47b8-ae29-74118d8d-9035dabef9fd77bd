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

"""Schedule management tools."""

import json
import time

from mcp.server.mcpserver import MCPServer

from ..client import ds_get, ds_post, ds_delete
from ..schedule_ops import reschedule_cron
from ..utils import require_ok, resolve_project_code


def register_schedule_tools(mcp: MCPServer):
    """Register schedule management MCP tools."""

    @mcp.tool()
    def ds_list_schedules(
        project_name: str,
        workflow_code: int = 0,
        simplify: bool = False,
        page_no: int = 1,
        page_size: int = 50,
    ) -> list | dict:
        """List schedule configurations (optionally filtered by workflow_code).

        v2.0.12: merged ds_list_schedules_in_project and ds_get_workflow_schedule.
        - workflow_code=0 (default): list all schedules in the project
        - workflow_code=<value>: list schedules for that specific workflow
        - simplify=True: return a summary dict with has_schedule/cron/release_state

        Args:
            project_name: Project name
            workflow_code: Process-definition code (0 = no filter)
            simplify: Return summary dict instead of raw list
            page_no: Page number
            page_size: Items per page
        """
        pcode = resolve_project_code(project_name)
        path = f"/projects/{pcode}/schedules?pageNo={page_no}&pageSize={page_size}"
        if workflow_code:
            path += f"&processDefinitionCode={workflow_code}"
        result = ds_get(path)
        require_ok(result, "list schedules")
        data = result.get("data", {})
        if isinstance(data, list):
            items = data
        elif isinstance(data, dict):
            items = data.get("totalList", []) or []
        else:
            items = []

        # Fallback filter in case DS ignores the query param
        if workflow_code:
            items = [
                s for s in items if s.get("processDefinitionCode") == workflow_code
            ]

        normalized = [
            {
                "id": s.get("id"),
                "processDefinitionCode": s.get("processDefinitionCode"),
                "crontab": s.get("crontab"),
                "releaseState": s.get("releaseState", "OFFLINE"),
                "startTime": s.get("startTime"),
                "endTime": s.get("endTime"),
            }
            for s in items
        ]

        if simplify:
            if not normalized:
                return {
                    "workflow_code": workflow_code or None,
                    "has_schedule": False,
                    "schedule_id": None,
                    "cron": None,
                    "release_state": None,
                    "schedules": [],
                    "hint": "No schedule found. Use ds_set_schedule to create one."
                    if workflow_code
                    else "No schedules in this project.",
                }
            top = normalized[0]
            return {
                "workflow_code": workflow_code or None,
                "has_schedule": True,
                "schedule_id": top.get("id"),
                "cron": top.get("crontab"),
                "release_state": top.get("releaseState"),
                "start_time": top.get("startTime"),
                "end_time": top.get("endTime"),
                "schedules": normalized,
            }

        return normalized

    @mcp.tool()
    def ds_set_schedule(
        project_name: str,
        workflow_code: int,
        cron: str,
        start_time: str = "",
        end_time: str = "",
    ) -> dict:
        """Create a schedule for a workflow (created OFFLINE; activate with ds_online_schedule).

        v2.0.12: cron is now required (no default) to prevent silent misuse.

        Args:
            project_name: Project name
            workflow_code: Process-definition code
            cron: Quartz 7-field expression (required, e.g. "0 0 6 * * ? *")
            start_time: Start time yyyy-MM-dd HH:mm:ss; defaults to today 00:00:00
            end_time: End time; defaults to 2030-12-31 23:59:59
        """
        if not cron or not cron.strip():
            raise ValueError(
                "cron is required. Provide a Quartz 7-field expression, e.g. '0 0 6 * * ? *'"
            )
        if not start_time:
            start_time = time.strftime("%Y-%m-%d 00:00:00")
        if not end_time:
            end_time = "2030-12-31 23:59:59"

        pcode = resolve_project_code(project_name)
        ds_post(
            f"/projects/{pcode}/process-definition/{workflow_code}/release",
            data={"releaseState": "ONLINE"},
        )
        schedule_json = json.dumps(
            {
                "startTime": start_time,
                "endTime": end_time,
                "crontab": cron,
                "timezoneId": "Asia/Shanghai",
            }
        )
        result = ds_post(
            f"/projects/{pcode}/schedules",
            data={
                "processDefinitionCode": workflow_code,
                "schedule": schedule_json,
                "failureStrategy": "END",
                "warningType": "NONE",
                "processInstancePriority": "MEDIUM",
                "workerGroup": "default",
            },
        )
        require_ok(result, "create schedule")
        sched_data = result.get("data")
        if isinstance(sched_data, dict):
            schedule_id = sched_data.get("id")
        else:
            schedule_id = None
        return {
            "schedule_id": schedule_id,
            "cron": cron,
            "releaseState": "OFFLINE",
            "hint": "Call ds_online_schedule to activate.",
        }

    @mcp.tool()
    def ds_online_schedule(project_name: str, schedule_id: int) -> dict:
        """Bring a schedule online so it starts triggering workflow runs.

        Needed after ds_set_schedule, which creates schedules offline. The
        workflow itself must be online (ds_release_workflow). Reverse with
        ds_offline_schedule.

        Args:
            project_name: Project name
            schedule_id: Schedule ID (from ds_set_schedule or ds_list_schedules)

        Returns:
            {"schedule_id": int, "status": "ONLINE"}
        """
        pcode = resolve_project_code(project_name)
        result = ds_post(f"/projects/{pcode}/schedules/{schedule_id}/online")
        require_ok(result, "online schedule")
        return {"schedule_id": schedule_id, "status": "ONLINE"}

    @mcp.tool()
    def ds_offline_schedule(project_name: str, schedule_id: int) -> dict:
        """Take a schedule offline so it stops triggering new runs.

        Keeps the schedule and running instances; bring it back with
        ds_online_schedule, or remove it with ds_delete_schedule.

        Args:
            project_name: Project name
            schedule_id: Schedule ID (from ds_list_schedules)

        Returns:
            {"schedule_id": int, "status": "OFFLINE"}
        """
        pcode = resolve_project_code(project_name)
        result = ds_post(f"/projects/{pcode}/schedules/{schedule_id}/offline")
        require_ok(result, "offline schedule")
        return {"schedule_id": schedule_id, "status": "OFFLINE"}

    @mcp.tool()
    def ds_delete_schedule(project_name: str, schedule_id: int) -> dict:
        """Delete a schedule (takes it offline first)."""
        pcode = resolve_project_code(project_name)
        try:
            ds_post(f"/projects/{pcode}/schedules/{schedule_id}/offline")
        except Exception:
            pass
        result = ds_delete(f"/projects/{pcode}/schedules/{schedule_id}")
        require_ok(result, "delete schedule")
        return {"schedule_id": schedule_id, "status": "deleted"}

    @mcp.tool()
    def ds_update_schedule_cron(
        project_name: str,
        schedule_id: int,
        cron: str,
        start_time: str = "",
        end_time: str = "",
        auto_online: bool = True,
        request_timeout: float = 0,
    ) -> dict:
        """Update the cron of a schedule as a converging, recoverable transaction.

        State machine: read state -> offline (only if it was ONLINE) -> PUT new
        cron -> restore the pre-call online state -> read back and verify.

        Guarantees:
        - On success the schedule's final release state equals its state
          before the call (auto_online=True); auto_online=False leaves it
          OFFLINE after the edit.
        - A transport failure on the write is reconciled by reading the
          schedule back: ``write_outcome`` is "committed" (written but maybe
          not restored), "not_committed" (nothing was written) or
          "commit_unknown" (the reconciliation read itself failed).
        - ``success`` reflects the verified final state. A cron that was
          written but whose re-online failed returns success=False with
          outcome="written_not_restored" instead of a false success.
        - Concurrent calls for the same schedule are serialized per
          schedule_id, so two callers cannot interleave offline/update/online
          writes or overwrite each other from stale state.

        Args:
            project_name: Project name
            schedule_id: Schedule ID (from ds_list_schedules)
            cron: New Quartz 7-field expression
            start_time: New start time yyyy-MM-dd HH:mm:ss (keep original if empty)
            end_time: New end time (keep original if empty)
            auto_online: Restore the pre-call ONLINE state after update (default True)
            request_timeout: Per-API-call timeout seconds; 0 uses the default

        Returns:
            {
                "success": bool,                 # verified against the backend
                "status": "updated" | "failed",
                "schedule_id": int,
                "new_cron": str,
                "release_state": "ONLINE" | "OFFLINE" | None,
                "previous_state": "ONLINE" | "OFFLINE" | None,
                "intended_state": "ONLINE" | "OFFLINE" | None,
                "cron_applied": bool,
                "write_outcome": "committed" | "not_committed" | "commit_unknown",
                "failure_stage": str | None,    # read_state/offline/update/...
                "failure_reason": str | None,
                "outcome": str,                 # rescheduled | written_not_restored | ...
                "restore": "restored" | "failed" | "not_needed",
                "stages": [{"stage", "result", "detail", "elapsed_ms"}],
                "transient_failures": [str],
                "elapsed_ms": float,
                # legacy keys kept for backward compatibility
                "online_retry_detail": str,
            }
        """
        if not cron or not cron.strip():
            raise ValueError(
                "cron is required. Provide a Quartz 7-field expression, "
                "e.g. '0 0 6 * * ? *'"
            )
        timeout = (
            float(request_timeout) if request_timeout and request_timeout > 0 else None
        )
        result = reschedule_cron(
            project_name=project_name,
            schedule_id=schedule_id,
            cron=cron.strip(),
            start_time=start_time,
            end_time=end_time,
            auto_online=auto_online,
            timeout=timeout,
        )

        # Backward-compatible view for callers reading status/online_retry_detail.
        restore_stage = next(
            (
                s
                for s in result.get("stages", [])
                if s.get("stage") == "restore_online"
            ),
            None,
        )
        if restore_stage is None:
            online_detail = "No restore step was required for this call."
        else:
            online_detail = (
                f"restore_online={restore_stage.get('result')}: "
                f"{restore_stage.get('detail') or 'ok'}"
            )
        result["status"] = "updated" if result.get("success") else "failed"
        result["online_retry_detail"] = online_detail
        return result
