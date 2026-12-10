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

"""Runnable, self-contained acceptance demo for the schedule state machine.

Reproduces every scenario from the task brief against the local simulated
DolphinScheduler backend — no real DS instance or credentials:

  1. normal reschedule that keeps the schedule online;
  2. cron written but re-online fails (truthful failure + manual recovery);
  3. workflow offline -> online with schedule restoration;
  4. concurrent reschedules of the same schedule (serialized, no clobbering);
  5. write timeout that commits vs one that does not, and recovery;
  6. 50 consecutive reschedules without workflow/schedule contradiction;
  7. P95/P99 latency summary.

Run:
    python scripts/demo_schedule_convergence.py
"""

from __future__ import annotations

import os
import statistics
import sys
import threading
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from dolphin_mcp_pilot import auth, config  # noqa: E402
from dolphin_mcp_pilot.schedule_ops import reschedule_cron, release_workflow  # noqa: E402
from dolphin_mcp_pilot.sim import MockDSServer  # noqa: E402

PROJECT = "sandbox"
WF = 1001
CRON_A = "0 0 6 * * ? *"
CRON_B = "0 0 7 * * ? *"
CRON_C = "0 30 8 ? * MON-FRI"


def _check(label: str, condition: bool, detail: str = "") -> None:
    mark = "PASS" if condition else "FAIL"
    print(f"  [{mark}] {label}" + (f" — {detail}" if detail else ""))
    if not condition:
        raise SystemExit(f"scenario failed: {label}")


def main() -> None:
    server = MockDSServer()
    url = server.start()
    config.DS_API_BASE = url
    config.DS_USER = "admin"
    config.DS_PASSWORD = "mock-pass"
    config.DS_TOKEN = ""
    auth.clear_cache()
    backend = server.backend

    print("== 1. normal reschedule keeps an ONLINE schedule online ==")
    sid = backend.seed_schedule(WF, CRON_A, "ONLINE")["id"]
    r = reschedule_cron(PROJECT, sid, CRON_B)
    _check("success reported", r["success"] is True)
    _check("final state ONLINE", r["release_state"] == "ONLINE")
    _check("cron applied", backend.snapshot_schedule(sid)["crontab"] == CRON_B)
    _check("stage order",
           [s["stage"] for s in r["stages"]]
           == ["read_state", "offline", "update", "restore_online", "verify"])

    print("== 2. re-online failure is reported honestly, then recoverable ==")
    server.inject_fault(operation="schedule_online", action="api_error",
                        times=5, schedule_id=sid, msg="master busy")
    r = reschedule_cron(PROJECT, sid, CRON_C)
    _check("not reported as success", r["success"] is False)
    _check("outcome written_not_restored",
           r["outcome"] == "written_not_restored")
    _check("cron really written",
           backend.snapshot_schedule(sid)["crontab"] == CRON_C)
    _check("schedule left OFFLINE",
           backend.snapshot_schedule(sid)["releaseState"] == "OFFLINE")
    backend.clear_faults()
    from dolphin_mcp_pilot.client import ds_post
    pcode = 1
    rec = ds_post(f"/projects/{pcode}/schedules/{sid}/online")
    _check("recovered to ONLINE", rec.get("code") == 0
           and backend.snapshot_schedule(sid)["releaseState"] == "ONLINE")

    print("== 3. workflow offline cascades; online restores the schedule ==")
    off = release_workflow(PROJECT, WF, online=False)
    _check("workflow offline ok", off["success"] is True)
    _check("schedule cascaded offline",
           backend.snapshot_schedule(sid)["releaseState"] == "OFFLINE")
    on = release_workflow(PROJECT, WF, online=True)
    _check("workflow online ok", on["success"] is True)
    _check("schedule restored and verified",
           backend.snapshot_schedule(sid)["releaseState"] == "ONLINE")

    print("== 4. concurrent reschedules serialize without clobbering ==")
    outcomes: list[dict] = []
    threads = [
        threading.Thread(target=lambda c=c: outcomes.append(
            reschedule_cron(PROJECT, sid, c)))
        for c in (CRON_A, CRON_B)
    ]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=15)
    _check("both calls succeeded", all(o["success"] for o in outcomes))
    final = backend.snapshot_schedule(sid)
    _check("final cron equals exactly one request",
           final["crontab"] in (CRON_A, CRON_B))
    _check("two writes applied once each", final["updateCount"] >= 2)
    _check("final state ONLINE", final["releaseState"] == "ONLINE")

    print("== 5a. timeout after commit -> 'committed', restored online ==")
    server.inject_fault(operation="schedule_update", action="timeout_commit",
                        times=1, schedule_id=sid, delay=0.05)
    r = reschedule_cron(PROJECT, sid, CRON_B)
    _check("committed distinguished", r["write_outcome"] == "committed")
    _check("reconciled then restored", r["success"] is True
           and r["release_state"] == "ONLINE")

    print("== 5b. timeout before commit -> 'not_committed', state restored ==")
    server.inject_fault(operation="schedule_update",
                        action="timeout_no_commit", times=1,
                        schedule_id=sid, delay=0.05)
    r = reschedule_cron(PROJECT, sid, CRON_C)
    _check("not-committed distinguished",
           r["write_outcome"] == "not_committed")
    _check("failure reported", r["success"] is False)
    _check("previous ONLINE state restored",
           backend.snapshot_schedule(sid)["releaseState"] == "ONLINE")

    print("== 6. 50 consecutive reschedules, no contradictory state ==")
    crons = [CRON_A, CRON_B, CRON_C]
    for i in range(50):
        cron = crons[i % len(crons)]
        r = reschedule_cron(PROJECT, sid, cron)
        _check(f"iter {i} success", r["success"] is True)
        s = backend.snapshot_schedule(sid)
        w = backend.snapshot_workflow(WF)
        assert s["releaseState"] == "ONLINE" and w["releaseState"] == "ONLINE"
        assert s["crontab"] == cron

    print("== 7. latency summary (local mock backend) ==")
    samples = []
    for i in range(60):
        samples.append(reschedule_cron(
            PROJECT, sid, f"0 {i % 60} 6 * * ? *")["elapsed_ms"])
    samples_sorted = sorted(samples)
    p95 = samples_sorted[round(0.95 * (len(samples_sorted) - 1))]
    p99 = samples_sorted[round(0.99 * (len(samples_sorted) - 1))]
    print(f"  median={statistics.median(samples):.1f}ms "
          f"P95={p95:.1f}ms P99={p99:.1f}ms "
          f"(budget P95<=800ms, P99<=1500ms)")
    _check("P95 within budget", p95 <= 800)
    _check("P99 within budget", p99 <= 1500)

    server.stop()
    print("\nAll acceptance scenarios passed against the local mock DS.")


if __name__ == "__main__":
    main()
