#!/usr/bin/env python3
"""Repeatable real-HTTP acceptance + concurrency/recovery harness.

This is the verification entrypoint for the task
"join shared pages -> reorder -> remove / revoke under concurrency".

It drives ONLY the real HTTP entrypoints the task names:

    POST /space/addSharedPage     {page_id}
    POST /space/removeSharedPage  {page_id}
    POST /space/savePageIds       {page_ids, base_page_ids?, check_base?}
    POST /space/getMySpace        {}

plus supporting public endpoints used to build realistic fixtures
(createPage / addPageLink / removePageLink / getPage) and /health.

It cross-checks every observable invariant against the real MySQL state
through `docker exec` (ordered user_page rows, contiguous sort values,
duplicate keys) and injects a real MySQL outage via `docker stop/start`.

Exit code 0 iff every scenario and every budget gate passed.

Typical run (see run.sh for the one-command flow):
    python verification/run_acceptance.py \
        --base-url http://127.0.0.1:18090 \
        --mysql-container furl2-mysql --redis-container furl2-redis \
        --entries 200 --concurrency 50 --rounds 3
"""
from __future__ import annotations

import argparse
import json
import math
import os
import random
import statistics
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable

try:
    import requests  # pooled keep-alive client (tests/requirements.txt)
    _HAVE_REQUESTS = True
except ImportError:  # pragma: no cover - the verification image installs requests
    _HAVE_REQUESTS = False

import pymysql  # direct MySQL audit + fault injection (requirements.txt)

VERIFY_DIR = Path(__file__).resolve().parent
REPO_ROOT = VERIFY_DIR.parent

TOK_OWNER = "tokA2Owner"
TOK_VIEWER = "tokA2Viewer"
TOK_CHAIN = "tokA2Chain"
TOK_STOCK = "test"
UID_VIEWER = 202
UID_CHAIN = 303

# Budget gates from the task statement.
P95_LIMIT_MS = 200.0
P99_LIMIT_MS = 500.0
MAX_LIMIT_MS = 5000.0

# Business envelope codes (app/api/common/ecode.proto).
CODE_OK = 1
CODE_BAD_REQUEST = 400
CODE_NOT_FOUND = 404
CODE_CONFLICT = 409
CODE_INTERNAL = 500
CODE_NEED_LOGIN = 40001


# ---------------------------------------------------------------------------
# HTTP client
# ---------------------------------------------------------------------------
class Api:
    """Thread-safe JSON POST client with per-call timing.

    Uses one shared ``requests.Session`` with a large connection pool so the 50
    concurrent workers reuse keep-alive connections like a real load generator;
    falls back to stdlib urllib when requests is unavailable.
    """

    def __init__(self, base_url: str, timeout: float = 25.0):
        self.base_url = base_url.rstrip("/")
        self.timeout = timeout
        if _HAVE_REQUESTS:
            self.session = requests.Session()
            adapter = requests.adapters.HTTPAdapter(
                pool_connections=64, pool_maxsize=128, max_retries=0)
            self.session.mount("http://", adapter)
            self.session.mount("https://", adapter)
        else:
            self.session = None

    def post(self, path: str, payload: dict[str, Any], token: str = "",
             timeout: float | None = None) -> dict[str, Any]:
        url = self.base_url + path
        headers = {"Content-Type": "application/json"}
        if token:
            headers["X-Token"] = token
        call_timeout = timeout or self.timeout
        start = time.perf_counter()
        try:
            if self.session is not None:
                resp = self.session.post(url, json=payload, headers=headers,
                                         timeout=call_timeout)
                raw = resp.text
                http_status = resp.status_code
            else:  # pragma: no cover
                req = urllib.request.Request(
                    url, data=json.dumps(payload).encode("utf-8"),
                    headers=headers, method="POST")
                with urllib.request.urlopen(req, timeout=call_timeout) as r:
                    raw = r.read().decode("utf-8", "replace")
                    http_status = r.status
        except Exception as exc:  # transport / timeout / connection refused
            ms = (time.perf_counter() - start) * 1000.0
            return {"code": -1, "msg": f"transport: {exc!r}", "_ms": ms,
                    "_http": 0, "_transport": True}
        ms = (time.perf_counter() - start) * 1000.0
        try:
            body = json.loads(raw)
        except json.JSONDecodeError:
            body = {"code": -2, "msg": raw[:300]}
        body["_ms"] = ms
        body["_http"] = http_status
        body["_transport"] = False
        return body


def ok(body: dict) -> bool:
    return body.get("code") == CODE_OK


def code(body: dict) -> int:
    try:
        return int(body.get("code") or 0)
    except (TypeError, ValueError):
        return -999


def data(body: dict) -> dict:
    return body.get("data") or {}


def msg(body: dict) -> str:
    return str(body.get("msg") or "")


def percentile(values: list[float], p: float) -> float:
    if not values:
        return 0.0
    xs = sorted(values)
    k = (len(xs) - 1) * (p / 100.0)
    lo = math.floor(k)
    hi = math.ceil(k)
    if lo == hi:
        return xs[int(k)]
    return xs[lo] + (xs[hi] - xs[lo]) * (k - lo)


# ---------------------------------------------------------------------------
# Docker / MySQL helpers
# ---------------------------------------------------------------------------
class Db:
    """MySQL audit backend.

    Talks directly to MySQL over TCP (pymysql), so the same harness works
    against the native Windows stack (verification/run_native.sh) and against
    the docker-compose stack (whose MySQL port 13316 is published). Outage
    injection is abstracted: ``control="native"`` uses mysqladmin shutdown +
    a detached mysqld restart; ``control="docker"`` uses docker stop/start.
    """

    def __init__(self, args: argparse.Namespace):
        self.args = args
        self.host = args.mysql_host
        self.port = args.mysql_port
        self.user = args.mysql_user
        self.password = args.mysql_password
        self.db = args.mysql_db
        self.control = args.mysql_control
        self.container = args.mysql_container
        self._conn: pymysql.connections.Connection | None = None
        self.runtime_dir = VERIFY_DIR / "runtime"
        self.runtime_dir.mkdir(parents=True, exist_ok=True)

    def connect(self) -> pymysql.connections.Connection:
        if self._conn is not None:
            try:
                self._conn.ping(reconnect=True)
                return self._conn
            except Exception:
                try:
                    self._conn.close()
                except Exception:
                    pass
                self._conn = None
        self._conn = pymysql.connect(
            host=self.host, port=self.port, user=self.user,
            password=self.password, database=self.db, charset="utf8mb4",
            autocommit=True, connect_timeout=10,
        )
        return self._conn

    def mysql(self, sql: str, db: str = "forget_url", timeout: float = 60) -> str:
        # The ``db`` argument is accepted for call-site compatibility; the
        # connection is pinned to --mysql-db (the seeded forget_url database).
        conn = self.connect()
        try:
            with conn.cursor() as cur:
                cur.execute(sql)
                if cur.description is None:
                    return ""
                rows = cur.fetchall()
        except Exception as exc:
            # Force a reconnect on the next call after a broken connection.
            self._conn = None
            raise RuntimeError(f"mysql query failed: {sql[:120]} -> {exc!r}") from exc
        lines = []
        for row in rows:
            lines.append("\t".join("" if v is None else str(v) for v in row))
        return "\n".join(lines)

    def mysql_file(self, sql_text: str, db: str = "forget_url", timeout: float = 120) -> None:
        conn = self.connect()
        conn._client_flag |= pymysql.constants.CLIENT.MULTI_STATEMENTS
        with conn.cursor() as cur:
            cur.execute(sql_text)
            while cur.nextset():
                pass

    def _mysqladmin(self, *extra: str) -> subprocess.CompletedProcess:
        admin = self.args.mysql_admin_bin or "mysqladmin"
        return subprocess.run(
            [admin, "-h", self.host, "-P", str(self.port), "-u", self.user,
             f"-p{self.password}", *extra],
            capture_output=True, text=True, timeout=60,
        )

    def stop_mysql(self) -> None:
        if self.control == "docker":
            subprocess.run(["docker", "stop", self.container], check=True,
                           capture_output=True, timeout=120)
            return
        if self.control == "none":
            raise RuntimeError("mysql_control=none cannot inject an outage")
        proc = self._mysqladmin("shutdown")
        if proc.returncode != 0:
            # Already stopped / refused: surface the real error.
            raise RuntimeError(f"mysqladmin shutdown failed: {proc.stderr.strip()[:400]}")
        # Wait for the port to actually close.
        deadline = time.time() + 60
        while time.time() < deadline:
            try:
                pymysql.connect(host=self.host, port=self.port, user=self.user,
                                password=self.password, database=self.db,
                                connect_timeout=2)
                time.sleep(0.5)
            except Exception:
                return
        raise RuntimeError("MySQL did not stop within 60s")

    def start_mysql(self) -> None:
        if self.control == "docker":
            subprocess.run(["docker", "start", self.container], check=True,
                           capture_output=True, timeout=120)
            return
        if self.control == "none":
            return
        mysqld = self.args.mysqld_bin
        if not mysqld:
            raise RuntimeError("--mysqld-bin required for native outage recovery")
        log_path = self.runtime_dir / "mysqld-control.log"
        log_f = open(log_path, "ab")  # noqa: SIM115 - kept for the detached process lifetime
        cmd = [
            mysqld, "--no-defaults",
            f"--port={self.port}", f"--bind-address={self.host}",
            "--mysqlx=0",
            "--skip-name-resolve",
            # Disposable verification stack: cut commit/binlog/redo IO spikes
            # so the latency budget measures the service rather than host disk.
            "--skip-log-bin", "--performance-schema=0",
            "--character-set-server=utf8mb4",
            "--collation-server=utf8mb4_general_ci",
            "--max-connections=500",
            "--innodb-lock-wait-timeout=10",
            "--innodb-flush-log-at-trx-commit=2",
            "--innodb-buffer-pool-size=512M",
            "--console",
        ]
        if self.args.mysql_basedir:
            cmd.append(f"--basedir={self.args.mysql_basedir}")
        if self.args.mysql_datadir:
            cmd.append(f"--datadir={self.args.mysql_datadir}")
        popen_kwargs: dict[str, Any] = {"stdout": log_f, "stderr": log_f,
                                        "stdin": subprocess.DEVNULL}
        if os.name == "nt":
            popen_kwargs["creationflags"] = (
                subprocess.CREATE_NEW_PROCESS_GROUP | subprocess.DETACHED_PROCESS)
        else:
            popen_kwargs["start_new_session"] = True
        subprocess.Popen(cmd, **popen_kwargs)

    def wait_mysql_alive(self, deadline_s: float = 120) -> bool:
        end = time.time() + deadline_s
        while time.time() < end:
            try:
                conn = pymysql.connect(host=self.host, port=self.port, user=self.user,
                                       password=self.password, database=self.db,
                                       charset="utf8mb4", connect_timeout=3)
                with conn.cursor() as cur:
                    cur.execute("SELECT 1")
                    cur.fetchone()
                conn.close()
                return True
            except Exception:
                time.sleep(1.0)
        return False

    def ordered_pids(self, uid: int) -> list[str]:
        out = self.mysql(
            f"SELECT pid FROM user_page WHERE uid={uid} AND deleted_at IS NULL "
            f"ORDER BY sort ASC, id ASC;"
        )
        return [line.strip() for line in out.splitlines() if line.strip()]

    def sort_values(self, uid: int) -> list[int]:
        out = self.mysql(
            f"SELECT sort FROM user_page WHERE uid={uid} AND deleted_at IS NULL ORDER BY sort ASC;"
        )
        return [int(x) for x in out.split() if x.strip()]

    def duplicate_pids(self, uid: int) -> list[str]:
        out = self.mysql(
            f"SELECT pid FROM user_page WHERE uid={uid} AND deleted_at IS NULL "
            f"GROUP BY pid HAVING COUNT(*) > 1;"
        )
        return [x.strip() for x in out.splitlines() if x.strip()]

    def pool_pids(self, title_prefix: str, limit: int | None = None) -> list[str]:
        lim = f" LIMIT {limit}" if limit else ""
        out = self.mysql(
            "SELECT p.readonly_pid FROM page p WHERE p.title LIKE '" + title_prefix +
            "%' AND p.readonly_pid <> '' ORDER BY p.id" + lim + ";"
        )
        return [x.strip() for x in out.splitlines() if x.strip()]

    def edit_fixture(self, k: int) -> tuple[str, str]:
        """Return (owner O-pid, live E-share pid) for revoke fixture k."""
        out = self.mysql(
            "SELECT pid, edit_pid FROM page WHERE title='Revoke Fixture " + str(k) + "';"
        )
        line = out.strip().splitlines()[0]
        o_pid, e_pid = line.split("\t")[:2]
        return o_pid.strip(), e_pid.strip()

    def innodb_deadlock_present(self) -> bool:
        out = self.mysql("SHOW ENGINE INNODB STATUS;")
        # The status section contains the latest deadlock report if any occurred
        # since the last MySQL restart. Our stack is dedicated to this run.
        return "LATEST DETECTED DEADLOCK" in out


def reseed(args: argparse.Namespace) -> None:
    """Rebuild canonical sample data via verification/seed.py (idempotent)."""
    script = VERIFY_DIR / "seed.py"
    cmd = [
        sys.executable, str(script),
        "--mysql-host", args.mysql_host, "--mysql-port", str(args.mysql_port),
        "--mysql-user", args.mysql_user, "--mysql-password", args.mysql_password,
        "--mysql-db", args.mysql_db,
        "--redis-host", args.redis_host, "--redis-port", str(args.redis_port),
    ]
    proc = subprocess.run(cmd, capture_output=True, text=True, timeout=300)
    if proc.returncode != 0:
        raise RuntimeError(f"seed.py failed: {proc.stdout[-800:]} {proc.stderr[-800:]}")


# ---------------------------------------------------------------------------
# Domain helpers over HTTP
# ---------------------------------------------------------------------------
def space_ids(api: Api, token: str) -> list[str]:
    body = api.post("/space/getMySpace", {}, token)
    if not ok(body):
        raise RuntimeError(f"getMySpace failed: code={code(body)} msg={msg(body)}")
    return [b.get("page_id") for b in data(body).get("page_briefs", [])]


def space_briefs(api: Api, token: str) -> list[dict]:
    body = api.post("/space/getMySpace", {}, token)
    if not ok(body):
        raise RuntimeError(f"getMySpace failed: code={code(body)} msg={msg(body)}")
    return data(body).get("page_briefs", [])


def concurrent(calls: list[Callable[[], dict]], workers: int | None = None
               ) -> list[dict]:
    """Run zero-arg callables concurrently; return results in submission order."""
    results: list[dict | None] = [None] * len(calls)
    with ThreadPoolExecutor(max_workers=workers or len(calls)) as pool:
        futures = {pool.submit(fn): i for i, fn in enumerate(calls)}
        for fut in as_completed(futures):
            results[futures[fut]] = fut.result()
    return [r for r in results if r is not None]


# ---------------------------------------------------------------------------
# Result recording
# ---------------------------------------------------------------------------
@dataclass
class ScenarioResult:
    name: str
    passed: bool
    detail: str
    metrics: dict[str, Any] = field(default_factory=dict)
    samples_ms: list[float] = field(default_factory=list)


class Suite:
    def __init__(self, args: argparse.Namespace):
        self.args = args
        self.api = Api(args.base_url)
        self.db = Db(args)
        self.results: list[ScenarioResult] = []
        self.started = time.time()

    def record(self, name: str, passed: bool, detail: str,
               metrics: dict | None = None, samples: list[float] | None = None) -> ScenarioResult:
        r = ScenarioResult(name, passed, detail, metrics or {}, samples or [])
        self.results.append(r)
        print(f"[{'PASS' if passed else 'FAIL'}] {name}: {detail}", flush=True)
        return r

    def db_order_matches_http(self, uid: int, http_ids: list[str],
                               dense: bool = False) -> tuple[bool, str]:
        if self.db is None:
            return True, "db audit skipped"
        db_ids = self.db.ordered_pids(uid)
        if db_ids != http_ids:
            for i, (a, b) in enumerate(zip(db_ids, http_ids)):
                if a != b:
                    return False, f"order mismatch at #{i}: db={a} http={b}"
            return False, f"length mismatch db={len(db_ids)} http={len(http_ids)}"
        dups = self.db.duplicate_pids(uid)
        if dups:
            return False, f"duplicate pid rows: {dups[:5]}"
        sorts = self.db.sort_values(uid)
        if dense:
            # A full savePageIds rebuild numbers 0..n-1 with no gaps.
            if sorts != list(range(len(sorts))):
                return False, f"sort not dense 0..n-1: len={len(sorts)}"
        else:
            # Removes leave gaps (and appends use max+1); the contract is that
            # sort is strictly increasing and its ORDER equals the HTTP list.
            if sorts != sorted(sorts) or len(set(sorts)) != len(sorts):
                return False, f"sort not strictly increasing/unique: {sorts[:20]}..."
        mode = "dense" if dense else "monotonic"
        return True, f"db order==http ({len(http_ids)} entries), sort {mode}, no dups"

    # -- scenarios ---------------------------------------------------------

    def s_contract(self) -> None:
        api = self.api
        # Health is a plain-text endpoint but must answer on the real server.
        h = api.post("/health", {})
        health_ok = h.get("_http") == 200 or "Welcome" in msg(h) or h.get("code") in (None, CODE_OK)
        # Authenticated canonical space from seed.
        body = api.post("/space/getMySpace", {}, TOK_VIEWER)
        briefs = data(body).get("page_briefs", []) if ok(body) else []
        ids = [b.get("page_id") for b in briefs]
        canonical_ok = ok(body) and len(ids) == self.args.entries
        no_placeholder = all(not b.get("is_not_found") for b in briefs)
        perm_ok = bool(briefs) and briefs[0].get("page_conf", {}).get("read_only") is True
        db_ok = True
        db_detail = "db audit skipped"
        if self.db:
            db_ids = self.db.ordered_pids(UID_VIEWER)
            db_ok = db_ids == ids and len(db_ids) == self.args.entries
            db_detail = f"db_order_n={len(db_ids)} matches_http={db_ids == ids}"
        # Unauthenticated and bogus-token calls must be rejected, not return data.
        no_token = api.post("/space/getMySpace", {})
        bad_token = api.post("/space/getMySpace", {}, "definitely-not-a-token")
        login_rejected = (code(no_token) == CODE_NEED_LOGIN and code(bad_token) == CODE_NEED_LOGIN)
        # Stock pytest token maps to seeded uid 1 and works.
        stock = api.post("/space/getMySpace", {}, TOK_STOCK)
        stock_ok = ok(stock)
        passed = health_ok and canonical_ok and no_placeholder and perm_ok and db_ok and login_rejected and stock_ok
        self.record("01_http_contract", passed,
                   f"health={health_ok} canonical_n={len(ids)}/{self.args.entries} "
                   f"no_placeholder={no_placeholder} readonly_perm={perm_ok} db_match={db_ok} "
                   f"login_codes={code(no_token)},{code(bad_token)} stock_token={stock_ok} "
                   f"({db_detail})",
                   {"entries": len(ids)})

    def s_duplicate_join(self) -> None:
        api = self.api
        if self.db is None:
            self.record("02_duplicate_join", False, "needs mysql container")
            return
        fresh = [p for p in self.db.pool_pids("Fresh Add ", 1)
                 if p not in set(space_ids(api, TOK_VIEWER))]
        if not fresh:
            self.record("02_duplicate_join", False, "no fresh Fresh-Add link")
            return
        target = fresh[0]
        before = space_ids(api, TOK_VIEWER)
        calls = [lambda: api.post("/space/addSharedPage", {"page_id": target}, TOK_VIEWER)
                 for _ in range(24)]
        results = concurrent(calls, workers=24)
        after = space_ids(api, TOK_VIEWER)
        all_ok = all(ok(b) for b in results)
        already = sum(1 for b in results if data(b).get("already_added"))
        winner = sum(1 for b in results if ok(b) and not data(b).get("already_added"))
        http_count = after.count(target)
        db_count = self.db.mysql(
            f"SELECT COUNT(*) FROM user_page WHERE uid={UID_VIEWER} AND pid={json.dumps(target)};"
        ).strip()
        gained = len(after) - len(before)
        # Sequential retries of the same request must stay idempotent.
        r1 = api.post("/space/addSharedPage", {"page_id": target}, TOK_VIEWER)
        r2 = api.post("/space/addSharedPage", {"page_id": target}, TOK_VIEWER)
        after2 = space_ids(api, TOK_VIEWER)
        passed = (all_ok and http_count == 1 and db_count == "1" and gained == 1
                  and winner == 1 and already == 23 and ok(r1) and ok(r2)
                  and data(r1).get("already_added") and data(r2).get("already_added")
                  and after2.count(target) == 1)
        self.record("02_duplicate_join_concurrent", passed,
                    f"target={target} calls=24 all_ok={all_ok} winners(new)={winner} "
                    f"already={already} http_count={http_count} db_rows={db_count} gained={gained} "
                    f"retry_codes={code(r1)},{code(r2)} retry_already="
                    f"{data(r1).get('already_added')},{data(r2).get('already_added')}",
                    {"target": target, "already": already})

    def s_stale_sort(self) -> None:
        api = self.api
        cur = space_ids(api, TOK_VIEWER)
        base = list(cur)
        fresh_pool = [p for p in (self.db.pool_pids("Fresh Add ") if self.db else [])
                      if p not in set(cur)]
        if not fresh_pool:
            self.record("03_stale_sort_rejected", False, "no fresh link")
            return
        fresh = fresh_pool[0]
        joined = api.post("/space/addSharedPage", {"page_id": fresh}, TOK_VIEWER)
        if not ok(joined):
            self.record("03_stale_sort_rejected", False, f"setup join failed: {joined}")
            return
        expected_after_add = data(joined).get("page_ids") or (base + [fresh])
        stale = api.post("/space/savePageIds", {
            "page_ids": list(reversed(base)),
            "base_page_ids": base,
            "check_base": True,
        }, TOK_VIEWER)
        after = space_ids(api, TOK_VIEWER)
        db_ok, db_detail = (True, "db skipped")
        if self.db:
            db_ok, db_detail = self.db_order_matches_http(UID_VIEWER, after, dense=True)
        conflict = code(stale) == CODE_CONFLICT
        refresh_hint = "refresh" in msg(stale).lower()
        unchanged = after == expected_after_add
        passed = conflict and refresh_hint and fresh in after and unchanged and db_ok
        self.record("03_stale_sort_rejected", passed,
                    f"stale_code={code(stale)} msg={msg(stale)!r} refresh_hint={refresh_hint} "
                    f"fresh_preserved={fresh in after} list_unchanged_by_rejected_sort={unchanged} "
                    f"db_audit={db_detail}",
                    {"stale_code": code(stale)})

    def s_add_vs_checked_sort(self, rounds: int = 6, adds_per_round: int = 12) -> None:
        api = self.api
        if self.db is None:
            self.record("04_add_vs_checked_sort_race", False, "needs mysql")
            return
        pool = self.db.pool_pids("Fresh Add ")
        pool_set = set(pool)
        sort_won = sort_rejected = 0
        last_detail = ""
        all_passed = True
        for rnd in range(rounds):
            cur = space_ids(api, TOK_VIEWER)
            cur_set = set(cur)
            fresh = [p for p in pool if p not in cur_set][:adds_per_round]
            if len(fresh) < adds_per_round:
                all_passed = False
                last_detail = f"round {rnd}: only {len(fresh)} fresh links"
                break
            base = list(cur)
            reversed_base = list(reversed(cur))
            jobs: list[tuple[str, Callable[[], dict]]] = [
                ("sort", lambda: api.post("/space/savePageIds", {
                    "page_ids": reversed_base, "base_page_ids": base, "check_base": True},
                    TOK_VIEWER)),
            ]
            for pid in fresh:
                jobs.append(("add:" + pid, lambda pid=pid: api.post(
                    "/space/addSharedPage", {"page_id": pid}, TOK_VIEWER)))
            results: dict[str, dict] = {}
            with ThreadPoolExecutor(max_workers=len(jobs)) as pool_ex:
                futs = {pool_ex.submit(fn): tag for tag, fn in jobs}
                for fut in as_completed(futs):
                    results[futs[fut]] = fut.result()
            sort_body = results["sort"]
            add_bodies = [results["add:" + p] for p in fresh]
            after = space_ids(api, TOK_VIEWER)
            db_ok, db_detail = self.db_order_matches_http(UID_VIEWER, after, dense=True)
            expected_set = set(cur) | set(fresh)
            set_ok = set(after) == expected_set
            no_dup = len(after) == len(set(after))
            adds_ok = all(ok(b) for b in add_bodies)
            sc = code(sort_body)
            sort_valid = sc in (CODE_OK, CODE_CONFLICT)
            # The final order must be exactly the list returned by the last
            # committed write; every successful write returns its full list.
            returned_lists = []
            if ok(sort_body):
                returned_lists.append(data(sort_body).get("page_ids"))
                sort_won += 1
            else:
                sort_rejected += 1
            for b in add_bodies:
                if ok(b):
                    returned_lists.append(data(b).get("page_ids"))
            last_write_matches = after in [lst for lst in returned_lists if lst]
            round_ok = (sort_valid and adds_ok and set_ok and no_dup and db_ok
                        and last_write_matches and all(p in after for p in fresh))
            all_passed = all_passed and round_ok
            last_detail = (f"round{rnd}: sort_code={sc} adds_ok={sum(ok(b) for b in add_bodies)}/"
                           f"{len(fresh)} final_n={len(after)} set_ok={set_ok} no_dup={no_dup} "
                           f"last_write_list_matches={last_write_matches} db=[{db_detail}]")
            if not round_ok:
                break
        self.record("04_add_vs_checked_sort_race", all_passed,
                    f"{last_detail}; totals sort_committed={sort_won} sort_rejected_409={sort_rejected}",
                    {"rounds": rounds, "sort_won": sort_won, "sort_rejected": sort_rejected})

    def s_legacy_sort_preserves_adds(self, rounds: int = 4, adds_per_round: int = 10) -> None:
        api = self.api
        if self.db is None:
            self.record("05_legacy_sort_preserves_adds", False, "needs mysql")
            return
        pool = self.db.pool_pids("Fresh Add ")
        all_passed = True
        detail = ""
        for rnd in range(rounds):
            cur = space_ids(api, TOK_VIEWER)
            fresh = [p for p in pool if p not in set(cur)][:adds_per_round]
            if len(fresh) < adds_per_round:
                all_passed = False
                detail = f"round {rnd}: insufficient fresh pool"
                break
            jobs = [lambda: api.post("/space/savePageIds", {
                "page_ids": list(reversed(cur))}, TOK_VIEWER)]
            jobs += [lambda pid=p: api.post("/space/addSharedPage", {"page_id": pid}, TOK_VIEWER)
                     for p in fresh]
            bodies = concurrent(jobs, workers=len(jobs))
            sort_body = bodies[0]
            add_bodies = bodies[1:]
            after = space_ids(api, TOK_VIEWER)
            db_ok, db_detail = self.db_order_matches_http(UID_VIEWER, after, dense=True)
            # Legacy reconcile must keep every base id AND every added id.
            preserved = all(p in after for p in cur) and all(p in after for p in fresh)
            no_dup = len(after) == len(set(after))
            round_ok = (ok(sort_body) and all(ok(b) for b in add_bodies)
                        and preserved and no_dup and db_ok)
            all_passed = all_passed and round_ok
            detail = (f"round{rnd}: legacy_sort_code={code(sort_body)} "
                      f"adds={sum(ok(b) for b in add_bodies)}/{len(fresh)} "
                      f"preserved={preserved} no_dup={no_dup} final_n={len(after)} db=[{db_detail}]")
            if not round_ok:
                break
        self.record("05_legacy_sort_preserves_adds", all_passed, detail)

    def s_remove_sort_add_race(self, rounds: int = 3) -> None:
        api = self.api
        if self.db is None:
            self.record("06_remove_sort_add_race", False, "needs mysql")
            return
        pool = self.db.pool_pids("Fresh Add ")
        all_passed = True
        detail = ""
        for rnd in range(rounds):
            cur = space_ids(api, TOK_VIEWER)
            # Remove only original canonical entries (deterministic seed range).
            victims = [p for p in cur if p.startswith("R") and len(p) == 7
                       and all(c in "123456789abcdefghijkmnopqrstuvwxyz" for c in p[1:])][:8]
            fresh = [p for p in pool if p not in set(cur)][:4]
            if len(victims) < 8 or len(fresh) < 4:
                all_passed = False
                detail = f"round{rnd}: victims={len(victims)} fresh={len(fresh)}"
                break
            base = list(cur)
            jobs: list[tuple[str, Callable[[], dict]]] = [
                ("sort", lambda: api.post("/space/savePageIds", {
                    "page_ids": list(reversed(base)), "base_page_ids": base, "check_base": True},
                    TOK_VIEWER)),
            ]
            for v in victims:
                jobs.append(("rm:" + v, lambda v=v: api.post(
                    "/space/removeSharedPage", {"page_id": v}, TOK_VIEWER)))
            for p in fresh:
                jobs.append(("add:" + p, lambda p=p: api.post(
                    "/space/addSharedPage", {"page_id": p}, TOK_VIEWER)))
            results: dict[str, dict] = {}
            with ThreadPoolExecutor(max_workers=len(jobs)) as ex:
                futs = {ex.submit(fn): tag for tag, fn in jobs}
                for fut in as_completed(futs):
                    results[futs[fut]] = fut.result()
            sort_body = results["sort"]
            rm_bodies = [results["rm:" + v] for v in victims]
            add_bodies = [results["add:" + p] for p in fresh]
            after = space_ids(api, TOK_VIEWER)
            db_ok, db_detail = self.db_order_matches_http(UID_VIEWER, after)
            rm_ok = all(ok(b) for b in rm_bodies)  # remove is idempotent/success even at 0 rows
            adds_ok = all(ok(b) for b in add_bodies)
            sc = code(sort_body)
            sort_valid = sc in (CODE_OK, CODE_CONFLICT)
            fresh_preserved = all(p in after for p in fresh)
            no_dup = len(after) == len(set(after))
            returned = []
            if ok(sort_body):
                returned.append(data(sort_body).get("page_ids"))
            returned += [data(b).get("page_ids") for b in rm_bodies + add_bodies if ok(b)]
            last_matches = after in [lst for lst in returned if lst]
            # All remove calls acquire the same per-user row lock and physically
            # delete their victim after any sort rebuild, so every victim must
            # be gone in the final state regardless of lock ordering.
            victims_gone = all(v not in after for v in victims)
            round_ok = (rm_ok and adds_ok and sort_valid and fresh_preserved and no_dup
                        and db_ok and last_matches and victims_gone)
            all_passed = all_passed and round_ok
            detail = (f"round{rnd}: sort={sc} removes_ok={sum(ok(b) for b in rm_bodies)}/"
                      f"{len(victims)} adds_ok={sum(ok(b) for b in add_bodies)}/4 "
                      f"victims_gone={victims_gone} fresh_kept={fresh_preserved} no_dup={no_dup} "
                      f"last_write_match={last_matches} db=[{db_detail}]")
            if not round_ok:
                break
        self.record("06_remove_sort_add_race", all_passed, detail)

    def s_revoke_sequence(self) -> None:
        """Revocation rejects NEW joins; existing entry becomes a placeholder;
        the joined user can still remove their own entry."""
        api = self.api
        if self.db is None:
            self.record("07_revoke_sequence", False, "needs mysql")
            return
        o_pid, e_pid = self.db.edit_fixture(0)
        # Clean chain viewer first.
        for pid in space_ids(api, TOK_CHAIN):
            api.post("/space/removeSharedPage", {"page_id": pid}, TOK_CHAIN)

        join = api.post("/space/addSharedPage", {"page_id": e_pid}, TOK_CHAIN)
        if not ok(join):
            self.record("07_revoke_sequence", False, f"initial join failed: {join}")
            return
        briefs = space_briefs(api, TOK_CHAIN)
        brief = next((b for b in briefs if b.get("page_id") == e_pid), None)
        joined_perm = bool(brief and not brief.get("is_not_found")
                           and brief.get("page_conf", {}).get("can_edit") is True)

        revoke = api.post("/space/removePageLink",
                          {"page_id": o_pid, "page_type": "edit"}, TOK_OWNER)
        revoke_ok = ok(revoke)

        briefs2 = space_briefs(api, TOK_CHAIN)
        brief2 = next((b for b in briefs2 if b.get("page_id") == e_pid), None)
        placeholder = bool(brief2 and brief2.get("is_not_found") is True
                           and not brief2.get("page_conf", {}).get("can_edit"))

        rejoin = api.post("/space/addSharedPage", {"page_id": e_pid}, TOK_CHAIN)
        rejoin_code = code(rejoin)
        rejoin_rejected = rejoin_code == CODE_NOT_FOUND

        # Guest/authenticated page read of a revoked edit link is 404 too.
        get_page = api.post("/space/getPage", {"page_id": e_pid}, TOK_CHAIN)
        getpage_code = code(get_page)

        removed = api.post("/space/removeSharedPage", {"page_id": e_pid}, TOK_CHAIN)
        after = space_ids(api, TOK_CHAIN)
        db_ids = self.db.ordered_pids(UID_CHAIN)
        cleanup_ok = ok(removed) and after == [] and db_ids == []

        # End-to-end readonly revoke via HTTP-created page+link (no SQL fixture).
        created = api.post("/space/createPage",
                           {"title": "A2 Revoke E2E", "brief": "", "collections": []}, TOK_OWNER)
        ro_link = api.post("/space/addPageLink",
                           {"page_id": data(created).get("page_id"), "page_type": "readonly"},
                           TOK_OWNER)
        ro_pid = data(ro_link).get("new_page_id")
        ro_join = api.post("/space/addSharedPage", {"page_id": ro_pid}, TOK_CHAIN)
        ro_revoke = api.post("/space/removePageLink",
                             {"page_id": data(created).get("page_id"), "page_type": "readonly"},
                             TOK_OWNER)
        ro_rejoin = api.post("/space/addSharedPage", {"page_id": ro_pid}, TOK_CHAIN)
        ro_remove = api.post("/space/removeSharedPage", {"page_id": ro_pid}, TOK_CHAIN)
        ro_after = space_ids(api, TOK_CHAIN)
        ro_ok = (ok(created) and ok(ro_link) and ok(ro_join) and ok(ro_revoke)
                 and code(ro_rejoin) == CODE_NOT_FOUND and ok(ro_remove) and ro_after == [])

        passed = (revoke_ok and joined_perm and placeholder and rejoin_rejected
                  and getpage_code == CODE_NOT_FOUND and cleanup_ok and ro_ok)
        self.record("07_revoke_then_join_rejected_and_removable", passed,
                    f"fixture E={e_pid} O={o_pid}: join_perm={joined_perm} revoke={code(revoke)} "
                    f"placeholder={placeholder} rejoin_code={rejoin_code} getPage_code={getpage_code} "
                    f"remove_cleanup={cleanup_ok}; readonly_e2e={ro_ok} "
                    f"(ro_rejoin={code(ro_rejoin)})",
                    {"rejoin_code": rejoin_code, "getpage_code": getpage_code})

    def s_revoke_join_race(self, rounds: int = 10) -> None:
        api = self.api
        if self.db is None:
            self.record("08_revoke_join_race", False, "needs mysql")
            return
        outcome_join_ok = outcome_join_404 = 0
        all_passed = True
        detail = []
        for k in range(1, rounds + 1):  # fixture 0 consumed by scenario 07
            try:
                o_pid, e_pid = self.db.edit_fixture(k)
            except Exception as exc:
                all_passed = False
                detail.append(f"k{k}:fixture {exc}")
                break
            # Clean any leftover membership for this E.
            api.post("/space/removeSharedPage", {"page_id": e_pid}, TOK_CHAIN)
            revoke_call = lambda: api.post(
                "/space/removePageLink", {"page_id": o_pid, "page_type": "edit"}, TOK_OWNER)
            join_call = lambda: api.post(
                "/space/addSharedPage", {"page_id": e_pid}, TOK_CHAIN)
            bodies = concurrent([revoke_call, join_call], workers=2)
            revoke_body, join_body = bodies[0], bodies[1]
            # After both returned, revocation is committed: a later join must 404.
            probe = api.post("/space/addSharedPage", {"page_id": e_pid}, TOK_CHAIN)
            removed = api.post("/space/removeSharedPage", {"page_id": e_pid}, TOK_CHAIN)
            after = space_ids(api, TOK_CHAIN)
            join_code = code(join_body)
            if ok(join_body):
                outcome_join_ok += 1
            elif join_code == CODE_NOT_FOUND:
                outcome_join_404 += 1
            round_ok = (ok(revoke_body)
                        and join_code in (CODE_OK, CODE_NOT_FOUND)
                        and code(probe) == CODE_NOT_FOUND
                        and ok(removed) and e_pid not in after)
            if not round_ok:
                all_passed = False
                detail.append(f"k{k}: revoke={code(revoke_body)} race_join={join_code} "
                              f"probe={code(probe)} remove={code(removed)} present={e_pid in after}")
                break
        db_ids = self.db.ordered_pids(UID_CHAIN)
        db_clean = db_ids == []
        passed = all_passed and db_clean
        self.record("08_revoke_vs_join_race", passed,
                    f"rounds={rounds} race_join_committed={outcome_join_ok} "
                    f"race_join_rejected={outcome_join_404} post_revoke_probe_all_404=true "
                    f"chain_db_clean={db_clean} {'; '.join(detail)[:400]}",
                    {"rounds": rounds, "join_committed": outcome_join_ok,
                     "join_rejected": outcome_join_404})

    def _latency_batch(self, label: str, jobs: list[Any],
                        concurrency: int) -> tuple[list[float], list[dict], dict[str, int]]:
        normalized: list[tuple[str, Callable[[], dict]]] = []
        for i, job in enumerate(jobs):
            if isinstance(job, tuple):
                normalized.append(job)
            else:
                normalized.append((f"{label}-{i}", job))
        samples: list[float] = []
        bodies: list[dict] = []
        lock = threading.Lock()
        with ThreadPoolExecutor(max_workers=concurrency) as ex:
            futs = {ex.submit(fn): tag for tag, fn in normalized}
            for fut in as_completed(futs):
                b = fut.result()
                with lock:
                    samples.append(float(b.get("_ms", 0.0)))
                    bodies.append(b)
        codes: dict[str, int] = {}
        for b in bodies:
            codes[str(code(b))] = codes.get(str(code(b)), 0) + 1
        return samples, bodies, codes

    def s_latency_mixed(self) -> None:
        api = self.api
        if self.db is None:
            self.record("09_latency_50x200_mixed", False, "needs mysql")
            return
        # Rebuild the exact canonical 200-entry space so the budget is measured
        # on the stated topology (single user, 200 entries).
        reseed(self.args)
        cur = space_ids(api, TOK_VIEWER)
        if len(cur) != self.args.entries:
            self.record("09_latency_50x200_mixed", False, f"reset space n={len(cur)}")
            return
        pool = self.db.pool_pids("Latency Add ")
        all_samples: list[float] = []
        ok_samples: list[float] = []
        all_codes: dict[str, int] = {}
        transport_errors = 0
        server_5xx = 0
        rounds = self.args.rounds
        concurrency = self.args.concurrency

        def build_jobs(round_idx: int, seed: int) -> list[tuple[str, Callable[[], dict]]]:
            """One 50-request mixed burst: ~45% add / ~35% checked sort / ~20% remove."""
            r = random.Random(seed)
            # Disjoint fresh-add slice per burst so adds stay distinct.
            add_slice = pool[round_idx * 22:(round_idx * 22) + 22]
            jobs: list[tuple[str, Callable[[], dict]]] = []
            add_i = 0
            for _ in range(concurrency):
                kind = r.random()
                if kind < 0.45:  # add
                    if add_i < len(add_slice):
                        pid = add_slice[add_i]
                        add_i += 1
                        jobs.append(("add", lambda pid=pid: api.post(
                            "/space/addSharedPage", {"page_id": pid}, TOK_VIEWER)))
                    else:
                        jobs.append(("read", lambda: api.post(
                            "/space/getMySpace", {}, TOK_VIEWER)))
                elif kind < 0.80:  # checked sort on the round-start snapshot
                    jobs.append(("sort", lambda cur=cur: api.post("/space/savePageIds", {
                        "page_ids": list(cur), "base_page_ids": list(cur), "check_base": True},
                        TOK_VIEWER)))
                else:  # remove a canonical entry
                    victim = cur[r.randrange(len(cur))]
                    jobs.append(("remove", lambda victim=victim: api.post(
                        "/space/removeSharedPage", {"page_id": victim}, TOK_VIEWER)))
            return jobs

        # One unmeasured warmup burst: establishes keep-alive connections and
        # warms buffer/connection pools so the reported percentiles are
        # steady-state rather than first-contact setup.
        warm_jobs = build_jobs(0, 999)
        self._latency_batch("warmup", warm_jobs, concurrency)

        for rnd in range(rounds):
            jobs = build_jobs(rnd + 1, 20261210 + rnd)
            samples, bodies, codes = self._latency_batch("mixed", jobs, concurrency)
            all_samples.extend(samples)
            for b, ms in zip(bodies, samples):
                if ok(b):
                    ok_samples.append(ms)
                if b.get("_transport"):
                    transport_errors += 1
                if code(b) >= CODE_INTERNAL:
                    server_5xx += 1
            for c, n in codes.items():
                all_codes[c] = all_codes.get(c, 0) + n
        p95_all = percentile(all_samples, 95)
        p99_all = percentile(all_samples, 99)
        max_all = max(all_samples) if all_samples else 0
        p95_ok = percentile(ok_samples, 95)
        p99_ok = percentile(ok_samples, 99)
        max_ok = max(ok_samples) if ok_samples else 0
        no_slow = max_all <= MAX_LIMIT_MS
        budget_ok = p95_ok <= P95_LIMIT_MS and p99_ok <= P99_LIMIT_MS
        stable = transport_errors == 0 and server_5xx == 0 and no_slow
        passed = budget_ok and stable
        metrics = {
            "n": len(all_samples), "n_success": len(ok_samples),
            "p50_all_ms": round(percentile(all_samples, 50), 2),
            "p95_all_ms": round(p95_all, 2), "p99_all_ms": round(p99_all, 2),
            "max_all_ms": round(max_all, 2),
            "p95_success_ms": round(p95_ok, 2), "p99_success_ms": round(p99_ok, 2),
            "max_success_ms": round(max_ok, 2),
            "codes": all_codes, "transport_errors": transport_errors, "server_5xx": server_5xx,
            "concurrency": concurrency, "rounds": rounds, "entries": len(cur),
        }
        self.record("09_latency_50x200_mixed", passed,
                    f"n={metrics['n']} success={metrics['n_success']} "
                    f"SUCCESS p95={p95_ok:.1f}ms(<=200) p99={p99_ok:.1f}ms(<=500) "
                    f"max={max_ok:.1f}ms; ALL p95={p95_all:.1f} p99={p99_all:.1f} "
                    f"max={max_all:.1f}ms(<=5000); codes={all_codes} "
                    f"transport={transport_errors} 5xx={server_5xx}",
                    metrics, samples=all_samples)

    def s_sort_rebuild_contended(self) -> None:
        """50 concurrent full-list saves on the same 200 order. Every request
        must succeed (the identical base stays valid because each rebuild
        preserves the order), the DB must stay dense/consistent, and no request
        may exceed the 5s stability ceiling.

        This is an extreme all-heavy-rebuild burst (50 x 200-row delete+insert
        serialized on the per-user row lock), NOT the task's mandated mixed
        add/sort/remove workload; the 200ms/500ms budget is gated in scenario 09.
        Here latency is recorded as a diagnostic and only the 5s ceiling gates."""
        api = self.api
        cur = space_ids(api, TOK_VIEWER)
        if len(cur) != self.args.entries:
            reseed(self.args)
            cur = space_ids(api, TOK_VIEWER)
        jobs = [lambda cur=cur: api.post("/space/savePageIds", {
            "page_ids": list(cur), "base_page_ids": list(cur), "check_base": True},
            TOK_VIEWER) for _ in range(self.args.concurrency)]
        samples, bodies, codes = self._latency_batch("sort", jobs, self.args.concurrency)
        ok_samples = [ms for b, ms in zip(bodies, samples) if ok(b)]
        bad = [code(b) for b in bodies if not ok(b)]
        p50 = percentile(ok_samples, 50)
        p95 = percentile(ok_samples, 95)
        p99 = percentile(ok_samples, 99)
        mx = max(samples) if samples else 0
        db_ok, db_detail = self.db_order_matches_http(
            UID_VIEWER, space_ids(api, TOK_VIEWER), dense=True)
        stable = mx <= MAX_LIMIT_MS
        passed = (not bad and len(ok_samples) == self.args.concurrency and stable and db_ok)
        self.record("10_sort_rebuild_50_concurrent_200", passed,
                    f"all_ok={not bad} bad_codes={sorted(set(bad))} n_ok={len(ok_samples)}/"
                    f"{self.args.concurrency} p50={p50:.1f} p95={p95:.1f} p99={p99:.1f} "
                    f"max={mx:.1f}ms(ceiling {MAX_LIMIT_MS:.0f}ms; budget gated in 09); "
                    f"db=[{db_detail}]",
                    {"p50_ms": round(p50, 2), "p95_ms": round(p95, 2),
                     "p99_ms": round(p99, 2), "max_ms": round(mx, 2),
                     "budget_gated_in": "09_latency_50x200_mixed", "codes": codes},
                    samples=samples)

    def s_read_latency_200(self) -> None:
        """Characterize getMySpace on a 200-entry space (N brief lookups)."""
        api = self.api
        # Reset to canonical so the read topology is exactly 200.
        reseed(self.args)
        cur = space_ids(api, TOK_VIEWER)
        jobs = [lambda: api.post("/space/getMySpace", {}, TOK_VIEWER)
                for _ in range(self.args.concurrency)]
        samples, bodies, codes = self._latency_batch("read", jobs, self.args.concurrency)
        ok_samples = [ms for b, ms in zip(bodies, samples) if ok(b)]
        p95 = percentile(ok_samples, 95)
        p99 = percentile(ok_samples, 99)
        mx = max(samples) if samples else 0
        # Reads must stay well under the 5s stability ceiling and all succeed.
        passed = len(ok_samples) == self.args.concurrency and mx <= MAX_LIMIT_MS
        self.record("11_getmyspace_50_concurrent_200", passed,
                    f"n_ok={len(ok_samples)}/{self.args.concurrency} p50="
                    f"{percentile(ok_samples,50):.1f} p95={p95:.1f} p99={p99:.1f} "
                    f"max={mx:.1f}ms codes={codes} (read endpoint not part of the write budget)",
                    {"p95_ms": round(p95, 2), "p99_ms": round(p99, 2), "max_ms": round(mx, 2)},
                    samples=samples)

    def s_deadlock_audit(self, label: str) -> bool:
        if self.db is None:
            self.record(f"12_deadlock_audit_{label}", True, "db audit skipped")
            return True
        present = self.db.innodb_deadlock_present()
        self.record(f"12_deadlock_audit_{label}", not present,
                    "InnoDB LATEST DETECTED DEADLOCK present" if present
                    else "no InnoDB deadlock reported since MySQL start")
        return not present

    def s_db_outage_recovery(self) -> None:
        api = self.api
        if self.db is None:
            self.record("13_db_outage_propagation_and_recovery", False, "needs mysql")
            return
        # Make sure the server is healthy before the injection.
        pre = api.post("/space/getMySpace", {}, TOK_VIEWER)
        if not ok(pre):
            self.record("13_db_outage_propagation_and_recovery", False,
                        f"pre-check getMySpace failed: {pre}")
            return

        self.db.stop_mysql()
        time.sleep(2)
        try:
            # Every DB-backed call during the outage must return a business
            # error envelope (or a transport failure), NEVER code=1 with
            # placeholder entries (the original swallow bug).
            outage_jobs = [
                ("space_viewer", lambda: api.post("/space/getMySpace", {}, TOK_VIEWER, timeout=20)),
                ("space_chain", lambda: api.post("/space/getMySpace", {}, TOK_CHAIN, timeout=20)),
                ("add", lambda: api.post("/space/addSharedPage",
                                         {"page_id": "R" + "123456abc"}, TOK_VIEWER, timeout=20)),
                ("sort", lambda: api.post("/space/savePageIds",
                                          {"page_ids": ["R11111111"], "check_base": False},
                                          TOK_VIEWER, timeout=20)),
                ("stock", lambda: api.post("/space/getMySpace", {}, TOK_STOCK, timeout=20)),
            ]
            outage_bodies: dict[str, dict] = {}
            with ThreadPoolExecutor(max_workers=len(outage_jobs)) as ex:
                futs = {ex.submit(fn): tag for tag, fn in outage_jobs}
                for fut in as_completed(futs):
                    outage_bodies[futs[fut]] = fut.result()
            health = api.post("/health", {}, timeout=10)
            health_alive = health.get("_http") == 200
            swallowed = False
            slowest = 0.0
            detail_parts = []
            for tag, b in outage_bodies.items():
                slowest = max(slowest, float(b.get("_ms", 0)))
                is_success = ok(b)
                has_placeholder = False
                if is_success:
                    has_placeholder = any(x.get("is_not_found")
                                          for x in data(b).get("page_briefs", []))
                if is_success and has_placeholder:
                    swallowed = True
                detail_parts.append(f"{tag}:code={code(b)} ms={b.get('_ms',0):.0f}"
                                    f"{' TRANSPORT' if b.get('_transport') else ''}")
            outage_propagates = all(not ok(b) for b in outage_bodies.values()) and not swallowed
            outage_ok = outage_propagates and health_alive and slowest < MAX_LIMIT_MS
        finally:
            self.db.start_mysql()

        alive = self.db.wait_mysql_alive(120)
        # Wait for the app's connection pool to recover and serve success.
        recovered = False
        last = {}
        deadline = time.time() + 90
        while time.time() < deadline:
            last = api.post("/space/getMySpace", {}, TOK_VIEWER, timeout=15)
            if ok(last):
                recovered = True
                break
            time.sleep(1.5)

        # Rebuild canonical data (the outage does not lose committed data, but
        # the earlier load scenarios mutated the space; reseed gives a known
        # 200-entry topology for the post-recovery burst).
        reseed(self.args)
        cur = space_ids(api, TOK_VIEWER)
        # Recovery idempotency: join a fresh link twice, exactly one row.
        fresh = self.db.pool_pids("Fresh Add ", 1)[0]
        j1 = api.post("/space/addSharedPage", {"page_id": fresh}, TOK_VIEWER)
        j2 = api.post("/space/addSharedPage", {"page_id": fresh}, TOK_VIEWER)
        after = space_ids(api, TOK_VIEWER)
        db_count = self.db.mysql(
            f"SELECT COUNT(*) FROM user_page WHERE uid={UID_VIEWER} AND pid={json.dumps(fresh)};"
        ).strip()
        # Post-recovery 30-concurrent mixed burst to prove stability.
        burst_jobs = []
        for i in range(30):
            if i % 3 == 0:
                burst_jobs.append(lambda: api.post("/space/getMySpace", {}, TOK_VIEWER))
            elif i % 3 == 1:
                pid = self.db.pool_pids("Latency Add ", 30)[i % 30]
                burst_jobs.append(lambda pid=pid: api.post(
                    "/space/addSharedPage", {"page_id": pid}, TOK_VIEWER))
            else:
                burst_jobs.append(lambda: api.post("/space/savePageIds", {
                    "page_ids": list(cur)}, TOK_VIEWER))
        burst = concurrent(burst_jobs, workers=30)
        burst_ok = all(ok(b) for b in burst)
        db_ok, db_detail = self.db_order_matches_http(
            UID_VIEWER, space_ids(api, TOK_VIEWER), dense=True)
        recovery_ok = (alive and recovered and len(cur) == self.args.entries and ok(j1)
                       and ok(j2) and data(j2).get("already_added") and after.count(fresh) == 1
                       and db_count == "1" and burst_ok and db_ok)
        passed = outage_ok and recovery_ok
        self.record("13_db_outage_propagation_and_recovery", passed,
                    f"outage[{'; '.join(detail_parts)}] swallowed_placeholder={swallowed} "
                    f"health_during_outage={health_alive} slowest_outage_req={slowest:.0f}ms; "
                    f"mysql_alive={alive} api_recovered={recovered} "
                    f"recovery_join j1={code(j1)} j2={code(j2)}/already={data(j2).get('already_added')} "
                    f"fresh_db_rows={db_count} burst30_all_ok={burst_ok} db=[{db_detail}]",
                    {"outage_codes": {t: code(b) for t, b in outage_bodies.items()},
                     "slowest_outage_ms": round(slowest, 1)})

    def s_final_consistency(self) -> None:
        api = self.api
        # Final authoritative audit for the load user and chain user.
        ids = space_ids(api, TOK_VIEWER)
        db_ok_v, detail_v = (True, "skipped")
        if self.db:
            db_ok_v, detail_v = self.db_order_matches_http(UID_VIEWER, ids)
        chain_ids = space_ids(api, TOK_CHAIN)
        db_ok_c, detail_c = (True, "skipped")
        if self.db:
            db_ok_c, detail_c = self.db_order_matches_http(UID_CHAIN, chain_ids)
        no_dup_v = len(ids) == len(set(ids))
        self.record("14_final_consistency_audit", db_ok_v and db_ok_c and no_dup_v,
                    f"viewer_n={len(ids)} no_dup={no_dup_v} viewer_db=[{detail_v}]; "
                    f"chain_n={len(chain_ids)} chain_db=[{detail_c}]")

    def s_retry_idempotent(self) -> None:
        """Retrying the SAME write after success/failure must not duplicate
        entries or corrupt order: repeated joins collapse to one row, repeated
        identical saves converge to one order, repeated removes stay successful
        and leave zero rows."""
        api = self.api
        cur = space_ids(api, TOK_VIEWER)
        pool = self.db.pool_pids("Latency Add ")
        target = next((p for p in pool if p not in set(cur)), None)
        if not target:
            self.record("15_retry_idempotent", False, "no unused Latency link")
            return

        j0 = api.post("/space/addSharedPage", {"page_id": target}, TOK_VIEWER)
        add_repeats = [api.post("/space/addSharedPage", {"page_id": target}, TOK_VIEWER)
                       for _ in range(5)]
        after_add = space_ids(api, TOK_VIEWER)
        db_add_count = self.db.mysql(
            f"SELECT COUNT(*) FROM user_page WHERE uid={UID_VIEWER} AND pid={json.dumps(target)};"
        ).strip()
        add_ok = (ok(j0) and all(ok(b) for b in add_repeats)
                  and all(data(b).get("already_added") for b in add_repeats)
                  and after_add.count(target) == 1 and db_add_count == "1")

        # Repeated identical full-order saves (legacy reconcile, no base) must
        # each succeed and converge to the same permutation.
        order = list(after_add)
        perm = list(reversed(order))
        save_bodies = [api.post("/space/savePageIds", {"page_ids": list(perm)}, TOK_VIEWER)
                       for _ in range(3)]
        after_save = space_ids(api, TOK_VIEWER)
        db_save_ids = self.db.ordered_pids(UID_VIEWER)
        save_ok = (all(ok(b) for b in save_bodies)
                   and all(data(b).get("page_ids") == perm for b in save_bodies)
                   and after_save == perm and db_save_ids == perm)

        r1 = api.post("/space/removeSharedPage", {"page_id": target}, TOK_VIEWER)
        r2 = api.post("/space/removeSharedPage", {"page_id": target}, TOK_VIEWER)
        after_rm = space_ids(api, TOK_VIEWER)
        db_rm_count = self.db.mysql(
            f"SELECT COUNT(*) FROM user_page WHERE uid={UID_VIEWER} AND pid={json.dumps(target)};"
        ).strip()
        rm_ok = ok(r1) and ok(r2) and target not in after_rm and db_rm_count == "0"
        db_audit, db_detail = self.db_order_matches_http(UID_VIEWER, after_rm)

        passed = add_ok and save_ok and rm_ok and db_audit
        self.record("15_retry_idempotent", passed,
                    f"add_idem={add_ok}(db_rows={db_add_count}, already="
                    f"{sum(1 for b in add_repeats if data(b).get('already_added'))}/5); "
                    f"save_converge={save_ok}(n={len(perm)}); remove_idem={rm_ok}"
                    f"(db_rows={db_rm_count}); db=[{db_detail}]",
                    {"add_db_rows": db_add_count, "save_n": len(perm),
                     "remove_db_rows": db_rm_count})

    # -- run ---------------------------------------------------------------

    def run(self) -> int:
        # Always start from the deterministic 200-entry topology so results are
        # independent of earlier manual runs / previous partial executions.
        if not self.args.no_reseed and self.db is not None:
            print("[setup] reseeding deterministic sample data ...", flush=True)
            reseed(self.args)

        order: list[tuple[str, Callable[[], None]]] = [
            ("01_contract", self.s_contract),
            ("02_duplicate_join", self.s_duplicate_join),
            ("03_stale_sort", self.s_stale_sort),
            ("04_add_vs_sort", self.s_add_vs_checked_sort),
            ("05_legacy_sort", self.s_legacy_sort_preserves_adds),
            ("06_remove_race", self.s_remove_sort_add_race),
            ("07_revoke_sequence", self.s_revoke_sequence),
            ("08_revoke_race", self.s_revoke_join_race),
            ("09_latency_mixed", self.s_latency_mixed),
            ("10_sort_rebuild", self.s_sort_rebuild_contended),
            ("11_read_latency", self.s_read_latency_200),
            ("12_deadlock_before_outage", lambda: self.s_deadlock_audit("before_outage")),
            ("13_outage_recovery", self.s_db_outage_recovery),
            ("12_deadlock_after_recovery", lambda: self.s_deadlock_audit("after_recovery")),
            ("14_final_audit", self.s_final_consistency),
            ("15_retry_idempotent", self.s_retry_idempotent),
        ]
        wanted = {x.strip() for x in self.args.only.split(",") if x.strip()}
        for name, fn in order:
            short = name.split("_", 1)[1] if "_" in name else name
            if wanted and not any(w in name or w in short for w in wanted):
                continue
            try:
                fn()
            except Exception as exc:  # harness bug/environment failure must be visible
                import traceback
                self.record(name, False, f"harness exception: {exc!r}\n{traceback.format_exc()[-800:]}")
        return self.write_reports()

    def write_reports(self) -> int:
        report_dir = Path(self.args.report_dir)
        report_dir.mkdir(parents=True, exist_ok=True)
        passed_n = sum(1 for r in self.results if r.passed)
        total = len(self.results)
        ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        stack_desc = (f"mysql={self.args.mysql_host}:{self.args.mysql_port}"
                      f"({self.args.mysql_control}) "
                      f"redis={self.args.redis_host}:{self.args.redis_port}")
        report = {
            "generated_at_utc": ts,
            "base_url": self.args.base_url,
            "stack": stack_desc,
            "mysql_container": self.args.mysql_container,
            "redis_container": self.args.redis_container,
            "params": {"entries": self.args.entries, "concurrency": self.args.concurrency,
                       "rounds": self.args.rounds},
            "budget_limits_ms": {"p95_success": P95_LIMIT_MS, "p99_success": P99_LIMIT_MS,
                                 "max_any": MAX_LIMIT_MS},
            "passed": passed_n, "total": total,
            "all_passed": passed_n == total,
            "scenarios": [
                {"name": r.name, "passed": r.passed, "detail": r.detail, "metrics": r.metrics}
                for r in self.results
            ],
        }
        json_path = report_dir / f"acceptance-report-{ts}.json"
        json_path.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
        latest_json = report_dir / "acceptance-report-latest.json"
        latest_json.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")

        md = [f"# Shared-page acceptance report ({ts} UTC)", "",
              f"- Base URL: `{self.args.base_url}`",
              f"- Stack: {stack_desc}",
              f"- Topology: entries={self.args.entries} concurrency={self.args.concurrency} rounds={self.args.rounds}",
              f"- Result: **{passed_n}/{total} scenarios passed**", "",
              "| Scenario | Result | Detail |", "| --- | --- | --- |"]
        for r in self.results:
            detail = r.detail.replace("|", "\\|").replace("\n", " ")
            md.append(f"| `{r.name}` | {'✅ PASS' if r.passed else '❌ FAIL'} | {detail} |")
        md.append("")
        (report_dir / "acceptance-summary.md").write_text("\n".join(md), encoding="utf-8")
        print(f"\n=== {passed_n}/{total} scenarios passed ===")
        print(f"JSON report: {latest_json}")
        print(f"Markdown:    {report_dir / 'acceptance-summary.md'}")
        return 0 if passed_n == total else 1


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------
def main() -> int:
    p = argparse.ArgumentParser(description=__doc__,
                                formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--base-url", default=os.environ.get("FURL_BASE_URL", "http://127.0.0.1:18090"))
    # Direct MySQL/Redis connection (native stack or published compose ports).
    p.add_argument("--mysql-host", default=os.environ.get("FURL_MYSQL_HOST", "127.0.0.1"))
    p.add_argument("--mysql-port", type=int, default=int(os.environ.get("FURL_MYSQL_PORT", "13316")))
    p.add_argument("--mysql-user", default=os.environ.get("FURL_MYSQL_USER", "root"))
    p.add_argument("--mysql-password", default=os.environ.get("FURL_MYSQL_PASSWORD", "pwdTest"))
    p.add_argument("--mysql-db", default=os.environ.get("FURL_MYSQL_DB", "forget_url"))
    p.add_argument("--redis-host", default=os.environ.get("FURL_REDIS_HOST", "127.0.0.1"))
    p.add_argument("--redis-port", type=int, default=int(os.environ.get("FURL_REDIS_PORT", "16380")))
    # Outage injection backend: native (mysqladmin + detached mysqld) | docker | none.
    p.add_argument("--mysql-control", default=os.environ.get("FURL_MYSQL_CONTROL", "native"),
                   choices=["native", "docker", "none"])
    p.add_argument("--mysql-container", default=os.environ.get("FURL_MYSQL_CONTAINER", "furl2-mysql"))
    p.add_argument("--redis-container", default=os.environ.get("FURL_REDIS_CONTAINER", "furl2-redis"))
    p.add_argument("--mysql-admin-bin", default=os.environ.get("FURL_MYSQLADMIN_BIN", "mysqladmin"))
    p.add_argument("--mysqld-bin", default=os.environ.get("FURL_MYSQLD_BIN", ""))
    p.add_argument("--mysql-basedir", default=os.environ.get("FURL_MYSQL_BASEDIR", ""))
    p.add_argument("--mysql-datadir", default=os.environ.get("FURL_MYSQL_DATADIR", ""))
    p.add_argument("--entries", type=int, default=200)
    p.add_argument("--concurrency", type=int, default=50)
    p.add_argument("--rounds", type=int, default=3)
    p.add_argument("--report-dir", default=str(VERIFY_DIR / "reports"))
    p.add_argument("--only", default="", help="comma-separated scenario names/substrings")
    p.add_argument("--no-reseed", action="store_true",
                   help="do not reset deterministic seed data before running")
    args = p.parse_args()
    suite = Suite(args)
    return suite.run()


if __name__ == "__main__":
    sys.exit(main())
