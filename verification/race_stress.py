#!/usr/bin/env python3
"""Focused revoke-vs-join race stress for the shared-page chain.

Creates fresh owner pages with EDIT share links through the real HTTP API,
then races the owner's revocation against the viewer's join for every link
(optionally all pairs simultaneously). After the run it reads
``SHOW ENGINE INNODB STATUS`` over a direct MySQL connection and fails if
InnoDB recorded a deadlock or any request returned an unexpected code.

This targets the lock-ordering hazard between:
  * the join's share-id lookup that now resolves via the secondary link column
    without a lock and then locks the owner record through the unique pid
    (clustered/owner lock first), and
  * the revocation's ``UPDATE page SET edit_pid='' WHERE pid=?``
    (owner/clustered lock first, secondary-index lock second).

Works against the native stack (verification/run_native.sh) and the
docker-compose stack (published 13316 port).

Usage:
    python verification/race_stress.py --base-url http://127.0.0.1:18090 \
        --mysql-host 127.0.0.1 --mysql-port 13316 --rounds 40 [--mega]
Exit 0 iff no deadlock and every post-revocation probe is 404.
"""
from __future__ import annotations

import argparse
import json
import sys
import threading
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path

import pymysql

OWNER_TOKEN = "tokA2Owner"
VIEWER_TOKEN = "tokA2Chain"
VERIFY_DIR = Path(__file__).resolve().parent


def post(base: str, path: str, payload: dict, token: str = "", timeout: float = 20.0) -> dict:
    req = urllib.request.Request(
        base.rstrip("/") + path,
        data=json.dumps(payload).encode(),
        headers={"Content-Type": "application/json", **({"X-Token": token} if token else {})},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return json.loads(r.read().decode("utf-8", "replace"))
    except Exception as exc:  # transport
        return {"code": -1, "msg": repr(exc)}


def code(b: dict) -> int:
    try:
        return int(b.get("code") or 0)
    except Exception:
        return -999


class MySQLAudit:
    def __init__(self, args: argparse.Namespace):
        self.args = args
        self._conn = None

    def conn(self):
        if self._conn is None:
            self._conn = pymysql.connect(
                host=self.args.mysql_host, port=self.args.mysql_port,
                user=self.args.mysql_user, password=self.args.mysql_password,
                database=self.args.mysql_db, charset="utf8mb4",
                autocommit=True, connect_timeout=10,
            )
        else:
            self._conn.ping(reconnect=True)
        return self._conn

    def innodb_status(self) -> str:
        with self.conn().cursor() as cur:
            cur.execute("SHOW ENGINE INNODB STATUS;")
            row = cur.fetchone()
        return (row[1] if row and len(row) > 1 else "") or ""

    def deadlock_report(self) -> str:
        out = self.innodb_status()
        marker = "LATEST DETECTED DEADLOCK"
        idx = out.find(marker)
        if idx < 0:
            return ""
        end = out.find("\n------------=", idx + 10)
        return out[idx:end if end > 0 else idx + 4000]


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--base-url", default="http://127.0.0.1:18090")
    ap.add_argument("--mysql-host", default="127.0.0.1")
    ap.add_argument("--mysql-port", type=int, default=13316)
    ap.add_argument("--mysql-user", default="root")
    ap.add_argument("--mysql-password", default="pwdTest")
    ap.add_argument("--mysql-db", default="forget_url")
    ap.add_argument("--rounds", type=int, default=40)
    ap.add_argument("--mega", action="store_true",
                    help="launch all revoke/join pairs concurrently instead of sequential rounds")
    args = ap.parse_args()
    db = MySQLAudit(args)

    # Build fresh live edit links through the public API (real generator IDs).
    fixtures: list[tuple[str, str]] = []
    for i in range(args.rounds):
        created = post(args.base_url, "/space/createPage",
                       {"title": f"Race Stress {i}", "brief": "", "collections": []}, OWNER_TOKEN)
        if code(created) != 1:
            print(f"createPage {i} failed: {created}", file=sys.stderr)
            return 2
        o_pid = created["data"]["page_id"]
        link = post(args.base_url, "/space/addPageLink",
                    {"page_id": o_pid, "page_type": "edit"}, OWNER_TOKEN)
        if code(link) != 1:
            print(f"addPageLink {i} failed: {link}", file=sys.stderr)
            return 2
        e_pid = link["data"]["new_page_id"]
        fixtures.append((o_pid, e_pid))
    print(f"[race] created {len(fixtures)} fresh owner/edit-link pairs")

    errors: list[str] = []
    join_committed = join_rejected = 0
    lock = threading.Lock()

    def one_race(o_pid: str, e_pid: str) -> None:
        nonlocal join_committed, join_rejected
        # Clean any stale membership for this viewer/link.
        post(args.base_url, "/space/removeSharedPage", {"page_id": e_pid}, VIEWER_TOKEN)
        revoke = lambda: post(args.base_url, "/space/removePageLink",
                              {"page_id": o_pid, "page_type": "edit"}, OWNER_TOKEN)
        join = lambda: post(args.base_url, "/space/addSharedPage",
                            {"page_id": e_pid}, VIEWER_TOKEN)
        with ThreadPoolExecutor(max_workers=2) as ex:
            f_r = ex.submit(revoke)
            f_j = ex.submit(join)
            rb, jb = f_r.result(), f_j.result()
        # Revocation is committed once its call returned; a later join must 404.
        probe = post(args.base_url, "/space/addSharedPage", {"page_id": e_pid}, VIEWER_TOKEN)
        rm = post(args.base_url, "/space/removeSharedPage", {"page_id": e_pid}, VIEWER_TOKEN)
        with lock:
            if code(rb) != 1:
                errors.append(f"revoke {e_pid}: code={code(rb)} msg={str(rb.get('msg'))[:200]}")
            if code(jb) == 1:
                join_committed += 1
            elif code(jb) == 404:
                join_rejected += 1
            else:
                errors.append(f"race join {e_pid}: code={code(jb)} msg={str(jb.get('msg'))[:200]}")
            if code(probe) != 404:
                errors.append(f"post-revoke probe {e_pid}: code={code(probe)} msg={str(probe.get('msg'))[:200]}")
            if code(rm) != 1:
                errors.append(f"cleanup remove {e_pid}: code={code(rm)}")

    start = time.time()
    if args.mega:
        with ThreadPoolExecutor(max_workers=min(40, len(fixtures))) as ex:
            futs = [ex.submit(one_race, o, e) for o, e in fixtures]
            for f in as_completed(futs):
                f.result()
    else:
        for o, e in fixtures:
            one_race(o, e)
    elapsed = time.time() - start
    print(f"[race] {args.rounds} races in {elapsed:.1f}s; "
          f"race-join committed={join_committed} rejected-by-revoke={join_rejected}")

    report = db.deadlock_report()
    if report:
        print("\n===== InnoDB DEADLOCK REPORT =====")
        print(report[:6000])
        out = VERIFY_DIR / "reports" / "race-deadlock.txt"
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(report, encoding="utf-8")
        print(f"[race] deadlock report saved to {out}")
    else:
        print("[race] no InnoDB deadlock recorded")

    if errors:
        print(f"\n[race] {len(errors)} ERROR(S):")
        for e in errors[:20]:
            print("  -", e)
        return 1
    if report:
        return 1
    print("[race] PASS: no deadlock, all post-revocation joins rejected")
    return 0


if __name__ == "__main__":
    sys.exit(main())
