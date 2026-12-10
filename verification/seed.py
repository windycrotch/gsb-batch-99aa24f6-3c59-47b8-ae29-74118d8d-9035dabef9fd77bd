#!/usr/bin/env python3
"""Deterministic local sample data for the shared-page acceptance suite.

Native (non-Docker) backend seeder used by verification/acceptance.py and
verification/run_native.sh. It talks directly to a local MySQL 8 and Redis
(the same schema/contract as app/dal/gensql/*.sql):

* users 1 (``X-Token: test``, compatible with tests/test_space_api.py),
  101 owner (``tokA2Owner``), 202 load viewer (``tokA2Viewer``) and
  303 chain viewer (``tokA2Chain``);
* a canonical 200-entry space for uid 202 holding READONLY share ids
  ``R<token(i)>`` with contiguous sort 0..199;
* an unjoined Fresh-add pool (160 links), a Latency-add pool (200) and
  12 edit-share revoke fixtures.

All ids satisfy conf.ValidPageID (type prefix + Base58 subset, <= 13 chars).
The script is idempotent: the canonical membership of uid 202 is rebuilt on
every run.

Usage:
    python verification/seed.py \
        --mysql-host 127.0.0.1 --mysql-port 13316 \
        --mysql-user root --mysql-password pwdTest --mysql-db forget_url \
        --redis-host 127.0.0.1 --redis-port 16380
"""
from __future__ import annotations

import argparse
import sys

import pymysql
import redis

# Case-fold-SAFE id alphabet. The sample database uses utf8mb4_general_ci
# (the same collation init-db.sh creates), so unique keys on pid are
# case-insensitive. We encode indices with digits + lowercase letters only
# (no uppercase, no '0'/'l'), a subset of conf.ValidPageID's Base58 alphabet
# that stays unique under ci.
SEED_ALPHABET = "123456789abcdefghijkmnopqrstuvwxyz"  # 34 chars, no 0/l
SEED_RADIX = len(SEED_ALPHABET)

TOKENS = {
    "test": 1,
    "tokA2Owner": 101,
    "tokA2Viewer": 202,
    "tokA2Chain": 303,
}


def seed_token(n: int, width: int = 6) -> str:
    """Encode a non-negative int as fixed-width lowercase/digit token."""
    if n < 0:
        raise ValueError(n)
    digits = []
    while n > 0:
        n, rem = divmod(n, SEED_RADIX)
        digits.append(SEED_ALPHABET[rem])
    token = "".join(reversed(digits)) if digits else SEED_ALPHABET[0]
    if len(token) > width:
        raise ValueError(f"token for {n} exceeds width {width}")
    return token.rjust(width, SEED_ALPHABET[0])


def q(s: str) -> str:
    """SQL quote a string literal."""
    return "'" + s.replace("\\", "\\\\").replace("'", "''") + "'"


def build_sql() -> str:
    stmts: list[str] = []

    # ---- users -----------------------------------------------------------
    users = [
        (1, "Seed Test User", "test", "test@example.com", "local", "seed-test"),
        (101, "Owner A2", "ownerA2", "owner-a2@example.com", "local", "seed-owner-a2"),
        (202, "Load Viewer A2", "viewerA2", "viewer-a2@example.com", "local", "seed-viewer-a2"),
        (303, "Chain Viewer A2", "chainA2", "chain-a2@example.com", "local", "seed-chain-a2"),
    ]
    for uid, name, username, email, provider, external in users:
        stmts.append(
            "INSERT INTO `user` "
            "(`id`,`display_name`,`username`,`email`,`avatar`,`status`,`last_login_date`,"
            "`provider`,`external_id`,`is_admin`,`created_at`,`updated_at`) VALUES "
            f"({uid},{q(name)},{q(username)},{q(email)},'','0',NOW(),{q(provider)},"
            f"{q(external)},0,NOW(),NOW()) "
            "ON DUPLICATE KEY UPDATE `display_name`=VALUES(`display_name`),"
            "`username`=VALUES(`username`),`email`=VALUES(`email`),"
            "`updated_at`=NOW();"
        )

    # ---- helper to emit a page + unique_pid rows -------------------------
    def page_sql(idx: int, kind: str, title: str) -> tuple[str, str, str]:
        """Return (sql, owner_pid, share_pid) for a fixture page."""
        tok = seed_token(idx)
        owner_pid = "O" + tok
        if kind == "readonly":
            share_pid = "R" + tok
            ro, ed, ad = q(share_pid), "''", "''"
        elif kind == "edit":
            share_pid = "E" + tok
            ro, ed, ad = "''", q(share_pid), "''"
        else:
            raise ValueError(kind)
        content = '[{"title":"Folder","links":[{"title":"Link %d","url":"https://example.com/%d"}]}]' % (idx, idx)
        sql = (
            "INSERT INTO `page` "
            "(`uid`,`pid`,`readonly_pid`,`edit_pid`,`admin_pid`,`title`,`brief`,`content`,"
            "`version`,`created_at`,`updated_at`) VALUES "
            f"(101,{q(owner_pid)},{ro},{ed},{ad},{q(title)},'',{q(content)},0,NOW(),NOW()) "
            "ON DUPLICATE KEY UPDATE `title`=VALUES(`title`),`content`=VALUES(`content`),"
            "`readonly_pid`=VALUES(`readonly_pid`),`edit_pid`=VALUES(`edit_pid`),"
            "`admin_pid`=VALUES(`admin_pid`),`updated_at`=NOW();"
        )
        for pid in (owner_pid, share_pid):
            sql += (
                "INSERT INTO `unique_pid` (`pid`,`uid`,`created_at`,`updated_at`) VALUES "
                f"({q(pid)},101,NOW(),NOW()) ON DUPLICATE KEY UPDATE `uid`=VALUES(`uid`);"
            )
        return sql, owner_pid, share_pid

    # ---- canonical 200-entry space (viewer 202 holds the R shares) -------
    canonical_r: list[str] = []
    for i in range(200):
        sql, _owner, r_pid = page_sql(i, "readonly", f"Load Page {i:03d}")
        stmts.append(sql)
        canonical_r.append(r_pid)

    # Rebuild the viewer's membership physically so repeated seeding gives the
    # exact canonical order with contiguous sort values.
    stmts.append("DELETE FROM `user_page` WHERE `uid` = 202;")
    for i, r_pid in enumerate(canonical_r):
        stmts.append(
            "INSERT INTO `user_page` (`uid`,`pid`,`sort`,`deleted_at`,`created_at`,`updated_at`) "
            f"VALUES (202,{q(r_pid)},{i},NULL,NOW(),NOW()) "
            "ON DUPLICATE KEY UPDATE `sort`=VALUES(`sort`),`deleted_at`=NULL;"
        )

    # ---- unjoined fresh-add pool (race scenarios) ------------------------
    for i in range(1000, 1160):
        sql, _, _ = page_sql(i, "readonly", f"Fresh Add {i}")
        stmts.append(sql)

    # ---- latency add pool (50-concurrent mixed load) ---------------------
    for i in range(2000, 2200):
        sql, _, _ = page_sql(i, "readonly", f"Latency Add {i}")
        stmts.append(sql)

    # ---- edit-share fixtures for revoke / race scenarios -------------------
    for k in range(12):
        idx = 3000 + k
        sql, _owner, _e = page_sql(idx, "edit", f"Revoke Fixture {k}")
        stmts.append(sql)

    # Chain viewer starts empty on every seed.
    stmts.append("DELETE FROM `user_page` WHERE `uid` = 303;")

    return "\n".join(stmts) + "\n"


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__,
                                formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--mysql-host", default="127.0.0.1")
    p.add_argument("--mysql-port", type=int, default=13316)
    p.add_argument("--mysql-user", default="root")
    p.add_argument("--mysql-password", default="pwdTest")
    p.add_argument("--mysql-db", default="forget_url")
    p.add_argument("--redis-host", default="127.0.0.1")
    p.add_argument("--redis-port", type=int, default=16380)
    p.add_argument("--redis-password", default="")
    args = p.parse_args()

    conn = pymysql.connect(host=args.mysql_host, port=args.mysql_port,
                           user=args.mysql_user, password=args.mysql_password,
                           database=args.mysql_db, charset="utf8mb4",
                           autocommit=True, client_flag=pymysql.constants.CLIENT.MULTI_STATEMENTS)
    sql = build_sql()
    with conn.cursor() as cur:
        # pymysql with MULTI_STATEMENTS: execute the whole batch, then drain.
        cur.execute(sql)
        while cur.nextset():
            pass
        cur.execute("SELECT COUNT(*), MIN(`sort`), MAX(`sort`) FROM `user_page` WHERE `uid`=202")
        count, min_sort, max_sort = cur.fetchone()
    conn.close()
    print(f"[seed] applied {sql.count(';')} statements to "
          f"{args.mysql_host}:{args.mysql_port}/{args.mysql_db}")
    print(f"[seed] viewer 202 user_page count/min_sort/max_sort = {count}/{min_sort}/{max_sort}")

    # protocol=2: the local Windows Redis build is 5.x (no HELLO/RESP3), while
    # redis-py 8 defaults to RESP3 and would send HELLO 3.
    rc = redis.Redis(host=args.redis_host, port=args.redis_port,
                     password=args.redis_password or None,
                     decode_responses=True, protocol=2)
    rc.ping()
    for token, uid in TOKENS.items():
        rc.set(f"auth:tk:{token}", str(uid))
    print(f"[seed] set redis tokens: {', '.join(f'{t}->uid{u}' for t, u in TOKENS.items())}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
