#!/usr/bin/env bash
# =============================================================================
# Native (no-Docker) repeatable acceptance for the shared-page chain.
#
# Works on Windows + Git Bash and on Linux/macOS. It expects a local MySQL 8
# and Redis reachable at the endpoints below (start them yourself, or pass
# --ensure-infra to let this script initialize/start a disposable MySQL
# datadir under $FURL_RUNTIME_DIR and a Redis process).
#
# It then: ensures the schema exists, seeds deterministic fixtures + Redis
# tokens, builds the server for the current OS (the Windows build uses
# cmd/listen_windows.go; Linux uses the endless listener), writes a runtime
# conf/local.toml, starts the server, and runs verification/run_acceptance.py
# (16 scenarios: HTTP contract, concurrent duplicate join, stale-sort 409,
# add/sort/remove races, revoke + revoke-vs-join, the 50x200 mixed latency
# budget P95<=200ms/P99<=500ms, 200-row rebuild stress, read fan-out,
# InnoDB deadlock audit, real MySQL outage propagation + recovery, final
# consistency and retry idempotency).
#
# Usage:
#   bash verification/run_native.sh                 # use already-running infra
#   bash verification/run_native.sh --ensure-infra  # start disposable MySQL/Redis
#   bash verification/run_native.sh --only 09       # forward harness filters
#   KEEP_SERVER=1 bash verification/run_native.sh   # leave the server running
#
# Overrides (env):
#   FURL_MYSQL_HOST/PORT/USER/PASSWORD/DB, FURL_REDIS_HOST/PORT,
#   FURL_BASE_URL, FURL_RUNTIME_DIR, FURL_MYSQL_BIN, FURL_MYSQLADMIN_BIN,
#   FURL_MYSQLD_BIN, FURL_MYSQL_BASEDIR, FURL_REDIS_SERVER_BIN, PYTHON, GOPROXY
#
# Exit code is the acceptance harness exit code (0 = all scenarios passed).
# =============================================================================
set -euo pipefail

VERIFY_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$VERIFY_DIR/.." && pwd)"
SQL_DIR="$REPO_ROOT/app/dal/gensql"
RUNTIME_DIR="${FURL_RUNTIME_DIR:-$VERIFY_DIR/runtime-native}"
mkdir -p "$RUNTIME_DIR/conf" "$VERIFY_DIR/reports"

MYSQL_HOST="${FURL_MYSQL_HOST:-127.0.0.1}"
MYSQL_PORT="${FURL_MYSQL_PORT:-13316}"
MYSQL_USER="${FURL_MYSQL_USER:-root}"
MYSQL_PASS="${FURL_MYSQL_PASSWORD:-pwdTest}"
MYSQL_DB="${FURL_MYSQL_DB:-forget_url}"
REDIS_HOST="${FURL_REDIS_HOST:-127.0.0.1}"
REDIS_PORT="${FURL_REDIS_PORT:-16380}"
BASE_URL="${FURL_BASE_URL:-http://127.0.0.1:18090}"
SERVER_PORT="${BASE_URL##*:}"
SERVER_HOST="${BASE_URL#http://}"; SERVER_HOST="${SERVER_HOST%%:*}"

PYTHON_BIN="${PYTHON:-python}"
GO_PROXY="${GOPROXY:-https://goproxy.cn,direct}"

# Resolve client/server binaries (PATH first, then common Windows install).
win_mysql_home=""
if [[ -d "/c/Program Files/MySQL/MySQL Server 8.4/bin" ]]; then
  win_mysql_home="/c/Program Files/MySQL/MySQL Server 8.4/bin"
fi
MYSQL_BIN="${FURL_MYSQL_BIN:-$(command -v mysql 2>/dev/null || true)}"
MYSQLADMIN_BIN="${FURL_MYSQLADMIN_BIN:-$(command -v mysqladmin 2>/dev/null || true)}"
MYSQLD_BIN="${FURL_MYSQLD_BIN:-$(command -v mysqld 2>/dev/null || true)}"
REDIS_SERVER_BIN="${FURL_REDIS_SERVER_BIN:-$(command -v redis-server 2>/dev/null || true)}"
[[ -n "$MYSQL_BIN" ]] || MYSQL_BIN="$win_mysql_home/mysql.exe"
[[ -n "$MYSQLADMIN_BIN" ]] || MYSQLADMIN_BIN="$win_mysql_home/mysqladmin.exe"
[[ -n "$MYSQLD_BIN" ]] || MYSQLD_BIN="$win_mysql_home/mysqld.exe"
MYSQL_BASEDIR="${FURL_MYSQL_BASEDIR:-}"
MYSQL_DATADIR="${FURL_MYSQL_DATADIR:-$RUNTIME_DIR/mysql-data}"
MYSQL_LOG="$RUNTIME_DIR/mysqld.log"
REDIS_LOG="$RUNTIME_DIR/redis.log"
SERVER_LOG="$RUNTIME_DIR/server.log"
SERVER_PID="$RUNTIME_DIR/server.pid"

ENSURE_INFRA=0
HARNESS_ARGS=()
for arg in "$@"; do
  if [[ "$arg" == "--ensure-infra" ]]; then ENSURE_INFRA=1; else HARNESS_ARGS+=("$arg"); fi
done

port_open() { # host port
  "$PYTHON_BIN" - "$1" "$2" <<'PY'
import socket, sys
s = socket.socket(); s.settimeout(2)
try:
    s.connect((sys.argv[1], int(sys.argv[2]))); print("open")
except Exception:
    print("closed")
finally:
    s.close()
PY
}

wait_mysql() {
  for _ in $(seq 1 90); do
    if "$MYSQL_BIN" -h "$MYSQL_HOST" -P "$MYSQL_PORT" -u"$MYSQL_USER" -p"$MYSQL_PASS" -e "SELECT 1" >/dev/null 2>&1; then
      return 0
    fi
    sleep 1
  done
  echo "[native] MySQL not ready at $MYSQL_HOST:$MYSQL_PORT" >&2
  return 2
}

start_infra() {
  if [[ "$(port_open "$REDIS_HOST" "$REDIS_PORT")" == "closed" ]]; then
    [[ -n "$REDIS_SERVER_BIN" && -x "$REDIS_SERVER_BIN" || -n "$REDIS_SERVER_BIN" ]] || {
      echo "[native] redis-server not found; set FURL_REDIS_SERVER_BIN or start Redis on $REDIS_PORT" >&2; exit 2; }
    echo "[native] starting Redis on $REDIS_HOST:$REDIS_PORT ..."
    "$REDIS_SERVER_BIN" --port "$REDIS_PORT" --bind "$REDIS_HOST" --save "" --appendonly no \
      --loglevel warning >>"$REDIS_LOG" 2>&1 &
  fi

  if [[ "$(port_open "$MYSQL_HOST" "$MYSQL_PORT")" == "closed" ]]; then
    echo "[native] starting disposable MySQL on $MYSQL_HOST:$MYSQL_PORT ..."
    if [[ ! -d "$MYSQL_DATADIR" || -z "$(ls -A "$MYSQL_DATADIR" 2>/dev/null || true)" ]]; then
      echo "[native] initializing MySQL datadir at $MYSQL_DATADIR ..."
      mkdir -p "$MYSQL_DATADIR"
      init_args=(--no-defaults --initialize-insecure --datadir="$MYSQL_DATADIR")
      [[ -n "$MYSQL_BASEDIR" ]] && init_args+=(--basedir="$MYSQL_BASEDIR")
      "$MYSQLD_BIN" "${init_args[@]}" >>"$MYSQL_LOG" 2>&1
    fi
    start_args=(--no-defaults --port="$MYSQL_PORT" --bind-address="$MYSQL_HOST" --mysqlx=0
      --skip-name-resolve --skip-log-bin --performance-schema=0
      --character-set-server=utf8mb4 --collation-server=utf8mb4_general_ci
      --max-connections=500 --innodb-lock-wait-timeout=10
      --innodb-flush-log-at-trx-commit=2 --innodb-buffer-pool-size=1024M --console)
    [[ -n "$MYSQL_BASEDIR" ]] && start_args+=(--basedir="$MYSQL_BASEDIR")
    start_args+=(--datadir="$MYSQL_DATADIR")
    "$MYSQLD_BIN" "${start_args[@]}" >>"$MYSQL_LOG" 2>&1 &
    wait_mysql
    # Fresh datadir has root@localhost with empty password: set the test creds.
    "$MYSQL_BIN" -h "$MYSQL_HOST" -P "$MYSQL_PORT" -u"$MYSQL_USER" -e \
      "ALTER USER 'root'@'localhost' IDENTIFIED BY '$MYSQL_PASS';
       CREATE USER IF NOT EXISTS 'root'@'127.0.0.1' IDENTIFIED BY '$MYSQL_PASS';
       GRANT ALL PRIVILEGES ON *.* TO 'root'@'127.0.0.1' WITH GRANT OPTION;
       CREATE DATABASE IF NOT EXISTS '$MYSQL_DB' CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci;
       FLUSH PRIVILEGES;" 2>/dev/null || true
  fi
  wait_mysql
}

if [[ "$ENSURE_INFRA" == "1" ]]; then
  start_infra
else
  echo "[native] using already-running infra at MySQL $MYSQL_HOST:$MYSQL_PORT / Redis $REDIS_HOST:$REDIS_PORT"
  wait_mysql
fi

# ---- schema ---------------------------------------------------------------
TABLE_EXISTS="$("$MYSQL_BIN" -h "$MYSQL_HOST" -P "$MYSQL_PORT" -u"$MYSQL_USER" -p"$MYSQL_PASS" -N -B \
  -e "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='$MYSQL_DB' AND table_name='user_page';" 2>/dev/null || echo 0)"
if [[ "$TABLE_EXISTS" != "1" ]]; then
  echo "[native] creating schema ..."
  for sql_file in user unique_pid page user_page; do
    "$MYSQL_BIN" -h "$MYSQL_HOST" -P "$MYSQL_PORT" -u"$MYSQL_USER" -p"$MYSQL_PASS" \
      --default-character-set=utf8mb4 "$MYSQL_DB" < "$SQL_DIR/$sql_file.sql"
  done
fi

# ---- python deps + seed ----------------------------------------------------
"$PYTHON_BIN" -c 'import pymysql, redis, requests' 2>/dev/null || \
  "$PYTHON_BIN" -m pip install -r "$VERIFY_DIR/requirements.txt"
"$PYTHON_BIN" "$VERIFY_DIR/seed.py" \
  --mysql-host "$MYSQL_HOST" --mysql-port "$MYSQL_PORT" \
  --mysql-user "$MYSQL_USER" --mysql-password "$MYSQL_PASS" --mysql-db "$MYSQL_DB" \
  --redis-host "$REDIS_HOST" --redis-port "$REDIS_PORT"

# ---- build server for the current OS --------------------------------------
EXE="$RUNTIME_DIR/furl-server"
if [[ "$(uname -s 2>/dev/null || echo Windows)" == MINGW* || "$OS" == "Windows_NT" ]]; then
  EXE="$RUNTIME_DIR/furl-server.exe"
  ( cd "$REPO_ROOT/app" && GOPROXY="$GO_PROXY" GOCACHE="${GOCACHE:-$RUNTIME_DIR/go-cache}" \
    GOTMPDIR="${GOTMPDIR:-$RUNTIME_DIR/go-tmp}" go build -o "$EXE" . )
else
  ( cd "$REPO_ROOT/app" && GOPROXY="$GO_PROXY" go build -o "$EXE" . )
fi

# ---- runtime config --------------------------------------------------------
cat > "$RUNTIME_DIR/conf/local.toml" <<TOML
[network]
ApiServiceHost = "$SERVER_HOST"
ApiServicePort = "$SERVER_PORT"

[base]
debug = false
logLevel = "error"
domain = "$BASE_URL"

[mysql]
Host = "$MYSQL_HOST"
Port = "$MYSQL_PORT"
Name = "$MYSQL_DB"
User = "$MYSQL_USER"
Passwd = "$MYSQL_PASS"
MaxOpenConns = 50
MaxIdleConns = 20
ConnMaxLifeTime = 6000
Type = "mysql"
Debug = false

[redisServer]
host = "$REDIS_HOST"
port = ":$REDIS_PORT"
auth = ""
encryption = 0

[redisDB]
userCache = 0
lock = 0

[keys]
GOOGLE_KEY = "dummy-local-verify"
GOOGLE_SECRET = "dummy-local-verify"
TOML

# ---- start server ----------------------------------------------------------
echo "[native] starting server at $BASE_URL ..."
( cd "$RUNTIME_DIR" && RUN_TIME=local "$EXE" api start >>"$SERVER_LOG" 2>&1 & echo $! > "$SERVER_PID" )
HEALTHY=0
for _ in $(seq 1 60); do
  if curl -s -m 3 "$BASE_URL/health" 2>/dev/null | grep -q Welcome; then HEALTHY=1; break; fi
  sleep 1
done
[[ "$HEALTHY" == "1" ]] || { echo "[native] server failed health; tail log:"; tail -40 "$SERVER_LOG" || true; exit 2; }
echo "[native] server healthy (pid $(cat "$SERVER_PID" 2>/dev/null || echo ?)); log: $SERVER_LOG"

cleanup() {
  if [[ "${KEEP_SERVER:-0}" != "1" && -f "$SERVER_PID" ]]; then
    local pid; pid="$(cat "$SERVER_PID")"
    if [[ "$OS" == "Windows_NT" ]]; then taskkill //F //PID "$pid" >/dev/null 2>&1 || true; else kill "$pid" >/dev/null 2>&1 || true; fi
  fi
}
trap cleanup EXIT

# ---- acceptance -------------------------------------------------------------
set +e
"$PYTHON_BIN" "$VERIFY_DIR/run_acceptance.py" \
  --base-url "$BASE_URL" \
  --mysql-host "$MYSQL_HOST" --mysql-port "$MYSQL_PORT" \
  --mysql-user "$MYSQL_USER" --mysql-password "$MYSQL_PASS" --mysql-db "$MYSQL_DB" \
  --redis-host "$REDIS_HOST" --redis-port "$REDIS_PORT" \
  --mysql-control native \
  --mysql-admin-bin "$MYSQLADMIN_BIN" --mysqld-bin "$MYSQLD_BIN" \
  ${MYSQL_BASEDIR:+--mysql-basedir "$MYSQL_BASEDIR"} \
  --mysql-datadir "$MYSQL_DATADIR" \
  "${HARNESS_ARGS[@]}"
RC=$?
set -e
echo "[native] acceptance exit code: $RC (reports in $VERIFY_DIR/reports)"
exit "$RC"
