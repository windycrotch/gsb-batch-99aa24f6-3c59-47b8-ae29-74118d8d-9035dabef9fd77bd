#!/usr/bin/env bash
# Reproducible end-to-end verification for the SwiftChat concurrency fixes.
# Starts (or reuses) Postgres + Redis containers, builds the server, runs the
# functional acceptance suite repeatedly and the 100-connection presence stress.
#
# Usage:  bash verify/run-e2e.sh [scenario_iterations] [stress_n] [stress_rounds]
set -u
cd "$(dirname "$0")/.." || exit 1
REPO_ROOT="$(pwd)"

PG_CONTAINER="${PG_CONTAINER:-swiftchat-verify-pg}"
REDIS_CONTAINER="${REDIS_CONTAINER:-swiftchat-verify-redis}"
PG_PORT="${PG_PORT:-5439}"
REDIS_PORT="${REDIS_PORT:-6381}"
PG_USER="${POSTGRE_USER:-swiftchat}"
PG_PASS="${POSTGRE_PASSWORD:-swiftchat}"
PG_DB="${POSTGRE_DB:-swiftchat}"
REDIS_PASS="${REDIS_PASSWORD:-verify-redis-pw}"
ITERS="${1:-3}"
STRESS_N="${2:-100}"
STRESS_ROUNDS="${3:-200}"
E2E_DIR="$REPO_ROOT/verify/e2e"
SERVER_BIN="$REPO_ROOT/verify/bin/swiftchat-fixed.exe"
SERVER_LOG="$REPO_ROOT/verify/server-e2e.log"

export GOMODCACHE="${GOMODCACHE:-C:/Users/admin/go/pkg/mod}"
export GOPROXY="${GOPROXY:-https://goproxy.cn,direct}"

echo "==> Ensuring Postgres container $PG_CONTAINER on :$PG_PORT"
if ! docker ps --format '{{.Names}}' | grep -qx "$PG_CONTAINER"; then
  docker rm -f "$PG_CONTAINER" >/dev/null 2>&1 || true
  docker run -d --name "$PG_CONTAINER" \
    -e POSTGRES_USER="$PG_USER" -e POSTGRES_PASSWORD="$PG_PASS" -e POSTGRES_DB="$PG_DB" \
    -p "$PG_PORT:5432" \
    -v "$REPO_ROOT/sql/init.sql:/docker-entrypoint-initdb.d/init.sql:ro" \
    postgres:16-alpine >/dev/null
fi
for i in $(seq 1 30); do
  docker exec "$PG_CONTAINER" pg_isready -U "$PG_USER" -d "$PG_DB" >/dev/null 2>&1 && break
  sleep 1
done

echo "==> Ensuring Redis container $REDIS_CONTAINER on :$REDIS_PORT"
if ! docker ps --format '{{.Names}}' | grep -qx "$REDIS_CONTAINER"; then
  docker rm -f "$REDIS_CONTAINER" >/dev/null 2>&1 || true
  docker run -d --name "$REDIS_CONTAINER" -p "$REDIS_PORT:6379" \
    redis:7-alpine redis-server --requirepass "$REDIS_PASS" >/dev/null
fi

echo "==> Ensuring node dependencies"
if [ ! -d "$E2E_DIR/node_modules/socket.io-client" ]; then
  (cd "$E2E_DIR" && npm install --registry=https://registry.npmmirror.com --no-audit --no-fund)
fi

echo "==> Building server"
go build -o "$SERVER_BIN" . || { echo "build failed"; exit 1; }

echo "==> Starting server on :9000"
# Stop anything already listening on 9000 from a previous run.
netstat -ano | grep ":9000" | grep LISTEN | awk '{print $5}' | sort -u | while read -r pid; do
  taskkill //F //PID "$pid" //T >/dev/null 2>&1 || true
done
sleep 1
( cd "$REPO_ROOT" && "$SERVER_BIN" > "$SERVER_LOG" 2>&1 & )
for i in $(seq 1 30); do
  grep -q "Listening and serving" "$SERVER_LOG" 2>/dev/null && break
  sleep 1
done
grep -q "Listening and serving" "$SERVER_LOG" || { echo "server failed to start; see $SERVER_LOG"; tail -30 "$SERVER_LOG"; exit 1; }
echo "server ready"

FAIL=0
for i in $(seq 1 "$ITERS"); do
  echo "==> Scenario iteration $i/$ITERS"
  ( cd "$E2E_DIR" && RUN_TAG="e2e-$i-$(date +%H%M%S)" node scenarios.mjs ) || FAIL=1
done

echo "==> Presence stress N=$STRESS_N rounds=$STRESS_ROUNDS"
( cd "$E2E_DIR" && STRESS_N="$STRESS_N" STRESS_ROUNDS="$STRESS_ROUNDS" PROBE_CYCLES="$STRESS_ROUNDS" node stress-presence.mjs ) || FAIL=1

echo "==> Go unit/race tests (adapter presence)"
( cd "$REPO_ROOT" && go test -race -count=1 ./socket/adapter/ ) || FAIL=1

if [ "$FAIL" -ne 0 ]; then
  echo "VERIFICATION FAILED"
  exit 1
fi
echo "ALL VERIFICATION PASSED"
