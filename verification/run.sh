#!/usr/bin/env bash
# =============================================================================
# Repeatable end-to-end acceptance for the shared-page membership chain
# (join shared page -> reorder -> remove / sharer revoke -> concurrency).
#
# Brings up disposable MySQL 8 + Redis 7 (verification/docker-compose.yml),
# creates the repo schema, seeds deterministic sample data over TCP, builds
# the ForgetURL server as a static Linux binary (production uses
# fvbock/endless on Linux; see app/cmd/listen_unix.go), runs it in a
# debian:stable-slim container on the compose network, and executes
# verification/run_acceptance.py over the REAL HTTP entrypoints.
#
# Usage:
#   bash verification/run.sh                 # reuse containers/volume, rebuild
#   bash verification/run.sh --reset         # wipe MySQL/Redis volumes first
#   bash verification/run.sh --skip-build     # reuse verification/runtime/main
#   bash verification/run.sh --skip-server    # harness only; server already up
#   bash verification/run.sh --only 08        # forward harness args
#
# Windows + Git Bash: the native (no-Docker) path is verification/run_native.sh.
#
# Environment overrides:
#   PYTHON=python3  GOPROXY=https://goproxy.cn,direct
#   FURL_BASE_URL=http://127.0.0.1:18090
#
# Exit code is the acceptance harness exit code (0 = all scenarios/budgets OK).
# =============================================================================
set -euo pipefail

VERIFY_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$VERIFY_DIR/.." && pwd)"
COMPOSE_FILE="$VERIFY_DIR/docker-compose.yml"
RUNTIME_DIR="$VERIFY_DIR/runtime"
SERVER_NAME="furl3-server"
MYSQL_CONTAINER="furl2-mysql"
REDIS_CONTAINER="furl2-redis"
BASE_URL="${FURL_BASE_URL:-http://127.0.0.1:18090}"
SERVER_PORT=18090
MYSQL_HOST_PORT=13316
REDIS_HOST_PORT=16380

RESET=0
SKIP_BUILD=0
SKIP_SERVER=0
TEARDOWN_SERVER=0
HARNESS_ARGS=()
while [[ $# -gt 0 ]]; do
  case "$1" in
    --reset) RESET=1; shift ;;
    --skip-build) SKIP_BUILD=1; shift ;;
    --skip-server) SKIP_SERVER=1; shift ;;
    --teardown-server) TEARDOWN_SERVER=1; shift ;;
    *) HARNESS_ARGS+=("$1"); shift ;;
  esac
done

if [[ -z "${PYTHON:-}" ]]; then
  if command -v python3 >/dev/null 2>&1 && python3 -c 'import pymysql, redis, requests' >/dev/null 2>&1; then
    PYTHON=python3
  else
    PYTHON=python
  fi
fi
echo "[run] python: $PYTHON ($($PYTHON --version 2>&1))"
"$PYTHON" -c 'import pymysql, redis, requests' 2>/dev/null || {
  echo "[run] installing python deps: $PYTHON -m pip install -r $VERIFY_DIR/requirements.txt"
  "$PYTHON" -m pip install -r "$VERIFY_DIR/requirements.txt"
}

cd "$REPO_ROOT"

# ---- 1. dependency stack ---------------------------------------------------
if [[ "$RESET" == "1" ]]; then
  echo "[run] resetting compose volumes ..."
  docker compose -f "$COMPOSE_FILE" down -v
fi
docker compose -f "$COMPOSE_FILE" up -d

echo "[run] waiting for MySQL (authenticated readiness) ..."
MYSQL_READY=0
for _ in $(seq 1 90); do
  if docker exec "$MYSQL_CONTAINER" mysql -uroot -ppwdTest -e "SELECT 1" >/dev/null 2>&1; then
    MYSQL_READY=1
    break
  fi
  sleep 2
done
if [[ "$MYSQL_READY" != "1" ]]; then
  echo "[run] MySQL did not become ready in time"
  docker logs "$MYSQL_CONTAINER" 2>&1 | tail -30 || true
  exit 2
fi
for _ in $(seq 1 30); do
  if docker exec "$MYSQL_CONTAINER" mysql -uroot -ppwdTest -e "USE forget_url; SELECT 1" >/dev/null 2>&1; then
    break
  fi
  sleep 1
done
echo "[run] MySQL ready"

# ---- 2. schema (only when the table is missing) -----------------------------
TABLE_EXISTS="$(docker exec "$MYSQL_CONTAINER" mysql -uroot -ppwdTest -N -B \
  -e "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='forget_url' AND table_name='user_page';" 2>/dev/null || echo 0)"
if [[ "$TABLE_EXISTS" != "1" ]]; then
  echo "[run] creating schema from app/dal/gensql/*.sql ..."
  for sql_file in user unique_pid page user_page; do
    docker exec -i "$MYSQL_CONTAINER" mysql -uroot -ppwdTest \
      --default-character-set=utf8mb4 forget_url < "app/dal/gensql/$sql_file.sql"
  done
else
  echo "[run] schema already present, skipping DDL"
fi

# ---- 3. deterministic sample data + Redis tokens (over published TCP ports) -
"$PYTHON" "$VERIFY_DIR/seed.py" \
  --mysql-host 127.0.0.1 --mysql-port "$MYSQL_HOST_PORT" \
  --mysql-user root --mysql-password pwdTest --mysql-db forget_url \
  --redis-host 127.0.0.1 --redis-port "$REDIS_HOST_PORT"

# ---- 4. build the Linux server binary ---------------------------------------
mkdir -p "$RUNTIME_DIR/conf"
if [[ "$SKIP_BUILD" == "0" ]]; then
  echo "[run] building linux/amd64 server binary ..."
  ( cd app && GOOS=linux GOARCH=amd64 CGO_ENABLED=0 \
    GOPROXY="${GOPROXY:-https://goproxy.cn,direct}" \
    go build -o "$RUNTIME_DIR/main" . )
else
  echo "[run] skipping build (--skip-build)"
  [[ -f "$RUNTIME_DIR/main" ]] || { echo "missing $RUNTIME_DIR/main"; exit 2; }
fi

# ---- 5. runtime config for the server container (network hostnames) ---------
cat > "$RUNTIME_DIR/conf/local.toml" <<'TOML'
[network]
ApiServiceHost = "0.0.0.0"
ApiServicePort = "18090"

[base]
debug = false
logLevel = "error"
domain = "http://127.0.0.1:18090"

[mysql]
Host = "furl2-mysql"
Port = "3306"
Name = "forget_url"
User = "root"
Passwd = "pwdTest"
MaxOpenConns = 50
MaxIdleConns = 20
ConnMaxLifeTime = 6000
Type = "mysql"
Debug = false

[redisServer]
host = "furl2-redis"
port = ":6379"
auth = ""
encryption = 0

[redisDB]
userCache = 0
lock = 0
TOML

# ---- 6. run the server in a container on the compose network ---------------
if [[ "$SKIP_SERVER" == "0" ]]; then
  NETWORK="${FURL_NETWORK:-}"
  if [[ -z "$NETWORK" ]]; then
    NETWORK="$(docker network ls --format '{{.Name}}' | grep -E '^verification(_default)?$' | head -1 || true)"
  fi
  [[ -n "$NETWORK" ]] || { echo "could not find verification docker network"; exit 2; }
  echo "[run] starting $SERVER_NAME on network $NETWORK (host $BASE_URL)"
  docker rm -f "$SERVER_NAME" >/dev/null 2>&1 || true
  MSYS_NO_PATHCONV=1 MSYS2_ARG_CONV_EXCL='*' docker run -d --name "$SERVER_NAME" --platform linux/amd64 \
    --network "$NETWORK" \
    -e RUN_TIME=local \
    -e GOOGLE_KEY=dummy -e GOOGLE_SECRET=dummy \
    -p "127.0.0.1:${SERVER_PORT}:${SERVER_PORT}" \
    -v "$RUNTIME_DIR:/app" \
    -w /app \
    debian:stable-slim /app/main api start >/dev/null

  echo "[run] waiting for /health ..."
  HEALTHY=0
  for _ in $(seq 1 60); do
    if curl -s -m 3 "$BASE_URL/health" 2>/dev/null | grep -q Welcome; then
      HEALTHY=1; break
    fi
    sleep 1
  done
  if [[ "$HEALTHY" != "1" ]]; then
    echo "[run] server did not become healthy; last logs:"
    docker logs "$SERVER_NAME" 2>&1 | tail -40 || true
    exit 2
  fi
  echo "[run] server healthy at $BASE_URL"
fi

# ---- 7. acceptance suite (harness runs on the host; DB via published ports) -
set +e
"$PYTHON" "$VERIFY_DIR/run_acceptance.py" \
  --base-url "$BASE_URL" \
  --mysql-host 127.0.0.1 --mysql-port "$MYSQL_HOST_PORT" \
  --mysql-user root --mysql-password pwdTest --mysql-db forget_url \
  --redis-host 127.0.0.1 --redis-port "$REDIS_HOST_PORT" \
  --mysql-control docker --mysql-container "$MYSQL_CONTAINER" \
  --redis-container "$REDIS_CONTAINER" \
  "${HARNESS_ARGS[@]}"
RC=$?
set -e

if [[ "$TEARDOWN_SERVER" == "1" && "$SKIP_SERVER" == "0" ]]; then
  docker rm -f "$SERVER_NAME" >/dev/null 2>&1 || true
fi

echo "[run] acceptance exit code: $RC"
exit "$RC"
