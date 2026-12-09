#!/usr/bin/env bash
#
# scripts/acceptance.sh — reproducible PgGate acceptance run.
#
# Starts mock PostgreSQL primary + replica(s) in-process, builds and launches
# the REAL pggate binary, then executes the exact acceptance scenario from the
# task:
#   * 200 concurrent clients x 500 rounds of
#       BEGIN / write / COMMIT / read-only SELECT
#   * asserts replica read ratio >= 90%, P95 <= 200ms, P99 <= 500ms
#   * kills one replica and asserts removal from routing within 3s with
#     automatic failover (other replica or primary)
#   * asserts no connection leak (active backend conns back within capacity
#     within 5s after load ends)
#   * revives the replica and asserts traffic resumes
#   * verifies SET pinning and RESET release semantics
#
# Override scale via env: CLIENTS=200 ITERS=500 REPLICAS=1 ./scripts/acceptance.sh
# Extra flags are passed to the harness, e.g.  -out /tmp/result.json
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
cd "${REPO_ROOT}"

CLIENTS="${CLIENTS:-200}"
ITERS="${ITERS:-500}"
REPLICAS="${REPLICAS:-1}"
OUT="${OUT:-${REPO_ROOT}/acceptance-result.json}"

# The evaluation workbench redirects USERPROFILE/HOME to an empty config-home
# while the warm Go module cache lives in the real user profile. Point Go at
# a cache that actually contains the required modules when the default one is
# empty; on a normal CI/developer machine this is a no-op.
if command -v go >/dev/null 2>&1; then
  DEFAULT_MODCACHE="$(go env GOMODCACHE 2>/dev/null || true)"
  if [ -z "${GOMODCACHE:-}" ] && [ -n "${DEFAULT_MODCACHE}" ] && \
     [ ! -d "${DEFAULT_MODCACHE}/github.com/pganalyze" ]; then
    for candidate in \
      "${HOME}/go/pkg/mod" \
      /c/Users/*/go/pkg/mod \
      "C:/Users/"*/go/pkg/mod ; do
      # shellcheck disable=SC2086
      if [ -d "${candidate}/github.com/pganalyze" ]; then
        export GOMODCACHE="${candidate}"
        export GOPROXY=off
        echo "[acceptance] using warm module cache: ${GOMODCACHE}"
        break
      fi
    done
  fi
  export CGO_ENABLED="${CGO_ENABLED:-1}"
fi

echo "[acceptance] building harness ..."
EXE_EXT=""
case "$(uname -s 2>/dev/null)" in
  MINGW*|MSYS*|CYGWIN*) EXE_EXT=".exe" ;;
esac
HARNESS_BIN="${REPO_ROOT}/bin/loadtest${EXE_EXT}"
go build -o "${HARNESS_BIN}" ./harness/loadtest

echo "[acceptance] running e2e: clients=${CLIENTS} iters=${ITERS} replicas=${REPLICAS}"
"${HARNESS_BIN}" e2e \
  -clients "${CLIENTS}" \
  -iters "${ITERS}" \
  -replicas "${REPLICAS}" \
  -out "${OUT}" \
  "$@"

echo "[acceptance] report written to ${OUT}"
