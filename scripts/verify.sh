#!/usr/bin/env bash
#
# verify.sh — offline acceptance for the crash-consistent two-topic user-key
# window join. Requires only the Go toolchain and the module dependencies;
# no Kafka cluster, Schema Registry or Docker is needed.
#
# Steps:
#   1. build the whole module (including the engine binary and the CRT shim)
#   2. vet the changed packages
#   3. run the pkg/join suite (crash/restart exactly-once, duplicates,
#      outbox retry, shutdown/health timing, 50k latency stress) with -race
#   4. run the canonical short suite across the whole module
#   5. run the scripted acceptance self-test and the 50k benchmark
#
# Environment overrides are passed through (e.g. GOCACHE/GOTMPDIR/GOPROXY).
set -euo pipefail

cd "$(dirname "$0")/.."

BOLD="\033[1m"; GREEN="\033[32m"; RED="\033[31m"; RESET="\033[0m"
ok()   { echo -e "${GREEN}[PASS]${RESET} $*"; }
info() { echo -e "${BOLD}[INFO]${RESET} $*"; }
fail() { echo -e "${RED}[FAIL]${RESET} $*" >&2; }

info "Go version: $(go version)"

info "1/6 building all packages..."
go build ./...
ok "build ./..."

info "2/6 vetting changed packages..."
go vet ./pkg/join/... ./pkg/engine/... ./pkg/kafka/... ./pkg/state/... ./pkg/transport/... ./cmd/acceptance/... ./cmd/engine/...
ok "go vet"

info "3/6 pkg/join tests with race detector (includes 50k stress)..."
go test -race -count=1 ./pkg/join/...
ok "pkg/join race suite"

info "4/6 short test suite across the module..."
go test -short -count=1 ./...
ok "go test -short ./..."

info "5/6 acceptance self-test (crash/restart, duplicates, faults, shutdown)..."
go run ./cmd/acceptance selftest
ok "acceptance selftest"

info "6/6 50k-event benchmark (P95/P99 + memory ratio)..."
go run ./cmd/acceptance bench -report artifacts/acceptance-bench.json
ok "acceptance bench -> artifacts/acceptance-bench.json"

echo
ok "All offline verification steps completed."
echo "Report: artifacts/acceptance-bench.json"
