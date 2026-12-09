#!/usr/bin/env bash
# Run the black-box acceptance harness against a REAL compiled relay process
# and REAL TCP clients.
#
# Usage:
#   scripts/acceptance.sh [mode]
#   mode: all (default) | smoke | functional | heartbeat | contention |
#         endurance | shutdown
#
# The script builds ./cmd/expose, then runs cmd/acceptance against it.
# Exit code is non-zero if any acceptance check fails.
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO_ROOT"

MODE="${1:-all}"
BUILD_DIR="$REPO_ROOT/.acceptance-build"
mkdir -p "$BUILD_DIR"

echo "==> Building relay binary to $BUILD_DIR/expose"
go build -o "$BUILD_DIR/expose.exe" ./cmd/expose 2>/dev/null || \
  go build -o "$BUILD_DIR/expose" ./cmd/expose

BIN="$BUILD_DIR/expose.exe"
[ -f "$BIN" ] || BIN="$BUILD_DIR/expose"

echo "==> Running acceptance mode: $MODE"
go run ./cmd/acceptance --binary "$BIN" --mode "$MODE"
