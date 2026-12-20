#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

GO_BIN="${GO:-/home/sun/.local/go/bin/go}"
BENCH_JOBS="${BENCH_JOBS:-10000}"
BENCH_REPOS="${BENCH_REPOS:-20}"
BENCH_HOT_REPOS="${BENCH_HOT_REPOS:-2}"
BENCH_CONCURRENCY="${BENCH_CONCURRENCY:-200}"

echo "=== [1/3] Building SmartGit binaries ==="
GO="$GO_BIN" make build

echo ""
echo "=== [2/3] Running SmartGit E2E test suite (-race -tags=e2e) ==="
GO="$GO_BIN" make test-e2e

echo ""
echo "=== [3/3] Running SmartGit CI scale benchmark (BENCH-01) ==="
./bin/smartgit-bench \
  --jobs "$BENCH_JOBS" \
  --repos "$BENCH_REPOS" \
  --hot-repos "$BENCH_HOT_REPOS" \
  --concurrency "$BENCH_CONCURRENCY" \
  "$@"
