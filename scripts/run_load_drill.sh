#!/usr/bin/env bash
# 可重复执行的本地压测演练（跨平台：Linux/macOS/Windows Git Bash）。
#
# 验证性能预算（200 并发持续压测）：
#   /collect  P95 <= 20ms、P99 <= 50ms
#   /qps      P95 <= 10ms
#   大 count 提交后 1 秒窗口内 /qps 与提交总量偏差 <= 2%
#
# 用法：
#   bash scripts/run_load_drill.sh                # 默认 200 并发、3 秒
#   QPS_LOAD_CONCURRENCY=200 QPS_LOAD_DURATION=5s bash scripts/run_load_drill.sh
#
# 可选环境变量：
#   QPS_LOAD_CONCURRENCY   并发数（默认 200）
#   QPS_LOAD_DURATION      持续时长（默认 3s）
#   QPS_P95_LIMIT_MS       /collect P95 门限（默认 20）
#   QPS_P99_LIMIT_MS       /collect P99 门限（默认 50）
#   QPS_QPS_P95_LIMIT_MS   /qps P95 门限（默认 10）
set -euo pipefail

cd "$(dirname "$0")/.."

export QPS_RUN_LOAD=1
export QPS_LOAD_CONCURRENCY="${QPS_LOAD_CONCURRENCY:-200}"
export QPS_LOAD_DURATION="${QPS_LOAD_DURATION:-3s}"
export QPS_P95_LIMIT_MS="${QPS_P95_LIMIT_MS:-20}"
export QPS_P99_LIMIT_MS="${QPS_P99_LIMIT_MS:-50}"
export QPS_QPS_P95_LIMIT_MS="${QPS_QPS_P95_LIMIT_MS:-10}"

echo "== 压测演练开始 =="
echo "并发=${QPS_LOAD_CONCURRENCY} 时长=${QPS_LOAD_DURATION}"
echo "门限: /collect P95<=${QPS_P95_LIMIT_MS}ms P99<=${QPS_P99_LIMIT_MS}ms, /qps P95<=${QPS_QPS_P95_LIMIT_MS}ms"

go test ./tests/load/... \
  -run 'TestCollectLatencyBudget|TestQueryLatencyBudget|TestCollectQPSAccuracyWithin2Percent' \
  -v -count=1 -timeout 10m

echo "== 压测演练通过 =="
