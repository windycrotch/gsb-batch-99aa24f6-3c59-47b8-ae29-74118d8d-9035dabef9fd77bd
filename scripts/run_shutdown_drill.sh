#!/usr/bin/env bash
# 可重复执行的停机与限流开关演练（跨平台：Linux/macOS/Windows Git Bash）。
#
# 在真实 TCP 监听下复刻生产停机序列（BeginShutdown -> 关闭监听器 -> 软超时内排空）：
#   1. 停机开始后 /healthz 立即翻转为 503；
#   2. 停机后 /collect 统一 503，且累计计数不再变化；
#   3. 202 请求数与累计计数一一对应，停机排空不丢不重；
#   4. 在途请求在软超时内完成，活跃请求数归零；
#   5. 限流关闭期间不耗令牌，重开后严格按突发容量放行。
#
# 用法：
#   bash scripts/run_shutdown_drill.sh
#   QPS_LOAD_CONCURRENCY=200 QPS_DRAIN_TIMEOUT=3s bash scripts/run_shutdown_drill.sh
set -euo pipefail

cd "$(dirname "$0")/.."

export QPS_RUN_LOAD=1
export QPS_LOAD_CONCURRENCY="${QPS_LOAD_CONCURRENCY:-200}"
export QPS_DRAIN_TIMEOUT="${QPS_DRAIN_TIMEOUT:-3s}"

echo "== 停机/限流演练开始 =="
echo "并发=${QPS_LOAD_CONCURRENCY} 软超时=${QPS_DRAIN_TIMEOUT}"

go test ./tests/load/... \
  -run 'TestShutdownDrill|TestLimiterToggleDrill' \
  -v -count=1 -timeout 10m

echo "== 停机/限流演练通过 =="
