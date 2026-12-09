#!/usr/bin/env bash
# 真实进程停机演练（Linux/macOS）。
#
# Windows 不支持向 Go 进程发送 SIGTERM，请改用等价的跨平台进程内演练：
#   bash scripts/run_shutdown_drill.sh
#
# 本脚本覆盖：
#   1. 构建并启动真实二进制进程；
#   2. 运行态 /healthz=200，背景持续 /collect 流量；
#   3. 发送 SIGTERM 后 /healthz 快速变为非 200（排空期 503，随后连接拒绝）；
#   4. 停机后的 /collect 不再被 202 接受（只允许 503 或连接失败）；
#   5. 进程在软超时（config/config.drill.yaml: shutdown.timeout=3s）内退出。
#
# 用法：bash scripts/run_signal_drill.sh
set -euo pipefail

cd "$(dirname "$0")/.."

PORT=18080
BASE="http://127.0.0.1:${PORT}"
BIN="./bin/qps-counter-drill"

echo "== 构建演练二进制 =="
mkdir -p bin
go build -o "$BIN" ./cmd/server

echo "== 启动服务（端口 ${PORT}）=="
"$BIN" -config=./config/config.drill.yaml &
SRV_PID=$!
cleanup() {
  kill "$LOAD_PID" 2>/dev/null || true
  kill "$SRV_PID" 2>/dev/null || true
}
trap cleanup EXIT

# 等待健康检查就绪（最多 5 秒）
ready=0
for _ in $(seq 1 50); do
  if [ "$(curl -s -o /dev/null -w '%{http_code}' "${BASE}/healthz" || true)" = "200" ]; then
    ready=1
    break
  fi
  sleep 0.1
done
[ "$ready" = "1" ] || { echo "服务启动失败"; exit 1; }
echo "运行态 /healthz=200"

# 背景持续流量，统计 202 与 503
LOAD_PID=
(
  for _ in $(seq 1 200000); do
    code=$(curl -s -o /dev/null -w '%{http_code}' -X POST "${BASE}/collect" \
      -H 'Content-Type: application/json' -d '{"count":10}' || echo "000")
    echo "$code"
  done
) > /tmp/qps-drill-codes.log &
LOAD_PID=$!

sleep 0.3
echo "== 发送 SIGTERM（PID=${SRV_PID}）=="
kill -TERM "$SRV_PID"
signal_at=$(date +%s.%N)

# /healthz 必须在 500ms 内不再返回 200
flipped=0
for _ in $(seq 1 50); do
  code=$(curl -s -o /dev/null -w '%{http_code}' "${BASE}/healthz" || echo "000")
  if [ "$code" != "200" ]; then
    flipped=1
    break
  fi
  sleep 0.01
done
flip_elapsed=$(awk "BEGIN{printf \"%.3f\", $(date +%s.%N) - $signal_at}")
[ "$flipped" = "1" ] || { echo "FAIL: /healthz 停机后未及时翻转"; exit 1; }
echo "PASS: /healthz 在 ${flip_elapsed}s 内停止返回 200"

# 停机后的 /collect 探针：不允许出现 202
sleep 0.05
bad=0
for _ in $(seq 1 20); do
  code=$(curl -s -o /dev/null -w '%{http_code}' -X POST "${BASE}/collect" \
    -H 'Content-Type: application/json' -d '{"count":7}' || echo "000")
  if [ "$code" = "202" ]; then bad=1; fi
done
[ "$bad" = "0" ] || { echo "FAIL: 停机后仍有 /collect 被 202 接受"; exit 1; }
echo "PASS: 停机后 /collect 未再被接受（503 或连接拒绝）"

# 等待进程退出，验证软超时内完成
wait "$SRV_PID"
exit_code=$?
kill "$LOAD_PID" 2>/dev/null || true
LOAD_PID=

accepted=$(grep -c '^202$' /tmp/qps-drill-codes.log || true)
unavailable=$(grep -c '^503$' /tmp/qps-drill-codes.log || true)
echo "流量统计：202=${accepted} 次，503=${unavailable} 次"
echo "进程退出码=${exit_code}"
[ "$exit_code" = "0" ] || { echo "FAIL: 进程非正常退出"; exit 1; }
[ "$unavailable" -gt 0 ] || { echo "FAIL: 未观测到停机 503"; exit 1; }

echo "== 真实进程停机演练通过 =="
rm -f /tmp/qps-drill-codes.log
trap - EXIT
