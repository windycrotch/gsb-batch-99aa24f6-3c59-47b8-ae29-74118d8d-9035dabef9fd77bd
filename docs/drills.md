# 本地压测与停机演练指南

本文档给出**可重复执行**的本地演练，用于验证三类状态一致性与性能预算。
所有演练均不依赖外部压测服务，`go test` 与 shell 脚本即可运行。

## 1. 验证目标与用例映射

| 需求 | 验证用例 |
| --- | --- |
| 限流关闭期间不耗令牌，重开后立即按 rate/burst 生效 | `tests/unit/rate_limiter_toggle_test.go`、`TestLimiterToggleOverHTTP`、`TestLimiterToggleDrill` |
| 大 count 完整计入窗口，1 秒窗口偏差 ≤ 2% | `tests/unit/counter_batch_test.go`、`TestCollectQPSAccuracyWithin2Percent` |
| 停机后 `/healthz` 立即不可用、`/collect` 统一 503 且不计数 | `tests/integration/lifecycle_test.go`、`TestShutdownDrill`、`scripts/run_signal_drill.sh` |
| 在途请求软超时内排空，活跃请求数归零，不丢不重 | `tests/unit/shutdown_lifecycle_test.go`、`TestShutdownNoLostOrDuplicatedCount`、`TestShutdownDrill` |
| 200 并发 `/collect` P95 ≤ 20ms、P99 ≤ 50ms；`/qps` P95 ≤ 10ms | `tests/load/perf_budget_test.go` |

## 2. 性能预算压测（跨平台）

```bash
# 默认 200 并发、持续 3 秒
bash scripts/run_load_drill.sh
# 或
make drill-load

# 可调参数
QPS_LOAD_CONCURRENCY=200 \
QPS_LOAD_DURATION=5s \
QPS_P95_LIMIT_MS=20 QPS_P99_LIMIT_MS=50 QPS_QPS_P95_LIMIT_MS=10 \
  bash scripts/run_load_drill.sh
```

通过标准（任一不满足即 `FAIL`）：

- `/collect`：P95 ≤ 20ms、P99 ≤ 50ms，且全部响应为 202；
- `/qps`：200 并发写入背景下 P95 ≤ 10ms；
- 计数精度：提交 `1 + 100 + 10_000 + 1_000_000 + 5_000_000` 后，
  1 秒窗口内 `/qps` 读数与提交总量偏差 ≤ 2%（当前实现为精确相等）。

> 压测使用 fasthttp 内存监听器（`fasthttputil.InmemoryListener`），
> 排除端口、网卡与 TIME_WAIT 干扰，结果可在本地稳定复现。
> 若需要真实网络栈，可改用下文的真实进程演练。

## 3. 停机与限流开关演练

### 3.1 跨平台进程内演练（推荐，Windows 可用）

```bash
bash scripts/run_shutdown_drill.sh
# 或
make drill-shutdown

QPS_LOAD_CONCURRENCY=200 QPS_DRAIN_TIMEOUT=3s bash scripts/run_shutdown_drill.sh
```

`TestShutdownDrill` 在真实 TCP 监听器上复刻生产停机序列
（`BeginShutdown -> Server.Shutdown -> GracefulShutdown.Wait`），断言：

1. `/healthz` 翻转 503 的耗时 ≤ 500ms；
2. 停机后的 50 次 `/collect` 探针全部为 503，单调累计计数保持不变；
3. 202 请求数 × 每请求 count 与累计计数**精确相等**（不丢不重）；
4. 排空后活跃请求数 = 0，状态为 `graceful_shutdown_complete`。

### 3.2 真实进程 SIGTERM 演练（Linux/macOS）

```bash
bash scripts/run_signal_drill.sh
# 或
make drill-signal
```

脚本会构建 `bin/qps-counter-drill`，使用 `config/config.drill.yaml`
（`shutdown.timeout=3s`，端口 18080）启动真实进程，
在持续背景流量下发送 `SIGTERM`，验证：

- `/healthz` 在 500ms 内停止返回 200；
- 停机后没有任何 `/collect` 再返回 202；
- 进程在软超时内以退出码 0 结束，且观测到 503 响应。

Windows 不支持向 Go 进程投递 SIGTERM，请使用 3.1 的跨平台演练。

## 4. 常规测试与竞态检测

```bash
go test ./... -count=1                      # 全量测试（压测/演练默认跳过）
go test -race ./tests/unit/... -count=1     # 竞态检测
QPS_RUN_LOAD=1 go test ./tests/load/... -v  # 手动启用压测/演练
```

压测与演练通过构建标签式环境变量 `QPS_RUN_LOAD=1` 启用，
默认 `go test ./...` 会跳过，避免拖慢常规流水线。

## 5. 结果判读

| 日志/输出 | 含义 |
| --- | --- |
| `/healthz 翻转 503 耗时` | 停机信号到健康检查不可用的时延，应远小于软超时 |
| `202=.. 503=.. 累计计数=..` | 202 与计数一一对应则无丢失/重复；503 不应产生任何计数 |
| `P95=.. P99=..` | 超过门限即失败，可先调大 `QPS_LOAD_DURATION` 排除冷启动影响 |
| `graceful_shutdown_complete` | 在途请求在软超时内全部排空；`force_shutdown` 表示超过 max_wait |
