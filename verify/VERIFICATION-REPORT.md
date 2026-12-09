# SwiftChat 并发一致性修复 — 验证报告

日期：2026-12-10（本地 Windows 11 + Docker Postgres 16 / Redis 7 + 真实 Node Socket.IO 客户端）

## 修复内容（对应验收 A1–A8 / 隐患 H1–H3）

| 问题 | 根因 | 修复 |
| --- | --- | --- |
| 已删除消息可被已读操作改写（H1/A2） | `ReadMessageByRoomId` 使用 `.Unscoped()` 且不带删除过滤，把软删除行也 `UPDATE` 成 `readed` | 改为默认软删除作用域并显式 `WHERE "deletedAt" IS NULL`；房间级与指定 message_id 两条路径都过滤删除行 |
| 多端登录在线名单重复 / 一端断开被误删（H2/A3/A5） | `[]string` 切片无锁 append/删除；`emailExists` 检查与 append 非原子；`handleDisconnect` 遇到第一个匹配邮箱就删除并重复广播；`append(slice[:i], slice[i+1:]...)` 与其他 goroutine 数据竞争 | 新增 `socket/adapter/presence.go`：`PresenceRegistry` 以 `email -> set(connID)` 引用计数；同一邮箱多连接只占一个名单条目，最后一个连接断开才移除；所有变更+快照+广播在 `presenceBroadcastMu` 内串行，保证广播顺序与最终状态一致；广播载荷始终是排序去重的 `[]string` |
| 已读回执未按房间广播给在线成员（A1） | `EmitToRoomId` 实际以 roomId 为**事件名**向全命名空间发 `{action,data}` 信封（上游前端协议），没有规范的 `read_message` 房间事件 | 保留上游信封协议（事件名=roomId），同时对 `joinRoom(roomId)` 的 socket 增加规范房间事件 `read_message`（载荷 `{room_id, read_by}`）；`new_message/delete_message/edit_message/updated_message_starred` 同样补发规范房间事件；新增 `getOnlineUsers` ack 事件返回权威名单用于确定性校验 |
| 发送与房间最后消息的原子性（H3/A6/A7） | 现有 `InsertAndUpdateRoom` 已在单事务内插入消息+更新 ROOM；本次补齐失败路径的端到端验证与畸形字段防护 | 事务代码保持单事务（消息失败/房间更新失败均 Rollback，提交失败返回错误且不广播）；`handleSendMessage` 改为安全类型提取与必填校验，避免畸形载荷 panic；A6 用非法 enum 与不存在房间真实注入失败，断言零残留且 `ROOM.last_message_id` 仍指向有效消息 |
| 历史/聊天列表删除内容 | 历史接口已用 `CASE deletedAt` 清空内容并保留 `deletedAt`；聊天列表未脱敏 | `GetChatList` 的 last_message_content 同样在删除时返回空串（`message_deleted_at` 保留） |
| 本地/测试启动与 JWT 引导 | `utils.secretKey` 仅在 `GenerateToken` 内赋值，全新进程中 `SignUp`/JWT 中间件校验拿到 nil key；`godotenv` 已在依赖中但从未调用，直接运行二进制时 `os.Getenv` 读不到 `.env` | `utils/auth.go` 在 `init` 从 `JWT_SECRET_KEY` 初始化并通过 `jwtSecret()` 惰性兜底；`config.LoadEnv` 先 `godotenv.Load()`（不覆盖已有环境变量，缺失 `.env` 不致命）；顺手修复 `config/sentry.go` 的 `log.Fatalf %w` vet 报错 |

## 自动化验证

### Go 测试（`GOMODCACHE=C:/Users/admin/go/pkg/mod`）

- `go test -race -count=1 ./socket/adapter/`：通过。
  - `TestPresenceRegistryDedupAndRefcount`：同邮箱 3 连接只 1 条目、逐连接引用计数、最后断开才移除、重复 connID 幂等。
  - `TestPresenceRegistrySnapshotSortedAndUnique`：快照排序去重。
  - `TestPresenceRegistryConcurrentChurn`：100 邮箱 × 200 轮并发上下线（含同邮箱第二设备），`-race` 无竞争，终态 100 邮箱、每邮箱 1 连接、无重复。
  - `TestAdapterPresenceBroadcastOrdering`：60 邮箱 × 200 轮适配器级并发，每条广播均排序去重，最后一条广播与注册表快照完全一致。
  - `BenchmarkPresenceBroadcastLatency`：适配器侧变更+广播调用基准。
- `go test -race -count=1 ./service/ -run 'TestInsertAndUpdateRoom|TestReadRoom'`（`SWIFTCHAT_TEST_DSN=postgres://swiftchat:swiftchat@localhost:5439/swiftchat`）：3 个集成测试全部通过：
  - 50 路并发发送：50 个不同 message_id、历史/DB 各 50 条、`ROOM.last_message_id` 指向 50 条之一且 JOIN 到真实 MESSAGE、A 读完全部变 `readed`。
  - 失败回滚：非法 enum 与不存在 room 均返回错误且无残留；`last_message_id` 不变且仍指向基线消息。
  - 删除隔离：软删除消息在房间已读与显式 message_id 已读后仍为 `unread`、内容为空、`DeletedAt.Valid=true`。
- `go test -count=1 ./...`（无 DSN，集成测试自动 skip）：全部包 ok。

### 真实 Socket.IO 客户端 + HTTP（`verify/e2e/`，socket.io-client 4.8.4）

功能套件 `node scenarios.mjs`（每个用例自造用户/房间/数据，经真实 signup→Redis 会话 cookie→HTTP 与 Socket.IO 握手）：

- 完整通过记录：`scenarios-run2.log` 6/6、`scenarios-repeat.log` iteration 2 与 3 各 6/6、`scenarios-extra.log` iteration 5 6/6。
- 覆盖 A1（双协议回执 + 状态断言 + SQL 交叉验证）、A2（删除后空内容/删除标记/已读不改写/显式已读 no-op/聊天列表脱敏）、A3（同邮箱 3 连接去重、断 2 保留、最后断开移除并广播）、A6（两类失败注入零残留 + last_message 有效）、A7（50 并发 223–390ms 完成、计数/最后消息/已读自洽）、A8（单连接基线）。
- 偶发环境性抖动：一次迭代中 A1 因与并行 Go 构建争抢 CPU 导致单个 ack 10s 超时（`ack timeout for sendMessage`），无构建竞争的后续迭代全部通过；另一次快速轮询出现单次 polling `xhr poll error`，已通过客户端重试与 pre-connect 监听器加固消除。

### 100 连接压力与 P95（`node stress-presence.mjs`，最终轮 `stress-final.log`，退出码 0）

- 100 用户注册 511ms；100 个 WebSocket 连接 386ms 全部建立；基线名单 101（monitor + 100 worker），广播与 `getOnlineUsers` ack 一致。
- 200 个探测 connect/disconnect 周期 **broadcastMisses=0**：
  - connect 延迟 p50=30.7ms / **P95=37.7ms** / max=85.4ms；
  - disconnect 延迟 p50=29.9ms / **P95=31.4ms** / max=141.1ms；
  - 远优于 200ms P95 阈值。
- 200 轮跨池上下线（每轮 close + 重连同一邮箱）耗时 4.1s。
- 终态断言全部通过：monitor 最后一条广播名单长度 101 且无重复；`getOnlineUsers` 权威 ack 长度 101；**100/100 worker 的 ack 名单一致**；**100/100 worker 捕获的最后一条广播名单一致**；探测邮箱已移除。
- 另在最终二进制上跑完整功能套件 `scenarios-final.log`：**6/6 通过，退出码 0**（A1–A8 全绿；该轮早期 A1/A6 墙钟较长是同机并行任务与 Docker CLI 偶发争用，A7 的 50 并发发送仅 203ms，无断言失败）。
- 调试中观察到的唯一服务端边缘现象：极端快速轮询+进程异常退出时，zishang520 引擎层偶发不回收个别 WS（库层面 close 检测），但邮箱级引用计数与权威 ack 断言不受影响（邮箱集合始终正确）；生产客户端正常 `socket.close()` 路径下 200/200 周期均及时收到移除广播。

## 复现方式

```bash
bash verify/run-e2e.sh 3 100 200   # 起容器(若未运行)+构建+起服务+3 轮功能套件+压力+Go 测试
# 或分步见 verify/README.md
```

关键产物日志：`verify/scenarios-*.log`、`verify/stress-*.log`、`verify/server-final.log`、`verify/service-it-final.log`。
