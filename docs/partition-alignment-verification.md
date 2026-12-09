# 分区发现与自愈对齐 — 验证说明

本目录中的 `consumer_partition_alignment_test.go` 覆盖后台分区发现周期内的分区集合对齐。
测试使用**测试替身**模拟主题元数据变化（分区扩/缩容、强制删除再重建）以及分区创建失败，
但每个分区消费者都通过**真实的** `newPartitionConsumer` 构造函数创建、并通过**真实的**
`partitionConsumer.Close()` 路径关闭，因此创建/关闭生命周期与生产环境完全一致。

## 运行方式

需要可访问 Go 模块代理（依赖见 `go.mod`）。在仓库根目录执行：

```bash
# 仅运行本对齐测试套件（普通模式）
go test ./pulsar/ -run 'TestPartitionAlignment' -count=1 -v

# 并发关闭场景必须在竞态检测下运行
go test ./pulsar/ -run 'TestPartitionAlignmentConcurrentClose' -race -count=1 -v

# 性能/资源预算（64 分区、200 次对齐）
go test ./pulsar/ -run 'TestPartitionAlignmentNoAccumulationAndLatency' -count=1 -v
```

## 四类必测场景与观察结果

### 1. 扩容（新增分区在下一个发现周期内开始投递）

- 测试：`TestPartitionAlignmentExpansion`、`TestPartitionAlignmentViaBackgroundDiscovery`
- 操作：分区数 2 → 5（后台发现测试为 3 → 6 → 8）。
- 观察：
  - 一次 `internalTopicSubscribeToPartitions()`（或一个后台 ticker 周期）后，
    `partitionConsumers()` 长度等于新分区数，新增分区状态为 `consumerReady`。
  - 原有 2 个分区消费者是**同一实例**（`require.Same`），不会被重复创建。
  - 每个分区索引都能经 `findPartitionConsumer` 路由成功，无索引越界。
  - 后台发现测试全程不调用任何手动对齐、不重启，新增分区由 ticker 自动纳入。

### 2. 缩容再扩容（强制删除再重建后自愈，不再越界）

- 测试：`TestPartitionAlignmentShrinkAndReExpand`、`TestPartitionAlignmentSameCountRebuild`
- 操作：4 → 2（强制删除）→ 4（重建）；另含分区数不变但分区身份变化的重建。
- 观察：
  - 缩容后，被移除索引的消费者从快照中消失并最终进入 `consumerClosed`，
    其连接 handler 被 `DeleteConsumeHandler` 移除，无残留协程/连接。
  - 存活索引的消费者实例保持不变。
  - 再扩容后所有索引重新变为 `consumerReady`，最高索引（3）可正常路由 —— 证明
    旧实现“数组越界直到重启”的状态已被自愈取代。
  - 相同分区数重建时，身份不匹配的旧消费者被替换并关闭，未受影响的索引保持原实例。

### 3. 创建失败重试（多个分区同时失败时全部回滚，下个周期重试成功）

- 测试：`TestPartitionAlignmentCreateFailureRollsBackAndRetries`
- 操作：2 → 5，令其中两个新分区的首次 SUBSCRIBE 返回错误。
- 观察：
  - 本次对齐返回错误，但**已发布快照保持为原来的 2 个可用分区**，消费者全程可用。
  - 本次运行成功创建的分区消费者被全部 `Close()`：连接 handler 的“本次新增数 ==
    本次删除数”，无后台协程或连接残留；既有消费者不被触碰。
  - 下一次对齐（下一发现周期）重试并最终收敛到 5 个分区。

### 4. 并发关闭（关闭与后台发现并发，无向已关闭通道发送/重复关闭崩溃）

- 测试：`TestPartitionAlignmentConcurrentClose`（默认重复 25 次，建议 `-race`）
- 操作：在 4 → 8 的对齐进行到 broker SUBSCRIBE 中途（被门控阻塞、仍持有对齐锁）时
  并发调用 `Close()`，并再调用一次 `Close()` 验证幂等。
- 观察：
  - 通过 goroutine 栈确认 `Close` 确实阻塞等待对齐锁，两者真正并发而非串行。
  - 释放门控后对齐返回、`Close` 完成，全程无 panic（无 send-on-closed-channel、
    无 double-close）。
  - 所有已注册 handler 均被移除（`added == deleted`），无泄漏。
  - `-race` 下无数据竞争报告。

## 暂停/恢复与无重复确认（横切保证）

- `TestPartitionAlignmentPausedInheritsPause`：消费者处于暂停时新增的分区在发布快照前
  即被置为 paused，暂停期间不发送 FLOW、不投递消息；`Resume()` 后所有分区统一开始投递。
- `TestPartitionAlignmentNoDuplicateAckOwner`：经历 3→5→2→6→4→7 的连续拓扑变化后，
  每个分区索引只解析到唯一的存活分区消费者，同一消息不可能被两个分区消费者重复确认。
- `TestPartitionAlignmentKeepsReceiveAndAckAvailable`：在 3→6→2→5 的连续对齐过程中，
  每次变化后所有分区索引都能经 `findPartitionConsumer` 路由到处于 `consumerReady` 的
  消费者（接收/确认不中断）；未被拓扑变化触及的分区 0 消费者实例全程保持不变。

## 性能/资源预算

`TestPartitionAlignmentNoAccumulationAndLatency`（64 分区主题）：

- 稳态对齐（分区集合不变）连续 200 次：断言 P95 < 800ms、P99 < 1500ms；
  常驻堆增长 ≤ 32MiB；分区消费者数量始终等于实际分区数，不随对齐次数累积。
- 全量创建路径（0 → 64 再反复重建）同样断言 P95 < 800ms、P99 < 1500ms。
- 具体数值通过 `t.Logf` 输出，可在 `-v` 输出中查看。

## 离线沙箱说明

若环境无法访问 `proxy.golang.org`（依赖模块未进入本地模块缓存），完整 `go test` 无法
编译。仓库外附带了一个仅依赖标准库、与生产对齐/加锁逻辑结构一致的独立复刻程序用于
在 `-race` 下验证并发设计，其全部场景（扩容、缩容再扩容、同数重建、失败回滚重试、
暂停继承、50 次并发关闭、200 次对齐的延迟与内存）均通过且无数据竞争。
