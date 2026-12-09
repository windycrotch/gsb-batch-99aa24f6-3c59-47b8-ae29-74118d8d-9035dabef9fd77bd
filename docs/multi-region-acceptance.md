# 多区域清单查询的收敛性与本地验收

本文说明 `ibm_is_vpc`、`ibm_is_instance`、`ibm_cos_bucket` 三张表在区域矩阵驱动下的
多区域盘点行为，以及如何用**本地可构造的假 IBM Cloud 端点 + 固定资源样例**复现
正常、限流、取消三种场景，不依赖真实账号凭据。

## 1. 问题与修复对应关系

题面中的三类现象在初始快照源码里都有明确对应：

| 现象 | 根因（修复前） | 修复 |
| --- | --- | --- |
| 某些区域资源整段缺失、不同区域资源串到同一行 | `ibm_cos_bucket.listBucket` 用 `GetDefaultIBMRegion`（连接配置的第一个 pattern / 环境变量 / 默认 `us-south`）建 COS 客户端，而不是用服务实例矩阵项里的 `region`；矩阵项 `region` 来自 CRN，却被忽略 | `listBucket` 改为读取矩阵 qual `region`；`cosService` 强制区域非空并以 `cos:<region>` 为缓存键；所有 COS hydrate 用 `cosBucketRegion` 安全解析 `LocationConstraint`（nil 不再 panic，`-smart` 后缀照旧裁剪） |
| 同一账号服务实例清单在一次查询里被反复拉取 | 矩阵缓存 `ServiceInstanceList` 与 CRN 缓存 `listAllServiceInstances` 两层、且矩阵函数在错误时 `panic`；缺少生命周期级去重与重试边界 | `BuildServiceInstanceList` 与 `listAllServiceInstances` 全部改为类型安全缓存读取（错类型丢弃重建，绝不类型断言 panic）；CRN 拉取走 `inventory.Do` 重试；矩阵/CRN 双层缓存保证一次查询生命周期内底层 `/v2/resource_instances` 只调用一次，重复查询复用连接缓存 |
| 取消后下一次查询报错或返回空、出现类型断言失败 | 所有连接工厂都用 `cachedData.(*ConcreteClient)`  unchecked 断言；缓存键虽多含区域但缓存值一旦类型不符（或被异常路径写入异物）即 panic；列表调用不传播 ctx、无重试边界 | 新增 `ibm/cache_typed.go` 的泛型 `cachedService[T]`（错类型 → 记录日志 + `Delete` + 重建）；新增 `ibm/inventory` 包：`Registry`（单飞 + 类型安全）、`Do`（429/5xx/瞬时错误指数退避，ctx 取消立即穿透、耗尽返回 `ErrRetryExhausted`/`RegionError`）、分页 lister（每页独立重试，错误带区域名显式失败）；三个列表函数改用 `inventory.StreamVPCPages/StreamInstancePages/StreamCOSBuckets`，请求全部 `WithContext` |
| `region` 列在 SDK v6 下恒为 NULL（区域归属无法在结果行体现） | `region` 列用 `Hydrate: getRegion`（返回标量字符串）但未声明 `Transform`，于是套用插件级默认 `transform.FromGo().NullIfZero()`；该链的 `FieldValueGo` 会在 hydrate 结果（字符串）上按列名找 `Region` 字段，找不到即返回 nil，最终列为 NULL。同样问题影响所有区域矩阵表的 `region` 列与服务实例标量 hydrate 列 | 为全部 11 个 `region` 列及 3 个服务实例 ID/CRN 标量 hydrate 列显式加 `Transform: transform.FromValue()`，直接使用 hydrate 返回的标量（与 `account_id`、`tags` 列一致） |

关键不变量：

1. **每行只归属矩阵区域**：SDK 为每个矩阵项克隆 `QueryData` 并把矩阵键写入 `EqualsQuals`；
   `region` 列 hydrate `getRegion` 读的就是该 qual。生产入口测试 `TestMultiRegion` 逐行
   校验区域列与资源 ID 中编码的区域一致，并与 8 个单区域查询的并集做集合比对（A8）。
2. **账号清单一次生命周期一次**：`TestServiceInstanceCatalogOnce` 与 `TestMultiRegion`
   中断言假端点 `/v2/resource_instances` 计数为 1。
3. **重试边界局部化**：重试只发生在“某区域的某一页”调用内；区域扇出由 SDK 矩阵执行器
   一次性发起，重试不会重跑矩阵、不会重新拉账号清单、不会触碰其他区域。负向测试用
   路由计数器证明：被限流区域恰好尝试 N 次，其他区域仍各只有 2 次分页请求。
4. **取消不污染连接**：客户端只在构造成功后入缓存（SDK 构造函数不发起网络 I/O，不存在
   “半成品写缓存”窗口）；取消中断的是进行中的 HTTP 请求，`http.Transport` 与 SDK 客户端
   可安全复用。`TestCancelDuringConnect` 取消后在同一插件实例/连接缓存上重查，返回
   完整 1600 行；`TestClientCacheTypeMismatchRecovery` 直接向缓存注入错误类型值，
   验证工厂丢弃并重建、无 panic。

## 2. 固定样例与假端点

假端点位于 `ibm/fakeibm/server.go`（包 `fakeibm`，仅用标准库 + `httptest`），
固定样例由 `fakeibm.NewFixtures(fakeibm.DefaultRegions, 200)` 生成：

- 8 个区域（均在插件 `Regions()` 合法列表内）：
  `us-south, us-east, eu-de, eu-gb, jp-tok, au-syd, ca-tor, br-sao`；
- 每区域 200 个 VPC（`vpc-<region>-001..200`，CRN 含区域与固定账号 ID）；
- 每区域 200 台实例（`ins-<region>-001..200`，zone `<region>-1`）；
- 每区域 200 个 COS 桶（`bucket-<region>-001..200`，XML `LocationConstraint=<region>`）；
- 账号服务实例清单：每区域 1 个 `cloud-object-storage` 实例（CRN 第 4/5 段分别为
  服务类型与区域），外加 `is`、`kms` 两个非 COS 实例（验证矩阵守卫跳过）。

假端点路由：

| 方法/路径 | 对应真实 API | 行为 |
| --- | --- | --- |
| `POST /identity/token` | IBM IAM 令牌 | 返回固定 `access_token` JSON（go-sdk-core 与 COS IAM provider 都接受），计数 `iam_token` |
| `GET /v2/resource_instances` | resource-controller 账号清单 | 返回 10 条固定 CRN，计数键 `resource_instances` |
| `GET /vpc/<region>/v1/vpcs?limit=&start=` | VPC ListVpcs | 按 `limit`（默认 100）/数字 `start` 偏移分页，`next.href` 带 `start=<end>`；200 条 => 2 页 |
| `GET /vpc/<region>/v1/instances` | VPC ListInstances | 同上 |
| `GET /cos/<region>/?extended` | COS `ListBucketsExtended` | 返回 S3 XML `ListAllMyBucketsResult`，200 个桶 |

所有路由都有原子计数器，键为 `<route>:<region>`（如 `vpcs:eu-de`、`cos:eu-de`），
可用 `srv.Count(key)` / `srv.CountsSnapshot()` 断言调用次数。

### 端点覆盖环境变量

测试辅助 `newAcceptanceHarness` 会自动设置；手工构造时设置：

```bash
export IBM_FAKE_ENDPOINT="http://127.0.0.1:<port>"   # 单一总开关，派生下列全部地址
# 也可分别覆盖：
# IBM_VPC_ENDPOINT_TEMPLATE="http://127.0.0.1:<port>/vpc/{region}/v1"
# IBM_RESOURCE_CONTROLLER_ENDPOINT="http://127.0.0.1:<port>"
# IBM_IAM_TOKEN_URL="http://127.0.0.1:<port>/identity/token"
# IBM_COS_ENDPOINT_TEMPLATE="http://127.0.0.1:<port>/cos/{region}"
export IBMCLOUD_API_KEY="fake-api-key"
# 测试用快速重试（生产默认 4 次、100ms 起指数退避 + 抖动）：
export IBM_RETRY_MAX_ATTEMPTS=4 IBM_RETRY_BASE_DELAY_MS=1 IBM_RETRY_JITTER=0
```

`IBM_FAKE_ENDPOINT` 下 VPC/COS 的区域路径前缀与假服务器路由一一对应；连接配置 HCL
使用 8 区域矩阵：

```hcl
api_key = "fake-api-key"
regions = ["us-south", "us-east", "eu-de", "eu-gb", "jp-tok", "au-syd", "ca-tor", "br-sao"]
```

## 3. 三种场景的构造方式

### 3.1 正常多区域（A1/A2/A3/A8）

`TestMultiRegion`（`ibm/acceptance_test.go`）通过 `plugin.Server(Plugin)` 启动**真实插件
入口**，用 SDK 的 `anywhere.LocalPluginStream` + `PluginServer.CallExecuteAsync` 在进程内
执行 `ibm_is_vpc` / `ibm_is_instance` / `ibm_cos_bucket` 查询（与 main.go 的 `PluginFunc`
、TableMap、矩阵、hydrate、transform 完全同一条链路），随后：

- 断言三张表各 1600 行、每区域恰好 200 行、无重复、区域列与资源 ID 前缀一致；
- 断言 VPC/实例每区域恰好 2 个分页请求；COS 查询后 `resource_instances` 计数为 1；
- 对每个区域发 `region = '<r>'` 的 qual 查询，8 个单区域结果 ID 并集与多区域结果集合
  完全相等（A8）。

### 3.2 限流 / 瞬时错误与重试边界（A6/A7）

用 `Server.Script(key, fakeibm.NewScript(Fault{...}, ...))` 给路由键安装**有序故障序列**，
每个请求按序消费一个 `Fault`（可设 `Status`、`Delay`、`RetryAfter`、`Body`），序列耗尽后
恢复正常样例：

- **收敛**：`vpcs:eu-de` 安装两个 `429 Retry-After: 0`。重试层（每页独立）第 3 次成功，
  整查询仍返回 1600 行；`vpcs:eu-de` 总命中 4（2 次故障尝试 + 成功首页 + 第 2 页），
  其余 7 个区域各 2 次——重试没有放大到其他区域。
- **耗尽显式失败**：同一路由安装 4 个 `429` 并把 `IBM_RETRY_MAX_ATTEMPTS=3`。查询返回
  包含 `eu-de` 与 `retry attempts exhausted`/`429` 的错误（经 SDK 错误通道到达流），
  且没有任何 eu-de 行被静默流式返回；`vpcs:eu-de` 恰好 3 次尝试，其他区域仍各 2 次。

核心重试语义另有 `ibm/inventory/inventory_test.go` 覆盖（成功收敛、耗尽包装
`ErrRetryExhausted`、400 立即失败、ctx 取消不重试、状态码/传输错误分类、退避与
Retry-After）。

### 3.3 取消与后续复用（A5）

`TestCancelDuringConnect`：

1. `hold := srv.HoldKey("vpcs:eu-de")` 安装阻塞门；假处理器进入该路由时关闭
   `hold.Entered()`，然后等待 `hold.Release()` 或请求 `r.Context().Done()`；
2. 发起带可取消 ctx 的全量 VPC 查询，等待 `Entered`（确认取消发生在真实在途请求上）；
3. `cancel()`，断言查询以 `context canceled` 类错误结束；
4. `hold.Release()` 后，用**同一个插件服务器、同一个连接缓存**再发一次全量查询，
   断言成功返回 1600 行且区域归属正确——证明已建立客户端被安全复用、无类型断言失败。

`-race` 下重复 10 次由探针命令保证无数据竞争。另有
`TestClientCacheTypeMismatchRecovery` 直接向 `ConnectionCache` 的
`vpc:<fake-endpoint>/vpc/eu-de/v1` 键注入字符串异物，再调用生产 `vpcService`：
断言不 panic、异物被丢弃、重建客户端能列出 200 条、第二次调用复用同一指针。

### 3.4 手工搭建假端点（不经过 Go 测试）

`fakeibm.Server` 就是普通 `httptest.Server`，可在任意 Go 程序里三行拉起：

```go
fx := fakeibm.NewFixtures(fakeibm.DefaultRegions, 200)
srv := fakeibm.NewServer(fx)
defer srv.Close()
fmt.Println(srv.URL) // 例如 http://127.0.0.1:54321
// 限流：srv.Script("vpcs:eu-de", fakeibm.NewScript(fakeibm.Fault{Status: 429, RetryAfter: "0"}))
// 取消：h := srv.HoldKey("vpcs:eu-de"); <-h.Entered(); ... cancel client ...; h.Release()
// 计数：srv.Count("vpcs:eu-de")
```

## 4. 验收命令

依赖已在本机模块缓存中时可离线运行（`GOPROXY=off`）；首次拉依赖可用
`GOPROXY=https://goproxy.cn,direct`。

```bash
# 题面 toolchainProbes 给出的三条探针
go test ./ibm/... -run TestMultiRegion -count=5
go test ./ibm/... -bench BenchmarkMultiRegion -benchtime=10x -count=3
go test ./ibm/... -run TestCancelDuringConnect -count=10 -race

# 完整验收（含限流、目录一次、错类型恢复、P95 SLO 与 inventory 单测）
go test ./ibm/... -count=1 -v

# 仅核心包单测
go test ./ibm/inventory/ -count=1
```

Makefile 提供等价目标：`make acceptance`、`make bench`、`make race-cancel`、`make test`。

## 5. 性能预算与实测

规模固定为 8 区域 × 每区域 200 条（共 1600 行；VPC/实例每页 100 条 => 每区域 2 页，
8 区域由 SDK 矩阵执行器并发）。`TestPerformanceSLO` 连续执行 25 次真实插件入口查询并
输出 min/p50/p95/max：

- A3 端到端 P95 预算 ≤ 3s（断言强制执行）；
- A4 去掉首次冷启动后的 warm 重复查询 P95 预算 ≤ 800ms（非 race 构建强制断言；
  `-race` 构建下阈值放宽到 3s 以避免插桩失真，真实预算由普通构建与 Benchmark 观测）。

> 实测数据在本次验收运行后填入：见文末“实测记录”。

## 6. 不依赖真实凭据的说明

所有测试只访问 `httptest` 本地端口；`IBMCLOUD_API_KEY=fake-api-key` 仅用于通过
配置读取与 authenticator 构造，假 IAM 不校验密钥。仓库原有的其他表与服务构造函数
保持不变，全量 `go build ./...` 通过；未引入任何需要真实账号的集成测试。
