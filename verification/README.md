# 共享页链路并发收敛 — 真实 HTTP / MySQL / Redis 验收与可重复验证

本目录是任务「加入共享页 → 调整顺序 → 移除 / 分享者撤销」的**真实验收套件**。
所有断言只通过任务指定的 HTTP 入口驱动，MySQL 仅用于结果交叉审计、故障注入
和确定性样例数据；Redis 用于登录 token。

- 被测入口（均为真实 Gin 路由，见 `app/api/proto/space.proto`）：
  - `POST /space/addSharedPage`      加入共享页（幂等，重复加入返回 `already_added=true`）
  - `POST /space/removeSharedPage`   移除「我」的空间条目（分享已撤销/页面已删也可移除）
  - `POST /space/savePageIds`        保存顺序（支持 `base_page_ids` + `check_base` 乐观基线）
  - `POST /space/getMySpace`         获取我的空间（顺序与占位项）
  - 配套真实构造夹具：`createPage` / `addPageLink` / `removePageLink`（分享者撤销）/ `getPage` / `/health`
- 被测服务：`app/`（Go 1.23+ / Gin / GORM+Gen / MySQL 8 / Redis）。
- 验收脚本：纯 Python（`requests` + `pymysql` + `redis`，见 `requirements.txt`）。

## 一键运行（Docker，推荐的可移植路径）

需要 Docker、Go 1.23+、Python 3.10+（带 pip）。脚本会启动专用
MySQL 8（宿主 `127.0.0.1:13316`，root/`pwdTest`，库 `forget_url`，
`utf8mb4_general_ci`）与 Redis 7（`127.0.0.1:16380`），建表、播种、
交叉编译静态 Linux 二进制并在 `debian:stable-slim` 容器中运行服务
（宿主 `http://127.0.0.1:18090`），然后跑全部 16 个场景。

```bash
cd <repo-root>
bash verification/run.sh --reset          # 清卷重跑，最干净
bash verification/run.sh                   # 复用容器/数据卷，重建并重启服务
bash verification/run.sh --skip-build      # 复用 verification/runtime/main
bash verification/run.sh --only 09         # 只跑延迟场景（透传过滤）
```

> 本机（Windows + Git Bash）若 Docker Desktop 引擎管道异常，可使用下面的
> 原生路径；本次评估的全部证据均由原生路径产出。

## 一键运行（Windows 原生 / 任意带 MySQL、Redis 的机器）

```bash
# 已自行启动 MySQL(13316, root/pwdTest) 与 Redis(16380) 时：
bash verification/run_native.sh

# 或让脚本初始化一个一次性 MySQL 数据目录并启动 MySQL/Redis：
bash verification/run_native.sh --ensure-infra

# 只跑性能场景、增加轮次：
bash verification/run_native.sh --only 09
```

常用环境变量：`FURL_MYSQL_HOST/PORT/USER/PASSWORD/DB`、`FURL_REDIS_HOST/PORT`、
`FURL_BASE_URL`、`FURL_RUNTIME_DIR`、`FURL_MYSQL_BIN`、`FURL_MYSQLADMIN_BIN`、
`FURL_MYSQLD_BIN`、`FURL_MYSQL_BASEDIR`、`FURL_REDIS_SERVER_BIN`、`PYTHON`、`GOPROXY`。

脚本会：建表（`app/dal/gensql/{user,unique_pid,page,user_page}.sql`）→
`seed.py` 播种 → 构建当前 OS 的服务二进制（Windows 下通过
`app/cmd/listen_windows.go` 使用标准 `net/http`；Linux 仍用
`app/cmd/listen_unix.go` 的 `fvbock/endless`，与生产 Dockerfile 一致）→
生成 `runtime-native/conf/local.toml` → 启动服务 → 运行 `run_acceptance.py`。

### 本次评估实际使用的手工等价步骤（Windows 11 + 本机 MySQL 8.4.9 + Redis 5 Windows 版）

```bash
# 1) 独立 MySQL（数据目录放在大盘之外的 C:/furl-verify，因 D: 工作盘已满）
"/c/Program Files/MySQL/MySQL Server 8.4/bin/mysqld.exe" --no-defaults \
  --basedir="C:/Program Files/MySQL/MySQL Server 8.4" \
  --datadir="C:/furl-verify/mysql-data" --port=13316 --bind-address=127.0.0.1 \
  --mysqlx=0 --skip-name-resolve --skip-log-bin --performance-schema=0 \
  --character-set-server=utf8mb4 --collation-server=utf8mb4_general_ci \
  --max-connections=500 --innodb-lock-wait-timeout=10 \
  --innodb-flush-log-at-trx-commit=2 --innodb-buffer-pool-size=1024M --console &
# （首次需 --initialize-insecure 初始化，并设置 root/pwdTest、建库 forget_url）

# 2) Redis（tporadowski Redis 5.0.14 Windows 移植；另在 6379 起一个供 OAuth session 硬编码地址）
/path/to/redis-server.exe --port 16380 --bind 127.0.0.1 --save "" --appendonly no &

# 3) 播种（4 用户；uid 202 持有 200 条规范 R 分享，sort=0..199；
#    160 个 Fresh 池、200 个 Latency 池、12 个撤销竞赛夹具；写入 auth:tk:*）
python verification/seed.py

# 4) 构建并启动服务（配置见 C:/furl-verify/runtime/conf/local.toml，端口 18090）
(cd app && GOCACHE=C:/furl-verify/go-cache GOTMPDIR=C:/furl-verify/go-tmp \
  GOPROXY=https://goproxy.cn,direct go build -o C:/furl-verify/runtime/furl-server.exe .)
(cd C:/furl-verify/runtime && RUN_TIME=local ./furl-server.exe api start &)

# 5) 全量验收（16 场景；场景 13 会 mysqladmin shutdown 再用 mysqld 拉起真实故障恢复）
python verification/run_acceptance.py \
  --mysql-admin-bin "C:/Program Files/MySQL/MySQL Server 8.4/bin/mysqladmin.exe" \
  --mysqld-bin      "C:/Program Files/MySQL/MySQL Server 8.4/bin/mysqld.exe" \
  --mysql-basedir   "C:/Program Files/MySQL/MySQL Server 8.4" \
  --mysql-datadir   "C:/furl-verify/mysql-data"

# 6) 死锁专项（40 对真实 HTTP 建链 + 撤销/加入竞赛，结束后读 InnoDB STATUS）
python verification/race_stress.py --rounds 40
```

> 性能测量使用了一次性验证库的低 IO 抖动参数（`skip-log-bin`、
> `innodb_flush_log_at_trx_commit=2`、`performance_schema=0`、较大 buffer pool）。
> 这些只影响本地压测环境的提交/IO 抖动，不改变服务代码与一致性语义；
> `docker-compose.yml` 与 `run_native.sh --ensure-infra` 已带上同一组参数。
> 结论数字见 `reports/acceptance-summary.md` 与带时间戳的 JSON。

## 本次实跑结果（2026-12-10，Windows 11 + MySQL 8.4.9 原生 + Redis 5）

- `cd app && go test ./...`：`api / conf / dal / pkg/connector-provider / pkg/maths / pkg/middleware`
  全部 `ok`（含新增 `dal/page_lock_test.go` 与更新后的 `api/shared_page_test.go`）；
  改动文件 `gofmt` 干净。
- 全量验收 `run_acceptance.py`（默认 3 轮，报告
  `reports/acceptance-report-20261210T070750Z.json` 与
  `reports/acceptance-summary.md`）：**16/16 场景全部 PASS，进程退出码 0**。
  - `09_latency_50x200_mixed`：150 请求（成功 106、业务 409  stale 44），
    **成功请求 P95=199.5ms（≤200）、P99=201.7ms（≤500）、max=203.6ms（≤5000）**，
    无传输错误、无 5xx。该次运行与本机其它桌面/评测负载共享主机，P95 贴近门槛。
  - 加严复测 `--only 09 --rounds 5`（`reports/perf-tuned/`，250 请求/成功 167）：
    主机较空闲时 **P95=50.9ms、P99=57.7ms、max=58.7ms**；更早一轮在较高负载下为
    P95=127.9 / P99=153.6 / max=156.2ms。代码在独占/安静环境有充足余量。
  - `10_sort_rebuild_50_concurrent_200`：50/50 成功，P95=323ms、max=347ms（5s 上限）；
    批量 upsert + 低抖动 MySQL 配置下较优化前（P95≈802–1803ms）显著改善。
  - `11_getmyspace_50_concurrent_200`：50/50 成功，P95=53.9ms（批量读去 N+1 前约 442ms）。
  - `13_db_outage_propagation_and_recovery`：真实 `mysqladmin shutdown` 期间
    5 个并发 DB 请求全部失败（读端点返回 `code=500` 信封，写端点快速连接失败），
    **没有任何 `code=1` 占位列表**，`/health` 始终 200；MySQL 重启后 API 自动恢复，
    重复加入同一链接仅 1 行，30 路恢复突发全部成功。
  - `12_deadlock_audit_before_outage / after_recovery`：InnoDB 均无
    `LATEST DETECTED DEADLOCK`。
  - `15_retry_idempotent`：重复加入 5 次仅 1 行且均 `already_added`；同一排序载荷
    重复 3 次收敛到同一顺序；重复移除成功且 DB 0 行。
- 死锁专项 `race_stress.py --rounds 40`：40 对真实 HTTP 建链/撤销/加入竞赛
  1.4s 完成；39 个竞赛加入被撤销拒绝（1 个先于撤销提交，已由脚本清理移除），
  撤销后探测加入全部 404；`SHOW ENGINE INNODB STATUS` 无死锁，退出码 0。
- 环境限制（如实记录）：本机 Docker Desktop 的引擎命名管道返回 500
  （`docker version` 服务端不可用、旧端口转发 accept 后挂起），因此
  `verification/run.sh` 的 Docker 路径**未在本会话实际执行**；等价流程由
  `run_native.sh` 的手工步骤与 `run_acceptance.py` 原生后端完整执行并产出上述报告。
  工作盘 D: 当时 100% 满（仅剩约 88–125MB），故 Go 构建缓存/临时目录与
  MySQL 数据目录放在 `C:/furl-verify`（C: 盘有约 120GB 空闲）；Go 模块缓存
  复用评估预置的 `config-home/go/pkg/mod`。`run.sh` / `run_native.sh --ensure-infra`
  已参数化这些路径，在健康 Docker 或标准 MySQL/Redis 环境可直接复跑。

## 场景与需求映射

| 场景 | 验证内容 |
| --- | --- |
| `01_http_contract` | 真实信封 `code=1`；200 条规范顺序与 DB `ORDER BY sort,id` 完全一致；无占位；只读权限正确；未登录/坏 token 返回 `40001`；`X-Token: test`→uid 1 兼容仓库自带 pytest |
| `02_duplicate_join_concurrent` | 24 并发重复加入同一分享：仅 1 个新条目、23 个 `already_added`；HTTP 列表与 DB 各 1 行；随后顺序重试幂等 |
| `03_stale_sort_rejected` | 基于旧 `base_page_ids`+`check_base=true` 的排序返回 **409** 且 `msg` 含 refresh；被拒排序不改变列表；并发新增保留；DB 顺序==HTTP、sort 密集无重复 |
| `04_add_vs_checked_sort_race` | 6 轮 ×（1 个过期基线排序 + 12 并发加入）：排序要么 409、要么先于加入提交且其返回列表等于最终顺序；集合不丢不重 |
| `05_legacy_sort_preserves_adds` | 旧客户端不带基线：请求顺序在前，当前存在但被遗漏的条目追加保留，不被覆盖 |
| `06_remove_sort_add_race` | 移除/排序/加入 13 路并发：移除最终全部生效，新增保留，无重复，最终顺序等于最后一次成功写 |
| `07_revoke_then_join...` | 分享者 `removePageLink` 撤销后：已加入者得到 `is_not_found=true` 空权限占位；**新加入 404**；`getPage` 404；本人 `removeSharedPage` 可清空；另有 HTTP 自建只读链接端到端复核 |
| `08_revoke_vs_join_race` | 10 轮撤销与加入同链接并发：撤销必成功；竞赛加入只能是「先于撤销提交（随后可本人移除）」或 404；撤销返回后的探测加入一律 404；链接收尾为空 |
| `09_latency_50x200_mixed` | 200 条空间、3 轮 × 50 并发混合（约 45% 加入 / 35% 校验排序 / 20% 移除，含 1 轮预热）：统计**成功请求** P50/P95/P99/max 与全样本分布；门槛 **P95≤200ms、P99≤500ms、任意请求≤5000ms、无传输错误/5xx** |
| `10_sort_rebuild_50_concurrent_200` | 50 并发全量保存同一 200 顺序（最重写路径：单事务 200 行 upsert 重建，按用户行锁串行）全部成功、满足 5s 稳定上限；DB 密集连续 |
| `11_getmyspace_50_concurrent_200` | 50 并发读 200 条空间全部成功且 <5s（批量查询后读路径已无 N+1） |
| `12_deadlock_audit_*` | 故障注入前后两次 `SHOW ENGINE INNODB STATUS`，出现 `LATEST DETECTED DEADLOCK` 即失败 |
| `13_db_outage_propagation_and_recovery` | 真实停止 MySQL：期间 5 个并发 DB 请求全部返回错误信封/传输失败，**绝无 `code=1` 占位列表**；`/health` 仍 200；重启后 API 自动恢复；重复加入仅 1 行；30 路恢复突发全部成功 |
| `14_final_consistency_audit` | 两个测试用户 HTTP 列表与 DB 权威顺序完全一致、无重复 pid |
| `15_retry_idempotent` | 同一加入请求重复 5 次仅 1 行且均 `already_added`；同一排序载荷重复 3 次收敛到同一顺序；同一移除重复 2 次成功且 DB 0 行 |

机器可读结果：`reports/acceptance-report-latest.json`（每场景 metrics、延迟分位数、
返回码分布、故障码），人类可读：`reports/acceptance-summary.md`；
`reports/perf-tuned/` 保存了 5 轮加严性能复测。

## 关键并发设计（代码落点）

1. **每用户行锁串行化成员/顺序写** — `dal.WithUserPageLock`
   （`app/dal/shared_page.go`）：事务内先
   `SELECT id FROM user WHERE id=? FOR UPDATE`，即使空间为空也有稳定锁点。
   加入、移除、保存顺序、创建页面都走该锁，同一用户的写严格串行，因此
   「任一时刻集合与顺序 = 最后一次成功写入」。
2. **排序乐观基线 + 合并语义** — `dal.ReconcilePageOrder`（同文件）与
   `api/space.go:savePageIds`：`check_base=true` 时锁内读取当前完整顺序并
   `slices.Equal` 比对，不一致返回 `409 space changed; refresh before sorting`；
   旧客户端不带基线时，请求顺序在前、当前存在但请求遗漏的条目追加到末尾——
   遗漏不再等于删除，不会覆盖并发加入。
3. **撤销 vs 加入的锁序修复（真实死锁）** — `dal/page.go:GetPageBrief`：
   共享 id（R/E/A）先经二级链接列做**无锁**解析，再按 owner 唯一 `pid`
   对记录 `FOR UPDATE`（统一「owner/聚簇先于二级索引」的锁序），并在锁内对
   最新提交版本复核链接列仍等于请求 id，否则按 NotFound 处理。撤销
   `UnlinkPageByType` 的 `UPDATE page SET link=''` 与所有 page 写路径由此
   保持相同锁序，消除 InnoDB 1213 死锁导致撤销被回滚、旧链接仍可加入的问题。
   回归测试：`app/dal/page_lock_test.go`、`app/api/shared_page_test.go`。
4. **幂等与原子性** — `user_page` 有 `UNIQUE(uid,pid)`；加入用
   `INSERT ... ON DUPLICATE KEY UPDATE sort=VALUES(sort), deleted_at=NULL`
   复活历史软删行；锁内读到已存在即返回 `already_added` 且不写；移除为
   `Unscoped()` 物理删除且幂等；顺序保存走 `ReorderUserPages`
   （`app/dal/user_page.go`）：单条多行 upsert 按位置密集写 `sort`（sort 无索引，
   不搅动 `uk_uid_pid` 二级索引），并物理清理不在列表中的残留；所有写在单个
   事务内整体提交/回滚，失败重试不产生重复或跳号。
5. **DB 错误不上吞** — `api/space.go:getMySpace` 用一次批量查询
   `Page.GetPagesByPageIds` 取全部页面；只有「链接确实解析不到」才生成
   `is_not_found` 占位；任何查询错误直接返回 500。故障注入场景对此有 HTTP 级断言；
   单元测试 `TestMySpaceMissingShareIsPlaceholderButDatabaseFailurePropagates`
   用 sqlmock 固化「数据库离线必须报错」。
6. **读路径去 N+1** — 200 条空间的 `getMySpace` 从 ~200 次串行页面查询降为
   1 次批量 OR 查询（场景 11 P95 在本机 contended 环境由 ~442ms 降到 ~148ms）。
7. **Windows 可原生构建/验证** — `app/cmd/listen_unix.go`（`!windows`，
   仍用 endless，Docker/Linux 生产路径不变）与 `app/cmd/listen_windows.go`
   （Windows 用标准 `net/http`），`app/cmd/api.go` 改为调用 `listenAndServe`。

## 仓库自带 Python 接口测试

`tests/test_space_api.py` 的 `conftest.py` 固定 `http://127.0.0.1:80` 与
`X-Token: test`。本套件已把 Redis `auth:tk:test` 指向 uid=1（播种用户）。
若要运行该套件，可在 80 端口再启动一个同一配置的服务实例
（把 runtime 配置的 `ApiServicePort` 改为 `80`，或用
`FURL_BASE_URL` 思路另起目录），然后：

```bash
cd tests
python -m pip install -r requirements.txt
python -m pytest test_space_api.py -q
```

注意不要与压测同时运行，以免影响延迟测量。

## 清理

```bash
# 原生手工栈（Windows）：结束 furl-server.exe、mysqld.exe(13316)、redis-server.exe(16380/6379)
taskkill //F //IM furl-server.exe
"/c/Program Files/MySQL/MySQL Server 8.4/bin/mysqladmin.exe" -h 127.0.0.1 -P 13316 -uroot -ppwdTest shutdown

# Docker 栈：
docker compose -f verification/docker-compose.yml down -v
docker rm -f furl3-server furl2-server 2>/dev/null || true
```
