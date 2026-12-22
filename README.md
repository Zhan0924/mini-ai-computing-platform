# Mini AI Computing Platform · 迷你智算平台

在普通电脑上演示 GPU 整卡分配、排队、自动补位和故障恢复。默认 `node-a` 有 4 卡、`node-b` 有 2 卡。任务只能使用**同一台节点**的 GPU。这里的运行表示模拟占卡，不执行用户程序，不需要显卡或 Kubernetes。

## 启动

准备 Docker Engine 和 Docker Compose v2（支持 `--wait`），首次构建需要网络。克隆后在仓库根目录运行：

```sh
docker compose up --build -d --wait
```

打开 <http://127.0.0.1:8080>。端口冲突时在命令前加 `PORT=18080`。首次启动会创建专用数据库卷、初始化权限和表结构，然后启动 Worker、配置策略和 API。`migrate` 和 `configure` 正常结束后显示退出码 0。浏览器不需要 Node 环境。

```sh
docker compose ps -a
docker compose logs --tail=80 worker api migrate configure
docker compose down
```

`down` 保留数据；下次 `up` 继续使用同一批任务。**不要对需要保留数据的项目使用 `down -v`**。需要空白环境时可在所有命令中使用新的 `-p` 项目名，并改用空闲端口。内置数据库口令只供隔离的本地演示，未向主机发布数据库端口。没有用户登录，不要对外开放。

## 三分钟演示

1. 空库下用默认策略，不填时长。提交训练任务 4 卡、推理任务 2 卡，依次占满 a、b。
2. 提交预览任务 1 卡，应等待资源。完成第一个任务后，预览自动在 a 运行；取消预览，b 的任务不受影响。
3. 提交 1 卡、10 秒的任务，观察到期自动释放。计时从拿到 GPU 开始，不含排队。未指定时长时可手动完成或取消。
4. `docker compose stop worker`，再次提交。此时**已受理不等于已排队**，命令已持久化，但尚无任务结果。执行 `docker compose start worker`，观察回执更新。离线时到期的运行任务优先结算，迟到的取消不能覆盖完成。

## 实现与取舍

[架构图与原理详解](docs/architecture.md) · [单独查看系统总图（SVG）](docs/architecture.svg)。从 4 → 2 → 1 卡示例追踪提交、排队、释放和重放，再看双 Worker 如何避免重复分配，以及旧快照为何不会覆盖新状态。

```mermaid
flowchart LR
  UI[React 控制台] --> API[Go API]
  API -->|写命令和读快照| PG[(PostgreSQL 17)]
  PG -.->|通知与扫描| W[独立 Worker]
  W -->|状态、分配和回执同事务| PG
  W --> P[纯 Go 调度内核]
  R[离线回放] --> P
```

- API 和 Worker 同一镜像、不同进程和权限。Go 标准库 HTTP + pgx，React / TypeScript / Vite 构建后嵌入 API。PostgreSQL 同时提供持久化、事务、数据库时间和进程间通知，不另引入 Redis 或消息队列。
- 集群行锁串行化一次决策，物理槽位的唯一键保证同卡不能重复分配。先结算到期，再处理命令和补位。只有事务提交才看得到新的占用与结果。多 Worker 提供接管能力，不会让同一个集群的写吞吐线性增长。
- 默认 `skip-best` 按序跳过暂时放不下的任务，选剩余最少且够用的节点。这样小任务不必卡在大任务后，但可能让大任务长期等待。`strict-best` 遇到队首阻塞就停；`skip-first` 改为选首个可用节点。三者都不抢占。没有一种策略在所有负载下最优。

### V1.3 调度与排障

Worker 每次拿锁后最多领取 8 条已提交命令，不等凑批。每条都按新的数据库时钟结算到期、处理动作、补位、记录回执；整批一起提交。快照版本可能跳号，幂等重放仍返回原命令的结果。策略切换单独提交。长队列按可行卡数提取有序候选，严格 FIFO 不跳过队首。详见[事务协议和等价性说明](docs/technical-design.md)。

查看 `docker compose logs worker` 中的 `worker cycle committed`：

| 字段 | 口径 |
| --- | --- |
| `queueWait` | PostgreSQL 创建命令到本批查询快照内取时，含入站提交和领取前等待，不是 GPU 排队时长 |
| `commandWait` | 创建到该命令的裁决时刻，含批内等待，不含事务提交和 HTTP 轮询 |
| `batchId`、`batchIndex`、`batchSize` | 首条命令 ID、从 1 开始的位置及实际批量；纯扫描没有命令，批量为 0 |
| `lockWait`、`cycleTime` | 从尝试锁定到拿锁、到事务提交的耗时；同一批共享，按批次统计，不能逐命令相加 |
| `candidates` | 本次传入调度器的候选任务数，不是整个排队长度 |

升级使用 `docker compose up --build --wait --scale worker=2`，迁移 004 建立排队索引；大表建索引应安排维护窗口。旧版本可读取同一数据结构，应用回退无需删除索引。

### 策略切换与回放

运行中的栈可通过一次性管理命令切换策略。需 `uuidgen`；每次新变更换新 UUID，原命令结果不明时保留原 UUID 重试。切换不迁移已运行任务。

```sh
release=$(uuidgen)
docker compose run --rm --no-deps -e RELEASE_ID="$release" -e SCHEDULER_POLICY=strict-best configure
docker compose run --rm --no-deps api replay -workload B1
docker compose run --rm --no-deps api replay
```

回放不连接业务库。B1 看碎片、B2 看队首阻塞、B3 看持续超越、B4 看 Best Fit 反例。参见[固定输入、指标口径与预期](docs/verification.md)。

### HTTP

控制台将活动任务与任务历史分开展示。任务历史按提交 ID 倒序，每页 20 条；浏览旧页时新任务不会把当前页顶走。选择「回到最新」查看最新历史。历史按提交顺序而非结束时间排列。

| 读取方式 | 返回内容 |
| --- | --- |
| `GET /api/v1/snapshot?view=dashboard` | 同一数据库快照中的节点、全部排队与运行任务、`history` 终态首页 |
| 上述 URL 追加 `&generation=<UUID>&since=<revision>` | 代际和版本同时匹配时仅返回 `unchanged:true`、两项版本、`serverTime` 和 `oldestPendingAt`；任一变化即返回完整控制台视图 |
| `GET /api/v1/history?generation=<UUID>&before=<nextBefore>` | 仅当前租户的已完成和已取消任务；省略 `before` 从第一页开始。返回 `generation`、`revision`、`tasks`、`nextBefore` |

ID、版本和游标都按字符串传递。下一页不包含游标对应的任务；`nextBefore:null` 表示末页。非法参数返回 400，历史请求代际过期返回 409，客户端应重新拉取控制台。条件读取是按版本刷新，不是逐行事件流。未变化时仍更新服务器时钟与待办提示。

`GET /api/v1/snapshot` 读取同一版本的节点与任务。三个 POST 分别为 `/api/v1/tasks`、`/api/v1/tasks/{id}/complete`、`/api/v1/tasks/{id}/cancel`，后两者发送 `{}`。例（需要 curl、jq 和 uuidgen）：

```sh
base=http://127.0.0.1:8080/api/v1
generation=$(curl -fsS "$base/snapshot" | jq -r .generation)
key=$(uuidgen)
curl -i "$base/tasks" -H 'Content-Type: application/json' \
  -H "Idempotency-Key: $key" -H "X-Cluster-Generation: $generation" \
  -d '{"name":"preview","gpus":1,"durationSeconds":30}'
```

收到 202 时按 `Location` 查询回执直到 `APPLIED` 或 `REJECTED`，看 `result.statusCode` 和 `result.body`。超时用同键同参重放。资源不足属于成功受理，永久超出单节点上限才是错误。详细状态表见[技术方案](docs/technical-design.md)。

## 开发与验证

[V1.3 正式验收报告](docs/v1.3-acceptance.md) · [80 项集成测试用例](docs/integration-tests.md) · [首次测试与问题分析](docs/integration-report.md) · [初版验收报告](docs/acceptance-report.md) · [性能基线](docs/performance-report.md) · [V1.2 完整压测与一小时稳定性报告](docs/v1.2-performance-report.md)

**一键集成回归**：在仓库根目录运行 `bash scripts/test-integration.sh`。需要 Bash、Go 1.25+、Node 24+、npm、Python 3、Ruby（读取 YAML）、curl 和带 Compose v2 的 Docker。首次安装 Playwright 浏览器需要网络及系统依赖；可设置 `QA_BROWSER` 指向本机 Chrome 可执行文件。脚本使用独立项目、回环临时端口和一次性 PostgreSQL，退出时清理容器及卷，证据目录见终端 `Evidence:`。Docker 默认地址池耗尽时可指定未使用的私有网段，如 `QA_SUBNET=10.247.230.0/27`。

默认对并发抢卡、终态竞争、释放补位、队首顺序与同键写入各跑 20 轮；`QA_ROUNDS=1` 仅用于快速诊断。自动回归包括 Go 数据库测试、真实浏览器、双 API/Worker、故障注入与恢复、策略回放和 Job YAML 检查。Kubernetes 设计说明、真实设备和外部访问权限不由自动化验证。测试日志和页面截图仅用于本机分析，分享前请脱敏。

**性能和稳定性**（Node 24+、Docker Compose 2.24.4+）：每次创建独立栈，默认结果在 `test-results/`，可用 `--output 新目录` 指定位置。查看 `summary.json` 的结果和配套日志，不用短跑估算生产容量。

```sh
bash scripts/test-performance.sh --quick  # 小规模核对负载、历史分页及条件刷新
bash scripts/test-performance.sh          # 分档并发、积压、历史增长和对照读
bash scripts/test-stability.sh --quick    # 观察采样与回收路径
bash scripts/test-stability.sh --seconds 3600
```

**本地开发**：

本地建议 Go 1.25+、Node 24、npm。开发服务以 `DATABASE_URL` 指向各自权限的 PostgreSQL，依次启动 `go run . migrate`、`go run . worker`、`go run . api`。API 默认 8080，Worker 健康端口 8081；`HTTP_ADDR` 可覆盖。开发构建从 `web/dist` 提供页面，或在 `web/` 运行 `npm run dev`。生产构建使用 `go build -tags release -o platform .`。

```sh
(cd web && npm ci && npm test && npm run build)
go vet ./...
go test -race ./...
go run . replay -workload B4
```

真实数据库测试仅使用独立的空白测试库，测试用户需具备建 schema 和角色权限。以下容器只绑定回环地址，信任认证仅限一次性测试；测试后停止并移除。

```sh
docker run --rm -d --name mini-ai-test -p 127.0.0.1:55432:5432 \
  -e POSTGRES_HOST_AUTH_METHOD=trust -e POSTGRES_DB=platform_test postgres:17-alpine
docker exec mini-ai-test pg_isready -U postgres -d platform_test
# 等待上条命令显示 accepting connections 后执行
TEST_DATABASE_URL='postgres://postgres@127.0.0.1:55432/platform_test?sslmode=disable' \
  go test -race -tags integration ./...
docker stop mini-ai-test
```

另运行 `bash scripts/smoke.sh`（Bash、Docker Compose、curl、jq、uuidgen）。它使用独立随机项目、默认端口 18080，可设置 `SMOKE_PORT`；启动两个 Worker，验证队列、重复释放、离线受理、恢复、自动完成与策略切换，退出时仅移除该临时项目和卷。

需要浏览器集成验证时，先执行 `(cd e2e && npm ci && npx playwright install chromium --only-shell)`，再执行 `BROWSER_TEST=1 bash scripts/smoke.sh`。普通 push 和 PR 只触发静态检查、单元测试和构建；数据库、Compose 和浏览器测试仅在手动运行 Verify 工作流并勾选 `integration` 时触发。

## 边界与扩展

当前是单集群、本地租户演示，不提供生产身份认证、跨集群迁移、数据库高可用、真实设备遥测或硬件执行。控制台限制历史页大小，但活动队列、历史存储和兼容全量接口没有上限，长时间运行仍需归档和背压。GPU 分配率不等于硬件计算利用率。

- [调度、拓扑、执行、租户和多集群如何演进](docs/evolution.md)
- [Kubernetes 接入与 Pending 排障](docs/kubernetes.md) · [GPU Job 示例](docs/gpu-job.yaml)
- [AI 使用与验证说明](docs/ai.md)
