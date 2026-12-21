# Mini AI Computing Platform｜技术方案

**状态：待评审，仅设计，不代表功能已实现。** 面向 7 个自然日独立交付。配套：[扩展边界与演进路线](evolution.md) · [调度实验、验收与交付](verification.md) · [Kubernetes 接入与排障](kubernetes.md) · [Job 示例](gpu-job.yaml)。

## 1. 决策与范围

平台需要回答三个问题：为什么一个任务现在能运行或必须等待？某张 GPU 此刻归谁？两个进程同时操作时，能否得到同一个答案？演示以单集群、整卡、非抢占、手动或定时结束为边界。任务不是可执行脚本；`RUNNING` 表示模拟占卡，不代表有真实算力消耗。

| 已确认的选择 | 直接影响 | 不作的承诺 |
| --- | --- | --- |
| Go + PostgreSQL，React + TypeScript + Vite | 应用可多副本；前端构建后由 Go 同源托管；Compose 复现 | 不靠进程内互斥实现跨实例安全，不提供数据库高可用 |
| 同时深入 A 和 B | 用真实 PostgreSQL 验证竞争与恢复；用同一调度内核回放策略 | 不把增加中间件或堆积算法当成工程深度 |
| API 与 Worker 从第一版起分进程部署 | API 持久受理，Worker 负责唯一的业务写路径；可独立重启与扩容 | 受理不等于执行；单集群内的决策仍串行 |
| 调度、资源、执行、租户和多集群均需可演进 | 接口、数据隔离键、兼容迁移和扩展测试先定义 | 不在第一版同时建设五套生产级子系统 |
| 默认跳过暂时放不下的任务，Best Fit 选节点；部署时可换策略 | 保留单节点较大的空闲容量，允许小任务先运行 | 不承诺大任务等待上界，也不强制预留 GPU |
| 手动完成、取消和可选时长并存 | 从实际分配开始计时；服务离线仍计时；到期完成优先于取消 | 不按排队时长扣除运行时间，不补演离线期间未发生的调度 |
| 个人私有仓库，不邀请协作者 | 设计 PR 与实现 PR 分离，交付前另核实审阅渠道 | 私有链接不是面试官的只读授权 |

**必做边界。** 固定 `node-a` 4 卡、`node-b` 2 卡。用户提交名称和正整数卡数；合法但当前放不下的任务排队。单任务只能用一台节点的卡，卡不必连续。5 或 6 卡即便整个集群够也永远无法满足，应拒绝而不是永久排队。任意任务只进入一次终态；释放和后续调度必须同时可见。查询和操作都走真实 API。

**本方案建议的默认值**（可在 PR 调整）：名称去两端空白后 1–64 个 Unicode 码点，允许重名、拒绝控制字符；可选运行时长 1–86400 整秒；扫描周期 1 秒，页面每 2 秒刷新。单用户本机演示，不做账号、租户、抢占、任务优先级、异构 GPU、跨机训练或自动扩缩容。模拟器不直接调用 Kubernetes。若面向共享网络，必须先增加认证、资源归属、授权、限流和审计。

## 2. 调研结论与技术选型

| 问题 | 可行替代 | 取舍与依据 |
| --- | --- | --- |
| 状态放在哪里 | Go 内存锁；SQLite；PostgreSQL | 内存不跨实例、重启丢失；[SQLite](https://www.sqlite.org/whentouse.html) 适合本机低写并发，不用网络共享文件做多机锁。按选定的多实例目标，用 PG 统一持久化、仲裁和计时，代价是多一个需要健康检查、迁移和备份的服务。 |
| 如何串行化决策 | 每卡行锁、Serializable 重试、Redis 分布式锁、集群行锁 | 选一行 `FOR NO KEY UPDATE`，将一整个调度回合纳入短事务。六张卡不值得引入多把锁的顺序协议或租约续期；代价是单集群调度写操作串行。详见 [PostgreSQL 行锁](https://www.postgresql.org/docs/17/explicit-locking.html#LOCKING-ROWS)。 |
| 排队是否必须严格按序 | 严格 FIFO；按序尽力放置 | [Kueue](https://kueue.sigs.k8s.io/docs/concepts/cluster_queue/#queueing-strategy) 将队首阻塞与允许跳过区分开。本项目借用这一语义，但判断的是单节点槽位，不是队列配额。节点选择独立于排队顺序。 |
| 能否保证插队不延迟大任务 | 按预计结束时间做预约式回填 | [Slurm](https://slurm.schedmd.com/sched_config.html) 的回填依赖可预测时限。手动任务没有已知结束时间，所以这里只做尽力放置，不宣称无延迟回填，不给虚假 ETA。 |
| 进程间交付 | HTTP 直调 Worker；消息中间件；数据库命令表 | 直调在对端离线时失败；外部消息队列增加双写边界。选择 PG 持久命令表，Worker 在同一事务内写业务结果和回执。无须另建消息系统。 |
| 页面更新 | 独立前端服务、SSE、短轮询 | React 组件化展示卡位、状态、操作。生产构建嵌入 Go API，浏览器只连一个端口。先轮询；快照与命令回执分开。 |

## 3. 架构与模块边界

```mermaid
flowchart LR
  UI[React 控制台] -->|同源 JSON| API[Go HTTP API]
  API -->|只写入站命令| PG[(PostgreSQL)]
  API -->|读取回执和快照| PG
  Deploy[部署配置命令] -->|入站命令| PG
  PG -.->|通知或主动扫描| W[独立 Go Worker]
  W -->|锁定一个集群| S[任务服务]
  S -->|快照与策略| P[纯 Go 调度器]
  P -->|放置计划| S
  S -->|任务、占卡、回执同事务| PG
  Replay[离线事件回放] --> P
```

- 一个代码库、一个镜像，入口 `platform api`、`platform worker` 是独立进程。`platform migrate` 迁移并初始化，`platform configure` 提交部署策略命令。`platform replay` 只读事件文件，不连接业务库。API 不启动调度协程，Worker 不承载用户 HTTP 请求。
- `internal/scheduler`：`Plan(节点与空闲槽位, 有序队列, 策略) → 放置列表`，输入不被修改。无 HTTP、墙钟、SQL 或全局状态。在线与回放共用同一实现。
- `internal/task`：验证命令、状态迁移、到期判定、处理业务冲突和编排事务；`internal/postgres` 通过 `pgx/v5` 连接池、参数化 SQL 和同一 `pgx.Tx` 操作。事务中禁止绕回连接池另取连接查询。
- `internal/httpapi`：Go 标准库 `net/http` 路由、JSON 契约、超时与错误映射；`web/` 负责展示，不决定是否还能放下、能否释放；`migrations/` 保存版本化 SQL。
- 请求没有外部执行副作用，故不需要先提交数据库再投递消息。接入真实集群后改为持久化意图和控制器对账，不能在持锁事务中调用 Kubernetes。

### 3.1 跨进程命令协议

```mermaid
sequenceDiagram
  participant C as 浏览器
  participant A as API
  participant D as PostgreSQL
  participant W as Worker
  C->>A: 提交、完成或取消 + 幂等键
  A->>D: 短事务插入 PENDING 命令并 NOTIFY
  D-->>A: 受理已提交
  D-->>W: 通知提示，丢失时由扫描补偿
  W->>D: 锁集群，重新读命令，按数据库时间处理
  W->>D: 一个事务提交任务、占卡、revision 与回执
  A->>D: 有界等待读取回执，不持有写锁
  alt 已有最终回执
    A-->>C: 201 / 200 或 404 / 409
  else 等待预算用尽
    A-->>C: 202 + Location
    C->>A: GET /operations/{id}
    A-->>C: 处理中或最终业务结果
  end
```

1. API 完成鉴权边界检查、格式和静态容量校验后，用短事务插入命令；不写 `tasks` 或 `allocations`。命令类型、目标 ID 和规范化请求不可变。提交成功后最多等 750 ms（短间隔查询，轮次之间归还连接），未完成即返回 [202 Accepted](https://www.rfc-editor.org/rfc/rfc9110.html#section-15.3.3)，不把请求超时解释为业务失败。客户端断开不撤销已受理命令。
2. [NOTIFY](https://www.postgresql.org/docs/17/sql-notify.html) 只携带集群标识，是加速提示，不是持久队列。Worker 专用连接先提交 [LISTEN](https://www.postgresql.org/docs/17/sql-listen.html) 再扫描；每次重连重复此过程。每秒独立扫描待处理命令与到期任务，即使监听断线也运行。重复、合并、丢失通知均以库内状态为准。
3. 每个 Worker 轮转处理有工作的集群。每事务至多处理一条当前可见、序号最小的待办；积压时连续拉取，不为每条等待一秒。多个 Worker 同时被唤醒，只有锁内重读到 `PENDING` 的进程能处理。处理和回执同事务，无持久 `PROCESSING` 租约；崩溃前没提交则仍为 `PENDING`，提交后其他副本不再执行。重试执行不等于业务效果重复。
4. 入站命令和资源队列是两件事：`PENDING` 只代表尚未裁决，**不是** `QUEUED`。并发请求以 Worker 实际受理成任务的 ID 排序；序列分配不等于事务提交顺序，不承诺并发 HTTP 先到先得。客户端需拿到任务 ID 后才能对它发操作。
5. 只有已知业务拒绝写 `REJECTED`。临时连接/锁故障回滚并限速再试；未知命令版本、约束异常或不变量破坏时停止该集群处理、记录命令 ID 并报警，修复后重放，不静默跳过。代价是故障集群会积压；UI 显示最老待办时长，其他集群不共享故障锁。

## 4. 状态、时间与业务冲突

```mermaid
stateDiagram-v2
  [*] --> QUEUED: 合法提交
  QUEUED --> RUNNING: 同节点一次拿齐
  QUEUED --> CANCELED: 取消等待
  RUNNING --> COMPLETED: 手动完成或到期
  RUNNING --> CANCELED: 未到期时取消
  COMPLETED --> [*]
  CANCELED --> [*]
```

Worker 将新任务插入本事务的队列，按同一策略竞争；可放置时，最终创建回执中的任务就是 `RUNNING`。调度器不能在提交路径直接绕开旧任务。以下表格在**本轮到期结算之后、补位之前**判断，状态码指最终业务结果：

| 当前状态 | 完成 | 取消 | 当前占卡 |
| --- | --- | --- | --- |
| QUEUED | 409，未开始不可完成 | 200，移出队列，重新调度 | 0 |
| RUNNING | 200，完成并释放 | 200，取消并释放 | 恰好为申请数 |
| COMPLETED | 200，原结果 | 409，终态不可改写 | 0 |
| CANCELED | 409，终态不可改写 | 200，原结果 | 0 |

相同操作重放不改原完成时间、不重复释放、不再生成该任务的终态事件。若同一回合有其他任务到期，仍要处理那些任务。对不存在的正整数 ID 返回 404。

**时间准则。** 统一用 `timestamptz` 存储，API 输出 RFC 3339 UTC。先锁集群行，再用一条独立 SQL 读一次 `clock_timestamp()`，记为 `T`，作为本轮所有判断的逻辑时刻。不能用事务开始时的 `now()`，否则等锁跨过截止点仍可能取消成功（[数据库时钟](https://www.postgresql.org/docs/17/functions-datetime.html#FUNCTIONS-DATETIME-CURRENT)）。不采用客户端时间、各机器本地时间或请求到达时间。

- 未指定时长：`deadline_at=NULL`，只能手动结束。指定时长：首次放置时设 `started_at=T`，`deadline_at=T+duration`。仅当 `deadline_at <= T` 才自动完成，`finished_at=deadline_at`；手动终结记 `finished_at=T`。排队取消没有开始时间。
- 例：12:00:00 开始、时长 30 秒，12:00:29 发出取消，12:00:30 才拿到锁并采样。即使后台还没扫到，事务也要完成该任务、释放并调度，**提交后**对取消返回 409。若 12:00:29 已拿锁并采样，即使提交稍晚，也按取消成功处理。
- 全部服务在 12:00:10 停止、12:01:00 重启。首个恢复事务补记 12:00:30 到期的任务，排队任务从 12:01:00 实际分配时才开始计时。中间未分配的 30 秒不算等待任务的运行时间。未到期或手动运行任务保留原卡号。
- Worker 启动时校验一致性，并在处理首条可见命令的同一回合先补结算；无待办也做恢复调度。无变更不提升版本。扫描误差影响**可见时间**，不改变截止点裁决。即使取消已入站，Worker 离线直至截止点后才处理，仍以到期完成为准；UI 必须提示“已受理，尚未取消”。假设数据库时钟正常同步，时钟跳变是已知限制。

## 5. 数据模型与不变量

默认部署只初始化一个集群、两个节点、六张卡与一个本地租户。**下表为简写**：除 `cluster` 外，各表都带非空 `cluster_id`，节点、槽位、任务及归属的主外键统一前置 `cluster_id`；`tasks` 与 `operations` 另带 `tenant_id`，命令关联任务时校验租户。API 从服务端上下文注入范围，不接受客户端选择租户。普通应用角色不可增删节点及物理槽位。以下为目标逻辑模型，不是已应用的迁移。

| 表 | 字段与约束 | 用途 |
| --- | --- | --- |
| `cluster` | `id` 主键，`generation uuid` 首次建库生成，`policy` 白名单，`revision bigint` | 每集群一把调度锁、唯一生效策略和页面版本。缺失配置拒绝就绪 |
| `operations` | `id uuid`、`seq bigint identity`、`key uuid`、`kind`、`payload_version`、`payload jsonb`、`state`、`result jsonb`、`created_at/resolved_at`；`UNIQUE(cluster_id,tenant_id,key)` | `PENDING → APPLIED / REJECTED`；原始命令与最终业务状态码、结果、任务 ID、版本一起保留。`(cluster_id,seq) WHERE state='PENDING'` 索引 |
| `nodes` | `name` 主键；默认 `node-a`、`node-b` | 节点身份。总量从物理槽位计数派生 |
| `gpu_slots` | `(node, slot)` 主键，`node` 外键；默认 a 的槽位 0–3、b 的槽位 0–1 | 拓扑数据而非写死在算法中的上限。无需额外剩余量计数器 |
| `tasks` | `id bigint identity` 主键，`submit_operation_id` 唯一且关联同租户命令，`name`，`gpus`，`duration_seconds`，`status`，`node`，`created_at/started_at/deadline_at/finished_at` | 保存原始参数及历史节点。`CHECK` 限制名称长度、卡数为正、时长、状态和时间字段组合；卡数上限按拓扑校验，`UNIQUE(cluster_id,id,node,status)` 供复合外键使用 |
| `allocations` | `(node,slot)` 主键且外键指向 `gpu_slots`，`task_id`，`task_status NOT NULL CHECK(task_status='RUNNING')`，`(task_id,node,task_status)` 非空且复合外键指向 `tasks(id,node,status)` | 仅保存当前归属。不能跨节点、占不存在的卡或把卡挂在终态上。即时外键要求先删归属再改终态，启动时顺序相反 |

`tasks.node` 引用 `nodes.name`；排队的节点与三个运行/结束时间均空，运行中有节点和开始时间、无结束时间；开始过的终态保留历史节点、开始和原截止时间。排队取消仅有创建和结束时间。未开始或未选时长则截止时间为空。SQL 对 `NULL` 的检查须显式 `IS NULL/IS NOT NULL`，不能依赖比较表达式过滤空值。

索引：`tasks(id) WHERE status='QUEUED'` 支持顺序遍历，`tasks(deadline_at) WHERE status='RUNNING' AND deadline_at IS NOT NULL` 支持到期扫描；历史列表按主键倒序。先拿集群锁再创建 ID，以 ID 而非网络到达时间定义接收顺序；事务回滚导致序列有间隙不影响排序。

**正确性证明的边界：** 主键只证明每张卡至多一主，不能证明任务拿齐。应用在同一个事务内验证每个新运行任务插入的卡数等于申请数、每个结束的运行任务删除数等于原申请数；不符整笔回滚。启动及集成测试再按任务聚合校验：运行任务恰有 N 张同节点卡，其他为零；各节点占用不超过该节点实际槽位数（默认分别为 4、2）；占用数等于运行任务需求和。异常时保留现场、阻止就绪，不猜测归属或清空数据库。

## 6. 一个调度回合如何提交

只有 Worker 可以更改业务状态。所有命令、恢复及扫描遵守同一协议。锁覆盖**决策和落库**，不覆盖 HTTP 等待或整个任务运行期。

```text
BEGIN ISOLATION LEVEL READ COMMITTED
SELECT policy, revision FROM cluster WHERE id=$1 FOR NO KEY UPDATE
读取本集群最早可见的 PENDING 命令（若有），校验版本
T = SELECT clock_timestamp()                               -- 拿锁后独立取时
结算所有 RUNNING 且 deadline_at <= T 的任务，按任务 ID 释放、结束
应用命令：创建 / 终结 / 切换策略 / 无额外动作；记录业务结果
读取变更后的空闲槽位和按 ID 排序的队列，调用 Plan
逐项将 QUEUED 条件更新为 RUNNING，再插入同一节点的 N 条归属
核对影响行数；任务、资源或策略改变时 revision 加一
若处理了命令，以 WHERE state='PENDING' 写最终回执并核对一行
COMMIT 成功后 API 才能读到最终业务结果
```

1. [READ COMMITTED](https://www.postgresql.org/docs/17/transaction-iso.html) 每条语句取新快照。锁与读取任务、槽位分成不同语句；后来的副本等前者提交后再读，不能把锁前缓存或同一条语句的旧快照带入决策。普通队列查询不用 `SKIP LOCKED`，否则会跳过本该优先的任务。所有副本连同一可写主库。
2. 操作前先按集群和租户查目标。手动释放以 `(cluster_id,task_id)` 删除，只在合法前置状态执行，`UPDATE … WHERE cluster_id=$1 AND tenant_id=$2 AND id=$3 AND status=$4` 应命中一行。按 ID 逐个结束本集群的到期任务后再统一补位；排队取消也要调度，因为严格 FIFO 可能刚解除队首阻塞。
3. **业务拒绝不是数据库故障。** 404、409 记为业务结果，不撤销同轮已经合法发生的到期与补位；若目标本来在排队，先判其操作是否合法，补位后随响应返回最新状态。不存在任何变更则不提升版本。SQL 错误、约束失败、写入数量异常整笔回滚。提交结果不明不能断言失败，客户端以原请求键查证或重试。
4. `FOR NO KEY UPDATE` 与同类锁互斥，又允许入站外键检查的 `KEY SHARE`，避免受理路径不必要地等待调度。集群主键不可修改。建议 Worker 锁等 2 秒、HTTP 请求 5 秒；锁超时回滚，命令仍待办。API 无法确认入库时返回 503 并要求同键查证，已确认受理但无最终结果返回 202。数据库不可用不降级为本地分配。
5. 看板使用短只读 `REPEATABLE READ` 事务一次取得 `revision`、节点槽位、任务和服务端时间，避免一个 HTTP 响应同时展示“任务已结束”和“仍占卡”。查询不触发写入。

**两层防重。** 每次写意图生成 UUID 作为 `Idempotency-Key`。API 用 `INSERT … ON CONFLICT DO NOTHING`，冲突时在下一条 SQL 按作用域和键获取已有命令。比较类型、目标与规范化参数，同键异参 409，同键同参返回同一回执（不重新执行，不承诺它是最新快照）。新键重复完成/取消由状态机保证幂等。网络超时保留键和原请求，用户主动新建才换键。同名不同键允许。命令键与任务一同保留，本版不删除历史。

## 7. 调度策略与部署切换

| 配置值 | 遇到首个暂不可运行任务 | 多个可选节点 | 目的 |
| --- | --- | --- | --- |
| `skip-best`（默认） | 继续查看后续任务 | 分配后剩余量最小 | 减少队首阻塞，尽量保留整台大节点 |
| `skip-first` | 继续查看后续任务 | 按节点名取首个 | 固定排队规则，隔离节点选择的影响 |
| `strict-best` | 停止本轮 | 同 `skip-best` | 固定放置规则，隔离队首阻塞的影响 |

```text
按节点名排列，计算每台节点的空闲槽位集合
按 ID 升序扫描等待任务：
    若无空闲卡则结束
    候选 = 单台空闲数 >= 本任务需求的节点
    若无候选：严格策略退出，跳过策略继续
    按表中规则选一个候选；同分按节点名；取最小的 N 个空闲槽号
    从本轮空闲集合移除这些槽位，追加放置计划
返回计划
```

同一回合只会减少空闲量，所以无需回头重试刚放不下的任务。固定 6 卡情况下，一轮扫描队列时间随等待任务数线性增长，放置数至多 6。只读活动任务，历史不进入调度路径。高负载时队列扫描和集群行锁是实际瓶颈，先用锁等待与队列长度定位，不宣称可水平扩展单集群写吞吐。

**部署配置协议。** `SCHEDULER_POLICY` 只供一次性 `configure` 命令读取。首次迁移写默认值，后续未指定则沿用数据库值并直接成功；未知值在入队前失败。显式切换时由部署者为这次变更生成 UUID `RELEASE_ID`，例如 `RELEASE_ID=$(uuidgen) SCHEDULER_POLICY=strict-best docker compose run --rm configure`。配置进程校验并输出该 UUID 后，以它为幂等键在保留的系统租户空间提交管理命令，等待 Worker 回执。系统租户不得从业务 API 指定。超时阻止本次部署继续，需按原 UUID 查证或重试；换值或回退必须生成新 UUID，不能把固定键长期写入环境文件。

Worker 拿同一集群行锁，修改策略并立即对现有队列执行一轮调度；切换以事务提交为界，此前仍按旧策略运行，已运行任务不迁移、不抢占。每轮读库内策略，页面展示同一值。回退不撤销已启动任务。新增策略先升级所有 Worker 再启用；不支持的策略使该 Worker 停止写入并报告未就绪，不能静默切回默认值。

## 8. HTTP 与 Web 契约

统一前缀 `/api/v1`。JSON 中 ID 和版本号使用十进制字符串，避免浏览器丢失 bigint 精度。下表为目标接口。

| 请求 | 成功结果 | 主要异常 |
| --- | --- | --- |
| `POST /tasks` | 201 `{task,revision}`，同键同参重放原结果 | 400 输入错误；409 同键异参 |
| `POST /tasks/{id}/complete`，空 JSON 对象 | 200 `{task,revision}` | 404 不存在；409 排队中或已取消 |
| `POST /tasks/{id}/cancel`，空 JSON 对象 | 200 `{task,revision}` | 404 不存在；409 已完成或到期 |
| `GET /operations/{id}` | 200 `{id,state,result}`，待办结果为空，终结后 `result` 含 `statusCode` 和对应业务响应体 | 404 无此回执或不可见 |
| `GET /snapshot` | 200 `{generation,revision,serverTime,policy,nodes,tasks,oldestPendingAt}`，含范围内全部任务，按 ID 倒序；无任务返回空数组，无待办时间为 null | 503 主库不可用 |
| `GET /livez`、`GET /readyz`（不加前缀） | 存活、数据库与恢复就绪分别返回 200 | 未就绪 503，不暴露连接信息 |

三个 POST 都要求 `Idempotency-Key`，表中列的是快速取得的最终结果。超过等待预算统一返回 202，`Location: /api/v1/operations/{id}`，响应体 `{id,state:"PENDING",result:null}`，客户端随后查回执。即使最终业务结果是 409，成功读取回执的 HTTP 状态仍为 200。命令 ID 和幂等键为 UUID。

`revision` 只标记任务、槽位和策略，不包含待办元数据。即使版本未变，客户端也要更新 `serverTime` 和 `oldestPendingAt`。所有任务与版本类数字 ID 使用十进制字符串，槽位下标和数量是 JSON 数字。

示例：分别提交 4、2、1 卡后第三次提交的请求体和快速响应。以下版本假定空库从 0 开始且没有其他写入。

```json
{"name":"preview","gpus":1,"durationSeconds":30}
```

```json
{
  "revision":"3",
  "task":{"id":"3","name":"preview","gpus":1,"durationSeconds":30,
          "status":"QUEUED","node":null,"createdAt":"2026-01-01T12:00:02Z",
          "startedAt":null,"deadlineAt":null,"finishedAt":null,"waitReason":"CAPACITY"}
}
```

- `durationSeconds` 省略或 `null` 表示手动。`nodes[]` 含 `name`、`slots[]`；槽位 `{index,taskId}`，空闲为 `null`。占用/总量由槽位计算，终态任务的历史节点不表示占用。排队原因根据同一快照派生，非排队时为 `null`：总空闲不足 `CAPACITY`；总数够但单节点不够 `FRAGMENTED`；严格策略下自身能放下却被前序挡住 `HEAD_BLOCKED`。
- 错误体 `{code,message,requestId}`，冲突可附 `task` 与 `revision`；错误码稳定，例如 `TASK_NOT_FOUND`、`INVALID_TRANSITION`、`KEY_REUSED`、`STORE_UNAVAILABLE`。合法排队是成功，不是 409。只接收单个 JSON 对象；拒绝超长请求体（建议 8 KiB，413）、非 JSON（415）、未知字段、非整数、非法 ID（400）。内部错误 500，详细原因仅入服务日志。
- V1.2 保留无参数全量快照，控制台改用 `snapshot?view=dashboard`。节点、全部活动任务和至多 20 条终态首页通过同一只读可重复读事务构造。`generation` 和 `since` 仅同时命中才跳过任务与节点查询；时间和待处理命令年龄不依赖调度版本，仍须读取。代际切换时即便版本号相同也返回新视图。
- `history?generation=…&before=…` 按集群、租户过滤终态记录，以 `id < before` 倒序取 21 条，第 21 条只用于判断是否还有下一页。按提交 ID 而非结束时间排序；跨页不持有数据库事务，较旧任务晚结束时需重新浏览相应页。上页与新页可能来自不同版本，不能将历史卡位计入当前分配。API 不提供重置数据、任意命令执行或在线切换策略的入口。

**控制台交互。** 顶栏展示生效策略、最近同步时刻和连接状态。左侧提交名称、卡数及可选时长；卡数上限取快照中最大单节点槽位数（默认范围 1–4）。右侧每节点展示实际槽号、空闲或所属任务 ID。下方任务表列出 ID、名称、状态、GPU、节点、等待原因、开始/截止/结束时间和动作。窄屏纵向排列，不只靠颜色表达状态。排队仅允许取消，运行允许完成/取消，终态只读。名称作为文本渲染。

提交和行操作各自禁用重复点击。**发请求前**把当前范围、`generation`、幂等键、路径和规范化参数写入会话存储。收到 202 追加回执地址，显示“已受理，等待调度服务处理”，与资源排队分栏。刷新后先获取快照；同代际有地址则继续查回执，无地址则原键原参重放。拿到最终结果才清除该意图；网络失败保留最后数据并标记过期。会话存储不保证跨设备或关闭标签后的恢复。

轮询同一时间最多一个快照请求，写成功后丢弃在途旧读，只在同一代际比较版本。重建演示库须更换 `generation`，普通重启保留。检测代际切换时废弃旧读、旧版本和旧回执，提示重新确认，禁止重放到新库。为防重置窗口内旧页面误操作复用的任务 ID，页面写入携带 `X-Cluster-Generation`，API 拒绝不匹配的代际（409，刷新后重新确认）。倒计时用 `serverTime` 校正，仅作提示，禁止在前端提前变更状态。开发期 Vite 代理 `/api`，发布期同源部署，拒绝跨站写请求。

## 9. 运行、可观测性与退路

- 目标入口 `docker compose up --build`。多阶段构建先 `npm ci` 并构建 React，再构建带静态资源的 Go 二进制。运行镜像非 root，主机仅映射 `127.0.0.1:8080`；PostgreSQL 17 使用专用命名卷和内部网络，不映射公网端口。镜像版本与依赖锁文件进入仓库，秘钥和真实 `.env` 不入库。
- [Compose 就绪依赖](https://docs.docker.com/compose/how-tos/startup-order/)：`db` 通过 `pg_isready` → `migrate` 成功 → `worker` 完成恢复并就绪 → `configure` 提交并等到生效 → 启动 `api`。初次启动完成后，Worker 离线不阻止 API 独立受理。API 就绪表示能访问兼容数据库及受理，Worker 就绪表示最近轮询和恢复正常，分别暴露内部健康检查。数据库密码由本地环境提供或启动流程生成，README 必须交代首次配置。重启不清卷；重置仅针对隔离演示数据。测试库严禁指向业务库。
- 日志至少记录请求关联 ID、实例、动作、任务 ID、策略、版本、锁等待、调度耗时、到期数和放置数；不记录密码、完整连接串、请求体。排障先查就绪、库连接和锁等待，再看每节点空闲数、队首需求、策略及最近一次扫描时间。
- 关闭时停止接收新请求与扫描，限时等待在途事务；断线回滚未提交事务，下一副本重新读取数据库。应用回退前检查策略与模式兼容性；迁移先做向后兼容扩展，不依赖删除数据库回滚。单 PG 故障期间不可调度，命名卷不等于备份。
- 监控命令积压数、最老待办年龄、最老超期未结算时长。待办与资源队列分别统计：前者增长优先检查 Worker，后者增长先看资源和策略。离线期间命令表会增长；公开服务前增加租户级待办上限与 429 背压。

**评审重点：** 是否认可三种可切换策略及对照场景、锁后取时与到期优先的边界、演示规模的全量快照和上述参数上限？验证与提交安排见[验收方案](verification.md)。
