# 迷你智算平台｜架构与调度原理

**V1.3 · 代码基线 [bef164a](https://github.com/Zhan0924/mini-ai-computing-platform/tree/bef164a)**　[启动与 API](../README.md) · [事务协议](technical-design.md) · [验收用例](integration-tests.md)

平台要解决的核心问题是：**两个请求都看见最后一张空卡时，谁有权把它分出去？** 浏览器展示已提交的快照，API 记录用户意图，Worker 在集群锁内做决策，PostgreSQL 约束并提交结果。调度内核只回答“可以放在哪里”，没有写权限。

## 1. 运行架构：进程和职责

![运行架构与部署顺序](architecture.svg)

**如何读图。** 从左上沿 HTTP 到右侧数据库是受理路径；从右侧通知到下方 Worker，再经调度内核返回数据库是执行路径。两条路径通过持久化命令衔接，没有 API → Worker 的同步 RPC。右下角的两台节点是表中的拓扑记录，不是 Docker 容器；`RUNNING` 代表占卡，不代表 GPU 正在执行代码。

[Dockerfile](../Dockerfile) 先用 Node 构建前端，再由 Go 在 `release` 构建中嵌入静态资源。最终镜像只有一个 `platform` 可执行入口。[main.go](../main.go) 按子命令选择进程；业务编排位于根目录的 Go `main` 包，调度算法独立在 `internal/scheduler`。图中的逻辑模块不等于微服务。

| 入口 | 生命周期与权限 | 为什么分开 |
|---|---|---|
| `migrate` | 一次性；事务级 advisory lock 串行应用未登记的 SQL 迁移 | 避免两个启动者并发执行同一迁移；这把锁不参与任务分配 |
| `worker` | 常驻；可改任务、占卡、集群版本和回执 | 即使所有浏览器关闭，计时任务仍会完成 |
| `configure` | 一次性；`system` 租户仅提交策略命令；未指定策略则直接退出 | 切换与业务命令统一排序，不依赖各副本分别刷新本地配置 |
| `api` | 常驻；托管前端，读业务视图，插入业务命令 | Worker 临时离线时，已就绪的 API 仍可接受合法意图 |
| `replay` | 按需离线运行，创建连接池前即分流 | 复用放置算法，不触碰在线任务和数据库 |

[Compose](../compose.yaml) 默认一个 Worker，验收用 `--scale worker=2`。API 容器监听 8080，宿主机只绑定回环地址；Worker 的 8081 只在容器内部回环提供探针。`/livez` 检查进程响应，`/readyz` 检查本进程就绪标志和数据库 Ping。**API 就绪不保证 Worker 正在消费**，还要看最老待办和 Worker 探针。

## 2. 一次写入：从点击提交到查到任务

```mermaid
sequenceDiagram
    participant U as Dashboard
    participant A as Go API
    participant D as PostgreSQL
    participant W as Worker
    U->>U: 保存意图、代际与幂等键
    U->>A: POST /api/v1/tasks
    A->>A: 校验名称、卡数、时长
    A->>D: 查单节点容量，事务内核对代际
    A->>D: 插入 PENDING，通知并提交受理事务
    D-->>W: NOTIFY 或等待定时扫描
    par API 等待回执
        A->>D: 每 25 ms 查询，预算 750 ms
    and Worker 独立执行
        W->>D: 锁集群行，读已提交命令
        W->>W: 结算、应用命令、计算补位
        W->>D: 提交任务、归属、版本与回执
    end
    alt 等待期间读到最终结果
        A-->>U: 原业务状态码和响应体
    else 仍未确认最终结果
        A-->>U: 202 Accepted 和 Location
        U->>A: GET /api/v1/operations/{id}
        A-->>U: 200，检查 state 与 result
    end
    U->>A: 读取最新控制台快照
```

图中画的是首次合法写入。两条并行路径的完成顺序没有保证：**202 可以先于 Worker 开始执行**。等待期间查询失败也可以返回 202，因为受理已经提交。若连受理是否成功都无法确认，数据库错误可能返回 503；此时只能用原请求查证，不能换键重发。

### 案例：网络中断后是否会创建两个任务？

用户提交 `{"name":"train-A","gpus":4}`。控制台在发送前生成 UUID 作为 `Idempotency-Key`，把 `X-Cluster-Generation`、路径和请求体写入当前标签页的 `sessionStorage`。若首次响应丢失，浏览器没有操作 ID，仍可用原意图恢复。

1. [http.go](../http.go) 将名称去除首尾空白，按字段生成规范化载荷。名称 1–64 个字符、卡数为正整数、可选时长 1–86400 秒。申请 5 卡时，即便总量为 6，也没有节点可满足，返回 400；申请 4 卡但目前全忙则合法。
2. [Store.accept](../store.go) 以 `(cluster_id, tenant_id, key)` 做唯一约束。冲突后用新的 SQL 语句读已提交记录，因为并发插入可能晚于第一条语句的快照。动作、载荷版本、JSONB 内容一致，复用原操作；同键改为 2 卡则返回 `409 KEY_REUSED`。
3. 同标签页刷新先核对代际。有回执地址就查回执，地址未知则原键重放。数据库重建后代际改变，客户端丢弃旧意图；服务端也会拒绝旧代际写入。**新键加相同任务名表示新任务**，名称不是唯一键。

| 标识 | 代表什么 | 重试时如何变化 |
|---|---|---|
| `requestId` | 一次 HTTP 往返，响应头 `X-Request-ID` | 每次请求新生成 |
| `key` / `operationId` | 客户端的一次意图 / 数据库中的一条命令 | 同键同参关联同一命令，未必已有任务 |
| `taskId` | Worker 成功创建的任务 | 完成、取消等不同命令可指向同一任务 |
| `generation` / `revision` | 数据集身份 / 该数据集内调度状态的逻辑版本 | 只在同一代际比较版本，命令数不等于版本号 |

## 3. 两套状态机：命令和资源不能混为一谈

```mermaid
flowchart TB
    subgraph O[命令 operations]
      P[PENDING 等待裁决] -->|业务成功| A[APPLIED]
      P -->|业务拒绝| R[REJECTED]
    end
    subgraph T[任务 tasks]
      Q[QUEUED 等待资源] -->|同一节点拿齐卡| N[RUNNING]
      Q -->|取消| X[CANCELED]
      N -->|取消且未到期| X
      N -->|手动完成或到期| C[COMPLETED]
    end
    A -.->|仅成功的 submit 创建任务| Q
```

虚线是创建关系，不是状态跳转。创建后可以在同一次事务中直接补位，读者只看到 `RUNNING`。命令 `APPLIED` 表示动作已执行，不表示任务计算结束；自动到期无需额外客户端命令。

### 逐卡演算：4 → 2 → 1 → 释放 → 重复操作

假设空集群、`skip-best`、初始版本 0，无其他变更。每步等待最终结果后再做下一步；A、B、C 为示例任务，`·` 是空槽。每列从槽位 0 开始。

| 操作 | 最终业务结果 | node-a 0–3 | node-b 0–1 | 版本 |
|---|---|---|---|---:|
| 创建 A，4 卡 | 201，A 运行 | `A A A A` | `· ·` | 1 |
| 创建 B，2 卡 | 201，B 运行 | `A A A A` | `B B` | 2 |
| 创建 C，1 卡 | 201，C 排队，`CAPACITY` | `A A A A` | `B B` | 3 |
| 完成 A | 200，释放 A，C 同轮补位 | `C · · ·` | `B B` | 4 |
| 新键再次完成 A | 200，原完成时间不变 | `C · · ·` | `B B` | 4 |
| 新键取消 A | 409，`INVALID_TRANSITION` | `C · · ·` | `B B` | 4 |
| 取消 C | 200，仅释放 C 的一张卡 | `· · · ·` | `B B` | 5 |

**为什么不会误删 C？** [applyWorkerCommand](../worker_cycle.go) 先查目标状态，已处于所求终态时直接成功，不再调用释放逻辑。真正释放以集群和任务 ID 删除归属，不按旧节点或卡号清空。排队中的任务没有归属，允许取消但不能手动完成。不存在的合法任务 ID 返回业务 404。

**回执不是实时快照。** 在第 4 步后用原键重放第 3 步，仍得到 C 在版本 3 的 `QUEUED` 回执；版本 4 快照才说明 C 已经运行。用旧回执覆盖控制台会把正在运行的任务错误地退回队列。

## 4. 数据模型：谁保证一张卡只有一个主人

```mermaid
erDiagram
    CLUSTER ||--o{ OPERATIONS : receives
    CLUSTER ||--o{ NODES : contains
    NODES ||--o{ GPU_SLOTS : provides
    OPERATIONS ||--o| TASKS : creates
    NODES o|--o{ TASKS : hosts
    TASKS ||--o{ ALLOCATIONS : owns
    GPU_SLOTS ||--o| ALLOCATIONS : assigned
    CLUSTER {
        text id PK
        uuid generation
        bigint revision
        text policy
    }
    OPERATIONS {
        uuid id
        uuid key
        bigint seq
        text state
        jsonb result
    }
    TASKS {
        bigint id
        uuid submit_operation_id
        int gpus
        text status
        text node
        timestamptz deadline_at
    }
    NODES {
        text name
    }
    GPU_SLOTS {
        text node
        int slot
    }
    ALLOCATIONS {
        text node
        int slot
        bigint task_id
        text task_status
    }
```

图只列关键字段，省略重复的集群和租户列。完整复合键见 [001_initial.sql](../migrations/001_initial.sql)。`operations → tasks` 只表示提交命令的创建关系；完成和取消的目标 ID 在命令载荷中，不会再创建任务。

| 不变量 | 强制位置 | 违反时的结果 |
|---|---|---|
| 一次提交最多一项任务 | `tasks` 唯一键 `(cluster_id, tenant_id, submit_operation_id)` | 重复建任务被拒绝 |
| 一卡一主，且卡真实存在 | `allocations` 主键 `(cluster_id,node,slot)`，同列外键引用 `gpu_slots` | 重复占卡或虚构卡号失败 |
| 不跨节点，不给终态留卡 | 归属的 `(cluster_id,task_id,node,task_status)` 引用任务，`task_status` 固定为 `RUNNING` | 必须先删除归属，再改任务为终态 |
| 实际卡数恰好等于申请数 | `ValidatePlan`、SQL 影响行数、恢复时 `checkWorkerAllocations` | 写入时数量不符回滚；恢复发现破损则不就绪 |

**反例。** 申请两卡的任务仅有一条合法归属时，单行主键和外键都可能成立。它们保证每一行合法，无法单独证明跨行计数正确。这是恢复扫描不能被唯一键替代的原因。历史任务可保留 `node` 作为运行记录，当前占用只看 `allocations`。

[002_runtime_roles.sql](../migrations/002_runtime_roles.sql) 将权限分给 API、配置和 Worker。`operations` 的行级安全策略隔开业务与系统命令；普通租户之间还依赖服务端条件过滤。当前程序固定使用 `local`，没有用户登录，不应把演示环境描述成完整的多租户安全系统。

## 5. Worker：双副本如何在锁内串行决策

```mermaid
sequenceDiagram
    participant W1 as Worker 1
    participant D as PostgreSQL
    participant W2 as Worker 2
    W1->>D: BEGIN，锁定 local 集群行
    D-->>W1: 返回策略和版本
    W2->>D: 请求锁定同一行，等待
    W1->>D: 锁后读可见的 PENDING 前缀
    loop 每条命令按 seq 执行
        W1->>D: 读数据库时钟和最早截止时间
        W1->>D: 结算到期、执行命令、释放或分配
        W1->>W1: 记录本条版本和回执内容
    end
    W1->>D: 批量写回执与最终版本，COMMIT
    D-->>W2: 获锁，读到提交后的版本
    W2->>D: 新语句重新查询 PENDING
    D-->>W2: 只剩尚未处理的命令
```

### 锁、通知与事务分别管什么

- **唤醒。** [worker.go](../worker.go) 用专用连接 `LISTEN platform_operations`，连接成功先触发扫描。通知仅携带集群名，可合并、可丢失；每秒扫描兜底。积压时立即进入下一批。队列真相在表里，不在进程内的 channel。
- **互斥。** [runWorkerCycle](../worker_cycle.go) 使用 `READ COMMITTED`，先 `FOR NO KEY UPDATE` 锁定集群行，再用另一条 SQL 读待办。后取得锁的副本不会用等待前的旧快照做决定。该锁与外键检查的 `KEY SHARE` 兼容，API 可以继续接受新命令。不同集群可以锁不同的行，但当前入口只管理 `local`。
- **原子性。** 每批最多 8 条可见命令，不等待凑满。任务与归属当场在事务内修改，后续命令可读；每条只要调度状态发生变化，版本加一。回执内容立即固化，最后用 `pgx.Batch` 写回并发布最终版本。锁等待上限 2 秒，Worker 单回合上下文 5 秒；批越大，持锁及失败重做范围越大。

### 批内示例：同一批也不能只算一次

初始沿用第 3 节版本 3。命令序列为 `完成 A → 取消 C → 切换策略 → 提交 D`。第一批先完成 A、让 C 获得 a0（版本 4），再取消已经运行的 C（版本 5）。外部快照可从 3 直接跳到 5；两份回执各保留当时的版本，C 的开始时间不会丢失。配置命令独占第二批，D 在第三批按生效策略处理。`seq` 只排序领取时可见的待办，并不保证并发 HTTP 的到达顺序。

### 截止时间示例：取消先到，为什么仍然完成？

任务 10:00:00 启动，时长 30 秒。取消请求于 10:00:29.900 被接受，Worker 等锁后在 10:00:30.050 裁决。此时 `deadline_at <= T`，先记 `COMPLETED`、`finished_at=10:00:30`，再拒绝取消并返回 409。若有合适的等待任务，补位从 10:00:30.050 起算，不倒填已错过的时间。每条都取 `clock_timestamp()`，不用固定在事务开始的 `now()`；即使没有待办也要扫描到期任务。

## 6. 调度内核：先决定看哪些任务，再决定放在哪里

```mermaid
flowchart TB
    F[Worker 查空槽，统计总空闲 F 和单机最大空闲 M] --> S{有空卡吗}
    S -->|无| Z[本轮不放置]
    S -->|有| P{是否严格 FIFO}
    P -->|是| H[按任务 ID 取前 F 条，保留阻塞队首]
    P -->|否| B[按申请量分桶取前缀，再按 ID 合并]
    H --> A[Plan 按 ID 顺序为每项寻找单台节点]
    B --> A
    A --> V[ValidatePlan 校验任务、卡数和槽位]
    V -->|不合法| E[中止事务]
    V -->|合法| W[条件启动任务，写入归属，核对行数]
```

[worker_tasks.go](../worker_tasks.go) 做数据库检索和落库；[plan.go](../internal/scheduler/plan.go) 只接收 `Node{Name, Free}`、`Job{ID, GPUs}`、策略名，输出 `Placement{ID, Node, Slots}`。节点按名字排序，槽位按编号取最小可用集合，允许不连续。`ValidatePlan` 独立检查安全性，不证明策略最优或公平。

### 三种策略的可复现实验

在项目根目录运行 `go run . replay -workload B1`，另用 `B2`、`B3`、`B4` 替换参数。内置事件与真实 Worker 共用 `Plan`，但使用虚拟时钟，不包含 HTTP 和数据库延迟。下表为指定任务的等待秒数。

| 案例与观察对象 | skip-best | skip-first | strict-best |
|---|---:|---:|---:|
| B1：第二项申请 4 卡 | 0 | 9 | 0 |
| B2：第三项申请 2 卡 | 0 | 0 | 8 |
| B3：第三项申请 4 卡 | 21 | 99 | 3 |
| B4：第三项申请 2 卡 | 8 | 0 | 8 |

- **B1，碎片。** 第 0 秒提交 2 卡、运行 10 秒；第 1 秒提交 4 卡。最佳适配把小任务放进恰好有 2 卡的 b，保留 a 的整机。首个适配选字典序靠前的 a，剩余 `2+2` 不能跨节点拼接；大任务等待 9 秒，原因是 `FRAGMENTED`。
- **B2，队首阻塞。** a 已用 3 卡，随后 4 卡任务等待，总空闲仅 3，原因为 `CAPACITY`。再来 2 卡任务可放 b。两种跳过策略立即分配；严格 FIFO 因前一项放不下而停止，后来者显示 `HEAD_BLOCKED`。
- **B3/B4，代价。** 连续短任务可能让大任务长期等不到完整节点；严格 FIFO 用空闲换顺序。B4 的 1 卡、3 卡、2 卡先后到达时，最佳适配留下 `1+1`，首个适配反而保住 b。默认策略是折中，不保证最短等待。

### 为什么最多取 12 条也不会漏掉队尾小任务？

对跳过策略，需求 `d` 从 1 遍历到 `M`，每种用 [部分索引](../migrations/004_queued_demand.sql) 按 ID 取前 `floor(F/d)` 条。因为同轮空闲只减不增，同需求第一条放不下时，后面同需求也放不下；若全部放下，达到上限后剩余总卡数不足 `d`。全空时 `F=6，M=4`，上限 `6+3+2+1=12`，这是传入算法的候选数，不是数据库物理扫描行数。

例如仅 b 空闲 2 卡，前 128 项均需 4 卡，第 129 项需 2 卡。直接取全局前 12 条会遗漏可运行者；分桶会读到第 129 项。严格 FIFO 必须保留第 1 项，因此故意不跳过。若未来加入 GPU 型号、优先级或亲和约束，同需求未必等价，必须重做候选证明。

## 7. 读侧与前端：如何避免界面倒退

```mermaid
flowchart TB
    T[首次进入、每 2 秒或写回执触发] --> D[Dashboard.refresh 发起条件快照]
    D --> Q[Store.snapshot 只读 REPEATABLE READ]
    Q --> M{代际与版本均匹配}
    M -->|是| U[沿用旧视图，更新时钟和最老待办]
    M -->|否| V[节点和槽位、活动任务、历史首页]
    U --> G{请求仍有效且版本可接受}
    V --> G
    G -->|否| X[忽略迟到响应]
    G -->|是| R[更新 Dashboard，通知 React 订阅者]
    D -->|网络异常| S[保留最后快照，暂停写入并继续同步]
```

[App.tsx](../web/src/App.tsx) 用 `useSyncExternalStore` 订阅 [Dashboard](../web/src/dashboard.ts)。表单产生意图，`Resources` 展示槽位，`Operations` 展示尚未确定的动作，`TaskTable` 展示任务和历史。浏览器不自行释放卡位，倒计时结束仍以服务端快照为准。

| 读接口（前缀 `/api/v1`） | 读到什么 | 取舍 |
|---|---|---|
| `GET /snapshot` | 当前租户全部任务及集群槽位 | 兼容全量接口，成本随历史增加 |
| `GET /snapshot?view=dashboard` | 全部活动任务、槽位、终态首页 | 一个只读事务中读取，避免任务与归属来自不同提交 |
| 加 `generation` 和 `since` | 两者匹配时返回 `unchanged:true` 和元数据 | 不重传任务列表，但仍查询时钟和最早待办 |
| `GET /history?generation=…&before=…` | 已结束任务，按任务 ID 降序，排除游标本身 | 每页 20 条，多读 1 条判定下一页；不同页不共享一个长事务 |

**例一：写成功后旧 GET 才抵达。** 客户端已拿到版本 8 的写回执，页面仍在展示版本 7。`floor` 提高到 8，`fence` 使旧请求失效；即使版本 7 的 GET 较晚到达，也不能覆盖页面。刷新追上版本后恢复写入。新代际可以从版本 0 重新开始，因此不能跨代比较大小。

**例二：版本不动，但待办告警变化。** 停止 Worker 后提交任务，API 已写入 `PENDING`，尚未修改调度版本。下一次条件读可返回 `unchanged:true`，同时 `oldestPendingAt` 从空值变成具体时间。若前端把它视作无需处理的空响应，就会漏掉积压提示。

**例三：分页时插入新历史。** 当前页最后一条 ID 为 81，则下一页使用 `id < 81`。期间新增终态 105 不会把 81 再挤到下一页。历史按提交 ID 而非结束时间排列；较早提交的任务刚结束时应回到最新视图重新浏览。

## 8. 故障恢复与实际排查路径

```mermaid
flowchart TB
    A[用户反馈任务迟迟未运行] --> B{是否拿到命令结果}
    B -->|结果未知| C[按原键同参查证，已有地址则 GET 回执]
    B -->|PENDING| D[查最老待办、Worker 探针和锁等待]
    B -->|REJECTED| E[读业务状态码与冲突原因]
    B -->|APPLIED| F{最新快照中任务状态}
    F -->|QUEUED| G[区分总量不足、碎片、队首阻塞]
    F -->|RUNNING| H[核对归属卡数和节点]
    F -->|终态| I[核对完成时间与后续操作]
```

| 故障点 | 外部能看到什么 | 恢复原理 |
|---|---|---|
| 通知丢失、监听连接断开 | 可能短暂 `PENDING` | 监听会重连，独立扫描不依赖收到通知 |
| 删除旧归属后、补位前发生 SQL 错误 | 不会出现只释放未补位的已提交中间状态 | 整批回滚；允许重试的故障退避，硬错误先排因再恢复 |
| 数据库已提交，Worker 未及写日志就退出 | 回执存在，但可能缺一条提交日志 | 以已提交回执和快照为准，其他副本不会再取该已决命令 |
| 载荷版本未知 | 先提交合法前缀，非法命令成为队首后停止 | 不跳过、不伪造业务拒绝；定位命令，修复兼容性后再启动 |
| Worker 离线期间计时任务到期 | 暂时仍显示旧的运行状态 | 恢复先检查占卡数，再按数据库截止时间补结算，保留未到期任务 |

### 如何把一次慢请求追到数据库

先用 `X-Request-ID` 查 API 的 `requestId`，取 `operationId`；再与 Worker 日志的 `operation`、SQL 的 `operations.id` 匹配。`batchId` 是首条操作 ID，`batchIndex` 从 1 开始。只有提交成功后才输出 `worker cycle committed`。下面是本地演示库的只读检索，使用有权读取该租户记录的 `psql` 会话：

```sql
SELECT o.id, o.kind, o.state, o.result ->> 'statusCode' AS code,
       o.result #>> '{body,task,status}' AS receipt_status,
       o.result #>> '{body,revision}' AS receipt_revision,
       round(extract(epoch FROM o.resolved_at - o.created_at) * 1000, 3) AS decision_ms
FROM operations o
WHERE o.cluster_id = 'local' AND o.tenant_id = 'local'
ORDER BY o.seq DESC LIMIT 10;
```

**读数示例。** 假设命令在第 0 ms 创建，第 12 ms 被本批领取，第 17 ms 裁决，第 25 ms 才提交。`queueWait=12ms`，`commandWait=17ms`，上面 SQL 同样得到 `17.000`；批内等待是 5 ms，不是把两项相加。`resolved_at` 是逻辑裁决时间，不是提交时间。`lockWait` 已包含在 `cycleTime` 中，这两个指标同批共享，应按批次去重。API 还有轮询、响应和网络开销，不能按不同样本的 P99 相减定位瓶颈。

## 9. 复核入口与演进边界

| 想验证的问题 | 直接查看 |
|---|---|
| 4/2/1、幂等、最后一张卡、到期竞争 | [db_test.go](../db_test.go) 的 Demo、A1–A3、A6–A7 |
| 发版切换、批内到期、延迟约束失败 | [worker_batch_test.go](../worker_batch_test.go) |
| 候选裁剪是否和全队列逐卡一致 | [worker_queue_test.go](../worker_queue_test.go) 的 3 种策略 × 14 种非空容量组合 |
| 虚拟时间线、策略反例及平局 | [plan_test.go](../internal/scheduler/plan_test.go) 与 [回放协议](verification.md) |
| 丢响应、旧代际、历史翻页 | [浏览器集成](../tests/integration/browser.mjs) 与 [分页测试](../e2e/history-pagination.spec.ts) |
| 批次与 SQL 如何独立对账 | [evidence.mjs](../tests/performance/evidence.mjs) 用更新后元组的 `xmin` 核对测试库内事务边界 |

**扩展时保持三个边界。** 第一，加 Worker 可以接管，但不能并行改同一集群的卡位；多集群需独立授权、路由和锁域。第二，历史已分页，活动任务仍全量返回；候选裁剪只减少调度输入，不解决控制台超长活动列表。第三，真实 Kubernetes 的创建、删除和运行有外部副作用，不再能靠本地回滚撤销。应先持久化意图，锁外由控制器创建或查证 Job，通过 List/Watch 对账，让 Kubernetes 负责选节点和设备分配，不能继续用模拟归属当硬件事实。详见 [演进设计](evolution.md) 与 [集群接入](kubernetes.md)。
