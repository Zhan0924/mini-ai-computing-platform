# Mini AI Computing Platform｜集成测试设计与故障取证手册

**状态：设计稿 · 全部 NOT RUN（未执行）。** 本文描述未来如何验证，不是测试报告。用例内所有响应、日志事件、行数和时间都是预期，不是运行实录。本轮不启动服务、不执行 SQL、不注入故障、不修改业务代码。

## 1. 测试对象与范围

以[技术方案](technical-design.md)、[扩展边界](evolution.md)、[调度实验](verification.md)和[Kubernetes 设计](kubernetes.md)为需求基线。链路为 React → Go API → PostgreSQL 持久命令 → 独立 Worker → 调度计划 → 提交回执及快照 → 页面。区别三件事：命令已受理、任务等待资源、任务已分到卡。模拟占卡不等于真实 GPU 利用率。

| 等级 | 目标 | 示例 |
| --- | --- | --- |
| P0 | 核心路径、数据一致性、安全隔离；阻断发布 | 一卡多主、越界操作、回执丢失、重复释放、终态反转 |
| P1 | 异常恢复、协议兼容、运维可诊断性 | 断网重放、扫描补偿、回滚、时间边界、非法输入 |
| P2 | 体验和扩展风险 | 窄屏、长历史、未来拓扑变动；已确认首版功能不能因标为 P2 就免测 |

验收环境分层：**E1** 空白本地演示栈，1 API + 1 Worker；**E2** 两个独立 API、两个独立 Worker，分别记录实例名，均访问同一 PostgreSQL 主库，客户端可定向访问每个 API；**E3** 一次性隔离故障环境，可控制连接、锁和网络；**E4** 仅设计审查或扩展试验，不作为首版已实现功能。浏览器必须走真实 API，不能用页面模拟数据代替。涉及未来身份系统、动态拓扑及真实集群时明确区分现有服务端范围测试与后续能力。

## 2. 未来执行前的准备与取证顺序

1. 建立 `runId/用例ID/轮次` 目录，记下代码提交、镜像摘要、迁移版本、浏览器、时区、策略、进程数量、数据库主机别名、隔离库标识、开始时间。只用合成数据。禁止在共享或生产库做故障注入。测试数据库只读观察账号与可注入故障的控制账号分开。
2. 除非用例另有说明，每例独立空环境，`local/local` 表示集群/租户，`skip-best`，a 为 0–3、b 为 0–1，无活动任务、无待办、无自动计时。先采全量快照和数据库基线 S0，保存真实 `generation` 与 `revision`，**不假设 ID 从 1 开始或连续**。上下文串联的用例从其指定前置状态开始，不能依赖其他用例碰巧先跑。
3. 每个新写意图生成独立 UUID；仅重放沿用原键。记录 `runId → caseId → 请求序号 → Idempotency-Key → operationId → taskId → cluster/generation/revision`。同步响应没有回执 ID 时用作用域和键查库补齐；非法输入没有命令时用请求 ID 和时间窗关联 API 日志。记录 HTTP 方法、路径、脱敏请求头和请求体、发送/接收 UTC 时间、状态、Location 和响应体；页面另存 HAR、截图与控制台异常。
4. 并发时先让全部客户端就绪再统一释放屏障，保存发出、入库、拿锁、提交与返回时间。以已提交状态判定，不能靠 HTTP 返回先后推断谁应获胜。每个并发用例建议独立运行 20 轮，记录每轮结果和随机种子，不用重跑成功覆盖第一次失败。
5. 分别在受理后 S1、故障窗口 S2、恢复提交后 S3、重放后 S4 留证；**每个时点重新开启一笔只读事务**。不同请求的读数必须按同一代际和版本对齐；若中间已有另一笔提交，先区分正常并发变化与读写撕裂。不能把旧回执当最新任务状态。故障解除前不要求最终收敛。
6. 建议观察预算（测试约定，非生产 SLA）：正常单操作 10 秒，恢复后 30 秒，定时任务从截止点另加 10 秒；并发批次 60 秒。每 200 ms 查询一次回执直到终局，有明确时限；超时记录最后一次结果和积压，不直接改判失败原因。UI 另允许两个正常刷新周期。禁用固定等待后只读一次的判法。

## 3. 三源联合判定

### 3.1 接口证据 H

请求基址 `/api/v1`。POST 用 `Content-Type: application/json`、`Idempotency-Key`、`X-Cluster-Generation`。创建 `POST /tasks` 示例 `{"name":"train-A","gpus":4}`；完成和取消为 `POST /tasks/{id}/complete` 和 `/cancel`，体为 `{}`。`GET /snapshot` 获取同一代际的任务与槽位。

文中提交 201、完成/取消 200、业务拒绝 404/409，均指**最终业务结果**：允许同步取得，或先 202 + Location，再 `GET /operations/{id}` 得到 HTTP 200，读取 `state` 与 `result.statusCode/body`。202 不是通过；`PENDING` 也不是任务 `QUEUED`。协议层拦截如错误 JSON 不应创建命令。明确区分同键异参 409（原命令不变）与新命令非法状态 409（有 REJECTED 回执）。

### 3.2 日志证据 L

在同一 UTC 窗口取 API、所有 Worker、配置进程、数据库及容器事件。建议从动作前 5 秒取至收敛后 5 秒。记录实例、请求关联 ID、回执 ID、任务 ID、动作、策略、裁决时间、锁等待、事务提交/回滚、分配与释放、版本、错误类别或 SQLSTATE。按关联标识串联，必要时用只读 SQL 将幂等键映射到回执。日志描述的是**事件语义**，不是要求匹配虚构的固定字符串。重复通知、重试、计划日志不等于多次提交。单独的“准备分配”日志不能证明已占卡；日志缺失也不能作为“未写入”的唯一证据。

### 3.3 数据库证据 D

以下是面向设计数据模型的 **psql 只读模板**，未来执行前需对照目标分支迁移核实列名和权限。示例键替换为本次真实键；在隔离库观察全局占卡，不能用当前租户的任务数冒充整集群占用。每一时点保存查询文本、列名与原始结果。

```sql
\set cid 'local'
\set tid 'local'
\set k '00000000-0000-4000-8000-000000000001'
BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY;
-- D1: 代际、策略与快照版本
SELECT clock_timestamp() AS observed_at, id, generation, policy, revision
FROM cluster WHERE id=:'cid';
-- D2: 同键只应命中一个逻辑命令。管理命令用 system 租户。
SELECT id, seq, key, kind, state, created_at, resolved_at,
       result->>'statusCode' AS code, result->'body' AS body
FROM operations WHERE cluster_id=:'cid' AND tenant_id=:'tid' AND key=:'k'::uuid;
-- D3: 即使 QUEUED 或终态没有归属也必须看到任务行
SELECT t.id,t.submit_operation_id,t.status,t.gpus,t.node,t.duration_seconds,
       t.created_at,t.started_at,t.deadline_at,t.finished_at,
       count(a.slot) AS held, array_agg(a.slot ORDER BY a.slot)
         FILTER (WHERE a.slot IS NOT NULL) AS slots
FROM tasks t LEFT JOIN allocations a ON (a.cluster_id,a.task_id)=(t.cluster_id,t.id)
WHERE t.cluster_id=:'cid' AND t.tenant_id=:'tid'
GROUP BY t.cluster_id,t.id ORDER BY t.id;
-- D4: 从物理清单出发，空槽也必须存在
SELECT s.node,s.slot,a.task_id FROM gpu_slots s LEFT JOIN allocations a
USING(cluster_id,node,slot) WHERE s.cluster_id=:'cid' ORDER BY s.node,s.slot;
-- D5: 以下异常查询均应返回零行
SELECT t.id FROM tasks t LEFT JOIN allocations a
ON (a.cluster_id,a.task_id)=(t.cluster_id,t.id) WHERE t.cluster_id=:'cid'
GROUP BY t.cluster_id,t.id
HAVING count(a.slot) <> CASE WHEN t.status='RUNNING' THEN t.gpus ELSE 0 END
    OR bool_or(a.node IS DISTINCT FROM t.node) FILTER (WHERE a.slot IS NOT NULL);
SELECT node,slot FROM allocations WHERE cluster_id=:'cid'
GROUP BY node,slot HAVING count(*)>1;
SELECT a.* FROM allocations a LEFT JOIN gpu_slots s USING(cluster_id,node,slot)
LEFT JOIN tasks t ON (t.cluster_id,t.id)=(a.cluster_id,a.task_id)
WHERE a.cluster_id=:'cid' AND (s.slot IS NULL OR t.status IS DISTINCT FROM 'RUNNING');
SELECT o.id FROM operations o LEFT JOIN tasks t
ON (t.cluster_id,t.tenant_id,t.submit_operation_id)=(o.cluster_id,o.tenant_id,o.id)
WHERE o.cluster_id=:'cid' AND o.kind='submit'
GROUP BY o.cluster_id,o.tenant_id,o.id
HAVING count(t.id) <> CASE WHEN o.state='APPLIED' THEN 1 ELSE 0 END;
COMMIT;
```

### 3.4 判定规则

- **PASS**：H、L、D 三方支持同一结论，且涉及页面时 UI 一致；排队或预期拒绝同样可以通过。检查原任务、后继任务和无关任务，不能只看集群总数。
- **FAIL**：任一来源给出可复核的反证，例如接口称成功但同版本仍占旧卡、日志确认重复提交、终态又被改写。三方矛盾先保留各自原始证据；不要用多数票判断。
- **BLOCKED**：环境不可用、缺少关键日志/权限或版本无法对齐，导致无法判定；另登记可观测性缺口。已有确定错误不能因缺少另一份证据降级为阻塞。**NOT RUN** 为尚未执行，**N/A** 须有范围依据和批准人。


## 4. 用例目录

以下均为**待执行的测试设计与预期**。P0 为核心正确性门禁，P1 为首版集成回归，P2 为扩展或文档验证。除明确列出的连续用例、隔离子样本或故障夹具，均从独立、已迁移的 PostgreSQL 测试库或 schema 开始：范围为 `local/local`，策略为 `skip-best`，`node-a` 槽位 0–3、`node-b` 槽位 0–1，任务和命令为空，版本为 `0`。不要在共享或业务库注入故障。表中 `a`、`b` 分别指这两个节点；用响应中的真实任务 ID 关联记录，不能用名称代替 ID，也不假设序列连续。

**操作记法和判读：** `S(A,4)` 表示 `POST /api/v1/tasks`、JSON `{"name":"A","gpus":4}`；`S(A,4,30)` 表示额外加 `"durationSeconds":30`；`F(A)`、`C(A)` 分别 `POST /api/v1/tasks/{id}/complete`、`/cancel`，请求体均为 `{}`；`G` 为 `GET /api/v1/snapshot`，`O(op)` 为 `GET /api/v1/operations/{id}`。写入默认使用 `Content-Type: application/json`、从本轮 `G` 取到的 `X-Cluster-Generation`，每次新意图分配并记录一个 UUID `Idempotency-Key`；声明“同键”时复用**同一个** UUID。不同请求参数、步骤或样本不能无意复用键。表中状态码为该步骤的**最终业务码**：POST 可直接返回该码，或先 HTTP 202（`Location=/api/v1/operations/{id}`、`state=PENDING`、`result=null`），再由 `O` 返回 **HTTP 200** 和最终 `result.statusCode`、`result.body`；`201/200` 对应 `APPLIED`，Worker 裁决的 `404/409` 对应 `REJECTED`。在 API 入口直接拒绝的 `400/409/413/415` 不应创建命令，也不能以 202 代替。所有成功快照均为 HTTP 200；比较并发快照须在同一代际按版本关联，不能拿不同提交时点的 HTTP 与 SQL 强行逐字段比较。异步场景先确认屏障或明确故障状态，再以有界轮询等待结果；不靠固定休眠猜测提交、锁获取或到期时序。

**日志与 SQL 记法：** `W(201,置1,到0)` 指对应 `operation` 的一条 `worker cycle committed`，其中 `result=201`、`placed=1`、`expired=0`；其他同理。对已处理命令按实例、`operation`、`action`、`task`、`policy`、`revision` 关联，保留 `lockWait`、`cycleTime`、`expired`、`placed`；对 API 拒绝或读取用 `requestId`（如有）及 HTTP 访问日志/测试访问记录取证，不臆造框架事件名。入站拒绝、重复读及既有回执重放不得产生对应的新 Worker 提交事件；允许不相关的健康检查或空轮询。若设计要求的日志不可取得，单独记录为观测缺口，不推定已通过。每例取有界、独立只读 SQL 快照核对 `cluster`、`operations`、`tasks`、`allocations`；`Δrev` 表示本例相对于前置的 `cluster.revision` 变化；没有业务变化时仅写回执不应提升版本。每个 `RUNNING` 恰有 `gpus` 条同节点归属，其余为零；单槽在同集群至多一个所有者、总占用等于运行申请量之和。验证 `PENDING` 的 `result/resolved_at` 为空、最终回执两者非空，并按 `(cluster_id,tenant_id,key)` 与任务的 `submit_operation_id` 关联。日志、证据附件不得包含数据库口令、完整连接串或原始请求体；“无写”指相关业务行不变，不把 identity 序列可能留下的间隙误报为业务写入。

### 4.1 题目六个必测场景与生命周期

`LIF-01` 至 `LIF-06` 为一条连续主线；中途某步失败时保留现场，依赖其前置的后续步标为阻塞，不串行误报为多个独立故障。`LIF-07` 至 `LIF-09` 独立。

| ID / 优先级 | 前置 | 步骤与精确输入 | 接口预期 | 日志预期 | 数据库预期 |
| --- | --- | --- | --- | --- | --- |
| LIF-01 / P0 | 默认空库 | `G → S(A,4) → G` | 首次 G 节点共 6 槽、`tasks:[]`、`oldestPendingAt:null`；201，A `RUNNING`、node-a、`waitReason:null`，G 仅 a0–3 关联 A | W(201,置1,到0)，`action=submit`，task=A、rev=1 | `operations+1 APPLIED`、A 行 +1；4 条 a 归属；未选时长，`started_at` 非空，`deadline_at/finished_at=NULL`；rev=1 |
| LIF-02 / P0 | LIF-01 成功 | `S(B,2) → G` | 201，B 在 b 运行；G 为 a0–3=A、b0–1=B，满 6 卡 | W(201,置1,到0)，task=B、rev=2 | 新增 1 提交回执、1 任务、2 条 b 归属，A 四条归属不变；rev=2 |
| LIF-03 / P0 | LIF-02 成功 | `S(C,1) → G` | 201，C `QUEUED/CAPACITY`，`node/startedAt/deadlineAt/finishedAt=null`；两节点仍满 | W(201,置0,到0)，task=C、rev=3；不是业务错误日志 | C 有 1 行、零归属，回执 `APPLIED`，A/B 归属均不变；rev=3 |
| LIF-04 / P0 | LIF-03 成功 | `F(A) → G`，操作前后抓快照 | 200，A `COMPLETED`；同一提交版本首次可见时，G 中 C 已 `RUNNING` 于 a0、a1–3 空，B 不受影响 | W(200,置1,到0)，`action=complete`，task=A、rev=4 | 同一事务 A 的 4 条归属删除、C 获 a0，A 留历史节点与开始时间且填 `finished_at`；C 的 `started_at=A.finished_at`；rev=4 而不是 5 |
| LIF-05 / P0 | LIF-04 成功 | 各用新键顺序 `F(A) → C(A) → C(C) → C(C) → F(C)`，每步 G | 最终码依次 200/409/200/200/409；两个 409 均 `INVALID_TRANSITION`；A 保持 `COMPLETED`，C 最终 `CANCELED`，B 始终仍占 b 两槽 | 5 个操作各一条提交日志，结果与顺序相符；均置0到0；只有第一次取消 C 推升版本 | 回执 `APPLIED/REJECTED/APPLIED/APPLIED/REJECTED` 各一条；C 的 a0 仅删除一次，第二次取消保留原 `finished_at`；A/B 不变；最终 rev=5 |
| LIF-06 / P0 | LIF-05 成功 | `S(bad,0)`；确认任务 `9223372036854775807` 不存在，向该 ID 发 `F` | 400（静态校验），404 `TASK_NOT_FOUND`；G 的资源和任务列表内容不变 | 非法提交有访问证据、无对应 Worker 提交；不存在操作仅 W(404,置0,到0) | 第一请求无新命令；第二请求只新增 1 `REJECTED` 回执；任务、归属、rev 均不变 |
| LIF-07 / P0 | `S(A,4) → S(B,2) → S(Q,1)` 各 201、Q 排队 | `F(Q) → G` | 409 `INVALID_TRANSITION`，冲突任务仍 `QUEUED/CAPACITY`；两节点满载 | W(409,置0,到0)，task=Q | 新增 1 `REJECTED` 回执；Q 的节点与开始/截止/结束时间仍空、零归属；Δrev=0 |
| LIF-08 / P0 | 同 LIF-07 | `C(Q) → C(Q)`，新键两次 | 两次 200 `CANCELED`，G 保留终态历史，不显示可操作按钮的状态 | 两条 W(200,置0,到0)，只有首条增版 | Q 节点、开始/截止仍空，第一次取消有 `finished_at`，第二次不改；回执 +2，原满载归属不动；Δrev=1 |
| LIF-09 / P0 | `S(A,4) → S(B,2) → S(U,2) → S(V,2)`，U/V 依次排队 | `F(A)`，高频采样 G 直至该版本可见 | 200；首个新版本 U 在 a0–1、V 在 a2–3，且 B 仍在 b；不存在只补一项的已提交版本 | W(200,置2,到0) 仅一回合 | 一次提交完成释放及两任务补位；`U/V.started_at=A.finished_at`；U/V 各两条归属；Δrev=1 |

### 4.2 单节点排他、资源碎片与拓扑

| ID / 优先级 | 前置 | 步骤与精确输入 | 接口预期 | 日志预期 | 数据库预期 |
| --- | --- | --- | --- | --- | --- |
| RES-01 / P0 | 空库，通过配置工具使用新发布键切为 `skip-first` | `S(A,2) → S(Q,4) → G → F(A) → G` | 两次 201；A 在 a0–1，Q `QUEUED/FRAGMENTED`（总空闲 4、单节点最多 2）；完成 200 后 Q 在 a0–3，b 仍空 | 按序 W(201,置1,到0)、W(201,置0,到0)、W(200,置1,到0)，均用 `skip-first` | Q 排队时 0 归属，最后恰 4 条 a 归属；无跨节点行或因等待而提前开始；Δrev=3（不含前置配置） |
| RES-02 / P0 | `skip-first`；依次 `S(A0,1) → S(Keep,1) → S(A2,1) → S(A3,1)`，恰占 a0–3 | `F(A0) → F(A2) → F(A3) → S(Holes,3)` | 完成均 200，提交 201；Holes 在 a0、a2、a3，Keep 仍在 a1 | 3 条 W(200,置0,到0)，1 条 W(201,置1,到0) | 完成后原槽释放；Holes 只用不连续的三槽，Keep 的归属与时间不变，b 零归属；Δrev=4 |
| RES-03 / P0 | 空库 `skip-best`，`S(B,1) → S(A,3)`，B 先占 b0，A 占 a0–2 | `S(Q,2) → G → C(B) → G` | 201，a3/b1 各一空，Q `QUEUED/FRAGMENTED`；200 后 Q 占 b0–1，a3 仍空 | W(201,置0,到0)，W(200,置1,到0) | Q 排队期间无部分占用，取消 B 后恰有 b 两行归属；A 三条不动；Δrev=2 |
| RES-04 / P0 | `S(A,4) → S(B,2) → S(Q,1)`，另开两个只读采样会话 | 对 A 执行 `F(A)`；其前后重复 G 并以只读 SQL 分别取稳定旧版和新版，记录每份观察到的版本 | 200。旧版只能见 A `RUNNING` 占 a0–3 且 Q `QUEUED`；新版只能见 A `COMPLETED` 无当期归属、Q 占 a0；B 始终满 | 一条 W(200,置1,到0)，日志版本与提交后快照相符；快照读无调度写事件 | 两个可见版本均满足行级排他、任务计数和外键；不出现 A 已结束但仍占卡、或 Q 已运行却未分够卡；Δrev=1 |
| RES-05 / P1 | 独立管理员夹具，先增设第三节点，再将物理拓扑种成 a=8（0–7）、b=3（0–2）、c=1（0）；无任务 | G 读拓扑；Web 检查卡数上限；`S(Big,8) → S(Bad,9) → S(One,1)` | G HTTP 200、总量 12、Web 上限 8；201/400/201；Big 在 a、One 按 Best Fit 在 c，9 卡虽小于集群总量仍被拒绝 | 只见 Big/One 两条 W(201,置1,到0)；9 卡入口拒绝无 Worker 提交 | 两任务两回执，9 卡无业务行；Big 恰占 a0–7、One 占 c0、b 无归属；Δrev=2 |

### 4.3 输入校验、序列化与特殊字符

表中用 `×N` 表示精确重复 N 次；`\uXXXX`、`\n`、`\t` 出现在 JSON 示例时按 JSON 转义发送，不是两个普通文本字符。一个格内列多样本时用不同键；除明确说明串联外，样本换独立夹具。验证入口错误时，错误体按契约检查 `code/message/requestId`；仅断言文档已固定的错误码，不依赖完整自然语言文案。大小阈值以当前验收基线 8 KiB 为准；若正式接口配置另有明确值，记录实测阈值，使用同样构造发送阈值加一字节。

| ID / 优先级 | 前置 | 步骤与精确输入 | 接口预期 | 日志预期 | 数据库预期 |
| --- | --- | --- | --- | --- | --- |
| INP-01 / P0 | 默认空库 | `S(zero,0)`；`S(negative,-1)` | 每项 400，G 余 a4+b2 | 两个访问拒绝，无 Worker 提交 | 两项均无写，rev=0 |
| INP-02 / P0 | 默认空库 | `S(five,5)`、`S(six,6)`、直接送数字 `9223372036854775808` 到 `gpus` | 每项 400，其中 5/6 是永久不能放入单节点，不得创建 QUEUED | 各 400，不发生调度或约束崩溃 | 无命令、任务、归属；rev=0 |
| INP-03 / P1 | 默认空库 | 名称固定 `type`；`gpus` 分别为 JSON `1.5`、`"1"`、`true`、`null`，以及整个字段缺失 | 每项 400 | 无对应命令提交，无解析 panic | 无写，rev=0 |
| INP-04 / P1 | 默认空库 | `S("",1)`，名称分别送 `" \t\n "`、`"\u3000\u00a0"` 和缺失 `name` | 每项 400；两端剥离后空名称不通过 | 只记录关联和错误类别，不回显原始控制字符 | 无写，rev=0 |
| INP-05 / P1 | 默认空库 | 独立样本 `S(🧪,1)` 与 `S(界×63+🧪,1)`（分别 1、64 个 Unicode 码点） | 各 201，返回 `task.name` 逐码点相等，按默认选 b0 | 各一条 W(201,置1,到0)，日志不输出表单正文 | 各一任务、归属、回执；`char_length(name)=1/64`，每个样本 rev=1 |
| INP-06 / P1 | 默认空库 | 名称 `界×64+🧪`，`gpus=1` | 400，不能按字节截断后接受 | 入口拒绝，无约束异常或 Worker 提交 | 无写，rev=0 |
| INP-07 / P1 | 默认空库 | 发送 `{"name":"　甲 乙・GPU O'Reilly \"开\" \\ & <>　","gpus":1}`，再 G | 201；快照和回执中的名称为 `甲 乙・GPU O'Reilly "开" \ & <>`（仅去首尾全角空格，反斜杠保留为一个字符） | W(201,置1,到0)，不把名称拼成日志行或 SQL | `tasks.name` 与 `operations.payload` 规范化名称相同；任务 1、命令 1、b0 归属 1；rev=1 |
| INP-08 / P1 | 默认空库 | 名称分别 `"a\nb"`、`"a\u0000b"`、`"a\u007fb"`、`"a\u0085b"`，`gpus=1` | 每项 400；控制字符位于内部，不能靠 trim 放行 | 无 Worker 提交，不产生额外伪造日志行或数据库编码错误 | 无写，rev=0 |
| INP-09 / P1 | 独立样本；对 1 秒样本暂停后台循环，使用一次真实 Worker 回合，避免在观察前再次扫描 | `S(min,1,1)` 或 `S(max,1,86400)` 等最终回执 | 各 201；`durationSeconds` 为 JSON 整数，且 `deadlineAt-startedAt` 为精确的 1/86400 秒 | 各 W(201,置1,到0)，不是未到期误结算 | 每个样本 1 任务、1 回执、1 归属；`duration_seconds=1/86400`，UTC 时间差一致，无需等 24 小时；rev=1 |
| INP-10 / P1 | 默认空库 | `S(omit,1)`；新键送 `{"name":"null","gpus":1,"durationSeconds":null}` | 两次 201；两任务 `durationSeconds/deadlineAt:null`；G 中仍 `RUNNING` | 两条 W(201,置1,到0)，后续空扫描不出现到期结算 | 两任务和两回执，b0/b1 各一归属，两行 `duration_seconds/deadline_at IS NULL`；rev=2 |
| INP-11 / P1 | 默认空库 | 其余字段固定 `{"name":"duration","gpus":1}`；`durationSeconds` 分别 `0`、`-1`、`86401`、`1.5`、`"1"` | 每项 400 | 入口拒绝，无 Worker 提交 | 无写，rev=0 |
| INP-12 / P1 | 默认空库；额外的动作样本先 `S(A,1)` | 提交原始体分别为 `null`、`[]`、`{"name":"x","gpus":1,"extra":true}`、`{"name":"x","gpus":1} {}`、`{"name":"x","gpus":1`；对 A 的 complete 分别发 `null`、`{"force":true}` | 每项 400；动作只能发单个空 JSON 对象 | 各输入失败保留访问证据，没有对应 Worker 回合 | 提交样本无写；动作样本 A 仍 `RUNNING` 且保留原槽，动作无命令，版本不变 |
| INP-13 / P1 | 默认空库 | 构造总长 8193 字节的合法 JSON：`{"name":"size","gpus":1}` 后补 ASCII 空格，`Content-Type: application/json` | 413，不因第一个 JSON 对象合法而忽略整包限制 | 访问 413，无 Worker 提交，不输出整包 | 无写，rev=0 |
| INP-14 / P1 | 默认空库 | POST `/api/v1/tasks`，UTF-8 正文 `{"name":"text","gpus":1}`，`Content-Type: text/plain` | 415 | 访问 415，无 Worker 提交 | 无写，rev=0 |
| INP-15 / P1 | 默认空库 | 使用 `{}` 向 `/tasks/{id}/complete` 发 POST（带 API 前缀），ID 分别 `0`、`-1`、`1.5`、`xyz`、`9223372036854775808` | 每项 400；不要把格式错误和不存在的合法 ID 混成 404 | 无对应 Worker 提交 | 无命令、任务、归属；rev=0 |
| INP-16 / P1 | 默认空库 | `S(key,1)` 分别缺 `Idempotency-Key`、发送 `Idempotency-Key: not-uuid`；另 `O(not-uuid)` | 两次 POST 400，回执查询非法 ID 400；无可跟踪命令 | 访问拒绝，未入站、无对应 Worker 提交 | 无写，rev=0 |
| INP-17 / P1 | 专用空测试库，以迁移/夹具角色把 `tasks.id` 序列的下一值设为 `9007199254740993` | `S(precise,1) → G → F(9007199254740993)`；另检查快照各字段类型 | 201/200/200；任务 ID 和 b0 的 `taskId` 初始均为精确字符串 `"9007199254740993"`；`revision` 字符串、`slots[].index` 与 `gpus` 为数值、`serverTime` RFC 3339 UTC、无归属为 JSON `null` | 提交/完成日志指同一精确任务 ID，不因客户端数值舍入关联到另一任务 | 同一 `bigint` ID 终结，归属确实释放，2 回执、1 任务，rev=2 |
| INP-18 / P1 | 真实同源 API 在线、空库 | 附正常业务头对 `S(cross,1)` 加 `Origin: https://other.invalid`、`Sec-Fetch-Site: cross-site`；随后同源用新键 S 同一任务 | 跨站 403（安全拒绝为纯文本，不检查业务错误体），响应含 `X-Request-ID`；同源 201 | 按请求 ID 仅命中一条 `action=cross_origin_denied status=403` 访问日志，operationId 为空；只有同源 W(201,置1,到0) | 最终只有同源 1 命令、1 任务、b0 归属；rev=1 |

### 4.4 真实浏览器与 API 端到端

使用同源真实 Web、真实 API/Worker/PG。断网或响应乱序夹具可转发、延迟或丢弃**真实**响应，不替换快照、回执或业务结果；用浏览器网络记录验证请求头及正文，必要时截取界面与对应版本的证据。不得把静态页面或自造响应当作集成覆盖。

| ID / 优先级 | 前置 | 步骤与精确输入 | 网络与页面预期 | 日志预期 | 数据库预期 |
| --- | --- | --- | --- | --- | --- |
| WEB-01 / P0 | 真实栈空库，开生产构建首页 | 浏览器填 `Web-A/4`、`Web-B/2`、`Web-Q/1`（时长留空），按最终回执依次提交；点完成 Web-A，再点取消 Web-Q | 首页及 G 200，写业务码 201/201/201/200/200；依次看到 a4+b2 满、Q 等待资源、Q 自动上 a0、Q 取消后 a 空且 b 仍满；排队只可取消，运行可完成/取消，终态不可操作 | 3 条 submit、1 complete、1 cancel 的提交日志；完成回合 `placed=1`，另有真实 G 查询证据 | 5 回执，3 任务历史，最终只有 B 在 b0–1；rev=5，无虚构前端状态 |
| WEB-02 / P1 | 真实栈空库 | 填 `BadWeb/5` 尝试提交、再填全角空白名称/1；同时用直接 HTTP 单独复核 `S(BadWeb,5)`；改为 `GoodWeb/4` 提交 | UI 在请求前阻止非法项并给反馈（没有 POST）；绕过 UI 的请求为 400；修正后 201，a0–3 可见 | 直接 400 访问记录、无相应 Worker 提交；仅 GoodWeb 一条 W(201,置1,到0) | 非法项无写，修正后 1 任务/1 回执/4 归属；rev=1 |
| WEB-03 / P1 | 真实栈空库，打开浏览器 | 填名称 `<strong data-qa='literal'>红 & 蓝</strong>`、1 卡；提交后刷新 | 201，刷新 G 200；列表保留完整文本，包括尖括号与引号，任务名称所在单元没有生成 `strong[data-qa='literal']` 元素 | 只处理一次提交，刷新不会发第二个 POST；不写请求体日志 | 名称原样保存（无首尾空白），回执+1、任务+1、b0 归属+1；刷新无写 |
| WEB-04 / P0 | 先正常启动栈，随后停全部 Worker；API 在线 | 从页面提交 `Hold/1`；确认收到 202 后同标签刷新；再启动 Worker | 202 和 O:200 `PENDING`；刷新后继续原回执、显示“已受理”而不是资源排队，直到 O:200 `APPLIED/result.statusCode=201`、G 显示 Hold 一次；无另建意图 | API 同一 operation 被多次查；恢复前 0 条对应 Worker 提交，恢复后仅 W(201,置1,到0) | 停机期 1 PENDING、无任务及槽写，`oldest_pending` 观测变化不增加 rev；恢复后同一回执终结、Hold 在 b0，Δrev=1 |
| WEB-05 / P0 | 可控浏览器网络转发；G 显示空库 | 提交 `Lost/1`，转发 POST 至真实 API，待管理员看到命令已落库后丢弃响应；同标签刷新 | 首次客户端网络失败；同代际刷新后以原路径、参数和键重放，拿到同一业务 201 或同一 O，G 只有一个 Lost；最终意图才清除 | 可见两次相同意图的请求记录，但一个 operation 仅一条 W(201,置1,到0) | 1 回执、1 任务、1 归属，rev=1；第一次响应丢失没有撤销受理 |
| WEB-06 / P1 | 真实栈；网络夹具能缓存一份真实 G 响应，另有独立客户端 | 在 rev=0 抓获但延迟 G，随后页面提交 `New/1` 并取得 201，再释放旧 G；等下一次正常轮询 | 旧、新 G HTTP 200，提交业务 201；已显示新版本后不得回跳至空表或空槽；同一时刻最多一个正常轮询 G，允许成功写触发取消旧读 | 有真实旧版/新版访问记录，仅一 W(201,置1,到0)；旧响应不触发重发 | 1 任务/1 回执/1 归属、rev=1；重复读不改库 |
| WEB-07 / P0 | 隔离旧库在同一标签中有未完成的 `S(Old,1)` 意图；记录旧代际 `G1`，可安全切换同源指向另一个新库 `G2` | 切后在新库建立 `S(Fresh,1)`（允许 ID 与旧库复用）；刷新旧标签；另以旧 `X-Cluster-Generation:G1` 对 Fresh ID 发 `C`，带新键 | 刷新 G:200、`G2≠G1`，提示重确认且不重放旧意图；显式旧代际写入 409，不取消 Fresh | 新库不得有旧意图对应 Worker 提交；旧代际请求留 409；只存在 Fresh 的提交日志 | 旧库证据独立保留；新库保持 Fresh `RUNNING`、其 1 回执、b0 归属和 rev=1，无旧意图或失败取消入站 |
| WEB-08 / P1 | 初始有 `S(A,1)`；桌面 1280×800 与窄屏 390×844 两份验收记录 | 在每个尺寸查看节点/任务/动作，随后断开浏览器网络并恢复；断网期间从独立客户端 `C(A)`（每个视窗样本独立） | 样本初始/恢复 G 200，独立取消 200；断网保留最后数据并标记过期，恢复后见 A `CANCELED` 且 b0 空；窄屏无关键操作被遮挡、状态不只靠颜色 | 断网请求没有伪造成功日志，恢复有实际 G；独立取消仅一条 W(200,置0,到0) | 样本最终 A 原行终结、其槽删除、增加一取消回执；断网 UI 本身不写入，Δrev=1 |

### 4.5 幂等与持久回执

| ID / 优先级 | 前置 | 步骤与精确输入 | 接口预期 | 日志预期 | 数据库预期 |
| --- | --- | --- | --- | --- | --- |
| IDM-01 / P0 | 两个 API 实例 A/B、两个独立 Worker 实例连接同一测试库 | 所有客户端同一 UUID，屏障同时释放 20 个 `S(same,1)`（A/B 各 10 次）；记录所有结果 | 20 次均最终 201；收到 202 的 `Location/id` 指同一 operation；最终 `task.id` 和原结果相同 | 两个 API 都收到请求；该 operation 仅一条 W(201,置1,到0)，不要求哪一 Worker 胜出 | `operations` 唯一键仅 1 行、任务 1 行、b0 归属 1 行；rev=1 |
| IDM-02 / P0 | `S(A,1)` 已 201，记录原键 K、原回执及 A 的 ID | K 重发 `S(A,2)`，再用 K 发 `F(A)`；最后 K 原参 `S(A,1)` | 409 `KEY_REUSED`、409 `KEY_REUSED`、原 201；A 仍在跑 | 两次 409 留入口访问证据；原回执重读无新 Worker 提交 | 原命令负载、状态和结果不变；1 任务 1 归属，没有终结动作回执；Δrev=0 |
| IDM-03 / P1 | 默认空库 | K 发 `{"gpus":1,"name":"　 Same  ","durationSeconds":null}`；同 K 发 `{"name":"Same","gpus":1}`；再用新键发第二份规范化参数 | 两个同键返回原 201、同一 ID；新键 201，另一个任务 ID、同名合法 | 对两个新意图共两条 W(201,置1,到0)，不为规范化后的重放再执行 | 恰 2 任务、2 回执，名称均 `Same`，b0/b1 都占用；rev=2 |
| IDM-04 / P0 | 栈已健康，随后停全部 Worker | K 向不存在的 `9223372036854775807` 发 `F`，并用同 K 重放；`O` 查询；恢复 Worker 后再查 O、重放 K | 两次 POST 202 同一 `Location`；停机 `O` 为 200/PENDING 对应 `result:null`；恢复 `O` 仍 HTTP 200，`REJECTED`、内层 404 `TASK_NOT_FOUND`；最终直接重放 404 | 恢复前无对应 Worker 提交；恢复后恰一条 W(404,置0,到0) | 始终仅 1 命令，从 PENDING 到 REJECTED；任务、归属、rev 均不变 |
| IDM-05 / P0 | K 提交 A1 得原 201 和 `RUNNING`；另用新键 `F(A)` 得 200 | 重新用 K 发 `S(A,1)`，并获取 G | 201 的 `task/revision` 与原创建回执逐字段相同，即便 G:200 现为 `COMPLETED`；回执不能覆盖新快照 | K 重放无新增 W；日志只显示原 submit 和 complete 提交 | 原 201 回执保留；历史任务仍 `COMPLETED`，无归属、无新回执，Δrev=0 |
| IDM-06 / P1 | `S(A,4) → S(B,2) → S(Q,1)`；K 发 `F(Q)` 并取得 409 | 新键 `F(A)` 让 Q 运行；用 K 再 `F(Q)`；最后换新键 `F(Q)` | 200 后 Q 可运行；同 K 仍返回原 409（历史 `task.status=QUEUED`），新键实际完成 Q 返回 200 | 同 K 拒绝回执重放无提交；新增 A/Q 两个完成各一条 W，前者置1后者置0 | 原拒绝回执不变；Q 最终 `COMPLETED`、原槽释放，B 原归属不动；Δrev=2 |

### 4.6 多实例并发和收敛

用屏障并发发请求、独立连接观察已提交快照；不能用客户端发出顺序推定任务 ID、胜者或锁获取顺序。不用进程内锁替代跨进程测试。

| ID / 优先级 | 前置 | 步骤与精确输入 | 接口预期 | 日志预期 | 数据库预期 |
| --- | --- | --- | --- | --- | --- |
| CON-01 / P0 | 两 API、两 Worker；`S(A,4) → S(B,1)`，仅 b1 空闲 | 屏障并发提交 `Race-01` 至 `Race-32` 各 1 卡，均不同键，A/B 各 16 个；每个都取最终回执，中途反复 G | 32 个 201，其中恰 1 个新任务 `RUNNING`（b1），31 个 `QUEUED/CAPACITY`；采样从未见单槽双占或临时部分分配 | 32 个 operation 各一条 W(201)，其中 `placed=1` 恰一次，其余 0；可由任一 Worker 执行 | 新增 32 任务与 32 回执；只有一条新归属；A/B 原归属不变，稳态总计 6；Δrev=32 |
| CON-02 / P0 | 两 API、两 Worker；`S(A,4) → S(B,2) → S(Q,1)` | 屏障同时发 A 的 `F` 和 `C`，不同键；然后用新键再发胜出动作与另一动作 | 并发两次恰 200 和 409（谁先提交不固定），同动作重试 200、相反动作 409；G 中 Q 自首个终态版本起占 a0 | 4 个操作各一条对应 W；只有胜出的初次终态置1、其他置0，未重复下发释放或补位 | A 仅一个终态和 `finished_at`，Q 只开始一次且只 1 归属，B 不变；4 回执，Δrev=1 |
| CON-03 / P0 | 两 Worker；`S(A,4) → S(B,2) → S(Q1,4) → S(Q2,2)` | 不同 API、不同键并发 `F(A)`、`C(B)`；期间 G，最后等两个回执 | 两个最终 200；稳态 Q1 在 a0–3、Q2 在 b0–1；接受两种提交顺序，任何中间快照均一致 | 各 operation 一条 W(200,置1,到0)，两笔版本各 +1；不要求整齐的墙钟顺序 | 原 A/B 归属都清除、其终态独立；Q1/Q2 各单次开始，4+2 全占；新增 2 `APPLIED`，Δrev=2 |
| CON-04 / P1 | 两 API、两 Worker；`S(A,4) → S(B,2) → S(Older,4)` | 同一屏障发 `F(A)` 和新键 `S(Newer,4)`，收齐回执并 G | F=200、S=201；先入队的 Older 最终在 a，Newer 排队；两种命令次序都不得让新提交绕过旧同规格任务 | `complete` W(200,置1,到0)；Newer W(201,置0,到0)；operation 的日志顺序只按实际提交判 | Older 获 a0–3，Newer 零归属；B 原两卡不动；回执+2、任务+1，Δrev=2 |

### 4.7 故障注入、提交边界与恢复

只在隔离库中使用管理员夹具、可控 PG 锁/触发器或数据库连接故障代理。故障须有可观测屏障（如 `pg_stat_activity` 中精确 PID 的阻塞状态或夹具命中记录），注入后先保留快照和日志再撤销故障。下列“单轮”指调用真实 Worker 事务路径，不运行后台循环和自动重试，也不是 mock 数据库。移除故障后才允许新轮处理原 operation，禁止改键补单。

| ID / 优先级 | 前置 | 步骤与精确输入 | 接口预期 | 日志预期 | 数据库预期 |
| --- | --- | --- | --- | --- | --- |
| REC-01 / P0 | 真实栈健康；`S(Keep,2)` 占 b；停全部 Worker，保留 API/PG | `S(Offline,4)`、O、G 和 API `/readyz`；重启 Worker，查原 O/G | 停机 API readyz 200、POST 202，O 200/PENDING，G 200 只有 Keep、`oldestPendingAt` 非空；恢复后原 O 200/APPLIED 内层 201，Offline 占 a0–3 | 停机未处理；恢复单个 operation 一条 W(201,置1,到0) | 停机新增 1 PENDING，未改 tasks/allocations/rev；恢复该命令终结并新增 1 任务、4 条归属；Keep 原归属不动，Δrev=1 |
| REC-02 / P0 | `S(A,4)→S(B,2)→S(Q,2)`，停后台只留单轮；在测试库对 A 状态更新设置故障点，命中于旧归属删除之后 | `F(A)` 先取 202；单轮在 A 从 RUNNING 更新时暂停并报测试错误；独立读；清除夹具，另一 Worker 处理同一命令 | 故障期间 G 200 仍 A 占 a0–3、Q 排队，O 200/PENDING；恢复 O 200/APPLIED 内层 200、Q 占 a0–1 | 首轮有故障标记和 operation ID，不出现成功提交；恢复仅一条 W(200,置1,到0) | 失败后原 A/B 占用、Q 与 rev 均不变，旧归属没丢；恢复一次，Δrev=1 |
| REC-03 / P0 | 默认空库；测试 `allocations` 插入点当正在放置的 slot=1 时故障；单轮 | `S(Split,4)` 取 202，再运行单轮，确认已走到第二张卡插入后使事务失败；独立读，再撤故障重跑 | 故障时 O 200/PENDING，G 200 无 Split、所有槽空；恢复 O 200 内层 201，并一次显示 a0–3 | 错误含对应 operation，无该轮提交日志；复跑仅 W(201,置1,到0) | 未提交的任务插入及先写的槽 0 归属一同回滚；恢复后恰 1 任务、4 条归属且仅 1 回执，Δrev=1 |
| REC-04 / P0 | 默认空库；测试触发点仅在所测命令首次 `PENDING → APPLIED` 写回执前报错；单轮 | `S(Receipt,2)` 先取 202，故障轮后 O/G；清故障后复跑原命令 | 故障后 O 200/PENDING，G 200 不见 Receipt 或任何占用，不得返回假 201；恢复 O 200 内层 201 | 故障与原 operation 关联，无错误轮提交事件；成功仅 W(201,置1,到0) | 任务、归属、可能已执行的 revision 更新全部回滚，回执未终结；恢复后 1 任务、b0–1 两归属，rev=1 |
| REC-05 / P0 | 两个独立 Worker；单独控制待处理命令；用测试屏障让 W1 已持集群锁且尚未提交，阻止 W2 过锁 | `S(Takeover,4)` 取 202；确认 W1 已进入事务后断开其事务连接或杀死该进程；释放夹具，W2 接手 | O 初为 200/PENDING，接手后最终 200/APPLIED 内层 201；G 新版仅一任务占 a0–3 | 记录 W1 断开/退出和 operation；W1 无成功，W2 仅一条该 operation 的提交日志 | W1 未提交写入全回滚且锁释放；W2 只生效一次，1 业务任务、4 归属、1 最终回执、rev=1 |
| REC-06 / P0 | 真实 API、独立 Worker、能阻断响应的转发器 | 转发现实 `S(Committed,1)`、不让 POST 响应到客户端；管理员确认 APPLIED 后终止原 Worker；启动另一 Worker 并用原键原参重放 | 首次客户端网络错误（无 HTTP 状态）；第二次 201 或跟踪至原最终 201；G 200 不出现重复 Committed | 只允许原实例一条 W(201,置1,到0)，接替实例不得重新提交此 operation | 1 任务、1 归属、1 回执，保留原时间/版本；接管后 Δrev=0 |
| REC-07 / P1 | 健康 Worker 保持扫描；为测试连接设置可识别应用名，确认只影响监听连接，普通 SQL 正常 | 中断专用 LISTEN 并暂阻其重连；用合法头 `S(NoNotify,1)`；恢复监听后再 `S(Next,1)` | 在监听仍不可用时 NoNotify 不丢，即使先 202 也最终 201；恢复后 Next 201；两次 G 均 200、任务各出现一次 | `worker notification listener disconnected`；扫描期间 NoNotify 有一条 W(201,置1,到0)，重连后 Next 仅一条 | 每条真实命令各终结一次，2 任务、2 回执、b0/b1 各一占用，rev=2；不把 NOTIFY 当队列 |
| REC-08 / P0 | 真实 API/Worker/PG；控制会话提前拿 `local` 的 `FOR NO KEY UPDATE`，不修改数据 | `S(LockWait,1)`，确认 Worker 锁等待且观察至少一次配置锁超时；查询 O/G，释放控制锁 | 受理不被集群调度锁阻止，POST 202，O 200/PENDING，G 200 仍空；释放后同一 O 200/APPLIED 内层 201 | 锁超时有 `worker scan will retry` 与 SQLSTATE `55P03`（或等价锁超时类别）；重试后仅一条成功 W | 被锁期间命令已持久化、业务无写，超时回滚不丢命令；恢复后 1 任务、b0 归属、rev=1 |
| REC-09 / P0 | 数据库正常时记录空库代际及头；故障代理只切断测试库连接，故障开始前确认没有本例请求在途 | 断库：查 `/livez`、`/readyz`、G，发 K=`S(StoreDown,1)`；恢复 PG 后用 K 原参查证并重试 | 进程在线时 livez 200，readyz/G 503；已确认请求未获入库时 POST 503 `STORE_UNAVAILABLE`，不返回假成功；恢复后最终 201，旧代际保留。若注入在提交确认边界导致响应网络失败，只能按同键查证，不推定未写 | 记录连接故障与恢复类别、关联 K 的访问结果；库断时无本地调度，恢复后成功 W 恰一条；日志无口令/完整连接串 | DB 恢复对账最终一个 K 对应命令和一个任务、一个 b0 归属、rev=1；不要求断库时从失联 DB 强取 SQL 证据 |
| REC-10 / P1 | 管理员用合法命令形状置一个 `kind=submit,payload_version=999,payload={"name":"future","gpus":1}` 的最早 PENDING，另有正常 API/PG | 启动该范围 Worker，再发 `S(Behind,1)`；取两条 O/G 和健康日志 | 两 O 200/PENDING；Behind 若预算耗尽 POST 202；G 200 仍空，故障 Worker 不对外报告 ready（监听可达时 503，进程退出则记连接失败/退出） | 明确指明未知 payload 版本和首条 operation ID；不得跳过首条并假称后序完成 | 两 PENDING 及原 payload 保留；`tasks/allocations` 空、rev=0；故障不是业务 REJECTED |

### 4.8 数据库时钟、到期优先与离线补结算

数据库逻辑时刻记为 T。精确相等和 `±1 μs` 属于纯时间判定，不要求 HTTP 恰好撞上微秒。以下用同一个 PG 时钟建立事件先后，读取 UTC 时间比较时间点而非字符串格式；超过稳定观察窗口要记录超时，不将 HTTP 等待预算当作调度或运行时长。

| ID / 优先级 | 前置 | 步骤与精确输入 | 接口预期 | 日志预期 | 数据库预期 |
| --- | --- | --- | --- | --- | --- |
| CLK-01 / P0 | `S(A,4,30) → S(B,2) → S(Q,1,10)`，Q 排队；具体到期可由隔离夹具预设合法 A 时间以缩短等待 | G 确认 Q 未开始；等待 PG 时间超过 A 的 `deadline_at`，轮询 G；Q 运行后记录其截止，再等结束 | G 始终 200；A 自动 `COMPLETED` 且同新版 Q 开始，Q 的 `deadlineAt-startedAt=10s`，之后自动结束；B 始终运行 | 两个自动回合各 `expired=1`，第一个 `placed=1`、第二个 `placed=0`；无伪造手动请求日志 | A/Q 的 `finished_at` 分别等于各自 deadline，不是扫描读到时间；Q 不扣排队时间；扫描只改任务/归属/rev，不新建 commands，Δrev=2 |
| CLK-02 / P0 | `S(A,1,30)`，从 PG 基线确认仍有足够的截止前余量 | `C(A)`，用 `operations.resolved_at` 和 A 截止证明确实在截止之前裁决；在同一夹具以单轮执行可控制回合 | 最终 200 `CANCELED`；重复查询后状态不变 | W(200,置0,到0)，`action=cancel`，不记过期完成 | `finished_at=resolved_at<deadline_at`，A 唯一归属删除，保留原 deadline；新增 1 `APPLIED`，Δrev=1 |
| CLK-03 / P0 | `S(A,4,30)→S(B,2)→S(Q,1,10)`；停后台循环，控制连接锁集群；等待中的单轮事务设测试专用无限锁等待但总上下文有界 | 发 `C(A)`（202）；用 `pg_stat_activity` 确认真正单轮正在等锁；在控制事务内给 A 设置合规时间（`started_at=D−30s`，`created_at<=started_at`，`deadline_at=D`），使等待事务开始时刻 `<D` 且解锁前 PG 已 `>D`，随后提交控制事务；这**一次**单轮须完成裁决，不允许靠下一轮重试 | O 200/REJECTED 内层 409 `INVALID_TRANSITION`，结果 task=A `COMPLETED`；G 同新版 Q 已 RUNNING；再以新键 F(A) 最终 200 原终态 | 一条 cancel W(409,置1,到1)，记录锁等待；之后 complete W(200,置0,到0)，不改历史 | `A.finished_at=D<cancel.resolved_at`；Q 的 `started_at=cancel.resolved_at` 且完整 1 槽，B 不动；冲突回执和补位同事务提交，Δrev=1 |
| CLK-04 / P0 | `S(A,4,30)→S(B,2)→S(Q,1,10)`；B 手动；在 A 截止前停 Worker，保留持久库 | 停机期间发 `C(A)` 为待办；确认 PG 时间过 A 截止后再恢复；抓首个可见恢复版本，记录 A 截止、Q 开始和 B 卡号 | 停机 POST 202、O 200/PENDING；恢复后 O 200，内层 409，A 已完成，Q 在 a0 按恢复后的实际时刻开始；B 在 b0–1 | 恢复提交 `expired=1`、`placed=1`，关联取消结果 409；不得有取消成功或虚构的停机期放置 | `A.finished_at=A.deadline_at`，`Q.started_at>A.deadline_at` 且 Q 截止相对开始 +10 秒；B 开始/卡号不变；迟到取消写 REJECTED、只升一版 |
| CLK-05 / P1 | 真实 Web 和 Work­er；`S(Clock,1,60)`；确认 PG 时间尚距截止足够 | 用浏览器测试时钟将客户端 `Date.now()` 分别偏移 `+1h`、`−1h`，刷新 G 并观察倒计时/动作；单独由 PG 时间确认是否已到截止 | G:200 提供 `serverTime`；客户端偏差不使任务/卡位提前变为完成/空闲，不发送完成请求；到期最终仅采用后端结果 | 客户端改钟不产生操作提交；真实到期才见自动 `expired=1` | 截止前状态/归属/rev 不变；到期回合后 `finished_at=deadline_at`、归属归零，无新增写意图，Δrev=1 |

### 4.9 三种策略、部署配置与对照

配置通过已部署的一次性 `configure` 命令提交，记 `Cfg(策略,R)` 为设置 `SCHEDULER_POLICY=策略`、`RELEASE_ID=R` 的新发布意图，R 为记录在用例证据中的 UUID。配置命令的 CLI 退出码与 DB 中管理回执的 `result.statusCode` 分开；无管理 HTTP 入口，不虚构 HTTP 成功码。每次切换后用 G=200 验证当前策略。

| ID / 优先级 | 前置 | 步骤与精确输入 | 接口或 CLI 预期 | 日志预期 | 数据库预期 |
| --- | --- | --- | --- | --- | --- |
| POL-01 / P1 | 两个独立空库：A 默认，B `Cfg(skip-first,R)` 先成功 | 两库各顺序 `S(Two,2)→S(Four,4)→G` | 配置退出 0；各库 201/201、G 200。A=`skip-best`，Two 占 b、Four 占 a 均启动；B=`skip-first`，Two 占 a0–1，Four `QUEUED/FRAGMENTED` | 两库 `policy` 字段正确；A 放置数 1/1，B 1/0 | 两库各 2 新业务任务/回执；A 六归属，B 两归属且 Four 不占卡；各 Δrev=2（不含配置） |
| POL-02 / P0 | 两个独立空库：A=`skip-best`，B=`strict-best` | 两库各 `S(Hold,3)→S(Head,4)→S(Small,2)→G` | 三次均 201，G 200；两库 Hold 均 a0–2、Head `QUEUED/CAPACITY`；A 的 Small 在 b，B 的 Small `QUEUED/HEAD_BLOCKED` 且 b 仍空 | A 的第三回合置1；B 的第三回合置0；日志策略以对应库配置值为准 | A 的 Small 恰获 b0–1；B 两排队任务零归属，不能抢占 Hold；两库各 Δrev=3 |
| POL-03 / P0 | `strict-best` 已生效；按 POL-02 获 Hold、Head、Small 三任务 | `C(Head) → G` | 200，Head `CANCELED`；首个新版本 Small 立刻占 b0–1，Hold 原卡不动 | W(200,置1,到0)，`policy=strict-best`，目标为排队 Head | Head 未运行、无历史节点/开始时间，新增 1 取消回执；Small 同轮补位；Δrev=1 |
| POL-04 / P0 | 两 Worker；`strict-best`，按 POL-02 创建堵塞队列；用控制会话暂持集群锁 | 执行 `Cfg(skip-best,R1)`，观察配置仍 PENDING 且 G 显示旧策略；解锁等回执、取 G；随后用新 R2 `Cfg(strict-best,R2)` | 等锁 G 200 且 Small 仍 `HEAD_BLOCKED`，切换两个 CLI 均退出 0；新策略与 Small 在 b 同一版本可见；回退仅改策略，不迁移或抢占 Hold/Small | 各管理 operation 一条 W(200)，切换至 skip-best 的 `placed=1`，回退置0；两副本处理后续业务时记录一致的库内策略 | 两条 `system/configure` APPLIED，策略与补位同 tx 替换；回退时已有归属、开始时间不变；Δrev=2 |
| POL-05 / P1 | 初始 `skip-best`，空库 | 依次 `Cfg(skip-most-free,R1)`、`Cfg(strict-best,not-uuid)`；再用空的 `SCHEDULER_POLICY` 与空 `RELEASE_ID` 运行 configure | 前两项退出非 0，分别为未知策略、发布 ID 不是 UUID；空策略退出 0 当空操作；G 200 一直 `skip-best` | CLI 对前两项指明参数问题；无管理 Worker 提交 | 三项均无新回执、任务、归属，策略与 rev 不变；不把扩展示例当第四个策略 |
| POL-06 / P1 | 默认空库 | 四次：`Cfg(strict-best,R1)`、同 R1 同策略、同 R1 改 `skip-first`、新 R2 改 `skip-first` | CLI 依次 0/0/非 0/0，G 200 最终 `skip-first`；原同键同参显示同一 operation | R1/R2 各一条 W(200,置0,到0)；R1 异参冲突没有第三笔提交 | 仅两个 `system/configure` APPLIED，R1 原负载不变，两次实际策略变化各升一版，无任务或归属 |
| POL-07 / P1 | 空库，初始化 `skip-first` | `S(A,2)` 确认 a0–1；`Cfg(skip-best,R)`；`S(Tie,1) → G` | 201/配置退出 0/201；Tie 在 a2，因为两个候选各余 2，按节点名和最小槽号决胜；A 不迁移 | 首个 submit 策略 `skip-first`，后一个 `skip-best`，配置 W(200,置0,到0) | a0–1 仍 A、a2 为 Tie，a3 与 b 都空；两个业务回执加一个管理回执；Δrev=3（不含前置配置） |
| POL-08 / P2 | 离线回放入口可用；用验证方案的固定负载 B1–B4，不连接业务库 | 对 B1、B2、B3、B4 各比较 `skip-best`、`skip-first`、`strict-best`，逐任务保留节点、虚拟开始/结束及等待 | CLI 退出 0、无 HTTP；B1 的 4 卡等待：Best=0s、First=9s；B2 第 3 个开始：SkipBest=2s、StrictBest=10s；B3 4 卡开始：StrictBest=4s、SkipBest=22s、SkipFirst=100s；B4 第 3 个等待：Best=8s、First=0s | 保存标准输出时间线及指标，无生产 Worker 处理或回执日志；同输入同策略重复回放结果相同 | 无数据库连接、无写；若跑在真实栈旁，`tasks/operations/allocations/cluster` 全量前后不因回放变化 |

### 4.10 隔离、SQL 约束与服务就绪

多集群和多租户样本通过可信的服务端测试范围注入实现，不增加公开的租户或集群切换接口；权限断言用相应运行角色，只有布置夹具的连接可使用管理员角色。数据库级用例先留证 SQLSTATE，再撤销实验事务；SQL 命令的错误不能冒充对外 HTTP 业务码。

| ID / 优先级 | 前置 | 步骤与精确输入 | 接口或 SQL 预期 | 日志预期 | 数据库预期 |
| --- | --- | --- | --- | --- | --- |
| ISO-01 / P1 | `C1/C2` 两范围，同租户 `T`，各有 `node-a` 的 0 号槽，独立 Worker 范围；各从空开始 | 在 C1、C2 以同一 K 分别 `S(Same,1)`，各 G；以 C2 范围查 C1 的 O | 201、201，各 G 200 仅本集群任务，跨集群 O 404；同名节点、同号槽不是同一物理键 | 各集群各一条 W(201,置1,到0)，operation/cluster 不串 | `(C1,node-a,0)` 与 `(C2,node-a,0)` 可各有一条独立归属；各 1 回执/1 任务/独立 rev=1 |
| ISO-02 / P0 | 同一集群只有 `node-a` 槽 0；服务端可信租户 T1/T2，均无任务 | T1/T2 同一 K 各 `S(Shared,1)`，T1 先等 201；双方 G，T2 查 T1 的 O、分别发 `F`/`C` 指向 T1 ID（新键）；最后 T1 `F` | 两次提交均 201，T2 排队；T2 看不到 T1 的任务/回执 ID，槽显示被占用但不泄露 T1 `taskId`，跨租户 O/F/C 均 404；T1 完成 200 后 T2 开始 | 两 tenant 提交对应不同 operation；越界 O 为访问拒绝，越界 F/C 各一条 W(404,置0,到0)，T1 完成置1 | 同一物理槽绝不分别授予两个租户；T2 越界命令 REJECTED 不改 T1；T1 释放后仅 T2 持有这个物理槽，最终 2 任务、5 回执、rev=3 |
| ISO-03 / P1 | 以 `platform_api` / `platform_configure` 角色测试；已由 configure 正常生成一个 system 回执 | API 查该 op；带 `tenantId:"system"` 和 `clusterId:"other"` 各一次提交；以 API 角色试改 tasks、allocations 或伪造 `system/configure`；以 configure 角色尝试插入 `local/submit` | 查回执 404，两个未知字段 400；直接权限或 RLS 操作 SQLSTATE `42501`；正常 G 200 不受影响 | 2 条输入拒绝、1 条回执不可见的访问证据；禁止动作无 Worker 提交；权限实验由测试连接记录 SQLSTATE | 不新增业务任务/归属，原系统回执/策略不变，非法命令不能落库；Δrev=0 |
| ISO-04 / P0 | 创建 `A` 4 卡在 a、`B` 1 卡在 b、`Q` 4 卡排队；故障样本隔离事务且读 G 作前后对比 | SQL 尝试重复插入 a0 归属、给 B 分配不存在的 b99、给 A 分配另一台存在的 b1、把 Q 绑到 b1（`task_status=RUNNING`）、提交 `task_status=COMPLETED`；每个样本单独回滚 | G 前后 200，API 业务状态相同；SQL 分别 `23505`、`23503`、`23503`、`23503`、`23514` | 约束拒绝由 SQL 试验记录，错误不伪装成 HTTP 业务拒绝，也无对应 Worker 提交 | 全部非法归属未提交，原 a0–3 和 b0 所有者不变；Q 始终零归属，Δrev=0 |
| ISO-05 / P0 | `S(A,2)` 正常在 b0–1；停 Worker，用测试管理员仅删除 A 的 b1 归属，构造约束允许但实际少分一张卡 | 重启 Worker，检查内部 `/readyz` 和日志；对 API 发 `S(Behind,1)`；先取证再由管理员恢复原 b1 并重启 | Worker 不曾就绪（可达时 503，若退出记退出/连接失败）；API 在线可返回 202，O 200/PENDING；修复后 Worker readyz 200、O 内层 201 | 故障明确定位 A 分配 1、申请 2；无“自动清理/重分”提交；修复后 Behind 一条 W(201,置1,到0) | 故障期间 A 保留原核心状态、b0 不被清空，Behind 命令停在 PENDING；修复仅还原 b1 后，Behind 在 a0 完成分配，Δrev=1（不计夹具改动） |
| ISO-06 / P1 | 正常栈：`S(A,4)→S(B,2)→S(Q,1)`；所有任务手动，无待到期任务，已记录代际和 rev | 停止并重新启动 API、Worker、PG 但保留原卷；轮询 API/Worker `/readyz`，再 G、O；最后 `F(A)` | 恢复后两个 readyz 200、G/O 200；同代际、同版本、原卡位及回执恢复；F 最终 200 且 Q 同轮开始 | 正常恢复允许空提交日志 `placed=0,expired=0`，不重复旧命令；完成仅 W(200,置1,到0) | 重启无任何业务变化，已完成迁移不重复种子；F 后原 A 卡释放、Q 获 a0，Δrev=1 |

### 4.11 未来范围：仅验证 Kubernetes 文档和静态示例

下列不是本版运行时测试或真实 GPU 验收。动态节点增减、型号/配额、生产认证、多集群对外入口、控制器、真实训练/推理和硬件利用率均不在本版通过判定中。

| ID / 优先级 | 前置 | 步骤与精确输入 | 接口或静态预期 | 日志预期 | 数据库预期 |
| --- | --- | --- | --- | --- | --- |
| K8S-01 / P2 | 只有 [接入文档](kubernetes.md) 和 [Job 示例](gpu-job.yaml)，不需要集群或显卡 | 静态检查 Job 名 `gpu-task-42-a1`，规格为 `batch/v1 Job`、`parallelism=1`、`completions=1`、单容器 `nvidia-smi -L`、`nvidia.com/gpu: 2`；逐项核对 Pending 的三阶段排查、Job/Pod List/Watch 与对账、模拟分配与真实 Scheduler 的责任界面 | 静态检查可通过；HTTP/集群状态不适用，不执行 Job，不从 `active>0` 推定 RUNNING，不把 Kubernetes 取消请求视为已停止 | 仅记录文档路径、检查结论和示例字段，无 kubelet、Worker 或 GPU 遥测日志可要求 | 不连业务库、无变化，不产生真实任务或占卡证据 |


## 5. 失败处理：先冻结证据，再分析，绝不现场改代码

### 5.1 执行纪律

1. 首次不符立即标记步骤和 UTC 时刻。停止该场景新增业务操作，保留环境与数据，不重启、不清表、不删卷、不调配置、不改实现或断言。必要时先停止故障注入以避免扩大影响，记录动作及其对证据的影响。后台仍可能继续运行，应立即保存 S2，不能把自然恢复后的 S3 当故障现场。
2. 先导出客户端请求、响应、回执轮询轨迹、页面和控制台，再按关联 ID 导出所有实例的日志及数据库快照。并发问题另存屏障时刻、请求顺序、实例路由、连接等待关系、错误码、事务起止、策略版本。保留原件与脱敏分享版，严禁记录密码、连接串、Cookie、令牌。不得把真实业务数据提交到仓库。
3. 以请求为行建立时间线，定位**首次偏离预期的边界**，区分现象、证据、假设和已证实原因。时钟以数据库采样为参照；网络延迟、浏览器缓存与事务提交时间不可互相替代。
4. 原始现场封存后才允许在独立副本做最小复现设计。每次只改变一个因素，例如双 Worker 改为单 Worker、同键改新键、切换策略或去除网络故障。另记复现次数/总次数。未获执行授权前仅写分析计划，本轮不做复现。
5. 提交独立缺陷记录并约定修复负责人。**测试归档与修复分离**：根因未确定写“待证实”，明确缺什么证据；不以猜测改代码。后续获准修复后另起分支，关联失败编号、回归用例和独立复测结果。首次失败记录不得覆盖或删除。

### 5.2 排因路径（假设，不是实际故障）

| 观察到的异常 | 首先核对的证据 | 如何缩小原因范围 |
| --- | --- | --- |
| 202 长期无结果 | H 回执地址、L 实例就绪/监听/扫描/锁等待、D2 待办年龄 | 无命令先查作用域和提交；有待办无消费查 Worker；反复回滚查首个 SQLSTATE；已终结则查 API 读源、缓存或客户端轮询 |
| 同一提交出现两个任务 | H 两次键与规范化参数，L 受理 ID，D2/D3 提交关联 | 不同键先查刷新或重试是否丢键；同键检查租户和代际；同域同键两条则查唯一约束和实际迁移版本 |
| 完成后等待任务未启动 | H 快照版本和等待原因，L 策略与本轮计划，D3/D4 每节点剩余 | 先排除碎片及严格队首；再看释放是否提交、是否同轮执行补位、是否整体回滚；库已正确则定位页面旧读 |
| 重复取消后别人的卡消失 | H 原任务与后继 ID，L 两次释放的受影响数，D4 S3/S4 同槽归属 | 区分按槽误删与按任务删除；核对第二次是否进入终态副作用路径、后继是否自然到期 |
| 截止后取消赢了 | H 发出与回执时刻，L 等锁和锁后采样，D3 截止与结束时刻 | 核对是否用请求时间或事务开始时间替代锁后数据库时间；排除重试换事务、跨时区与精度截断 |
| 接口正确但页面错误 | H 同代际快照和页面请求顺序，L 服务器版本，D1/D3 已提交状态 | 查旧轮询覆盖、重置代际、会话重放或前端自行结算。不能只凭截图判定后端超配 |

### 5.3 每个失败用例单独复制的记录模板

```text
缺陷编号 / 用例编号 / 轮次 / 优先级 / 实际影响等级：
发现时间 UTC / 发现人 / 提交 SHA / 镜像与迁移版本：
运行环境、集群/租户、策略、拓扑、API/Worker 实例和故障参数：
前置数据与 S0 证据路径：
精确操作序列、并发屏障、首次异常步骤、触发概率：
逐项预期 vs 实际（状态、归属、时间、版本、无关任务）：
H：请求及响应文件、回执 ID、HTTP 与最终业务码、HAR：
L：实例、时间窗、关联 ID、首个异常、提交/回滚证据路径：
D：各时点查询文本与结果、增加/删除/变更行、异常查询结果：
跨层时间线及首个偏离点：
影响范围（任务、槽位、其他租户、是否可恢复）：
候选原因 / 支持证据 / 反证 / 缺失证据 / 置信度：
已排除原因及依据 / 下一步单变量验证计划：
是否做了现场保护或停止注入，谁在何时做了什么：
结论：已证实 / 待证实 / 环境问题 / 契约待决策：
记录负责人 / 复核人 / 原始证据只读位置 / 修复授权状态：
后续修复 PR、复测版本、回归结果（不得改写原始结论）：
```

## 6. 工程交付与验收报告

| 编号 | 未来检查步骤 | 判断依据 |
| --- | --- | --- |
| DOC-01 | 用无现成缓存的普通环境从交付分支按 README 构建，执行主流程，保留卷重启 | 记录实际命令、依赖、耗时与失败位置；主流程 H/L/D 与重启前后归属一致，不能依赖开发者私有配置 |
| DOC-02 | 检查功能分支、提交、PR、CI 证据、AI 记录和限制说明 | 用例可追溯到实现版本；AI 记录有工具、工作、纠偏与验证。用非所有者身份核实交付渠道可读，不授予多余写权限 |

上述静态资料审查不产生业务请求，H/L/D 不适用；不能用它们替代运行时用例。未来报告按环境、优先级和模块列出计划数、PASS、FAIL、BLOCKED、NOT RUN、经批准的 N/A，保留每轮明细；执行通过率为 PASS / (PASS + FAIL)，分母为零时写“未执行”，同时报告未执行与阻塞数。所有必测路径需有完整证据，不接受仅靠通过率放行。涉及超配、错误释放、数据丢失和越权的缺陷未关闭时不得放行。未覆盖项逐项列明原因、风险、责任人和下一步，不能默认通过。
