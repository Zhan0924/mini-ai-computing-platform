# 从模拟任务到真实 Kubernetes GPU 集群

[技术方案](technical-design.md) · [可单独查看的 Job YAML](gpu-job.yaml)

本节为未来接入设计，不要求本地有 GPU 或 Kubernetes。示例是检测 GPU 可见性的短任务，并非平台服务的部署清单。

## 1. 任务如何转为 Job

一次性开发验证或训练优先选 `batch/v1 Job`，而非由平台自己反复创建裸 Pod。Job 控制器负责创建 Pod 和维护完成/失败条件。单任务用一个 Pod、一个工作容器，`parallelism=1`、`completions=1`，不能把四卡任务拆成四个单卡 Pod。`restartPolicy: Never`、`backoffLimit: 0` 便于观察首次错误；不能因此假定程序绝对只执行一次，输出路径和外部写入仍需按任务与 attempt 去重。[Job 语义](https://kubernetes.io/docs/concepts/workloads/controllers/job/)

| 平台信息 | Kubernetes 目标 | 原因 |
| --- | --- | --- |
| 集群、租户 | 受信的集群连接和预分配 namespace | 不允许用户提交任意 kubeconfig 或跨租户 namespace |
| 任务 ID、attempt | 稳定 DNS 名称，例如 `gpu-task-42-a1`，并添加标签 | 用户名称可能是中文或重复，不能直接作资源名 |
| 任务名称 | 注解或平台数据库 | 展示用，不拼进 shell 命令 |
| GPU 数量 | 单个容器的 `resources.limits.nvidia.com/gpu` | 同一个 Pod 放置在一台节点上 |
| 镜像和参数 | 经过白名单审批的工作负载模板 | 第一版的名称和卡数不足以描述训练程序，需新增模板、输入、输出和权限 |
| 模拟时长 | 不直接映射为成功 | `activeDeadlineSeconds` 是超时失败保护而非成功计时器；真实完成由 Job 结果决定 |

事务内记录期望创建的意图，控制器在事务外提交 Job。若提交超时或出现 `AlreadyExists`，按 namespace 和稳定名称查询，核对任务标识、attempt、模板摘要和已记录的 UID；不一致则报告冲突，不盲目接管。仅在确认旧 attempt 不再运行后才允许重建。使用命名空间内最小 RBAC（Jobs 的创建/读取/监听/删除，Pods 与 Events 的只读），不授予平台集群管理员权限。工作容器默认不挂载服务账号令牌。

## 2. GPU 从声明到分配

节点需安装匹配的 NVIDIA 驱动、支持 GPU 的容器运行时和设备插件，检查节点 `status.allocatable` 中是否有 `nvidia.com/gpu`。示例只声明 GPU limit，Kubernetes 将其用作 request；两者同时给出必须相等，不能只写 GPU request。普通整卡模型使用整数，禁用时间切片、MPS 等共享配置，明确 MIG 资源名和整卡不同，否则扩展资源数量不能直接解释为独占物理卡。[GPU 调度](https://kubernetes.io/docs/tasks/manage-gpus/scheduling-gpus/) · [设备插件](https://kubernetes.io/docs/concepts/extend-kubernetes/compute-storage-net/device-plugins/)

调度器按资源请求、标签、亲和性、污点等筛选并打分，绑定 Pod 到节点。kubelet 设备管理器与插件负责节点内设备分配及容器可见性。型号约束用受管理标签加 selector/affinity；普通扩展资源计数不提供板卡拓扑保证。示例不指定 `nodeName`、物理 GPU 编号或 `CUDA_VISIBLE_DEVICES`。部署前应确认镜像可访问、驱动兼容、节点插件和资源名与实际集群一致。

## 3. Pending 排查路径

先区分“没有 Pod”“未绑定节点”“已绑定但容器未启动”。`Pending` 不等于 GPU 不够。以下命令在有权限的目标集群使用，示例命名空间为 `gpu-demo`，需事先创建。

```sh
NS=gpu-demo
JOB=gpu-task-42-a1
kubectl -n "$NS" describe job "$JOB"
kubectl -n "$NS" get pods -l batch.kubernetes.io/job-name="$JOB" -o wide
kubectl -n "$NS" get events --sort-by=.metadata.creationTimestamp
kubectl -n "$NS" get resourcequota,limitrange,pvc
kubectl get nodes -o custom-columns='NAME:.metadata.name,READY:.status.conditions[?(@.type=="Ready")].status,GPU:.status.allocatable.nvidia\.com/gpu'
```

| 观察 | 下一步 | 典型处理 |
| --- | --- | --- |
| Job 不存在或无 Pod | 查 API 返回码、Job 的 `suspend`、`FailedCreate`、准入策略、配额、RBAC | 处理禁止创建、队列未准入或配额问题。不要直接认定为调度器故障 |
| Pod 无节点 | `kubectl -n "$NS" describe pod POD_NAME` 查看 `PodScheduled=False` 和 `FailedScheduling` | 针对事件逐项看 GPU、CPU、内存、taint、selector、affinity、调度门、未绑定 PVC |
| `Insufficient nvidia.com/gpu` | `kubectl describe node NODE_NAME` 核对 Allocatable 与已请求资源；核实插件 DaemonSet、健康和型号 | 可分配总量不是剩余量，按节点减去已请求；两台各剩 2 卡不能满足一个 4 卡 Pod。`nvidia-smi` 利用率低也不代表未被预留 |
| 已有 `spec.nodeName` 但未运行 | 从 Pod Events 和 `containerStatuses[].state.waiting` 查看镜像拉取、卷挂载、CNI、Sandbox 或设备分配错误 | 分别查镜像凭证、PVC/CSI、网络、kubelet、运行时及插件日志；不盲目提高调度优先级 |

## 4. 平台怎样获取真实状态

以 [List/Watch](https://kubernetes.io/docs/reference/using-api/api-concepts/#efficient-detection-of-changes) 或 client-go informer 监听受管 Job、Pod，用 namespace、标签和 owner UID 关联，从列表 `resourceVersion` 开始监听。断连重连，资源版本过期（410 Gone）重新列举并对账。事件用于唤醒，处理时读当前对象，允许重复通知和乱序；旧 UID、旧 attempt 不可覆盖新运行。定期全量核对，外部状态不可读时标记过期，不能把缺失事件解释为已完成。

| 事实 | 平台行为 |
| --- | --- |
| 已准入，Job 存在，Pod 等待调度或初始化 | 展示等待阶段和真实原因；不能以 `Job.status.active > 0` 推断运行 |
| 受管 Pod 运行且工作容器已启动 | `RUNNING`，记录真实 `spec.nodeName`；不伪造物理槽号 |
| Job `Complete=True` | 确认 `COMPLETED`；保留结果后才允许 TTL 清理 |
| Job `Failed=True` | 真实模式扩展 `FAILED`，保留原因；单次 Pod 失败但尚有 Job 重试不能提前终结 |
| 用户取消 | 先持久化取消意图与已知 Pod UID，进入 `CANCELING`。删除 Job 显式传 `preconditions.uid` 和 `propagationPolicy: Foreground`，不依赖客户端默认值。核实原 Job 与该 attempt 的 Pod 都已终止或清理，再记 `CANCELED`。已有成功证据优先；外部删除或状态不明进入 `UNKNOWN` 待对账 |

[前台级联删除](https://kubernetes.io/docs/tasks/administer-cluster/use-cascading-deletion/) 发出后，不能仅凭 owner 引用不存在或删除请求被接受就判成功。按已知 UID 与任务/attempt 标签重新列举核实；节点失联或强制删除不能证明进程已停止时先隔离再对账。

真实模式新增状态是后续 API 演进，不把失败映射成模拟的“已完成”。真实集群不能靠前端按钮强行宣告完成，运行超时应走取消/失败语义。平台展示的请求量从 Kubernetes 对象推导；要展示卡号或硬件实际利用率，需另外接入 kubelet PodResources、设备遥测等来源。

## 5. 调度职责切换

| 责任 | 模拟模式 | Kubernetes 模式 |
| --- | --- | --- |
| 用户请求、幂等、队列与业务准入 | 平台 | 平台或委托 Kueue；同一规则只保留一个权威执行方 |
| 节点选择 | 本地 Go 策略 | [kube-scheduler](https://kubernetes.io/docs/concepts/scheduling-eviction/kube-scheduler/) 过滤、评分、绑定 |
| 单卡排他、具体设备和释放 | PG 模拟槽位与事务 | Kubernetes 资源请求、kubelet、设备插件与 Pod 生命周期 |
| 完成事实 | 数据库时钟或手动操作 | Job/Pod 观测与对账 |

切换时以独立集群身份启用新后端，原模拟任务先排空或保留在原模式。不要让模拟器先占卡再要求 Kubernetes 再占一次，更不能用本地“空闲”覆盖集群事实。
