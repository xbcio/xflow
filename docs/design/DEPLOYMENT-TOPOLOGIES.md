# 部署拓扑指导

> Status: 现状与规划混合标注，见文中「已实现 / MVP 已实现 / 规划」标签与 [§7](#7-现状-vs-规划)。

xflow 是一个通用、可嵌入的工作流引擎 SDK：用户用 DAG 编排节点（内置或自定义），SDK 本身即分布式载体。本文梳理 SDK 的三种运行模式与未来的 server + runner 集群架构，帮助使用者和开发者理解每种拓扑的定位、依赖、执行者、适用场景与限制。

> 阅读前提：引擎核心 `engine/` 由两个接口装配 —— `StateStore`（状态存储）与 `TaskQueue`（任务入队）。通用执行边界在 `execution/`：`Dispatcher` 构建 `TaskLease`，`Executor` 执行或转发，`Runner` 是进程内执行器。`backend.Provider` 抽象出可复用后端装配契约，SDK 负责组装核心能力：`NewLocal` 使用 `backend/providers/local`，`NewCluster` 使用 `backend/providers/distributed`，`NewServer` 委托 `service/apiserver` 暴露可嵌入控制面。底层包与 SDK 工厂均按部署模式命名（`backend/providers/local` ↔ `NewLocal`，`backend/providers/distributed` ↔ `NewCluster`）；包内的状态存储与队列实现名仍按技术命名（`memoryState` / `memoryQueue` 为进程内实现，`rstate` 为 Redis 实现）。详见 [ARCHITECTURE.md](./ARCHITECTURE.md)。

---

## 1. 拓扑总览

| 模式 / 角色 | 谁提交 | 谁执行节点 | 状态存哪 | 外部依赖 | 典型场景 | 现状 |
|---|---|---|---|---|---|---|
| **local** | 本进程 | 本进程（goroutine 池） | 进程内存 | 无 | 开发、测试、单进程嵌入 | 已实现 |
| **cluster** | 每个对等进程 | 每个对等进程（自带 Asynq server） | Redis（+ 可选持久化 Store） | Redis | 多副本对等部署、需要持久化与挂起/信号 | 已实现 |
| **remote** | SDK 瘦客户端 | 远端 runner 集群 | 远端（server 管理） | 网络可达的 server | 轻量嵌入、客户端不愿引入 Redis/执行负载 | 已实现 |
| **server**（Control Plane） | 接受外部提交 | 不执行 handler | 通过 StateStore | Redis / 持久化 Store / Asynq | 集群控制面、调度权威 | MVP 已实现 |
| **embedded server** (`xflow.NewServer`) | 宿主进程 HTTP/gRPC 或 mounted handler | 不执行 handler | 内存或 Redis-backed server state | 无或 Redis / 持久化 Store / Asynq | 应用进程内嵌控制面，但执行仍交给 runner | MVP 已实现 |
| **runner protocol**（执行协议） | 不提交 | 不执行 handler | server 持有最终状态 | HTTP+JSON long poll / gRPC | server 与 runner 的统一执行协议 | MVP 已实现（HTTP/gRPC）；streaming / credit-flow 为实验性 |
| **runner**（执行面） | 不提交 | 通过 Runner Protocol 执行 handler | 通过 Runner Protocol 回报 server | 网络可达的 server 或 Relay Gateway | 集群执行面，横向扩缩容 / 网络隔离执行 | MVP 已实现 |
| **Relay Gateway**（可选中继） | 不提交 | 不执行 handler | 本地只缓存 pending/inflight；最终状态在 server | 网络可达的 server + 本地 runner 可达的 Relay Gateway | runner 无法直连 server 时延伸执行通道，不暴露 Redis | 规划 |

「现状 vs 规划」的完整说明见 [§7](#7-现状-vs-规划)。

---

## 2. SDK 的运行入口

### 2.1 local

进程内、内存态、零外部依赖。提交、执行、状态查询全在本地完成。

| 维度 | 说明 |
|---|---|
| 工厂 | `xflow.NewLocal(opts...)` |
| Backend | `backend/providers/local` |
| StateStore | `memoryState`（进程内存，位于 `backend/providers/local`） |
| TaskQueue | `memoryQueue`（goroutine 池，默认并发 4，位于 `backend/providers/local`） |
| Registry | `execution.Registry`（支持 direct node handler 与 type/version lookup） |
| 外部依赖 | 无 |

**执行模型**：`NewLocal` 内部 `backend/providers/local.New()` 组装内存组件，`Bind(eng)` 把 `execution.NewEmbeddedDispatcher` 挂到内存队列并启动 queue consumer pool。提交与执行在同一进程、同一组 goroutine 内闭环，但执行边界仍经过 `TaskLease -> Runner -> TaskResult`，与 cluster / Control Plane + Execution Plane 模型保持一致。`memory.Backend` 实现了 `backend.Provider` 和 `backend.Waiter`，因此 `Wait()` 是事件驱动而非轮询。

**direct ActionHandler 支持**：local 模式是唯一支持「内联直挂 handler」的模式。当使用 `wf.LocalNode(name, h)` 时，该 handler 被存入 builder 的 direct map，并在 `AddWorkflow` 时按节点名注册进 `execution.Registry`。生产/分布式自定义节点统一使用 `node.Define(...).New(params)`，consumer 进程通过 `xflow.WithNodes(...)` 声明可执行能力。

**Trigger 入口**：`AddWorkflow` 注册 workflow 定义并激活 trigger 节点；`Invoke` 从一个显式 entry 创建 execution。Timer/cron/pubsub 使用 backend trigger primitives 做 lock/dedup，webhook 使用 route fan-in + event ID dedup。

**何时用**：单元测试、本地开发调试、把工作流能力嵌入单进程应用且不需要跨进程分发。

**限制**：
- 状态仅存内存，进程退出即丢失，无持久化、无副本容灾。
- direct handler 是内存中的函数实例，无法序列化跨进程，因此只在 local 可用 —— 切到 cluster 必须改用 `node.Define` + `xflow.WithNodes`。

### 2.2 cluster

每个进程是对等节点，自带 Redis（Asynq）状态后端与任务队列；进程内既提交工作流又执行节点。

| 维度 | 说明 |
|---|---|
| 工厂 | `xflow.NewCluster(ClusterConfig{RedisAddr, Store}, opts...)` |
| Backend | `backend/providers/distributed` |
| StateStore | `redisState`（Redis；可叠加 `store.ClusterStore` 做持久化投影） |
| TaskQueue | `asynqQueue`（Asynq over Redis） |
| Registry | `execution.Registry`（按类型解析，依赖 `node.Register` 全局注册） |
| 外部依赖 | Redis（`New` 时会 `Ping` 探活，失败即报错） |

**执行模型（关键事实）**：`Bind(eng)` 在**本进程内**总是启动一个 `asynq.Server`（并发数 = `WithConcurrency`，默认 10），由 `execution.Dispatcher` 消费 Asynq task、构建 `TaskLease`，再交给 embedded `execution.Runner` 执行 action 或 suspending node，并通过带 `LeaseToken` 的 `CommitTaskResult` 推进调度；同时启动 `TimeoutMonitor`。这意味着：

> **每个 `NewCluster` 进程仍既是提交方、又是执行方，但内部执行边界已对齐 Control Plane + Execution Plane 模型。** 只要 `Bind` 被调用（`NewCluster` 内部必调），本进程就会消费队列并执行节点；未来 server / runner 拆分时，可以复用 `execution.Dispatcher`、`TaskLease`、runner result commit 语义，把 embedded runner 替换成远端 Runner Protocol executor。

**何时用**：需要多副本对等部署、需要 Redis 持久化与挂起/信号（审批流程）、且能接受「每个副本都参与执行」的部署形态。

**限制**：
- 不支持 direct ActionHandler。所有 handler 必须通过 `node.Register` 注册类型，由 `execution.Registry` 按类型解析（handler 需可在各进程独立构造）。
- 无 `Waiter` 实现，`Wait()` 退化为按 500ms 轮询 `StateStore`。
- 角色无法分离（见上），控制面与执行面耦合在同一进程。

### 2.3 remote（已实现）

SDK 作为**瘦客户端**：自己不执行节点、不需要 Redis，通过网络把工作流提交给远端的 server / runner 集群，只做提交 + 查询状态 + 投递信号。这是「轻量嵌入」的目标形态。

| 维度 | 现状 |
|---|---|
| 工厂 | `xflow.NewRemote(endpoint, opts...) (*Remote, error)`（`sdk/xflow/remote.go`）；endpoint 是 server 基址，路由挂在 `<endpoint>/v1/...` |
| 认证 / 身份 | `WithRemoteToken` 的 bearer token 只走 `Authorization` 头（不进 URL，不进日志）；租户是 token 在 server 侧绑定的 namespace，客户端没有 namespace 参数 |
| 传输 | `WithRemoteHTTPClient`（自备 transport）或 `WithRemoteCA` / `WithRemoteTLSCert`（私有 CA / mTLS）；`WithRemoteTimeout` 只约束普通请求，Wait 的 hold 不受它限制 |
| StateStore / TaskQueue / Registry | 全部没有：客户端不装配 engine，无本地状态、无本地队列、不注册 handler |
| 外部依赖 | 网络可达的 server（不依赖 Redis、不承担执行负载） |

**执行模型（已实现）**：客户端 `AddWorkflow` 把 `WorkflowDef` POST 到 `/v1/workflows`，server 编译、发 id；`Invoke`（按 workflow id）走 `/v1/workflows/{id}/execute` 创建 execution；`Wait` 循环请求 `/v1/executions/{id}/wait?timeout=30s`（200 终态 detail，202 表示服务端 hold 到期、继续轮询，ctx 取消即刻返回 `ctx.Err()`）；`Signal` / `RevokeSignal`、`Cancel` / `Pause` / `Resume`、`Rerun`、`Inspect` 与集合读取 `ListExecutions`（`GET /v1/executions`，Remote 独有，engine 无对应物）各对应一条 `/v1` 路由。

**与 in-process 调用点的三处刻意偏差**（都写在方法文档里）：

- `ReplaceWorkflow` 显式接收 workflow id：server 发的 id 是 uuid、PUT 按 id 寻址，`*Server.ReplaceWorkflow` 按 (name, version) 在进程内解析、手上没有 id。
- `Invoke` 拒绝 `WithExecutionTTL` / `WithRuntime` / `WithTraceID`：execute 路由没有这些字段，静默丢弃会承诺一个语义不同的运行。
- 每次 `Invoke` 都带 `Idempotency-Key`（调用方未给则客户端生成 128 位随机 hex）；传输失败（无任何响应）用同一 key 重试一次。已拿到响应——无论什么状态码——不重试，由调用方按 `*RemoteError` 决定。
- 错误经 `*RemoteError`（`Status` / `Code` / `Message` / `RetryAfter`）映射到 SDK 既有 sentinel：`errors.Is(err, engine.ErrConcurrencyLimit)`、`store.ErrNotFound` 等写法对 Remote 与对 Engine 一致；401/403 映射为 `ErrRemoteUnauthenticated` / `ErrRemoteForbidden`。`Retryable()` 只认 5xx 且排除 501（能力性答复，重试不会改变答案）。

**何时用**：嵌入方不愿引入 Redis 依赖、不愿承担节点执行负载，只想把工作流「托管」给集群运行。

**当前边界**：客户端面已有 httptest 契约测试（`sdk/xflow/remote_test.go`）；尚未纳入 `make test-integration-required` 的真实集群 shard。

### 2.4 embedded server

`xflow.NewServer(ServerConfig, opts...)` 是 SDK 支持的嵌入式控制面入口：
调用方可以把 server 的 HTTP handler 挂到自己的 `http.ServeMux`，或者让
`Server.Run` 自行监听 HTTP/gRPC/metrics 地址。

`cmd/server` **就是** `xflow.NewServer` 的调用方：它只做 flag/文件解析、
master key 加载、mysqlstore/artifactStore 构造、tracing provider 生命周期和
信号处理，装配本身全部经 SDK。这条
约束是有代价换来的 —— 此前两条路径各自组 `apiserver.Config`，SDK 那条漏掉了
workflow API 认证器（`/v1/workflows` 对所有可达调用方开放，而提交的
workflow 会在每个已连接 runner 上执行）、supply 传输层加密和 audit
reconciler。三处都不报错，只是静默降级。新增 `apiserver.Config` 字段时必须
同时给出 `WithServer*` 选项，否则嵌入式宿主拿不到。

**生产姿态校验同理落在 `apiserver.New`**（`service/apiserver/production.go`），
不在任何一个门面里。`cmd/server` 和 SDK 嵌入者都经过 `apiserver.New`，所以两
条路径拿到的是同一份强制，而不是两份需要人工同步的清单。开启方式：
`cmd/server` 用 `--mode=production`（默认），SDK 嵌入者用
`xflow.WithServerProduction(apiserver.ProductionDeclaration{...})`。

校验分两类。**能自查的**直接读 `apiserver.Config`：runner 协议认证
（`control.IsConfigured`，或 enroll 的两个 store 齐备）、PrincipalAuthenticator、
Authorizer、AuditSink、Store 是否可做 audit reconcile。**看不出来的**由调用方
在 `ProductionDeclaration` 里声明：AuditSink 是否持久、PrincipalAuthenticator
是否为多 token 注册表（而非一把共享 token）、Store 构造时是否带了 supply 静态
加密。这三项记录的是调用方**怎么构造**依赖，不是依赖自身暴露的属性——
`NewBearerPrincipalAuth` 和 `NewBearerPrincipalAuthMulti` 返回同一个类型，静态
加密是 store 的构造选项而 `store.Store` 接口不暴露它；改用类型嗅探会让所有自
定义实现因「不认识」而被拒。声明为假话即等于关掉对应那条检查，所以它属于代码
评审要看的东西，和它描述的那段装配放在一起看。

不满足时返回 `*apiserver.ProductionGateError`，一次性列出**全部**未满足项而非
第一项（否则一次生产部署会退化成 N 轮「启动—修—重启」）；`cmd/server` 再把每
项翻成自己的 flag 名（`explainProductionGate`）。新增 requirement 时，
`apiserver.AllProductionRequirements` 是两侧穷尽性测试的判据。

**runner 认证姿态是另一条必须翻译的边界。** SDK 要求每个 server 三选一显式声明
（`WithServerAuth` / `WithServerEnroll` / `WithServerInsecureNoRunnerAuth`），且三者
互斥——注意互斥判据是 `sc.auth != nil` 而非 `IsConfigured`，所以传一个
`DisabledAuthenticator{}` 既过不了姿态门禁，又会与「显式声明不安全」冲突。
而 `buildAuthenticator` 在 `--auth-policy` 为空时返回的正是
`DisabledAuthenticator{}`。因此 `cmd/server` 先用 `runnerAuthPostureFor` 把 flag 组合
判成三态之一，再映射到对应选项。少了这一步，二进制在任何模式下都启动不了，且
给运维吐的是它根本够不着的 SDK 选项名——这类「内层错误原样透出门面」的报错，
错的不是 fail-closed，是收件人。

**`xflow-runner verify` 与 `run` 必须走同一条路。** verify 的全部价值在于回答「这台
runner 起来之后会怎样」，所以它一旦用不同的方式连接，回答的就是另一台 runner。
它曾自建 `protocol.NewClient(serverURL, http.DefaultClient)` 并手抄一份注册报文，于是
`--transport` / `--grpc-target` / `--token` / `--tls-*` / `--namespace` 全被丢弃：对
mTLS 控制面恒失败（假阴性，且恰在最需要预检的部署），对开了认证的 server 报 401，
而 **runner 默认 transport 是 grpc**（`defaultRunnerConfig`），旧 verify 却始终探 HTTP
——两个端口都开着时它是**假阳性**，验的不是 run 会走的那条路。现在核心下沉为
`sdk/xflow.VerifyRunner`，与 `NewRunner` 共用 `newRunnerProtocolClient` 和同一组报文翻译
函数（含 `runnersvc.NamespaceStrings` 的「空即 default」规则），`cmd/runner` 只做 flag →
`RunnerConfig` 的翻译。判据不是「verify 里有没有读 TLS 配置」，而是**它有没有第二份
副本**——副本不会跟着改。

**运维**：KEK（`XFLOW_MASTER_KEY` 或 `--master-key-file`）只由 `cmd/server` 加载；
`cmd/runner` 完全不涉及 KEK。`--mode=production`（经 `apiserver.New` 的生产姿态校验强制）
下缺少 KEK 会导致 server **启动即退出**——进程不拉起，依赖它的管道会中断，现象
像管道本身出问题而非 server 报错。`--mode=dev`（默认）只打 stderr 警告，不阻止
启动。生产环境及使用 `--mode=production` 的集成测试环境，须在启动 server 前设置
好 `XFLOW_MASTER_KEY`。

| 维度 | 说明 |
|---|---|
| 工厂 | `xflow.NewServer(xflow.ServerConfig{RedisAddr, RedisConfig, Store}, opts...)` |
| Backend | RedisAddr 为空时使用 `backend/providers/local`；非空时使用 `backend/providers/distributed` |
| 执行者 | 不执行 handler；通过 Runner Protocol 分配给 runner |
| API | `Handler()` / `Start()` / `Shutdown()` / `Run()` / `RegisterGRPC()` / `IsLeader()` / `Reconciler()` |
| 默认姿态 | supply 传输层加密由 `NewServer` **无条件开启**（不需要 KEK，SDK 层不暴露开关；直接构造 `control.ControlPlane` / `apiserver.Config` 的路径可通过 `EnableSupplyEncryption` 覆盖）；management 面、runner metrics 代理默认关 |
| 后台 worker | audit reconcile worker 由 `Start` 与 `Run` 两条路径各自启动（`apiserver.Run` 走的是 apiserver 自己的 `Start`，不经 `Server.Start`） |
| 典型场景 | 宿主应用希望内嵌控制面、复用自身 HTTP/gRPC 生命周期，但仍采用 server/runner 执行拆分 |

**边界**：`NewServer` 是 `sdk/xflow` 允许导入 `service/apiserver` 与
`service/control` 的唯一原因。SDK 只暴露 facade；control-plane 状态机、
runner matching、Runner Protocol、lease handoff 和 auth 逻辑仍归
`service/` 所有，不能复制到 SDK 包内。

### 2.5 embedded runner

`xflow.NewRunner(RunnerConfig, opts...)` 是 §2.4 的执行面对应物：宿主进程注册
自己的节点类型（`node.Define` + `registry.Register`），调用 `NewRunner`，再
`Run`；runner 通过 Runner Protocol 连上控制面，领取它声明的节点类型的 lease，
在本进程内执行。

| 维度 | 说明 |
|---|---|
| 工厂 | `xflow.NewRunner(xflow.RunnerConfig{ServerURL, ...}, opts...)` |
| 必填 | HTTP/gRPC 传输下为 `ServerURL`（gRPC 传输下也必填：entry seeding 与 artifact fetch 恒走 HTTP）；inproc 传输下改由 `WithRunnerControlPlane` 提供控制面，entry seed / supply 读取都在进程内，`ServerURL` 只剩 artifact fetch 需要 |
| API | `Run(ctx)` / `Close()` / `MetricsHandler()` |
| 选项 | `WithRunnerLogger` / `WithRunnerTracer` / `WithRunnerMetrics` / `WithRunnerArtifactResolver` / `WithRunnerNodeRegistry` |
| 重连 | `Run` 内置重连循环（2s 起、30s 封顶、指数退避 + 抖动），只在 ctx 取消时返回 |
| 外部依赖 | 网络可达的控制面；不需要 Redis |

**这不是便利封装**。它做的装配里有四步在漏掉时**不报错、只静默降级**——
正因如此才收进 SDK，而不是让每个宿主各写一遍：

- **GroupRuntime 缺失不会让 group lease 失败，而是永远收不到它**：group unit
  的路由要求 `group.exec.v1` feature，没声明的 runner 在分配阶段就被过滤掉，
  任务留在队列里，两端都无日志。
- **GroupRuntime 必须先于 TriggerActivationHandler 构造**：既托管 trigger 又
  执行 group 的 runner 需要两处拿到同一个实例。
- **artifact resolver 必须触达三个消费者**（dispatcher、group runtime、subgraph
  runtime）：后两者每次尝试都新建自己的 inner backend；只装在 dispatcher 上，
  嵌在 group 或 map body 里的 script 会以 `script.artifact_unavailable` 永久失败。
- **每个指向控制面的 HTTP client 都必须带上 runner 的 TLS 材料**：静默用
  `http.DefaultTransport` 的那个会忽略私有 CA，而 supply fetch 一失败，就绪门控
  就永远拒绝，runner 根本不会托管它的 trigger。

`Capabilities` 匹配的是这个列表、不是进程的节点注册表：注册了但没列进来的
handler 永远收不到工作。group 执行能力会自动补上。

**cmd/runner 就是这套装配的 CLI/YAML 前端**，与 §2.4 的 `cmd/server` 同构。
SAS 是第一个宿主：它此前手工装配，配置里漏了 `SupportsEncryption`，于是向一个
已开启加密的 server 明文取回 Kafka 凭证——两端都不报错，因为 server 只对
「主动要求」的 runner 加密。这正是上面「静默降级」的实例。

---

## 3. server + runner 集群架构（MVP 已实现）

面向「用户通过 UI 定义工作流」的集群服务，由两个角色构成。当前已落地第一版 MVP：`cmd/server` 或 `xflow.NewServer` 提供 HTTP/gRPC 控制面，`cmd/runner` 或嵌入式 runner 通过 Runner Protocol（HTTP+JSON long polling，另有 gRPC 通道，见 `service/protocol/grpc_client.go`）领取 lease、执行 handler、回传 result。SDK 的 remote 模式已落地为这套集群的 HTTP 客户端（`xflow.NewRemote`，见 §2.3）。

### 3.1 角色职责

| 角色 | 职责 | 不做什么 |
|---|---|---|
| **server**（Control Plane） | 接受工作流提交（HTTP/gRPC）、把 `WorkflowDef` 编译成 Graph IR、把节点任务派发到 Asynq、跟踪执行生命周期、提供查询 API、投递信号、租约清扫（`LeaseSweeper`）与超时监控（`timeout.Monitor`）、托管 webhook 入口路由（§3.4） | **不执行节点 handler**，不暴露 Redis 给 runner |
| **Task Dispatcher**（server 内部组件） | 作为 Asynq worker 消费 server 内部任务，持久化为 runner assignment；由 Core 在 runner claim 后签发/恢复 lease，并管理结果回收 | 不执行 handler，不把 Redis / Asynq 细节泄漏给 runner |
| **Runner Protocol**（控制面-执行面协议） | 定义 runner 注册、心跳、容量、lease、result、cancel 的网络协议 | 不保存最终状态，不决定 DAG 调度 |
| **runner**（执行面） | 连接 server 的 Runner Protocol，通过 registry 解析 handler、执行、回报结果 | 不接受外部 API 请求，不连接 Redis / Asynq |
| **Relay Gateway**（可选） | 当 runner 无法直连 server 时中继 Runner Protocol，提供网络域延伸、本地连接聚合、短暂缓冲 | 不成为状态权威，不直接访问 server Redis / DB |

runner 可横向扩缩容：跑多个 runner 实例即可线性扩展执行吞吐。

**时钟要求**：`settings.timeout` 的截止时刻是服务端墙钟上的绝对时刻，运行中节点的超时由 runner 计时、再由服务端墙钟复核，这一复核仅当租约被执行截止时刻钳制时才给 50ms 的容差。集群部署必须用 NTP/chrony 同步 runner 与服务端、以及多个服务端实例之间的时钟，偏差应小于 50ms；否则临近截止时刻的节点超时可能先按普通节点失败进入 `on_error`（语义见 [DSL-SPECIFICATION.md](./DSL-SPECIFICATION.md) 的 `settings.timeout` 一节）。

**MVP 现有边界**：
- Runner Protocol 已提供 HTTP+JSON long polling 与 gRPC 通道；**streaming / credit-flow control 仍是实验性传输优化**，不应视为生产级可靠性承诺。
- 没有 Relay Gateway；runner 必须能到达 server。runner 进程经环境代理的连接已支持：HTTPS 出站由 runner 自己的拨号层解析 `HTTPS_PROXY` / `NO_PROXY` 并完成 CONNECT 隧道（x/net/httpproxy 语义：https 目标不回落 `HTTP_PROXY`；代理本身是 `https://` 时以系统根校验其 TLS，且不向代理出示客户端证书），明文 http 请求不进该隧道层（静态明文客户端沿用 net/http 自身的 `HTTP_PROXY` 解析，reloadable 传输显式直连），gRPC 通道使用 grpc-go 内建的环境代理支持。
- remote SDK 已实现（`xflow.NewRemote`，§2.3）：提交、查询、信号走 server 的 `/v1` HTTP 面，与 `cmd/server` / `xflow.NewServer` 暴露的 handler 是同一套路由。
- **已实现** runner bearer token、mTLS、runner policy allowlist、dry-run rollout，以及 workflow-level namespace authorization、namespace 隔离边界和审计链路；G2 仍需在真实多 namespace、Redis HA 与多副本环境完成验收，而不是重新设计这些边界。
- **已实现** runner matching 的 `node_type` / `node_version` 精确匹配、`match_labels` 放置标签（`default` 模式为软偏好：无匹配时 30s 宽限后在 claim 与 entry activation 两条路径上均可回落至任意 capable runner；`required` 模式硬性、永不回落）、runner policy 过滤与容量 gating。标签由运维显式提供（YAML `labels` / `--label`）；`auto_labels` 只探测 os / arch / env(bare|kubernetes) / hostname，不做云元数据调用，region / env 放置维度需以显式标签表达。**权重调度仍在规划**，当前 claim 路径无权重语义。
- **已实现** Redis-backed durable assignment / claim / leased handoff、claim expiry 回收、重连 lease replay（按 runner 上报的 `active_lease_ids` 排除在执行中的 lease），以及 lease TTL + sweeper 回收与 re-enqueue。handler 与协议响应仍是 at-least-once，必须使用业务幂等键。
- 当前 leader election 只协调 leader-only maintenance；它不是完整 control-plane HA 或 failover SLO 的替代品。生产就绪仍依赖 Redis 高可用部署和 kill/restart/failover 验证。
- Loop 仍是实验性扩展路径，未纳入静态 DAG completion 或 server/runner production-ready 保证。
- **已实现** Redis 作为权威状态、store/sqlstore 作为 best-effort audit trail 的 dual-write contract；对账/比对工具已随 `xflow` 运维 CLI 提供：`xflow ops dead-letter reconcile`（回执投影对账）、`xflow ops state diff`（执行状态只读漂移比对）与 `xflow ops audit reconcile`（admission/outcome 结算，支持 `--dry-run` 先做分类预览）。三者都不是 `xflow-server`（服务进程）的子命令。

### 3.2 与 engine 两接口的对应

server 和 runner 共享同一套 `engine/` 核心语义，但不共享 Redis 连接。`StateStore` 与 `TaskQueue` 都是 server 内部能力；runner 只通过 Runner Protocol 接收任务和回报结果。

| engine 接口 / 通道 | server | runner |
|---|---|---|
| `StateStore` | 写入提交、读生命周期、记录 runner lease/result、超时清扫 | 不直接访问 |
| `TaskQueue` / Asynq | enqueue 节点调度任务；Task Dispatcher 作为 Asynq worker 消费任务 | 不直接访问 |
| Runner Protocol | 下发 lease、接收 heartbeat/result/cancel ack | 连接 server，执行 handler，回报 result |

对照当前 cluster 适配器：cluster 的 `Bind` 在一个进程里同时做了「enqueue + consume + 超时监控」。server / runner 拆分后，server 端保留 Asynq / Redis / 生命周期 / 超时，runner 端只保留 handler 执行。二者之间的适配层是 Task Dispatcher，而不是让 runner 直接成为 Asynq worker。

**核心实现边界**：`engine/` 仍保持 IO-free，不引入 Redis / Asynq / TCP / gRPC。为支持统一 Control Plane + Execution Plane 模型，engine 对外提供 runner-style 的两个阶段 API：

- `BuildTaskLease(ctx, task)`：server / dispatcher 根据队列任务构建 runner 所需的 `TaskLease`，写入新的 lease token，但不执行 handler。
- `CommitTaskResult(ctx, lease, result)`：server / dispatcher 接收 runner result 后，校验 `LeaseToken`，写入节点结果并推进 DAG。

`execution/` 承接 `TaskLease -> Executor -> TaskResult` 的通用运行时。SDK `local` / `cluster` 已切到 embedded `execution.Dispatcher` / `execution.Runner`；`remote` 不装配 engine，只经 server 的 `/v1` HTTP 面提交与查询（§2.3），差异收敛在客户端而不分叉 engine 调度语义。

### 3.3 与 SDK remote 的关系

```
[ SDK remote 瘦客户端 ] --提交/查询/信号--> [ server 管理面 ]
                                                  │ enqueue
                                                  ▼
                                          [ TaskQueue (Redis) ]
                                                  │ consume by Task Dispatcher
                                                  ▼
                                          [ Runner Protocol ]
                                                  │ lease/result
                                                  ▼
                                          [ runner 执行面 × N ]
```

remote 客户端不碰 Redis、不执行节点，所有「提交 + 查询状态 + 投递信号」都打到 server。

### 3.4 触发器托管位置：runner 托管与 server 托管

控制面把每个 workflow 的入口单元（entry unit）派生成一份 activation 计划
（`control.DeriveEntryActivations`），每个副本一条记录，runner 领到
`ActivateDirective` 后自己起触发循环。**webhook 是唯一的例外**：它由 apiserver
自己托管，不产生任何 activation。

| 入口类型 | 托管方 | 触发时做什么 |
|---|---|---|
| `xflow.trigger.timer` / `.cron` | runner | 按排期算出 fire key，走 entry-seed 上报 |
| `xflow.trigger.redis`（stream / pubsub） | runner | 消费到条目 / 消息后走 entry-seed 上报 |
| `xflow.trigger.kafka`（聚合后） | runner | 同上 |
| `xflow.trigger.webhook` | **server（apiserver）** | 直接向控制面的 seed 准入提交 |

**为什么 webhook 不能交给 runner。** runner 是出站执行面：没有稳定地址、不开入站
端口，而本地模式里服务该路由的 agent 在集群模式下不存在（§3.1 角色表：runner
「不接受外部 API 请求」）。外部发送方（代码托管、支付回调）只能打到有公网入口的
控制面，所以路由落在 apiserver 上。

**server 托管的取舍**（`service/control/entry_activation_manager.go`）：入口单元的
`ServerHosted` 为真时，控制面不为它建 activation 记录；已存在的记录被退役
（`Desired=false`，保留 runner / session / generation 以便审计）；节点上写的
`activation_replicas` 被忽略并留一条 warn 日志——一份定义从 runner 托管改成 server
托管时，旧的副本不该被留下一个永远无人服务的 activation。

**时间类触发器多副本只跑一次。** 所有副本按同一排期算出同一个 fire key
`trigger:<workflow_id>:<entry_unit>:<kind>:<id>`
（`node/trigger/internal/seedadmit`），服务端按 admission key 去重：一个 Accepted，
其余拿到 Duplicate 和**同一个 execution ID**。`activation_replicas` 缺省（0 或 1）
就是 1 个副本；调大是 HA 而不是吞吐提升，代价是 N 倍 seed 请求——tick 频率低，
可以接受。Redis Pub/Sub 的 `activation_replicas > 1` 在编译期直接被拒
（`engine/graph/trigger_replicas.go`）：频道没有 consumer group，每个副本都会收到
每一条消息，而它的 fire key 只能按 channel + payload 秒级分桶，抬高副本数只会扩大
「不同消息被静默合并」的窗口；stream 模式不受影响。时间类触发器的传输失败有上界
重试、超界即丢弃并记日志，不补跑——下一个 tick 是新的 key。

**webhook 路由与它的认证。**

```
POST|{method}  /v1/hooks/{namespace}/{workflow_id}/{entry_unit}
```

- HTTP 方法、body 上限、密钥来源都取自入口节点**自己的定义**（`method` /
  `max_body_bytes` / `secret_supply`），不来自请求；方法不匹配答 405 并回 `Allow`。
- 签名是 `X-XFlow-Signature: sha256=<hex>`，覆盖原始 body，用 `hmac.Equal` 常量时间
  比较；密钥由节点上的 `secret_supply` 指向 supply 资源、由服务端读取，请求里永远
  不带密钥。
- **没有密钥的定义在注册期就被拒**（400，错误点名 `secret_supply`）。注册是操作员
  还在场的最后一个时刻；放行一份没有密钥的定义，只会让它上线后对每个请求答 503，
  在发送方看来像平台故障。
- 失败一律给通用形状：签名不符 401、body 超限 413、目标不存在或入口不是 webhook
  404、密钥暂时取不到 503；密钥与签名都不进日志、不回显。
- 路由**不在 authz 包装器之内**：外部发送方没有平台 principal，签名就是它的认证。
  这套归属记在 [API-SPECIFICATION.md](./API-SPECIFICATION.md) 的认证章节。
- 幂等靠事件 ID：定义里配了 `event_id_header` 就用发送方的投递 ID，跨分钟也能收敛；
  没配则退化为「body 哈希 + 分钟分桶」，同一分钟内的同 body 投递会被合并——需要区分
  的发送方必须配这个 header。
- 重投的是**请求内容**：同一事件 ID + 同一 body 答 200 `duplicate`（并给出已有执行
  ID），因为发送方在没收到应答时重发的就是这一份。冲突判据因此只覆盖事件 ID 与
  body，不覆盖服务端观测到的接收时刻——把观测时刻算进去，每次重投都会变成 409，而
  GitHub、xxl-job 这类发送方对非 2xx 会一直重试。只有同一事件 ID 携带**不同 body**
  （真正的另一次投递）才答 409。

**对部署的影响。** webhook 路由必须能被发送方访问到，因此 apiserver 要挂在公网或
对端可达的那一层入口上。多个 apiserver 副本服务同一条路由：去重仍由共享的权威状态
按 admission key 完成，谁先到谁准入，其余拿到 Duplicate；但控制面 HA 本身尚未验收
（§4.5、§7），这条语义的可用性上限跟着它走。

---

## 4. Asynq 与 Task Dispatcher

Asynq 是 server 内部的任务调度和可靠队列核心。runner 不直接连接 Redis / Asynq；Task Dispatcher 是 Asynq 和 Runner Protocol 之间的适配层，MVP 已实现（`service/control.Dispatcher`）。

```
Scheduler / Engine
    │ enqueue node task
    ▼
Asynq / Redis（server 内部）
    │ consume
    ▼
Task Dispatcher（server 内部）
    │ match runner + create lease
    ▼
Runner Protocol（gRPC / HTTP long poll）
    │ assign / heartbeat / result / cancel
    ▼
xflow-runner
```

### 4.1 Task Dispatcher 职责

- 作为 Asynq worker 消费 server 内部任务，并通过无副作用的
  `engine.TaskRouting` 取得路由元数据。
- 在确认该任务仍可路由后，把确定性 `Assignment` 写入
  `RunnerDirectory`；Redis-backed server 使用 `RedisRunnerDirectory`。此
  durable enqueue 是 Asynq ack 前的交接点，而不是把已经构建的 lease
  留在某个 server 进程内存中。
- runner 以当前 session、capacity、capability、selector 和 policy 主动
  `ClaimForRunner`。目录把 assignment 从 `queued` 原子变为有 TTL 的
  `claimed`，并记录该 runner/session 的容量占用。
- server 只在 claim 成功后调用 `engine.BuildTaskLease`。成功时
  `FinalizeClaim` 将完整 lease（含 ID、token、attempt、input 和 deadline）
  持久化为 `leased`，再通过 Runner Protocol 返回给 runner。
- `engine.CommitTaskResult` 以 lease token 作为 fencing token；结果处理
  完成后，`ReleaseLeased` 再以 assignment、lease ID 和 token 身份释放
  容量并清除可重投递标记。

### 4.2 状态边界与恢复

Asynq 仍是 server 内部的可靠队列，但 runner handoff 另有独立的 durable
状态机；它不取代 Engine 的权威 node/execution 状态：

```text
Asynq task
  -> RunnerDirectory assignment: queued -> claimed -> leased -> released
  -> Engine node: pending -> running -> terminal/suspended/waiting
```

`claimed` 有 TTL。server 在 claim 后、`BuildTaskLease` 前崩溃时，过期
claim 会回到 durable assignment queue。若 `BuildTaskLease` 已经写入
running lease、但 server 在 `FinalizeClaim` 前崩溃，重试会恢复该精确的
fenced lease 并完成 finalization，而不是签发第二个 owner。若 finalization
已完成但响应尚未到 runner，runner reconnect 或同 runner ID 的重新注册会
replay 同一完整 lease；因此 runner 必须把 handler 执行视为 at-least-once。

replay 的作用域由 runner 自己界定：每次 poll 的 `active_lease_ids` 列出该
runner 正在执行的 lease，目录只 replay 不在其中的。服务端无法区分「poll
响应丢失」与「worker 正在跑」——两者在 Redis 里都只是 leased 给该
(runner, session)。没有这条上报时，`Concurrency > 1` 的 runner 每个空闲
worker 都会被递回忙碌同伴的 lease，节点按并发度重复执行；有了它，稳态下
不再发生这种重复。老 runner 不带该字段，读作「无在执行」，行为与之前相同。

节点 terminal commit、下游计数和后续调度 intent 由 Engine 的 atomic
`CommitNode` 与 durable outbox 处理。TaskQueue 暂时不可用时，outbox 保留
ready intent；恢复后 dispatcher 重新 handoff。lease expiry discovery 和
repair、runner claim expiry recovery，以及 outbox replay 都是独立的恢复
循环，且均以 Redis 中的权威状态为准。

### 4.3 队列通道：批次任务独立成队

批次续作（展开后的 map 各项，`engine.TaskTypeNodeBatch`）走独立队列，与
普通节点任务分离。共用一条 FIFO 时，一个宽 map 会占满全部 slot，排在另一
条不相关执行的首个节点之前：local 后端实测 200 批次 × 20ms 下，投进饱和
队列的小执行等了 **854ms** 才跑上首个节点；分离后降到 **10ms**，map 自身
总耗时不变。

| 后端 | 队列 | 权重 |
|---|---|---|
| distributed（asynq） | `xflow:default` / `xflow:batch` | 8 : 1 |
| local（内存） | 交互 lane / 批次 lane | 每 8 个交互任务让出 1 次 |

**加权而非严格优先级**：严格优先级实测同样把队头等待压到 10ms，但会让持续
的普通任务流把进行中的 map 无限期饿死，且 asynq 与本地队列都不会为此报告
任何信号。

**队列名必须带 `xflow:` 前缀**：asynq 以 `asynq:{<queue>}:*` 寻址队列，全局
记账 key（`asynq:servers`、`asynq:workers`、`asynq:schedulers`、`asynq:queues`、
`asynq:cancel`）不带前缀，且没有按应用的 key 前缀选项——队列名是本应用仅有的
应用级隔离轴。
沿用 asynq 自带的裸名 `default`（即主队列的旧名）等于和同一个 Redis 库里的
**每一个** asynq 应用共用队列。

**最典型的撞车形态是嵌入**：宿主应用自己已经在用 asynq，又在同进程里挂一个
xflow server，两者共用同一 Redis —— 同一个进程里两个 asynq server 抢同一条
队列。后果是**竞态而非必然丢失**：抢错的一方没有该 task type 的 handler，报的
是可重试的 "handler not found"，任务退回 `asynq:{default}:retry` 带退避等下
一轮；正确的一方通常下一轮就能抢到并处理成功。所以常见症状是**重试风暴、延迟
尖刺、任务在 retry 里打转**，只有连续 25 次都抢错才进 `archived` 变真丢，而
**两个应用的 owner 都收不到任何报错**。影响面也不止抢 pending：asynq server 的
recoverer（lease 过期恢复、聚合组回收）与 janitor（completed 清理）同样按
`Config.Queues` 逐队列执行，修复前会连宿主的这些数据一起动。

队列名是**常量而非配置**：可配置的名字就能被设回共享的裸 `default`，静默复活
上述问题。要分隔两个 xflow 应用必须用独立 Redis 实例——**Redis Cluster 只有
DB 0**，`--redis-db` 在 cluster 拓扑下不生效。

> **滚动升级顺序：consumer 必须先于 producer 上线。** 未配置 `Queues` 的
> asynq server 只轮询 asynq 自带的 `default`；旧版 consumer 面对新版 producer
> 投到 `xflow:batch` 的任务是一个**静默黑洞**——入队成功、永不投递、无任何报错。
>
> 这条只适用于**新增**队列，不适用于改名：改名不存在「老 consumer 仍会服务的
> 队列」，两代之间队列集合交集为空，先发 producer 或先发 consumer 都会让另一
> 代的任务永久搁置（入队但从未被 lease，lease sweep 与 outbox 都找不到它，见
> `engine/lease.go`）。因此改名若发生在已发布版本之间，需要「consumer 先同时
> 轮询新旧两个名字 → 再发 producer → 排空后去掉旧名」的过渡期。

### 4.4 重试与责任分层

| 阶段 | 负责方 | 重试/恢复含义 |
|---|---|---|
| engine scheduling handoff | durable outbox dispatcher | enqueue 失败保留 intent；达到阈值后转 dead-letter 并告警 |
| Asynq → RunnerDirectory | Task Dispatcher | assignment 已持久化后可安全 ack Asynq；暂时性目录错误由队列重试 |
| claim / finalize / response loss | RedisRunnerDirectory + Core | claim TTL 回队；已构建 lease 可恢复 finalization；已 final 的 lease 可 replay |
| expired execution lease | LeaseSweeper | token-fenced revoke/requeue，竞争中的 result commit 优先 |
| handler business failure | Runner + Engine | 按 workflow retry/on-error policy 产生新的 fenced attempt |

Task Dispatcher 不会等待 runner 执行完成；它只完成 durable handoff。最终
node/execution 状态仍由 server 的 `CommitTaskResult` 推进，runner 不直接
访问 Redis 或 Asynq。

### 4.5 当前 HA 与传输边界

Redis 的 durable state 允许任一 control-plane 进程在恢复后继续 claim、
replay 或 sweep 既有工作；这不等同于完整的 control-plane HA。当前 leader
election 只用于 leader-only maintenance（例如 lease/index repair 和 claim
reclaim）的互斥，尚未提供 Raft 元数据复制、跨副本 API ownership 或经过
完整 kill/restart/failover soak 验证的 production-ready 承诺。Redis 可用性
与其自身高可用部署仍是前提。

HTTP long poll 与 gRPC Runner Protocol 均可用。**streaming 与 credit-flow
control 仍为实验性传输优化**：它们不得绕过 durable assignment、lease 或
outbox 语义，也不构成 release gate 已满足的证据。Loop 也仍是实验性
扩展路径，未纳入静态 DAG completion 与 server/runner production-ready
保证。

**Runner Protocol 消息上限与升级顺序。** 两种传输下 runner protocol 单条
消息（HTTP 请求/响应 body、gRPC message）上限均为 8 MiB
（`protocol.MaxRunnerResponseBodyBytes` / `MaxRunnerRequestBodyBytes`）。
新版 runner 拒收超过 8 MiB 的 server→runner 消息，并把超过 8 MiB 的结果上报
转为永久失败（`ErrRunnerRequestTooLarge`）；新版 server 会在下发前直接失败
编码后超限的 lease。旧版 server 不执行该上限，可能把超限 lease 发给新 runner，
后者只会反复拒收而不会让该 lease 失败。因此**升级时必须先升级全部 server，
再升级 runner**；回滚顺序相反（先回滚 runner）。

### 4.6 ActivationAck 现已同时覆盖 HTTP 与 gRPC

`HeartbeatResponse` 的控制载荷在**两种传输下都已完整**：
`runnerpb.HeartbeatResponse` 有 `server_time`、`supply_key_rotation`、
`activations_json`、`control`、`supply_hints` 五个在用字段，外加一个
`reserved 2`（原本是 `map<string, string> supply_hints`，无法表达 namespace，
已换成 `repeated SupplyHint{namespace, node, hash}`；这是**有意的 wire 不兼容**，
server/runner 必须同版本升级，旧编号保留 `reserved` 让旧 peer 直接报错而不是
被解析成新结构。`HeartbeatRequest.supply_observed` 同理，旧编号 6 已 `reserved`）
（`service/protocol/runnerpb/runner.proto`），
`grpc_conv.go` 两个方向都往返（activation 与 lease 同样走 JSON bytes，
避免在 proto 里建模 `map[string]any` params），`control/grpc_server.go`
回填全部字段。**activation 下发与 supply hint 在 gRPC 下不是缺口**——
早期版本的 proto 确实只有 `server_time`，本节此前的描述已过期。

曾经存在的唯一传输差异——gRPC 没有 `ActivationAck` 对应的 RPC——已经补齐：
`runner.proto` 新增 `AckActivation(ActivationAckRequest) returns
(ActivationAckResponse)`，字段与 HTTP 的 `protocol.ActivationAck` DTO 逐一对应
（`AuthToken` 除外，它和其余所有 RPC 一样走 gRPC metadata，不进消息体）。
`GRPCServer.AckActivation`（`control/grpc_server.go`）与 HTTP 的
`Server.HandleActivationAck`（`control/server.go`）调用同一个
`Core.activationAck`，因此 authz、namespace scoping、fencing/generation 检查、
幂等性全部复用而非重复实现。`protocol.GRPCClient` 实现了
`activationAckClient`，所以 gRPC-only 部署下的 runner 现在也能把 ack 发出去，
`MarkActivationFailed` / `Store.Fence` 会被正常触发——gRPC-only 部署下
**不再需要重启 runner 才能清掉一个被 gate decline 的 activation**。详见
[SUPPLY-NODE.md §9(a)](./SUPPLY-NODE.md#9-known-gaps-and-costs)。

HTTP 仍是首选传输，gRPC streaming/credit-flow 仍是实验性的；跨网络域走 Relay
Gateway 而非 gRPC。

### 4.7 跨网络域的指标采集：runner 上报 + server 代理

Prometheus 是拉模型：采集端必须能主动连到被采集端。runner 的目标形态是跨网络域
部署（§5），这个方向的连通性不存在，于是 runner 进程里正确产出的指标无人可抓。

现已实现上报通道（断网域下 runner 指标的唯一出路）：

```
runner: Gather() → 注入 runner_id → protobuf(delimited)+gzip
        │ POST /v1/runners/metrics  (Bearer token, 与注册同一凭证)
        ▼
server: MetricsInbox → Redis xflow:runner:metrics:{control}:payload:<id> (TTL 90s)
        │ prometheus.Gatherers{自身 registry, inbox}，按 IsLive 过滤
        ▼
        /metrics ──────────► Prometheus scrape
```

（上报端点常量 `ReportMetricsPath = "/v1/runners/metrics"` 在
`service/protocol/metrics.go`；存储前缀 `RedisMetricsKeyPrefix` 与保留期
`DefaultMetricsRetention = 3 × DefaultRunnerLiveTTL` 在
`service/control/redis_metrics_store.go`。）

两个 flag 各控一条出口，**互不绑定**：

| flag | 侧 | 作用 |
|---|---|---|
| `--metrics-addr` | runner | 开自曝 Prometheus 端口（同域可直抓） |
| `--report-metrics` | runner | 上报给 server（跨域唯一出路） |
| `--report-metrics-interval` | runner | 本地上报节奏，默认 15s |
| `--enable-runner-metrics-proxy` | server | 开 `/v1/runners/metrics` 端点并把代收指标并入自己的 `/metrics` |
| `--runner-metrics-interval` | server | 经心跳响应下发给全体 runner；0=不干预，负值=暂停上报 |

关键性质：

- **runner_id 由 server 覆盖**，取自 `AuthenticateOngoing` 的认证身份，不采信请求体
  自述值。持有合法 token 的 runner 无法伪造他人指标。
- **过期判据复用调度口径**：`RunnerSelector.IsLive`（`DefaultRunnerLiveTTL = 30s`）。
  runner 死后 30s 序列消失，与「调度器不再给它派活」是同一时刻，不会出现「调度已放弃
  但监控仍显示健康」的分裂。server 另出 `xflow_runner_up{runner_id}`，使
  「序列消失 + up=0」的语义与原生抓取一致。
- **多副本共享**：inbox 存 Redis（无 Redis 时退进程内存）。runner 经 LB 上报落到任一
  副本，从任一副本抓取都可见——否则序列会随抓取相位在副本间闪烁。
- **gRPC 传输无此能力**：HTTP client 实现 `MetricsReportClient`，gRPC client 不实现，
  runner 侧断言失败即静默不上报（与 §4.6 的其他 gRPC 缺口同源，取舍相同）。
- **上报失败不重试不排队**：指标是当前状态快照，重发旧快照无价值；counter 单调累加，
  丢几轮后下一轮报的仍是正确累计值，`rate()` 只损失中间分辨率。

代价（详见 spec §10）：所有 runner 指标经 server 暴露，server `/metrics` 抓取耗时随
runner 数线性增长（几百 runner × 10 KB 量级无碍，上千需重新评估）；指标最坏延迟约为
上报间隔 + 抓取周期之和，秒级排障仍应在 runner 所在域内直抓 `--metrics-addr`。

---

## 5. 网络隔离 Relay Gateway 拓扑（规划）

Relay Gateway 用于 runner 无法直连 server、不能互相直连或需要本地聚合的场景。跨云、跨 VPC、跨数据中心、用户内网、本地开发机、受限测试环境都只是这种网络隔离模型的具体实例。Relay Gateway 不是状态权威，也不直连 server 内部 Redis / DB，而是中继 Runner Protocol，把执行通道延伸到 runner 所在网络域。

典型场景之一：阿里云部署完整 `xflow-server`，腾讯云部署 `xflow-gateway`，腾讯云测试环境部署 `xflow-runner`。本质不是"跨云"，而是 runner 无法直接连接 server：runner 只访问腾讯云本地 Relay Gateway，Relay Gateway 再与阿里云 server 建立受控连接。

```
阿里云
┌──────────────────────────────────────────────┐
│ xflow-server                                 │
│ - API / 编译 / 调度 / 状态权威                │
│ - Redis / DB / TaskQueue                      │
│ - Task Dispatcher / Runner Protocol           │
└──────────────────────┬───────────────────────┘
                       │ mTLS / token / stream
腾讯云                  ▼
┌──────────────────────────────────────────────┐
│ xflow-gateway（Relay Gateway）                │
│ - 不直连 Redis / DB                           │
│ - 中继 Runner Protocol                        │
│ - 本地维护短暂 pending / inflight 缓冲          │
│ - 将 runner result 回传 server                │
└──────────────────────┬───────────────────────┘
                       │ HTTP Long Poll
腾讯云测试环境          ▼
┌──────────────────────────────────────────────┐
│ xflow-runner                                 │
│ - 注册 capability / env / tags                │
│ - 执行测试环境内的节点 handler                 │
│ - 只连接腾讯云本地 Relay Gateway              │
└──────────────────────────────────────────────┘
```

### 5.1 职责边界

| 组件 | 职责 | 不做什么 |
|---|---|---|
| `xflow-server` | 编译 DAG、调度节点、维护 Execution / Task 最终状态、决定重试 / 超时 / 下游推进、通过 Task Dispatcher 给 runner 分配任务 | 不要求网络隔离域内的 runner 直连 Redis |
| `xflow-gateway`（Relay Gateway） | 注册到 server、维持心跳、中继 runner lease/result/cancel、断线后恢复短暂 pending/inflight | 不成为最终状态源，不直接访问 server 的 Redis / DB，不执行 handler |
| `xflow-runner` | 通过 server 或 Relay Gateway 连接 Runner Protocol、执行 handler、上报结果 | 不接受外部 API，不直连 server 内部 Redis / Asynq |

### 5.2 任务流

```
1. Client / UI 提交 WorkflowDef 到阿里云 xflow-server
2. server 编译 DAG，调度到需要腾讯云测试环境执行的节点
3. Task Dispatcher 根据 placement 选择 runner 或 Relay Gateway：
   cloud=tencent, env=test, capability=xflow.http, tags=[...]
4. 腾讯云 xflow-gateway 中继 Runner Protocol，将任务写入本地短暂 pending
5. 腾讯云 xflow-runner 从 Relay Gateway 领取任务
6. runner 执行测试环境内的 handler
7. runner POST complete / fail 到 gateway
8. Relay Gateway 中继 result 给 server
9. server 更新 Task / Execution 状态并推进下游调度
```

### 5.3 关键约束

- Relay Gateway **不得直连 server 内部 Redis / DB / Asynq**。Redis 和 Asynq 是 server 的内部实现细节，暴露到隔离网络域会放大安全、延迟、连接抖动和故障恢复问题。
- Execution / Task 的最终状态以 server 为准。Relay Gateway 的 pending / inflight 只是传输层缓冲，可丢弃、可重建。
- server 给 runner 分配任务必须使用 lease / ack 语义。Gateway 断线或 lease 超时后，server 可重新分配任务。
- 任务路由需要显式 placement 元数据，例如 `cloud`、`region`、`env`、`gateway_id`、`capabilities`、`tags`、`user_scope`。
- runner 与 server 的协议由 Runner Protocol 定义；Relay Gateway 只中继该协议，或在协议允许时降级为 HTTP long poll。

### 5.4 与直接连接的关系

| 模式 | 部署位置 | 是否直连 Redis | 适用场景 |
|---|---|---|---|
| direct runner protocol | runner 直接连接 server | 否 | server 与 runner 网络可达，推荐主路径 |
| Relay Gateway | 独立进程，部署在 runner 所在网络域 / 中转网络域 | 否 | runner 无法直连 server，需要中继 |

---

## 6. 命名约定

执行面这一角色，早期文档曾叫 **worker**，当前代码入口统一使用 **runner**（见 `cmd/runner/`）。新设计使用以下专业术语，避免 `worker`、`transport`、`gateway / relay` 混用。

| 语义 | 避免使用 | 标准名称 |
|---|---|---|
| 控制面服务 | Master | **server / Control Plane** |
| 执行面进程 | worker | **runner / Execution Plane** |
| Asynq 到 runner 的适配组件 | Runner Dispatcher | **Task Dispatcher** |
| 控制面-执行面协议 | Runner Transport | **Runner Protocol** |
| 网络隔离中继 | gateway / relay | **Relay Gateway** |
| 命令目录 | `cmd/runner/` | 保持 **`cmd/runner/`** |

本文一律使用 "runner" 指代执行面。涉及 Asynq worker、goroutine worker pool 等第三方或实现级术语时，保留其原始名称以便定位；它们不代表 xflow 的执行面角色。

---

## 7. 现状 vs 规划

| 拓扑 / 组件 | 状态 | 依据 |
|---|---|---|
| local 模式 | **已实现** | `backend/providers/local/` 完整：内存 state/queue + reusable `execution.Registry` + Waiter |
| cluster 模式 | **已实现** | `backend/providers/distributed/` 完整：Redis state + Asynq queue + reusable `execution.Dispatcher` / `execution.Runner` / `execution.Registry` + TimeoutMonitor |
| remote 模式 | **已实现** | `sdk/xflow/remote.go` 的 `NewRemote` 客户端只打 server 的 `/v1` HTTP 面：无本地 engine/state/queue/registry；`ReplaceWorkflow` 按 id、`Invoke` 每次带 Idempotency-Key 并对传输失败同 key 重试一次、`Wait` 走 wait 路由的 hold 轮询；错误映射到 SDK sentinel（§2.3）。契约由 `sdk/xflow/remote_test.go` 的 httptest 用例固定，尚未纳入真实集群 integration shard |
| embedded server | **已实现** | `xflow.NewServer`（§2.4）；`cmd/server` 即其调用方，装配单一路径 |
| embedded runner | **已实现** | `xflow.NewRunner`（§2.5）；`cmd/runner` 即其调用方；`Run` 自带重连 |
| server 管理面 | **MVP 已实现** | `cmd/server` 可启动 HTTP 控制面，支持 workflow invoke、inspect、signal、cancel、runner register/heartbeat/poll/result |
| runner 执行面 | **MVP 已实现** | `cmd/runner` 可连接 server，注册 capability，通过 Runner Protocol 执行 lease 并上报 result |
| Task Dispatcher + durable handoff | **MVP 已实现** | `service/control.Dispatcher` 将 queued task 持久化为 `RedisRunnerDirectory` assignment；claim TTL、finalize、reconnect replay 与 fenced release 支持跨 server 进程恢复 |
| Runner Protocol | **MVP 已实现（传输）** | `service/protocol` 提供 HTTP+JSON DTO、路由常量和 client，另有 gRPC 通道（`grpc_client.go`、`runnerpb/`）；streaming / credit-flow control 仍为实验性 |
| server 托管的 webhook 入口 | **已实现** | apiserver 服务 `/v1/hooks/{ns}/{wf}/{entry_unit}`（§3.4）；HMAC 签名 + 常量时间比较，密钥走 `secret_supply`，未配密钥的定义注册期即拒；webhook 入口不产生 activation，多副本靠 admission key 去重 |
| Loop | **实验性** | 扩展/子执行路径未进入静态 DAG completion 与 server/runner production-ready 保证 |
| Relay Gateway | **规划** | 网络隔离中继拓扑已定义，尚无独立进程实现 |
| 跨域 runner 指标采集 | **已实现** | runner `--report-metrics` → server `/v1/runners/metrics` → 并入 server `/metrics`（§4.7）；Redis 共享 inbox 支持多副本，`IsLive` 过期，`runner_id` 由 server 覆盖 |
| 批次任务队列隔离 | **已实现** | 两个后端各自分离批次通道并加权调度（§4.3）；升级须 consumer 先于 producer |
| 控制面 HA / 多 namespace 生产隔离 | **未验收** | leader election 只 gate maintenance（§4.5）；G2 仍需真实环境报告；对外声明见 [RELEASE-GATES.md](./RELEASE-GATES.md) §4.2 与 §6 |

一句话：**local / cluster / remote 已可用；server / runner 的 durable handoff MVP 已落地；Relay Gateway、Loop 正式版与 streaming / credit-flow control 仍在规划或实验阶段。完整 control-plane HA 仍需独立验证与设计。**

### 7.1 实验性功能与非承诺（对外声明口径）

下表是**对外声明**必须逐项照抄的边界清单，证据来源是仓库里已有的标记，不是本文档的自述：

| 能力 | 口径 | 仓库证据 |
|---|---|---|
| gRPC streaming / credit-flow control | **实验性传输优化**，非生产可靠性承诺；HTTP long-poll 是生产通道。gRPC 的 ActivationAck 已补齐（见 §4.6），但 lease 续期（`leaseRenewClient`）与指标上报（`MetricsReportClient`）仍只有 HTTP/in-process 传输实现 | §4.5/§4.6；`service/runner/doc.go:6`、`service/protocol/doc.go:12`、`service/control/doc.go:18`（"gRPC (experimental, incomplete)"）；`test/integration/server_runner_e2e_test.go:178,202-205`（credit-flow 明示为 experimental，不在 release-gate 断言内） |
| Loop | **实验性**扩展路径，未纳入静态 DAG completion 与 server/runner production-ready 保证 | §7 本表 Loop 行；README「Supported Topologies and Guarantees」的 Experimental capabilities |
| Node Group co-location | **实验/受限**，经 `WorkflowOptions.experimental_node_group` 显式开启 | [NODE-GROUP-COLOCATION.md](./NODE-GROUP-COLOCATION.md) 头部 Status；`types/workflow.go:53-59`；`api/openapi/xflow-v1.yaml:2234` |
| Kafka aggregate `on_overflow` | 默认 `discard` 是**永久丢弃**；三个取值 `discard` / `block` / `dead_letter`，未识别取值使 activation 失败而非回退 | `node/trigger/kafka/aggregate.go:116-122,1326-1335`；`observability/metrics/metrics.go:446-447,454`（`xflow_trigger_messages_discarded_total`、`xflow_trigger_messages_dead_lettered_total`、`xflow_trigger_consumption_blocked`） |
| server 托管 webhook 入口的认证 | **只有每入口的 HMAC 签名**：该路由不在 principal/authz 包装器内（外部发送方没有平台身份）；密钥缺失时注册期即拒、运行期 503，不 fail open | §3.4；`service/apiserver/module_webhook.go`（`hmac.Equal` 常量时间比较、`secret_supply` 读 supply）；`service/apiserver/module_webhook_test.go`（401 / 404 / 405 / 413 / 503 与注册期拒绝） |
| leader election | 只协调 leader-only maintenance，**不是** control-plane HA / failover SLO | §4.5；[RELEASE-GATES.md](./RELEASE-GATES.md) §4 反声明 |
| Relay Gateway / Raft | **规划或不建设**：Relay Gateway 无实现，Raft 明确不引入 | §7 本表对应行；[CORE-COMPONENTS.md](./CORE-COMPONENTS.md):5 |

> 本阶段的**非范围**：Relay Gateway、Raft，以及通用低代码 / ETL / 浏览器自动化平台。
> 面向使用者的合并版声明（含支持矩阵与待批准事项）见
> [README「Supported Topologies and Guarantees」](../../README.md#supported-topologies-and-guarantees)；
> 本文档与 [RELEASE-GATES.md §6](./RELEASE-GATES.md#6-open-approvals未批准事项支持矩阵--迁移停机窗口--runbook-owner)
> 同属该声明在仓库内的权威来源（§4.2 为门槛文档侧的同一口径）。

---

## 8. 选型指南

| 你的场景 | 推荐 |
|---|---|
| 单元测试、本地调试 | **local** |
| 嵌入单进程应用、无外部依赖要求 | **local** |
| 需要内联直挂 handler（闭包/匿名函数） | **local**（仅此模式支持） |
| 需要持久化、挂起/信号、多副本对等部署 | **cluster** |
| 嵌入方不想引入 Redis、不想承担执行负载 | **remote**（已实现：`xflow.NewRemote`，§2.3） |
| 面向 UI 定义工作流、控制面与执行面分离扩缩容 | **server + Task Dispatcher + Runner Protocol + runner**（MVP 已实现） |
| runner 能访问 server，但不应直连 Redis | **server + Runner Protocol + runner**（MVP 已实现，推荐主路径） |
| runner 无法直连 server，且不应直连 Redis | **server + Relay Gateway + runner**（规划） |

决策树：

```
需要跨进程分发 / 持久化吗？
├─ 否 ──────────────────────────────► local
└─ 是
   ├─ 客户端能接受引入 Redis 且参与执行？
   │   ├─ 是 ─────────────────────► cluster
   │   └─ 否 ─────────────────────► remote（`xflow.NewRemote`，§2.3）或 server HTTP API
   └─ 需要控制面 / 执行面独立扩缩容？ ─► server + runner（MVP）
```

> 提醒：从 local 切到 cluster / remote 时，凡是用 direct ActionHandler（内联闭包）的节点都必须改写为 `node.Register` 注册的类型化 handler —— 内联函数实例无法序列化跨进程。
