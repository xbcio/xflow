# 独立 runner 进程部署

本文档面向以 `cmd/runner` CLI 入口启动（而非 `sdk/xflow` 嵌入式）的独立 xflow runner 运维场景。CLI/config/lifecycle 的可复用实现位于 `sdk/runner`；所有 flag 名与默认值以 `sdk/runner/run.go` 的 `bindRunnerFlags` / `sdk/runner/config.go` 的 `defaultRunnerConfig` 为准。本文档如与代码不一致，以代码为准。

## 身份与注册

runner 的身份（`runner_id` + `token`）来自入册（enrollment），由 `sdk/runner/identity.go` 与 `sdk/runner/enroll.go` 实现。

- `--identity-store=ephemeral`（默认）：身份只保存在内存里，进程重启后会丢失，需要重新入册（再次使用注册令牌完成入册）。
- `--identity-store=file --identity-file=<path>`：身份以 JSON 持久化到 `<path>`，重启后复用，不会再消耗注册令牌。写入时按 0600 创建；加载时 `fileIdentityStore.Load` 会拒绝任何 group/other 可读的身份文件（判据是 `mode & 0o077 != 0`，因此 0600 与 0400 都可接受），并报错要求手工收紧权限，而不是静默忽略权限问题。
- `--registration-token`（或 `XFLOW_RUNNER_REGISTRATION_TOKEN`，注册令牌由 SAS 百宝箱签发、池作用域）：仅在身份存储里**还没有**身份时才会被使用（`resolveRunnerIdentity` 的优先级：已存身份 > 注册令牌 > 都没有则维持原样，即走已配置的静态 `--id`/`--token`）。**注册令牌不是一次性的**：服务端默认 `max_uses=0`（不限次数），有效期内可反复用于入册；但用 `ephemeral` 存储（或每次重启都清空 `--identity-file`）时每次重启都会重新入册、各消耗一次使用次数，只有 `--identity-store=file` 且文件持久化在磁盘上才能免去这一步。
- **入册模式下不得配置 `--id`，入册后 ID 一律由服务端唯一签发。** 检测到「没有已存身份 + 配了注册令牌 + 显式配置了 `--id`（flag/env/YAML 任一来源）」时，`resolveRunnerIdentity` 会在发出任何网络请求前直接报 `runner id must not be configured when enrolling with a registration token` 拒绝启动——服务端是唯一 ID 签发者，配置与否不会改变结果，因此失败发生在请求之前，而不是被静默覆盖。入册成功后用于后续运行的身份 ID 一律是服务端签发值，并持久化在 `--identity-file` 里供重启复用。
  **`--id` 在未入册路径下仍然生效**：如果既没有已存身份、也没有配置 `--registration-token`（纯静态 `--id` + `--token` 部署，或走 YAML 显式将 `runner.id` 置空），`--id` 的值会原样作为 `runnerID` 使用；后者（YAML 里显式 `id: ""`）还会触发 `sdk/runner/run.go` 的 `runWithSignals` 里的兜底：`cfg.runnerID == ""` 时自动填 `fmt.Sprintf("runner-%d", os.Getpid())`。
- enroll 端点只挂在控制面的 HTTP 服务上，**没有 gRPC 版本**。`resolveRunnerIdentity` 入册请求始终经由 HTTP 发出，与 `--transport` 无关；因此 `--transport=grpc` 的 runner 若要入册，`--server` 仍必须是一个可达的 http(s) origin（同时还要配 `--grpc-target` 供任务流量使用）。

## 传输安全

runner 默认拒绝在没有任何 TLS 材料的情况下启动，因为 bearer token 会明文过网。该门禁分两处，判据略有不同：

- **常规启动**（`sdk/runner/config.go` 的 `validateTransportSecurity`）：`--transport=http` 时，`https://` 的 `--server` 即视为已加密；`--transport=grpc` 时没有 URL scheme 可看，只认 TLS 材料——`--tls-server-ca` / `--tls-client-cert` / `--tls-client-key` **三者任一非空**就放行。注意这只是"会不会明文过网"的门禁，不是 mTLS 的配置要求：真要做 mTLS，`--tls-client-cert` 与 `--tls-client-key` 必须成对配齐，但那是服务端握手的要求，门禁本身并不检查。两种 transport 下都可以用 `--allow-plaintext` 显式放行。
- **入册门禁**（`sdk/runner/enroll.go` 的 `validateEnrollTransportSecurity`）：由于入册请求固定走 HTTP（见上一节），这里单独判 `--server` 的 scheme 必须是 `https://`，否则同样要求 `--allow-plaintext`。这一判据独立于 `--transport`：一个 `--transport=grpc` 且已配好 gRPC TLS 材料的 runner，只要这次运行确实会入册、`--server` 仍是 `http://` 且没有 `--allow-plaintext`，就会被拒绝。

  这条门禁的触发条件是**两个条件的合取**——配了 `--registration-token`，**且**身份存储里还没有已存身份——在两个时刻各执行一次：

  1. **配置校验时**（`sdk/runner/config.go` 的 `validateRunnerConfig`）。这一步是 `config validate`、`verify`、`run` **三个子命令共用**的，所以 `config validate` 不会再放行一个 `run` 必然拒绝的配置——**就这条门禁而言**，把它当作发布前置检查是可靠的（`config validate` 覆盖不到的部分见下面 `verify` 那一节）。
  2. **真正发出入册请求前**（`sdk/runner/enroll.go` 的 `resolveRunnerIdentity`）。作为最后一道防线保留，不因为第 1 步已经查过就省略。

  只看「配了 `--registration-token`」是不够的：`resolveRunnerIdentity` 会先查身份存储，一旦已有已存身份就直接复用、立即返回，根本不会走到入册这一步——哪怕 `--registration-token` 仍留在 env 或发布脚本里（重启并不会特意清空它，这在现实部署里很常见）。身份已持久化时这次运行本就不会入册，因此不触发这条门禁；没配 `--registration-token` 时同样不触发——这次运行本来就没有码可用来入册。

`--allow-plaintext` 一旦打开，对上面两条门禁都生效（入册门禁的两个执行时刻也一并放行），因为它绕开的是"是否需要 TLS"这个判断本身，不是分别配置。

## 探针

`/healthz` 与 `/readyz` 由 `sdk/runner/lifecycle.go` 的 `registerLifecycleProbes` 挂在 `--metrics-addr` 指定的同一个监听端口上（与 `/metrics` 共用一个端口）。**不配 `--metrics-addr`（默认为空）就没有探针，也没有 `/metrics`。**

`/readyz` 依次检查 **5 个条件**（`lifecycleState.Ready()`，命中第一个为假的即返回 503，响应体是原因文案）：

1. 没有 fatal 错误（`--require-supply-encryption` 触发的启动失败等，见下一节）；
2. 已成功向控制面注册（`registered`）；
3. 最近一次心跳成功（`heartbeatOK`——是"最近一次"，不是"曾经成功过"：连接刚断开时即使几分钟前注册成功过，也会立刻转为 not ready）；
4. supply gate 装配结果已知（`supplyGateKnown`——在装配完成上报之前一律视为未就绪，不会把"还不知道"误读成"没有 gate"）；
5. 若该 runner 确实有 supply gate（`supplyGatePresent`），则要求至少成功拉取过一次供应（`supplyFetched`）；没有 gate 则跳过这一条。

`/healthz` 只反映进程存活（`Live()` 恒为 true），与控制面连接状态无关：与控制面失联不是进程故障，杀掉它无助于恢复，把它从负载轮转里摘掉（`/readyz` 转为不健康）才是正确反应。

## `--require-supply-encryption` 与 `verify` 子命令

- `--require-supply-encryption`：默认关闭。开启后，如果 runner 成功注册但控制面在注册响应里没有签发供应加密密钥，视为致命错误——runner 会把这个错误记为 `lifecycleState.fatal`（此时 `/readyz` 恒 503，原因是这条错误文案本身），并取消运行上下文使进程退出，而不是继续以明文方式拉取供应内容。默认关闭是因为"控制面没配供应加密器"本身是一种合法部署形态。
- `xflow-runner verify` 子命令做同样的检查，但发生在启动之前：它复用与 `run` 完全相同的配置翻译路径（`toSDKRunnerConfig` + `xflowsdk.VerifyRunner`），如果 `--require-supply-encryption` 与实际注册结果不符，会在终端直接报错退出，而不是等到进程跑起来再 CrashLoopBackOff。
- **`verify` 与 `run` 使用相同的身份解析路径。** 它会先加载并采用 `--identity-store=file` 中已持久化的身份；若其中没有身份且提供了 `--registration-token`，则会发起入册并使用控制面签发的身份继续预检。因此，`verify` 验证的是实际会被 `run` 使用的身份鉴权、连接、TLS 材料、控制面可达性及 `--require-supply-encryption`，而不只是静态配置。
  **这也意味着它不是无副作用的预检。** 首次以注册令牌运行 `verify` 可能消耗令牌的可用次数，并在 file store 中写入身份；`--identity-store=ephemeral` 则不会保留该身份。生产发布应先完成入册并持久化身份，再用 `verify` 做可重复的启动前检查；若只想做无鉴权的连通性探测，不要传 `--registration-token`。

## ActivationReplicas 与 HPA 的手工同步

`ActivationReplicas` 有两层：

- **DSL 里调用的 builder 方法**：`sdk/xflow/group.go:38` 的 `func (g *GroupRef) ActivationReplicas(replicas uint32) *GroupRef`，以及 `sdk/xflow/builder.go:238` 的 `func (n *NodeRef) ActivationReplicas(replicas uint32) *NodeRef`。
- **落到 workflow 定义里的序列化字段**（`uint32`，JSON 标签 `activation_replicas,omitempty`）：`types/group.go:33`（`GroupDef`）与 `types/workflow.go:108`（触发入口）。本节说的"写在 workflow 定义里"指的是这个字段，不是上面的 builder 方法本身。

这个值由**服务端**的 entry activation manager 展开成多份虚拟激活单元，分派到不同 runner 上实现同源触发（如 Kafka 分区）的 sibling 反亲和。`sdk/runner`、`sdk/xflow/runner.go`、`service/runner` 里都没有任何代码读取或感知这个值——runner 进程本身完全不知道自己是第几个激活副本。

**它与 HPA（或任何手工设置的）runner 副本数之间没有任何自动同步机制。** 因此每次调整 runner Deployment 的副本数后，必须手工检查并调整 workflow 定义：

1. 记录扩缩后的 runner 副本数 N。
2. 对每个使用了 `ActivationReplicas` 的 workflow，确认其值 ≤ N。值大于 N 时，多出来的虚拟激活单元没有 runner 可落，会一直处于待分配状态，且没有告警会提示这一点。
3. 修改后重新发布 workflow 定义。

这一步目前只能靠发布流程里的人工检查项兜底。

## `native:` 配置与 `xflow.native` 节点

`xflow.native` 在沙箱里运行用户上传的 Linux ELF 二进制。**默认关闭**：不配置 `native:`（或 `enabled: false`）时，runner 不注册、不宣告该节点，也不会做任何沙箱自检。该段只能写在 YAML 里（没有对应的 flag / 环境变量），解析时对未知键严格报错，写错的键名不会静默退回默认值。实现见 `sdk/runner/config_native.go`（解析）与 `sdk/xflow/runner_native.go`（校验与装配）。

```yaml
native:
  enabled: true
  sandbox: ns                                # P1 只接受 ns
  cgroup_root: /sys/fs/cgroup/xflow-native   # 已委派给 runner 用户、可写的 cgroup v2 目录
  cache_dir: /var/lib/xflow/native           # 二进制落在 <cache_dir>/native/<sha256>
  cache_max_bytes: 4Gi                       # 默认 4Gi；整数字节数，或 Ki/Mi/Gi/Ti 后缀
  rootfs:
    mode: host-libs                          # host-libs（默认）| dir | none
    path: ""                                 # 仅 mode: dir 使用且必填，必须是绝对路径
  ceilings:                                  # 节点可申请资源的上限；超出则拒绝，不会被钳制
    cpu: 4                                   # 核数
    memory: 4Gi
    pids: 512
    timeout: 10m
    # 以下三项可选，缺省使用内置上限：
    # tmp: 4Gi
    # open_files: 4096
    # max_output_bytes: 64Mi
```

校验规则（任一不满足则 `config validate` 与 `run` 都会报错并拒绝启动）：

- `enabled: true` 时 `cgroup_root` 与 `cache_dir` 必填且为绝对路径。
- `sandbox` 只能是 `ns`（空值等同 `ns`）；`gvisor` 等其它值被拒绝。
- `rootfs.mode` 只能是 `host-libs`、`dir`、`none`；`path` 只和 `dir` 搭配，且 `dir` 必须给 `path`。
- `cache_max_bytes`、`ceilings.memory`、`tmp`、`max_output_bytes` 必须是正的字节量；`cpu`、`pids`、`open_files` 必须为正数；`timeout` 必须是带单位的正时长（如 `10m`，裸数字 `10` 会被拒绝）。
- 不要在 `runner.capabilities` 里手写 `xflow.native`，配置校验会拒绝。该能力只由 `native:` 在自检通过后宣告。

### 启动自检与能力宣告

`enabled: true` 时 runner 启动阶段先执行沙箱自检（user namespace、cgroup v2 可写且 `cpu`/`memory`/`pids` 控制器可用、seccomp、真正拉起一个空沙箱并退出码为 0）：

- 通过：注册 `xflow.native` 处理器，并宣告能力 `xflow.native`，features 为 `native.sandbox.v1` 与 `arch.<GOARCH>`（例如 `arch.amd64`），同时上报该节点的 descriptor。控制面据产物的 `arch` 把任务只派给架构匹配的 runner。
- 失败：日志里 `xflow.native disabled: sandbox self-check failed`，附失败原因；**不宣告能力，不注册处理器，runner 其余功能照常运行**。排障时先看这条日志。

### 宿主要求

- Linux，内核 5.14 或更高（沙箱依赖 `CLONE_INTO_CGROUP` 与 cgroup v2 的 `cgroup.kill`）。非 Linux 的 runner 自检必然失败，不宣告该能力。
- 一个已委派、可写的 cgroup v2 目录作为 `cgroup_root`：systemd 下用 `Delegate=yes`，容器里用 `cgroupns=private` 并把该目录交给 runner 用户。`cpu`、`memory`、`pids` 三个控制器必须能在其 `cgroup.subtree_control` 中启用。
- 未被屏蔽的 `/proc`（容器里不能用 masked `/proc`，需要 `unmask=ALL` 一类设置），沙箱要在新的 pid namespace 里重新挂载 `/proc`。
- 允许非特权 user namespace：`user.max_user_namespaces > 0`，且 `kernel.unprivileged_userns_clone` 不为 0（有该项的发行版）。容器内运行时 seccomp 与能力集不能禁止 `unshare`/`clone` 的 namespace 标志与 `mount`。
- 宿主二进制必须在 `main()` 的第一条语句调用 `sandbox.Init()`（`github.com/xbcio/xflow/ext/native/sandbox`）：沙箱会以隐藏的 bootstrap 模式重新执行 runner 自身。`cmd/runner` 已经这样做；自己写 `main` 并嵌入 `sdk/runner` 的宿主也要照做（`runner.NewCommand` 会再调用一次作为兜底，正常进程里是空操作）。`cmd/server` 不执行节点，不需要。

### 部署建议

执行用户上传的原生代码，等于把 runner 宿主的内核暴露给上传者；命名空间沙箱的强度低于虚拟机级隔离。**请把启用 `native` 的 runner 部署在专用主机上，与控制面、数据库、凭证存储分开**，不要与它们同机或同网段混部。当前上传者按组织内部团队设计；若要向不受信任的外部租户开放上传，需要先有 gVisor 后端（P3）。

### 缓存

`<cache_dir>/native` 有独立的大小上限 `cache_max_bytes`，与 `XFLOW_ARTIFACT_CACHE_DIR` / `XFLOW_ARTIFACT_CACHE_MAX_BYTES` 对应的产物缓存预算互不影响。超限后按最近使用时间淘汰最久未用的二进制，正被任何调用使用的二进制不会被淘汰，所以当多个二进制同时在用时总量可短暂高于上限。进程重启后尚未使用过的文件按修改时间排序。

### 上传授权：`artifact.native.write`

向 `POST /v1/artifacts?kind=native` 上传二进制需要独立的 `artifact.native.write` scope，`artifact.write` 不能代替，`runner.resource` / `artifact.read` 也不含它（被攻破的 runner 令牌无法发布二进制）。在控制面的 `--auth-tokens-file` 里只给负责发布的主体授予，例如：

```json
[{"token":"<publisher-token>","subject":"native-publisher","namespace":"team-a",
  "scopes":["artifact.native.write","artifact.read"]}]
```

上传的命名空间永远是该主体自己的命名空间。单个原生产物上限 512 MiB，服务端写入前会检查 ELF 头（小端 64 位 Linux 可执行文件，x86-64 或 AArch64），不合格返回 422。

### 指标

runner 配置了指标时会输出 `xflow_native_invocations_total{mode,outcome}`、`xflow_native_duration_seconds`、`xflow_native_cpu_seconds`、`xflow_native_memory_peak_bytes`、`xflow_native_oom_kills_total`。`outcome` 取值：`ok`、`guest_error`、`timeout`、`oom`、`canceled`、`limit_exceeded`、`exec_failed`、`protocol`、`invalid`、`artifact`、`sandbox`、`error`。
