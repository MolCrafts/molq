# Spec: molq 0.9.0 单一 serve 进程、公共 RPC 与任务 schema

状态：0.9.0 实施合同。约束来源：[现行 50 条原则](molq-1-0-principles.md)。
业务进程是 Go 二进制 `molq serve`。周期客户端是 `molq watch`。没有 Web UI，没有 1.0 之前的 API 版本。registry 是上一版布局时在首次打开时升级，其他布局一律拒绝。配置是 JSON 或 YAML，不使用 molcfg，不读取 `MOLQ_*`。下文里的 Runtime 指 serve 进程，Observer 指 watch。
精确字段、方法、请求（`methods`）与结果（`results`）类型、错误 kind 与退出码（`errors`）以 `src/molq/protocol/contract.json` 为准。本文的示意不另立协议。

## Summary

molq 的业务只在一套 Runtime 中实现。Runtime 解释任务 schema、组织执行计划、管理 Cluster/config persistence，并统一 snapshots、diff、cache 与 events。Scheduler 负责准确渲染请求、执行原生操作及标准化原生状态。CLI、Python 同步/异步 SDK、TS SDK、Observer 是同一公共 RPC 的平等 clients；部署位置与 stdio/HTTP/WS 不产生第二套实现。没有 capability 层；静态校验通过后，实际资源请求仍由原生调度器接受或拒绝。Observer 只决定何时采样、怎样通知。Job 是一次 allocation，Execution 支持简单单元与显式多单元组合。

## Design

### 1. 单一实现与依赖边界（原则 1–16、45–50）

```mermaid
flowchart TB
  subgraph clients[平等 clients]
    cli[CLI]
    py[Python OOP SDK]
    ts[TypeScript SDK]
    obs[Observer]
  end
  cli --> rpc[同一公共 RPC contract]
  py --> rpc
  ts --> rpc
  obs --> rpc
  rpc --> runtime[唯一 molq runtime implementation]
  runtime --> registry[Cluster / config repository]
  runtime --> schema[Schema validation / execution plan]
  runtime --> observation[Snapshot semantics / diff / events / cache]
  schema --> sched[Scheduler]
  observation --> sched
  sched --> transport[LocalTransport / OpenSSH Transport]
  transport --> target[Native scheduler / execution environment]
```

本文的 `Scheduler` 指 molq 内的实现抽象及其 `SlurmScheduler`、`PBSScheduler`、`LSFScheduler`、`ShellScheduler` 实现；“原生调度器 / native scheduler”指 Slurm、PBS、LSF 等外部系统。ShellScheduler 面向没有批调度器的目标执行环境。
正常部署是一个 registry 对应一个 active Runtime；需要共享 cache、events、cursors 和 observation state 的 clients 连接同一 endpoint。无常驻 Runtime 的 native 使用通过临时 stdio Runtime 访问 registry。不同 registry 可以部署独立实例，但多个 active Runtime 共享同一 registry 不是正式部署模型。
RPC server 是 Runtime 的入口；domain/protocol/services/registry/persistence/observation/scheduler/transport/RPC adapters 都是同一进程内的普通模块。模块间不增加服务进程或 RPC 边界，不再增加通用 engine/controller/core。

| 所属 | 允许实现 | 禁止实现 |
|---|---|---|
| runtime | defaults merge、schema interpretation、schema 校验、执行计划、Scheduler 调用、registry、snapshot diff/events；Scheduler 模块独占资源映射与原生渲染/操作/状态标准化 | 在 SDK/Observer 再复制这些能力 |
| clients | codec/连接、生成的 DTO、单位值构造、语言 façade、CLI、用户显式前台刷新、client-local 连接/观察/通知配置 | 原生 scheduler subprocess、SSH/rsync、Runtime SQL、独立任务状态机、native flags 映射 |
| Observer | cadence/Cluster-batch 调度、请求 sample、消费 runtime events、notification/backoff | snapshot比较、terminal normalization、Job lifecycle diff、Runtime 数据库或 Scheduler/Transport 访问 |

公共 protocol schemas/catalog 是唯一协议定义来源。尽量从它生成 Python/TS DTO 与 wire client；手写层只提供语言习惯 façade。clients 可以共享生成的 codec/types，不通过另一个 client 的业务命令、输出或 OOP façade转发。
TypeScript SDK 可在 Node 或浏览器中使用公共 RPC；Observer 同样直接使用公共 contract。它们与 Python SDK、CLI 地位平等，项目不提供 Web UI。
Client-local 连接、采样频率与通知路由配置属于该 client，可由 client 自行加载；这不授予它读取或修改 Runtime registry/SQLite 的权限，也不允许在 client 中持久化另一套 Job lifecycle。公共 config/presets RPC 只管理 Runtime-owned 配置。
CI 用依赖规则禁止 clients/Observer import runtime services、scheduler、transport、persistence；runtime 不 import client façades。所有语言运行同一 conformance fixtures，protocol 不依赖 Python 类/pickle。

### 2. 部署不是第二套架构（原则 7–11）

| 模式 | 调用路径 | 生命周期 |
|---|---|---|
| 本机无常驻程序 | native client → stdio RPC → 临时同一 runtime | 命令/Molq session结束后退出 |
| 本机共享入口 | clients → loopback HTTP/WS → 同一 runtime | 长期 API 服务；每 15 秒查询经它提交的未结束作业，启动等待的作业，开关机器，收回结局与输出并删除自己的文件；不扫描其他作业 |
| HPC login node | clients → RPC → runtime → LocalTransport → native scheduler | 本机用户/原生 scheduler 身份；DB选实际本地磁盘 |
| 独立管理节点 | clients → HTTPS/WSS → runtime → OpenSSH → native scheduler | SSH配置、凭据与alias属于runtime host |

0.9.0 入口为 `molq serve`、`molq serve --stdio` 和 `molq watch`。
网络 listener 只是 Runtime 的入口，Observer 是 RPC client。
0.9.0 Native client 没有显式 endpoint 时启动临时 stdio Runtime；有 endpoint 时只连接该 Runtime。不自动探测服务、不在 auth/registry mismatch 时 fallback，mutation dispatch 后断连不换实例重发。需要共享观察状态的 clients 明确连接同一 endpoint。
HTTP/WebSocket clients 需要可访问的网络 runtime，Observer 可选；native stdio 不等于 client 直接调 Scheduler。临时runtime/stdout只传协议，stderr诊断；EOF有限排空已dispatch操作，accepted计算与辅助进程清理范围分开。
Runtime停止不关闭用户的SSH master，也不终止已被原生 scheduler 接受的计算。ShellScheduler 需用目标端launch/exit证据使accepted任务脱离调用进程存活。

### 3. 公共 RPC 与用户体验（原则 2–6、10–11）

采用 JSON-RPC 2.0 envelope 与 `protocol/contract.json` schemas/catalog。JSON-RPC定义与传输独立。[JSON-RPC规范](https://www.jsonrpc.org/specification)、[JSON Schema参考](https://json-schema.org/understanding-json-schema/reference)

| 契约 | 建议 |
|---|---|
| 普通请求 | HTTP POST /rpc、WS消息或stdio UTF-8 LF envelope/batch，共用dispatcher；建议max1MiB |
| Streaming | events.subscribe用WS/stdio；普通HTTP返回RPC_CHANNEL_UNSUPPORTED，不改变业务定义 |
| 协议握手 | molq.hello 返回 release、registry_id、runtime_instance_id、methods/catalog、limits；仅描述协议/接入，不进行 Scheduler 或 Cluster 功能协商 |
| 身份 | runtime认证与RequestContext，所有 registry/cache/Scheduler 操作先授权；首发一个OS/HPC身份对应一个runtime实例 |
| 兼容 | 1.0 之前无独立协议版本号，不提供向后兼容；opaque native IDs为string，时间RFC3339，memory_bytes十进制string |
| Mutations | 必须request id/结果或outcome unknown；JSON-RPC batch不等于事务，get_many/cancel_many逐项result/error |
| 核心方法 | clusters list/get/register/update/close/remove；jobs validate/submit/get/get_many/list/history/queue_wait/cancel/cancel_many/requeue/observe；events subscribe；logs read；config/presets/projects读写；schema/discover |
| 文件能力 | `files.transfer` 是唯一的文件复制接口，执行调用方参数指定的 rsync。不同 SSH 目标需显式中转。`logs.read` 按范围读取作业 stdout/stderr 以及 GPU watchdog 的 `gpu`/`watchdog` 文件。`jobs.submit` 和 `jobs.preview` 接受目标端绝对路径 `project_root`，可选 `project_scope` 延续 Path 的访问边界。默认运行目录为 `<project_root>/.molq/jobs/<run_id>`，数组元素各有索引子目录。作业确认结束后，结局和每个不超过 768 KiB 的输出文件存入 registry，molq 在该目录写的文件按名删除，用户的文件不动；记录 3 天后删除。Slurm/LSF 脚本走 stdin，PBS/Shell 仅临时暂存。 |

使用偏好按固定顺序叠加为一次提交的默认值：Cluster defaults < project binding（解析后 project_root 最近的已绑定祖先）< 请求显式列出的 presets（按顺序）< 请求本身字段。resources/scheduling 按字段合并，env 按变量合并，cwd 取最后值。validate/preview 返回规范化 Spec 与 `applied`（project 与 presets）。Preset 可带 `note` 与 `cluster`（存稳定 ID）；未知 preset 或属于其他 Cluster 的 preset 返回 INVALID_INPUT。`jobs.validate` 没有 project_root，只应用 presets。Runtime 不根据排队、负载或历史自动选择或改写 partition/account/preset。
Settings `gpu_budget`/`cpu_budget` 是本机所有 Cluster 未结束作业合计的 GPU/CPU 上限；不设则不限。额度在 Runtime 对 Scheduler 接口的统一包装里执行，不区分 Scheduler 名称。每次提交先写入 registry 的 `jobs`；放不下的提交在其中等待，额度空出时按 `scheduling.priority` 从高到低、同级按提交顺序交给 Scheduler；超过额度本身的请求返回 INVALID_INPUT。排队作业的 `native_id` 为 `molq-<run_id>`，交给 Scheduler 后 JobRef 不变。Runtime 每 15 秒查询未结束的作业；未结束时原生状态是唯一事实来源，表中不存作业状态历史。已判为结束的作业若又被调度器报告为运行中，则重新跟踪，不删除其文件；等待中的作业所依赖的记录不删除。
`scheduling.priority` 只有一个含义：越大越先，不写为 0。它决定 molq 队列的顺序、Shell `capacity` 内的顺序，大于 0 时原样作为原生 priority 交给批调度器（0 不传递）；可用范围由站点限制，站点拒绝即提交失败，不改写。
`jobs.queue_wait` 按需从原生 accounting 与 live queue 派生当前目标用户作业的等待证据，按原生 partition/account/qos 分组：已开始数与 median/p90/max 等待秒数、当前 pending 数与最长等待、调度器最早开始预测。结果不缓存、不持久化，是调用方决策的证据。JobSnapshot 带原生 partition/account/qos；排队作业的调度器开始预测放在 `estimated_start_at`，`started_at` 保持 null。
`jobs.validate` 只验证 schema 内部一致性及所选 Scheduler 能否准确表示，可返回规范化 Spec 和诊断；`jobs.preview` 如提供，必须使用同一 Scheduler renderer。校验不探测资源、队列、权限或 MPI/MPS 环境，也不保证原生调度器会接受。提交时重新校验并捕获配置 revision。

Slurm 通过 `sbatch` 的 stdin 提交批处理脚本。作业目录在提交前创建，`--chdir`、`--output` 和 `--error` 通过命令行指向该目录及其日志文件，优先于提交环境中的 `SBATCH_*` 设置。
Python提供Molq/Cluster/Job/JobCollection，同步/async façades同语义。submit(name, type=None, project_root=…, **connection/definition) 返回 RPC-only Cluster 装饰器；asubmit 对应 async 入口。显式绑定通过 RPC 注册或验证已有目的地；仅指定名字不注册。Cluster 可直接装饰同步函数：普通函数保留返回值、不提交；generator 每次 yield JobSpec 经公共 jobs.submit RPC 提交，并收到 Job，保留 generator 的 return。装饰本身不连接服务，不序列化 Python 函数到目标，不自动 wait/retry，也没有私有 workflow 状态。AsyncCluster 的装饰结果是可 await 的函数，提交仍经同一 RPC；builder 仍为同步函数/generator。连接由 Cluster.close / AsyncCluster.close 或 Molq.close / AsyncMolq.close 显式释放，context manager 是可选语法。示意：

```python
from molq import JobSpec, submit

cluster = submit("gpu", endpoint=endpoint, token=token, project_root="/shared/project")

@cluster
def train():
    job = yield JobSpec.argv(["python", "train.py"])
    return job

job = train()
observation = job.status(consistency="live")
result = job.wait(timeout=3600)
cluster.close()
```

TypeScript 使用 await submit(name, type/options) 构造可调用 Cluster，destination(function* builder) 装饰生成器；每个 yield JobSpec 经同一 RPC 得到 Job，保留参数/返回类型和 this。Node 默认 stdio，浏览器显式 endpoint/token；没有独立 HTTP façade 工厂。

简单argv façade只做类型投影，发送单ExecutionUnit，不能在SDK合并defaults、猜环境或生成script。Job/Collection持有registry限定的refs，runtime返回terminal/completion语义，client不再硬编码一份状态解释规则。
CLI 输出 JSON，流为 NDJSON，稳定 envelope/exit/error kind，无交互，有 discover/schema。只有 `cluster list` 与 `job list` 在终端上打印表格，`--json` 或管道仍得到 JSON；没有 TUI。命令没有的选项、缺少的值和无法解析的数值一律 INVALID_INPUT，不忽略。站点程序在表格里只显示为 program。输入错误/缺runtime也有同样error schema，Agent不解析Rich或native stderr。
Go CLI、Python 同步/异步 SDK、TypeScript SDK 的核心能力等价，均通过公共 RPC；CLI 不高于 SDK。client关闭只结束自身前台观察/连接，不cancelJob。

### 4. Cluster：计算目标，不设capability层（原则 23–27）

ClusterDefinition 仅持久化目的地信息：stable cluster_id/name、Scheduler binding、Transport kind、适用时的 SSH alias、defaults、必要的 site-specific Scheduler/rendering 配置与 target paths。名称变化保留 ID；计算目标或 Scheduler binding 改变则使用新 ID。
ClusterDefinition 与 Cluster persistence 均不包含 monitor preferences、observation cadence、notification preferences 或 polling interval。这些策略属于 Observer/client 配置；SDK、前台 wait 与后台 Observer 可以用不同频率观察同一 Cluster，没有 Cluster 级共享轮询间隔。
没有Cluster capability清单、supports_* matrix、能力协商/RPC，也不把 Scheduler 名字转换成自动推断的 Cluster 能力。禁止用 support matrix object、feature registry、SchedulerCapabilities class 或 Cluster feature set 重建该层；仅文档与 conformance tests 可列出各 Scheduler 已实现的 schema 特性。

Runtime按两个层次验证：任务schema合法且自身资源/execution组合一致；所选 Scheduler 能够准确渲染该请求。Scheduler 无法准确表示时返回结构化SCHEDULER_UNSUPPORTED，不把字段丢掉、换一种机制或仿真。
资源是否真正存在、权限/队列限制、MPI/MPS实际配置是否接受这次请求，由原生调度器接受或拒绝。验证通过只表示输入与渲染合法，不是运行环境探测成功或资源可用保证。
必要的 Scheduler 实现参数（例如既定launcher绑定）属于明确配置，不能扩展成另一份feature清单或在Job里暴露nativeflags。没有正确绑定就报错，不probe PATH/试命令选机制。
普通livequery询问任务真实状态是必要操作，不是能力发现；ssh -G仅在明确诊断调用时展示OpenSSH有效配置，不自动修改Cluster或推断高级功能。
Cluster解析只读registry，未知name报错，不变成alias或本机。默认不复制HostName/IdentityFile/ProxyJump/ControlPath；用户显式override若需要另定typed字段/allowlist/优先级，不能自动注入诊断快照。

### 5. Job schema：allocation与execution units（原则 33–40）

Job 代表一次原生 scheduler allocation；ExecutionUnit是allocation内的一个程序/启动单元，不是新的molqJob。多个units只产生一个allocationJobRef，不在数据库建立多个子Job生命周期。

| 模型 | 语义 |
|---|---|
| JobSpec | cluster_ref + Resources + Scheduling + Execution；runtime解释/标准化，不含native scheduler flags |
| Resources | allocation申请：CPU/节点布局、memory、time_limit、accelerators；资源单位/scope明确 |
| Scheduling | partition/account、priority/QoS等领域意图、typed native-job dependency；不保存原生dependency字符串 |
| Execution | defaults环境/target cwd、非空units、可选组合plan；allocation内部运行什么 |
| ExecutionUnit | stable unit_id、command union argv/shell_command/script、env/cwd/output、可选launch/placement |
| ExecutionPlan | UnitRef / Sequence(children) / Parallel(children)；表达allocation内关系，不是跨Job DAG/workflow |
| LaunchSpec | 可选direct/mpi等领域启动意图，MPI ranks/threads等；不放srun/mpirun原生命令选项 |
| UnitPlacement | 可选描述如何使用allocation内已有CPU/accelerator份额；不申请第二个allocation、不以env代替资源申请 |

最小canonical wire例子（field naming待schema冻结）：

```json
{
  "cluster": "cpu",
  "execution": {
    "units": [{"id": "main", "command": {"kind": "argv", "argv": ["python", "work.py"]}}]
  }
}
```

单unit省略plan，runtime视为UnitRef(main)；Resources/Scheduling可省略并由runtime统一合并已配置defaults。简单Job不需要MPI/MPS/多单元字段。
多个unit必须给显式plan，不能按list顺序猜并行。示意的“一次allocation，预处理→两程序并行→汇总”：

```yaml
execution:
  units:
    - {id: prepare, command: {kind: argv, argv: [python, prepare.py]}}
    - {id: a, command: {kind: argv, argv: [python, a.py]}}
    - {id: b, command: {kind: argv, argv: [python, b.py]}}
    - {id: report, command: {kind: argv, argv: [python, report.py]}}
  plan:
    kind: sequence
    children:
      - {kind: unit, ref: prepare}
      - kind: parallel
        children: [{kind: unit, ref: a}, {kind: unit, ref: b}]
      - {kind: unit, ref: report}
```

首发最小语义建议：sequence首个失败后不启动后续；parallel等待已启动分支结束，按plan稳定次序合成失败退出码，全部成功才继续后续sequence。不新增自动retry、任意condition语言、跨allocation依赖执行器或后台execution controller。
unit id唯一；plan所有引用存在、每个unit恰好出现一次、树深度/unit数有界；没有重复运行同一unit的隐式loop。资源使用/placement须符合allocation预算与Scheduler约束，不能silentoversubscribe；Scheduler无法精确表示的组合报错。
MPI launch由所选Scheduler及明确launcher绑定渲染，不以试mpirun/srun决定机制。普通direct执行使用生成的allocation内脚本；特殊launcher与native step语义都在Scheduler。渲染复用runtime内部ExecutionPlan模块，不能在client再造plan interpreter。
生成的wrapper/script随allocation运行、记录必要exit证据，不是一个新的molq服务或durable workflow engine。可选 `execution.watchdog.gpu` 在同一脚本内、首节点上随 plan 采样 GPU 利用率，将样本与判定写入运行目录的 `gpu`/`watchdog`（经 `logs.read` 读取）；采样失败 fail-open，`terminate` 只向脚本进程组发 TERM，不重试、不重提交，终态仍以原生调度器为准。多节点（Slurm 须显式 `nodes: 1`）在校验时拒绝；`terminate` 须申请 `gpu` accelerator，MPS 下拒绝。HPC JobState 仍由原生 scheduler/accounting 确认，不以某个unit的client-side状态直接推断allocation终态。
公共Job schema没有extra_directives、raw dependency、opaque native submit options/flags 等后门。Scheduler内部配置只管实现绑定与映射，不把native syntax暴露为任务公共字段。
用户可提供普通payload shell/script及任意合法env；它们描述运行程序，不作为用户手写原生调度脚本的标准接口。常见MPI/多程序场景被迫写sbatch/srun脚本时，应补schema与Scheduler；不会以“写shell即可”宣称正式支持。

### 6. 原生调度器管理的 NVIDIA MPS 与普通 Execution（原则 41–44）

Resources中的accelerator request采用typed union，示意：

```yaml
resources:
  accelerators:
    - {kind: nvidia_mps, quantity: 20, scope: per_node}
execution:
  units:
    - {id: main, command: {kind: argv, argv: [python, train.py]}}
```

quantity 是 schema 规定、Scheduler 准确映射的原生调度器资源单位，不是runtime自行分割GPU，也不默认等于20%的物理GPU。具体单位/粒度/scope在资源schema与Scheduler合同中定义；GPU与MPS组合无法被准确表达时拒绝，不隐式转换。

| 场景 | runtime行为 |
|---|---|
| 请求 nvidia_mps，Scheduler 有准确映射 | 渲染原生 scheduler resource；实际存在/数量/权限由原生调度器判断 |
| Scheduler没有MPS资源映射 | SCHEDULER_UNSUPPORTED，不fallback到用户MPS进程 |
| 原生调度器未配置 MPS 或拒绝资源申请 | 返回原生拒绝/不确定结果，不创建MPS代理或改请求 |
| 用户自行启动MPS或设置CUDA/MPS env | 普通Execution command/env；不赋予原生调度器资源/隔离保证 |

用户负责预先判断目标站点是否提供原生 MPS 资源。Slurm 映射为 `--gres=mps:<quantity>`，当前仅支持 `scope: per_node`，quantity 按站点原生资源单位解释。未提供原生 MPS 时，用户自行计算普通 GPU/CPU 资源预算，通过普通 Execution command/script/env 启动、使用及清理 MPS，提交与观察流程与一般任务相同。完整示例见 [NVIDIA MPS](../nvidia-mps.md)。

Slurm确实可以由管理员配置MPS GRES；molq只发送正式资源请求，不检查配置以建立capability清单，其他Scheduler不能准确表达时拒绝。[Slurm GRES/MPS官方文档](https://slurm.schedmd.com/gres.html)
runtime、Observer和SDK均不因资源字段自动启动nvidia-cuda-mps-control、不提供MPSdaemon/connection manager、不模拟原生调度器没有提供的资源；MPS 请求失败也不改为整卡 GPU 请求。

### 7. Native scheduler truth、统一 observation 与 Observer（原则 12–19）

Scheduler 负责 queue/accounting 查询、原生状态到 canonical 状态的标准化；ShellScheduler 读取目标端 launch/exit receipt。Runtime 组装 JobSnapshot、QueryCoverage/freshness，并依据统一 canonical 语义计算 terminal/completion、diff 与 events。JobRef=(registry限定ClusterID, opaque nativeID, 可验证incarnation)。nativeID复用不匹配拒绝mutation，无法确认历史身份报错；rename不重指Job。
query明确found/absent/unavailable；accounting滞后/权限失败/partial分页不能推断终态。cancel返回accepted/already_terminal/rejected/unknown，accepted不表示cancelled；network失败不存LOST/FAILED。
JobSnapshot包含source/observed_at/freshness及runtime计算的terminal；集合completion由runtime计算，只在refs都被确证终态时all_confirmed_terminal=true。SDK/Observer不保存一套terminal-state映射。

新增有限单次采样公共方法 `jobs.observe`，输入Cluster与明确scope/refs、前次cursor。events 只由这种采样产生；Runtime 自己每 15 秒的查询只为队列、机器和收尾服务，不产生 events，也不扫描不是它提交的作业。
它复用query/cache/统一diff，必要时对上次已知但本次queue消失的refs做accounting，返回snapshots、coverage、runtime生成changes、completion与下次cursor。普通 query 和 observe 复用同一 snapshot/completion 实现；events 由有 cursor 的 observe 统一生成，不另写“Observer diff”。
第一轮或baseline/cursor丢失返回snapshot+resync，不把已有terminal当新完成；partial/unavailable不产生终态变化。baseline/eventring只在runtime有界内存，建议每Cluster/scoped observation设置entry/byte/time limits；状态比较按授权scope+identity+coverage隔离。
Observer定时调用observe并依据events发送通知，自己不比较previous/current state、不缓存第二份baseline、不查SQL/SSH、不上传JobState。cadence/通知路由来自 Observer 自己的 client 配置，不读写 Cluster 上的监视策略；Job 变化含义只属于 Runtime。
前台 CLI/SDK 也可按 Cluster 调用 observe，各自决定采样频率，wait 读取 Runtime completion；退出/deadline停止采样，不cancelJob。多Job用Collection一次采样，不按Job永久worker。WSevents只分发已实际观察的变化，不承诺订阅本身能发现新状态。
Observer关闭不影响普通操作；runtime缓存失效可以live重新采样；分页scope/outcome/notificationdelivery均不承诺永久完整历史或exactly-once。

首发不建设RPC lease/leader-election/observer-membership subsystem。部署一次一个指定Observer；cadence由它管理，runtime通过有限并发/single-flight保护操作。重复启动可能多发查询/通知，若未来有多Observer协调需求另写理由/恢复spec，不能把lease默认为Job正确性条件。
通知队列有界/timeout；Nerve/UI/mail失败不影响runtimequery/mutation。断连/重启由cursor/resync恢复，丢通知的限制明确，不引入durableoutbox或自动Jobretry。

### 8. Cache与persistence（原则 18–22）

live 通过 Scheduler 向原生 scheduler/accounting 查询；bounded按max_age/coverage匹配读cache，否则query；cached只读已知数据，miss明确CACHE_MISS。terminalcache不免除live requery；查询失败列入coverage.errors，不返回旧snapshot冒充新观察，缓存不能成为第二真相。
cache key包括授权scope/Cluster/identity/window/filter，runtimeinstance重启清空；权限/definition变化使相关cache/cursor无效。eventtimestamp是观察时间，不是原生任务发生时间。

| 数据 | 范围/恢复 |
|---|---|
| Cluster 目的地定义/defaults/必要渲染配置与 target paths | 必须 durable，由 Runtime registry 持有；不含观察/通知策略 |
| Runtime settings/resource presets/project bindings | 可 durable，固定 schema/namespace；client cadence/通知配置不属于 Cluster registry |
| allocation使用统计 | 默认不纳入核心；有明确需求再opt-in独立范围，不含JobRef列表/状态 |
| 未结束作业的状态、accounting 镜像、transition/retry lineage | 不 durable |
| 经 molq 提交的作业：额度占用、防重依据、结局与输出 | durable，结束 3 天后删除 |
| queue/snapshots/health/freshness/baseline/events/cursors | 有界runtime内存，可丢弃，向原生调度器重查/resync |
| Observer/SDK/前台 wait cadence、通知路由与 buffer | 策略属各 client 配置，buffer 有界；不写入 Cluster persistence，不是 Job 真相 |
| target 上 molq 写的脚本、日志、回执 | 运行中保留；结局与输出存入 registry 后按名删除；超过 768 KiB 的输出文件留到记录删除时 |
| target 上作业自己写的文件 | 属于用户，molq 不删除 |
| Shell launch/process identity/exitreceipt | ShellScheduler 使用的 target 原始执行证据，不复制为通用JobStore |

SQLite 保存五张表：settings（设置、presets、project bindings）、clusters、machines（由 molq 打开的机器的状态与地址）、jobs（提交、队列与结局）、job_output（压缩的输出）；作业的行在结束 3 天后删除。没有 status_transitions、event、retry 表，也不读取 0.8 的 jobs.db。
Clients/Observer 不打开 Runtime DB。一个 registry 正常只由一个 active Runtime 服务；SQLite 短事务（如 BEGIN IMMEDIATE）、entity expected_revision 与有限 STATE_BUSY 返回保护 registry 写入，并防护意外、短暂的重叠访问，不构成多 Runtime 共享 registry 的服务保证。重叠实例的 cache/events/cursors 各自独立，不承诺 global revision 同步、跨 Runtime cache invalidation 或 event synchronization，也不建设分布式协调。需要共享这些状态的 clients 连接同一 endpoint；不同机器不共享 NFS 数据库。不在 DB 事务中执行 SSH/原生调度操作。
settings/presets/projects 的持久事实来源是 registry，经 serve 进程的 RPC 管理；配置文件含有它们时拒绝。WAL 需要本地磁盘。[SQLite WAL限制](https://sqlite.org/wal.html)
ShellScheduler 没有外部 accounting，必须有target原子launch/exitreceipt与process-startidentity，PID不可当稳定JobID；缺证据返回无法确认。receipt保留窗口可发现，active证据不能清理；不新建每Jobmonitor或target常驻agent。
Shell Cluster 可声明 `capacity`（cpus、memory_bytes）。声明后作业脚本自身在 target 上取号、按 priority 再按取号顺序等待并绑定 CPU；排队证据是 target `/tmp/molq-<uid>` 的 ticket 与 run directory 的 allocation receipt，Runtime 不排队、不轮询补位，停止 Runtime 不影响排队。无 `capacity` 时 resources/scheduling 仍被拒绝。

### 9. Scheduler / Transport合同与资源映射（原则 28–32、45–47）

调度语义的实现抽象只有 Scheduler，具体实现为 SlurmScheduler、PBSScheduler、LSFScheduler、ShellScheduler，不再套 Driver/Adapter/Provider 等层。Runtime service 不按 Scheduler 名称分支实现业务；factory/registry 选择实现属于组装。所有 native flags/directives、资源映射、脚本、query/list/history/cancel、dependency/step launcher 与原生状态标准化归 Scheduler。它们可共享 Runtime 内部纯 schema/execution helpers，不能要求 SDK 实现渲染。

| Scheduler 合同 | 责任 |
|---|---|
| validate(spec) | schema之外的Scheduler渲染约束；准确支持或报错，不枚举Cluster能力 |
| render(spec) | 同一schema→native script/representation；保持publicsyntax干净 |
| submit/query_many/list/history/cancel_many | 原生操作、响应解析与状态标准化；fail≠absent、ACK≠终态 |
| execution launch/placement mapping | allocation 内 multi-unit/MPI 与原生调度器正式 step 机制，不在上层猜launcher |
| Transport run/read/write/transfer | 外部I/O、timeout/cancel、argv/路径/文件；不理解Slurm/PBS/LSF |

Resources中的CPU定义改为allocationbudget/显式layout；Execution launch ranks/threads只消费已申请资源，不再以cpu_count暗示MPI。memory_bytes/time_limit_seconds规范单位，Scheduler负责ceil/scope，PBSScheduler/LSFScheduler 无法准确表达 layout 时拒绝。

| 领域意图 | Scheduler-owned mapping |
|---|---|
| CPU/layout | Slurm 的 cpus-per-task/ntasks/nodes 或相应 native layout；PBSScheduler/LSFScheduler 使用明确配置的 dialect，不能丢约束 |
| GPU/MPS资源 | Slurm GRES 或其他正式原生 scheduler resource，单位/scope/互斥约束属于Scheduler |
| sequence/parallel执行 | 同runtime执行plan语义，由各Scheduler结合合法direct/step机制渲染 |
| MPI launch | 明确launcher binding，不自动probe或变成手写native字符串 |
| Scheduling/dependencies | domainconditions→原生directive/expression，无公共rawdependency |

native示例仅用于Schedulerfixtures，不能变成用户公共schema字段。Slurm资源/step文档：[sbatch](https://slurm.schedmd.com/sbatch.html)、[srun](https://slurm.schedmd.com/srun.html)。
OpenSSH解析runtimehost上的alias，默认系统ssh/rsync与BatchMode/noTTY；不自动覆盖ControlMaster/ControlPath/IdentityFile/ProxyJump/信任策略，不因runtime退出关闭用户master。managed master不是1.0必要子系统，若做显式opt-in仍OpenSSH实现。

### 10. 网络、平台与语言（原则 8–11、48–50）

没有 Web UI。HTTP 与 WebSocket 使用同一套 RPC。远端 HTTPS/WSS 由现有反向代理和 TLS 提供。serve 进程不提供静态页面。
网络listener与Observer分别管理，长驻的 runtime 接收请求、维护 cache，并每 15 秒处理自己提交的作业和自己打开的机器；用于通知的周期观察由 Observer/显式 foreground caller 触发。clients 缺 Observer 仍可 observe/live 刷新，缺 API 则明确不可用。
Linux/macOS/Windows控制面同contract；Windows当前BashShell/rsync不假装存在，平台/工具不足结构化失败。targetpath按target平台，不按clientPath猜。
serve 进程用 Go 实现。SDK 仍是 Python 和 TypeScript。不把业务逻辑放回 Python，也不做第二套实现。
部署auth以单owner/OS-HPC身份为最小模式；共享多用户 credential delegation/HA 不因提供网络 RPC 就进入当前范围。安全身份/文件权限检查在runtime，不信任client自称principal。
每新增subsystem必须写明已有原生调度器/OpenSSH/RPC/TLS 设施为何无法承担：本轮不加入lease、MPSmanager、retry/workflowengine、dependency solver、containerbuilder、自研SSHpool或另一个core框架。

### 11. Mutation与有限operation结果

runtime在authorize→schema/Scheduler/revision 校验→render/stage→native submit 后返回 accepted JobRef；原生调度器拒绝不先存 FAILED 记录。
submit/cancel 发出后 RPC 断连或超时返回 `OUTCOME_UNKNOWN`。每次提交在原生命令前写入 `jobs`，含请求摘要、目标、目录和提交时间。重放 `request_key` 只返回已确认的回答或用原生证据对账，证据不足时继续返回未知。结果未知的提交由 Runtime 一直查找并占用额度；只有调度器在 15 分钟后仍明确回答没有这个作业，才判为失败，够不着目标不算回答。15 分钟后取消它即放弃查找、让出额度，此时调度器仍可能运行它，记录中写明。cancel 的 key 仍为单实例有界内存去重。Slurm `Scheduling.array` 支持 1–64 个显式索引和可选并发上限，返回 `array_id`、`refs`、`snapshots`；元素使用原生 `父ID_索引`。并行 Slurm Step 首版限单节点 CPU，按显式 task/CPU/内存预算隔离。
files/transfer有限operation通过runtime执行，client上传内容而不是runtime去读clientlocalpath；临时runtime需保持到operation结束，不能宣称退出后可继续查询所有transfer状态。

## Modified Types / Module Changes

| 现状/旧草案 | 收敛目标 |
|---|---|
| Submitor 混合 API/Scheduler/store | client façade 与唯一 Runtime 用例分开；业务仅实现一次 |
| JobSpec.command单payload | Execution.units+可退化组合plan；Job identity为allocation |
| Cluster capability 矩阵 | 删除清单/协商；Scheduler 校验渲染，原生调度器决定是否接受实际资源请求 |
| Observer previous/currentbaseline/diff | baseline/diff/event全部runtime，Observer只cadence/notification |
| raw dependency/native options escape | 公共Job schema删除，补domainintent或明确unsupported |
| 多份server/daemon部署架构 | 同runtime不同host/channels；server只是网络入口名 |
| Python 业务 runtime | Go 是唯一 serve 实现；Python/TypeScript 为 RPC clients |

职责模块：domain/protocol；Runtime 的 services/registry/persistence/observation；scheduler（Scheduler implementations）；transport；RPC adapters；各 client projections 及 Observer。ExecutionPlan 解释/默认化只在 Runtime，原生 launch 映射在 Scheduler。Runtime 内部模块均在进程内调用，不拆成额外服务。
不要求一个巨型 runtime 模块，不新造通用engine；模块典型200–400行、800上限。内部immutable models/协议DTO的技术框架不成为publicRPC契约。

## Error Handling

稳定 kind 及 CLI 退出码：1 内部：INTERNAL_ERROR；2 输入：INVALID_INPUT、METHOD_NOT_FOUND；3 资源缺失：CLUSTER_NOT_FOUND、CACHE_MISS、FILE_UNAVAILABLE；4 不可达：RUNTIME_UNAVAILABLE、SCHEDULER_UNAVAILABLE、TRANSPORT_UNAVAILABLE、CONNECTION_TIMEOUT、IMAGE_BACKEND_UNAVAILABLE；5 不能准确表达或不支持：SCHEDULER_UNSUPPORTED、TRANSFER_UNSUPPORTED、RESOURCE_REQUEST_INVALID、EXECUTION_RESOURCE_CONFLICT、RPC_CHANNEL_UNSUPPORTED、STATE_SCHEMA_INCOMPATIBLE、IMAGE_REFERENCE_INVALID、IMAGE_RESOLVE_UNSUPPORTED；6 超过期限：WAIT_TIMEOUT、IMAGE_BUILD_TIMEOUT；7 认证、权限或明确拒绝：AUTH_REQUIRED、PERMISSION_DENIED、SUBMISSION_REJECTED、CANCEL_REJECTED、REQUEUE_REJECTED、IMAGE_BUILD_REJECTED；8 部分失败：PARTIAL_FAILURE；9 作业或镜像构建确认失败：IMAGE_BUILD_FAILED；10 冲突、结果不确定或身份不符：CONFLICT、STATE_BUSY、OUTCOME_UNKNOWN、REGISTRY_MISMATCH、JOB_IDENTITY_MISMATCH、JOB_IDENTITY_UNVERIFIABLE、IMAGE_BASE_CHANGED、IMAGE_DIGEST_UNVERIFIED、IMAGE_TARGET_CHANGED。
ErrorData含context/outcome not_applied/applied/unknown/operation_id；native stderr只是诊断。不兼容在外部operation前失败，原生调度器真实拒绝不自动改请求或机制。每个 kind 的退出码只写在 contract 的 `errors`；站点程序可以用自己的 kind，退出码为 1。SCHEDULER_UNSUPPORTED 指选定实现不能准确表示请求；SCHEDULER_UNAVAILABLE 指原生调度器命令/接口不可用；错误不依赖内部类名。notify失败不污染mutation结果。
CLI 另有 0 成功、8 用于结果的 coverage.errors 非空、9 用于 completion 确认失败；130 为用户中断。runtime 返回 collection completion，CLI 不复制 Job 终态规则。

## Testing Strategy

### Unit Tests

1. schemas/DTO生成、enum/null/JS精度/opaqueID/goldenfixtures；两SDK与CLI只projection，不含schema业务解释。
2. 无 capability 配置/RPC/feature registry；Scheduler 不能准确表达时先失败。校验通过不承诺资源/权限/队列/MPI/MPS 配置可用；原生调度器拒绝时返回真实结果，无 probe/试命令选机制。Cluster DTO/持久化不含观察/通知策略。
3. singleunit默认、sequence/parallel嵌套、uniqueIDs/ref完整性、depth/size限制、resourceconflict、MPIlauncher缺正确绑定；渲染路径只一份。
4. runtimequery/diff/observe共用逻辑，首次baseline/resync无新完成通知；partial/accounting迟到/网络失败不产生假的终态。
5. MPS映射未实现/quantitygranularity错误皆先失败；原生 scheduler 资源不存在由原生请求拒绝；普通env/command未被解释为MPSresource；无自动 control process、MPS fallback 或失败后整卡 GPU 转换。
6. cache/freshness/identity/authscope/cursor丢失；SQLite只白名单；Observer 无 baseline 状态比较/Runtime DB/Scheduler/Transport/SSH 依赖。

### Integration Tests

1. stdio/HTTP/WS对同一runtimefixtures产生一致结果；无Observersubmit/query/cancel/logs/config/foregroundobserve全部可用；browser无CLI包装。
2. Scheduler 使用 fake native scheduler corpus 测试资源/directives/dependencies/state 归一化；真实HPC单独标环境，不以fake宣称验证集群能力。
3. loopbacktransport实际跑多unit：prepare→parallel(a,b)→report；verify真正并行/顺序，unit失败合成allocationwrapperexit正确、原生 scheduler 终态后确认 Job 结果。
4. 同schema至少两个Scheduler的native representation不同但语义相同；Scheduler unsupported准确失败，资源不存在交原生调度器拒绝，不自动仿真MPI/MPS。
5. Observer 仅通过公共 RPC 读取目的地配置与观察结果，cadence/通知配置来自 client-local 配置，notification完全由runtime生成events驱动；Observer restart/cursor失效无clientdiff重建；慢 Nerve 不影响操作；SDK/foreground wait/Observer 以不同 cadence 观察同一 Cluster，不修改 Cluster 定义。
6. rpcEOF/runtime/Observer停止后accepted计算继续；mutationoutcomeunknown不重发；用户ControlMaster仍存在/复用。
7. 正常 clients 连接同一 Runtime，共享其 observation/cache/events/cursors；SQLite 意外短暂重叠访问的事务/revision 防护与 backup 恢复，明确重叠实例观察状态独立、不测为跨实例同步保证。大量 observe 不产生 durable Job history；baseline/cache 丢弃后可向原生调度器重查。
8. 三平台native/browserconformance、无TTY机器CLI、auth/权限/paths/chunkedlogs、single-flight与Cluster/batch并发上限。

### Edge Cases

工具存在但 Scheduler 未实现、Scheduler 有映射但原生调度器没有资源、同名nativeID复用、accounting窗口缺失、queuepartial、cursor过期、parallel分支失败/interrupt、unit重复引用、mixedGPU/MPS资源约束、用户普通MPSenv、stdout污染、client/target路径差异、RPCdispatch后连接失败、多个Observer重复通知的已知范围。

## 0.9.0 breaking release

直接替换 0.8 实现，不提供兼容 façade、旧 JobStore export/import 或 jobs.db migration。旧数据库不会被读写或删除；已有原生任务不会被取消。用户显式重新注册计算目的地，旧 raw flags/dependencies 需转换成正式 schema，不原样塞入新公共请求。

执行预算已冻结为 nodes/tasks/cpus_per_task；memory_bytes 是每节点最低字节数的十进制字符串，Scheduler 向原生粒度向上取整。nvidia_mps 使用正式数量与 scope，无 fallback。Sequence 首失败停止；Parallel 等待所有已启动分支后按 plan 顺序返回首失败。MPI 使用显式 site launcher。协议类型从统一 schema 生成，Python async projection 从同一同步 projection 生成。

serve 进程用 Go，业务并发采用有界子进程。stdio 是协议通道。跨平台控制面不要求 Unix socket。目标端执行使用 POSIX/Bash。Windows 客户端通过 OpenSSH 或网络 serve 进程控制 POSIX 目标。原生 Windows Shell 执行不在范围内。

四种 Scheduler 的映射覆盖/限制见 [schedulers](../schedulers.md)。测试中的文档覆盖表不是 runtime capability state。HPC 使用原生命令 fixtures；不能把本地验收表述为真实 Slurm/PBS/LSF 集群验收。

## Open Questions

后续只能扩展正式 schema 与 Scheduler 映射，并增加真实集群 conformance 证据；不得绕回 capability、native flags、网页或 fallback。独立 serve 进程的通知可能重复，event ring 不持久化。需要更强投递保证时必须另行说明 owned durable state。

## 50条原则追踪

| 原则 | 本文章节/验收 |
|---|---|
| 1–6 | 1、3：单实现、生成wire、平等projection、OOP/机器CLI |
| 7–11 | 2–3、8、10：唯一 Go Runtime、不同部署/channel、RPC clients 平权，一个 registry 一个 active Runtime |
| 12–16 | 7：Observer/client 自有 cadence/通知策略，diff/events/观察语义归 Runtime |
| 17–22 | 7–8、11：原生调度器真相、可丢 cache、owned state、client 无 SQL |
| 23–27 | 4、8：Cluster 仅目的地配置，无 capability 清单或监视策略、猜测/probe/fallback |
| 28–32 | 2、9：OpenSSH/复用/masterownership/正交 |
| 33–40 | 5：Joballocation、units/组合plan、简单默认、正交无nativesyntax |
| 41–44 | 6：nvidia_mps 资源≠user env，Scheduler 渲染与原生调度器拒绝，无代理实现 |
| 45–47 | 4–5、9：Scheduler唯一native语义与验证合同 |
| 48–50 | 7、10：删除lease/多runtime链，新增subsystem理由门槛 |

## Query/configuration refinement

registry 是唯一的 SQLite，五张表：settings、clusters、machines、jobs、job_output。每次提交在原生命令前写入 `jobs` 并持久提交，`request_key` 唯一；重放只读取已确认的回答或原生证据，记录在作业结束 3 天后删除，之后该 key 可再用。请求摘要包含项目路径。上一版 registry 在首次打开时升级：保留 Cluster 和未结束的作业，删除旧回执；升级前停止所有使用该数据库的旧 serve 和 stdio 进程。
配置文件默认是 ~/.molcrafts/molq/config.json，用 --config 选择 JSON 或 YAML，只含 `serve` 与 `client`。

Scheduling.comment 映射 Slurm 原生 comment 或 LSF 原生 description；PBS/Shell 不支持
时明确拒绝。Snapshot 提供原生 name/comment、可获取的 submitted_at/started_at/ended_at，
不存在为 null。PBS 系统 comment 不是用户 description。Slurm 只解析结构化 JSON。

jobs.list 支持 canonical states、exact name 和可选项目过滤。Shell 的列表和 Cluster 级观察必须给出项目根。jobs.history 接受互斥的 cluster+refs
或 cluster+since/until/states/name/limit；范围默认 24h、按 ended_at [since,until)
筛选当前目标账户终态，limit 默认100、上限1024。Slurm 实现原生 accounting 范围发现
（query.source 为 accounting）；有 lifecycle 或 scheduler 程序的 Cluster 由 registry 回答
（query.source 为 registry），只含 molq 提交且仍保留的作业，since 早于 3 天保留期时在
coverage.errors 中说明；其他 Scheduler 明确拒绝范围而保留 refs 查询。
jobs.list 接受 limit、after（不透明字符串），返回 next_after；页可短于 limit。jobs.observe 的 changes_only 省略 snapshots（返回空数组）。
observe 逐个作业比较：未回答的作业保留上次状态，不影响其他作业的 changes；连续 1 小时查无记录则移出 baseline。cursor 确认已收到的 changes，丢失的回答可用原 cursor 再取；changes 过长时分批返回，client 以新 cursor 继续直到为空。
jobs.list 与 jobs.observe 返回有回答的部分，未回答的机器列入 coverage.errors。结果包含 query/source/freshness/coverage，
超限明确 partial；原生 ID 复用保留不同 incarnation，无 accounting 历史保留保证。
所有 snapshots/diff/events/cursors 仍为可丢弃内存，不持久化。

## 应用远程文件访问契约

应用保存 registry/cluster 身份及语义根目录；SSH alias、transport、scheduler 与目的地默认值只属于 molq registry。文件调用直接解析 registry 目的地，不实例化 Scheduler。Python `Path(..., molq=client, root=...)` 的派生路径保持客户端和约束；`cluster:path` 前缀必须是注册名称或 ID，不解析为裸 SSH 主机。

- `files.list` 接受 `with_stat`、`limit`、`after`。默认页长 256，最多 512，按名称 UTF-8 字节序分页；返回 `entries` 和 `next_after`，不提供跨页快照一致性。名字必须能用 UTF-8 表示，否则明确报错。
- `files.read_many` 在一个目标端命令中处理明确路径集合，最多 128 项，默认/最大单文件 256 KiB，总原始内容最多 512 KiB。每项返回 base64 内容或结构化错误；路径、错误和编码开销也受响应帧预算约束。超限返回错误，不发布截断内容。
- 文件操作可接收 `root`。根和路径在目标端解释，拒绝 `..`、根外路径和根外符号链接；创建不存在的叶子时校验物理父目录。rename/symlink 同时校验两端。传输还校验目录内部链接及链接指向的目录，防止 rsync 解引用越界。检查受目标端期限与集群并发约束；它是调用方操作约束，不是 molq 用户权限系统或对抗目标账号并发更换目录的操作系统沙箱。
- `files.resolve/chmod/symlink` 补齐路径解析、权限与链接操作；`files.remove` 的 `recursive` 默认 false。文件及传输路径必须为单行字符串。
- `files.transfer.timeout_seconds` 为 1–3600 秒，默认 90 秒。Python `Path.transfer(..., timeout=...)` 和 `Cluster.transfer(..., timeout=...)` 将期限交给服务；客户端连接期限需覆盖该操作。目录按内容复制，选项与排除规则仍由调用方显式给出。超时、断连或已派发但无法确认的写入保留 `OUTCOME_UNKNOWN`；客户端不重发。
- `connections.authenticate` 及同步/异步/TypeScript `Cluster.authenticate(code)` 完成一次有界认证。验证码只存在于私有临时资源中，不进 argv、日志或持久配置，请求结束清理。别名已有 ControlPath 时，认证与常规 SSH/rsync 沿用该 OpenSSH master，不覆盖 ControlMaster/ControlPath。没有 ControlPath 时，二者共享 molq 私有 ControlPath。使用用户已有 alias、密钥和跳板配置，不关闭用户 master；密钥访问没有 master 存活前提。认证拒绝为 `AUTH_REQUIRED`、连接超时为 `CONNECTION_TIMEOUT`、不可达为 `TRANSPORT_UNAVAILABLE`。传输失败保持原 kind，不改写成 `SCHEDULER_UNAVAILABLE`。只支持一次响应，不提供密码管理或多轮交互。

真实 Linux SSH/HPC、OTP 和规模性能验收独立于本地替身测试；本次仍保留待验收。

## 机器的开与关（Lifecycle）

Transport（文件与命令）、Scheduler（作业）、Lifecycle（开机与关机）是三个正交的概念，任何一个都不知道另外两个。有 `lifecycle` 的 Cluster，机器地址在打开后才知道，molq 用同一个 SSH Transport 访问它；ssh 到不了时可以另写一个 `transport` 程序，它得到 lifecycle 报告的 `connection` 原文。`lifecycle` 需要 `capacity`，因此只用于 Shell。

`lifecycle.command` 是使用者提供的程序，molq 以 `open|status|close` 作参数运行它，stdin 为 `{id, capacity?, image?, config}`，stdout 为一个 `LifecycleReply`；每次调用限时 90 秒，可以重复。程序只回答“怎么开、怎么关、现在怎样”（`opening`、`open` 加 `Connection`、`closed`）；**何时**开关、作业、额度、传输都由 molq 决定，Runtime 不含任何平台代码。无法得到回答不等于已关闭。程序报告 `open` 后，molq 先登录并检查作业需要的程序：缺少程序，或十分钟内连不上，等待的作业失败并说明原因。

机器状态只存在表 `machines`：`closed → opening → open → closing`。排队、开机、关机在同一个事务里决定。打开的机器以整个 `capacity` 计入额度，它的作业不再另计；空闲 `idle_seconds`（默认 1800）后关闭，别的 Cluster 等它的额度时立即关闭。作业在机器打开前为 `queued`，`native_id` 始终为 `molq-<run_id>`；机器自行消失时，运行中的作业以 `node_failure` 结束，等待的作业打开新机器。最终状态留在队列条目里，机器关闭后仍可查询。`clusters.close` 立即关闭空闲机器，有未结束的作业时拒绝；`force: true` 无论有无作业、机器是否回答都关闭，其上运行的作业以 `node_failure` 结束，等待的作业保留并打开新机器。没有对应的 open。机器未关闭时不能修改或删除该 Cluster。开关机只由常驻的 `molq serve` 进行。

`execution.container {image, mounts}` 让一个作业自带镜像，只有带 `lifecycle` 的 Cluster 接受。它得到一台只属于自己的机器，`id` 就是作业的 `molq-<run_id>`，大小为作业要的资源（未写则为整个 `capacity`）。`image` 原样交给 lifecycle 程序；`mounts` 由 molq 在机器打开时从 serve 主机复制过去，可重复执行。作业结束后，运行目录复制回 serve 主机的同一路径，复制完成前作业仍为 `running`，然后立即关机。镜像打不开只影响这一个作业。机器不再回答时，取消作业即结束它并关闭机器，结果丢失。

## 站点自己的程序

`transport`、`scheduler`、`lifecycle`、`image` 都可以是 `{command, config}`。molq 不经 shell 启动 `command`，原样传递 `config`。

- transport：`<command> <settings JSON> target <words...>`，语义与 `ssh` 相同，255 表示未连上；rsync 用它作 `--rsh`。
- scheduler：`<command> validate|submit|recover|query|cancel`，按行交换 JSON（`SchedulerMessage`）；程序可在途中请求在目标上执行命令，由该 Cluster 的 Transport 执行。脚本由 molq 写好。提交途中断掉，或命令结果不明，一律为 `OUTCOME_UNKNOWN`，之后只用 `recover` 查找，不重复提交。`recover` 只在批系统明确没有该作业时返回空，否则报错。`failure_reason` 与 JobSnapshot 用同一个枚举 `FailureReason`。它的作业只以 molq 的 ID 出现，因此列表只含 molq 提交的作业；不支持 array 与 requeue。
- lifecycle：见上。stdout 只能有一个回答，多余或残缺的输出视为没有回答，稍后重试；程序报告的错误保留其 outcome。
- image：`<command> plan|build|resolve`，由 `molq image` 在使用者的电脑上运行，不经过 serve，不限时；回答为 `ImageReply`，镜像必须带 digest。

替换 `command` 不改变目的地；transport 或 scheduler 的 `config` 改变则需要新的 Cluster。
