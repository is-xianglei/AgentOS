# AgentOS 沙箱设计（CubeSandbox）

> 状态：S1～S3 与 S4 的释放、孤儿对账已实现（2026-11-27），第 16 节按推荐项落地；S0 实测、归档层、管理 API 未做。
> 实现与本文不同的地方、已知限制见第 18 节。
> 本文保留沙箱功能的设计与实施记录。当前数据库会话生命周期和执行提交边界以
> [agent-architecture.md](agent-architecture.md) 第 2 节为准；本文早期的网关与事务脚本描述已不代表当前实现。
> 参照：
> - HugAgentOS `src/backend/core/sandbox/`：OpenSandbox provider 的分层，第 2 节逐层对照。
> - CubeSandbox Python SDK `cubesandbox` 0.8.0：`sdk/python/README.zh.md` 与 `sdk/python/cubesandbox/*.py` 源码；
>   `examples/code-sandbox-quickstart/README_zh.md`。
>
> 文中关于 Cube 行为的结论来自 SDK 源码和官方文档，还没在集群上实测。依赖这些结论的设计点标了「待实测 Vn」，
> 第 12 节列出验证方法。S0 实测的结论回写本文之后再进入实现。

## 术语

| 术语 | 含义 |
|---|---|
| 沙箱 | 执行模型生成的命令和脚本的隔离环境。本文指一台 Cube MicroVM |
| 会话沙箱 | 绑定到一个会话的沙箱。一个会话同一时刻最多一台，主 Agent、子代理、队友、Workflow 成员共用 |
| 驱动（driver） | 端口 `SandboxDriver` 的一个实现。`cube` 驱动调 CubeSandbox，`host` 驱动在本机执行（只用于开发，见 D1） |
| 模板 | Cube 创建沙箱所用的镜像快照。AgentOS 自建一个模板，内含命令助手和两个非 root 用户（6.3 节） |
| 命令 | 一次 Bash 或 SkillRun 在沙箱里启动的进程组。有自己的 ID、日志和终态，记在 `sandbox_commands` 表 |
| 命令助手 | 模板里的程序 `agentos-cmd`：分离启动命令、落日志与退出码、按游标返回增量输出、按 ID 停止（6.2 节） |
| 暂停 / 恢复 | Cube 的 `pause` / `connect`：保留内存与文件系统、释放计算资源；恢复后进程接着运行 |
| 归档 | AgentOS 对长期空闲的沙箱做文件系统快照（fs-only）后销毁 VM，下次使用时从快照重建（10.4 节） |

## 0. 结论速览

- 每个会话一台 Cube MicroVM，会话 ID 是隔离键。Bash、文件工具、SkillRun 都在这台 VM 里执行，
  同一会话的所有执行者看到同一个 `/workspace`。
- 沿用 HugAgentOS 的分层思路（工具 → 命令账本 → 会话路由 → 进程管理 → provider），按 AgentOS 的六边形分层落位：
  - 领域层 `harness/domain/sandbox.py`：沙箱规格、命令规格、出口策略、错误类型，都是纯值和纯函数。
  - 应用层：`harness/app/sandbox_port.py` 定义被驱动端口 `SandboxDriver`，用语言中立的词汇描述建、恢复、暂停、销毁、
    快照、命令、文件和出口策略。`harness/app/sandbox.py` 负责编排，包括 `SandboxSessions`（会话到沙箱的绑定）、
    `SessionCommands`（启动、等待、增量输出、停止）和交给工具的门面 `SessionSandbox`。
  - 适配层：`harness/adapters/sandbox/cube/` 是全仓唯一导入 `cubesandbox` SDK 的地方。
    命令助手及其编解码放在 `helper/`，cube 与 host 两个驱动共用。
  - 业务域 `sandbox/` 在 `sandboxes` 和 `sandbox_commands` 两张表中维护会话绑定、配额、命令账本与完成通知。
  - 编排层 `runtime/command_watch.py` 的 `SandboxMaintenance` 消费 JetStream 看护与回收消息，
    按命令 ID 认领并跟踪驱动状态，写入终态后将完成通知交给 lead 或队友。
  - 组装根按 `AGENTOS_SANDBOX_DRIVER` 实例化驱动，`Harness` 新增 `sandbox_driver` 字段。
- HugAgentOS 为 OpenSandbox 自建的几套重机制，在 Cube 上改用原生能力，AgentOS 不再自建：
  - 预热池（`pool.py`、`user_pool.py`）不需要：Cube 从模板快照启动 VM 在 50ms 内（quickstart 第 1 节，待实测 V11）。
  - 快照雪藏与恢复（`snapshots.py` 和三张快照表、擦洗容器后入池）不需要：创建时设
    `lifecycle={"on_timeout": "pause", "auto_resume": True}`，由平台在空闲时暂停、下次请求自动恢复，内存和文件都在。
  - 控制器补丁、`docker.sock`、FUSE 挂载 helper 不需要：Cube 是远端集群，后端只经 HTTP 访问。
- HugAgentOS 放在 Redis 里的会话绑定与容量名额，改由 PostgreSQL 事务脚本承担：
  - 绑定分三段：认领创建，事务外建 VM，再按令牌条件写。
  - 配额在认领脚本里按行数核对。
- 命令状态以沙箱里的记录为准。命令助手按命令 ID 建状态目录，`mkdir` 是原子操作，因此天然幂等；日志与退出码都落盘。
  登记命令时生成 UUIDv7。唯一约束保证同一次工具调用重放时，按账本键找到同一个命令 ID。
  - 后端重启、换进程接手时，都能按 ID 找回命令，不依赖内存里的句柄。
  - Bash、SkillRun 的重放策略可以从 never 改为 reconcile：按 ID 查一次沙箱，就能判断这次调用是否已经执行。
- Bash 先在等待窗口内同步等结果，超时转后台。后台命令完成后作为 lead 的第三种输入：
  与 `session_inputs`、`team_messages` 走同一个认领函数，受同一组自动回合上限约束，用来唤醒或注入下一轮。
- 档位落成 VM 内的用户身份：`ShellAccess.FULL` 以 `agent`（uid 1000）运行，`READ_ONLY` / `TMP_WRITABLE` 以 `agent-ro`
  （uid 1001）运行，`/workspace` 归 `agent` 所有。现有的命令静态校验（`shell_policy.py`）保留为第一道关，
  文件权限是第二道关。
- 出口网络默认拒绝内网段，公网 URL 必须带令牌才能访问；凭据走 Cube 的 L7 注入规则，不进 VM（11.3 节，扩展点）。

## 1. 现状与目标

### 1.1 现状

| 能力 | 现在怎么做 | 问题 |
|---|---|---|
| Bash | `harness/adapters/tools/builtin/bash.py` 经 `core/executor.py` 的 `SubprocessExecutor`，在后端所在机器上 `bash -c` | 用户命令与后端同机、同 OS 用户；不同会话、不同工作区互相可见；能读到后端代码与 `.env` |
| SkillRun | `skill/actions.py:385` 把 bundle 物化到后端临时目录，用同一个执行器运行 | 同上 |
| Read / Write / Edit / Glob / Grep | 直接读写后端进程的工作目录（`Path.cwd()`） | 同上；且与 Bash 共享的是后端的文件系统 |
| 只读档位 | `shell_policy.py` 静态校验命令文本 | 模块文档自己写明「不是 OS 级沙箱」，测试运行器在进程内仍能写项目目录 |
| 长命令 | `BashInput.timeout` 默认 30 秒，没有后台 | 构建、装依赖、跑测试常超过这个时间 |
| 崩溃恢复 | Bash、SkillRun 的 replay 为 never | 执行中崩溃一律需要人工处理 |

`core/executor.py:111` 的注释已经预留「将来接入容器 / nsjail 时新增 SandboxExecutor」。本文按端口加适配器的方式落实这件事。

### 1.2 目标

1. 用户代码不在后端所在机器上执行。每个会话一台 MicroVM，有独立的内核、文件系统和网络。
2. 一个会话一份工作区。Bash、文件工具、SkillRun、子代理、队友、Workflow 成员看到同一个 `/workspace`。
3. 长命令可用。超过等待窗口转后台，完成后通知；后端重启、换进程都不丢命令。
4. Bash、SkillRun 可对账重放（reconcile）；文件工具保持 safe / reconcile。
5. 沙箱技术可替换。端口里不出现 Cube 的词汇，换技术只换适配器。
6. 空闲会话不占算力，用户回来时文件和运行中的进程都在。
7. 不静默降级。驱动没配置、模板不存在、集群不可达、能力不支持，一律报具体的中文错误。

### 1.3 非目标

- 桌面本机模式与 OS 级沙箱，即 HugAgentOS 的 `oslayer`（Seatbelt、bubblewrap、Windows 低完整性令牌）。AgentOS 只有服务端形态。
- 交互式终端（PTY、向 stdin 追加输入）。Cube SDK 有 PTY 接口（`cubesandbox/_pty.py`），本期不用。
- 对外暴露沙箱端口（例如预览站点）。创建时一律 `allow_public_traffic=False`。
- 用户级网盘挂载（HugAgentOS 的 myspace）。AgentOS 目前没有文件空间域；Cube Volume 是现成的扩展点，见 11.4 节。
- 在沙箱内回调 AgentOS API。

## 2. 对照 HugAgentOS 的分层

HugAgentOS 的沙箱分八层：工具、权限、命令账本、协议与路由、进程管理、provider、OS 隔离、容器与控制器。逐层落到 AgentOS：

| HugAgentOS 层 | 主要文件 | AgentOS 落位 | 变化 |
|---|---|---|---|
| ① 工具 | `core/llm/tools/sandbox_tool.py` | `harness/adapters/tools/builtin/` 的 Bash 等 | 工具只认 `ctx.sandbox` 门面，不导入运行时与驱动 |
| ② 权限 | `core/sandbox/permissions/`、`core/llm/tool_permissions/` | 审核链（`ToolCallReviewer`）、`shell_policy.py`、VM 内用户身份 | 不需要「执行票据」：审核结论由工具执行器在调用前给出，Bash 也不再自己构造 OS 级启动方式 |
| ③ 命令账本 | `core/sandbox/commands/` | `sandbox/` 的 `sandbox_commands` 与脚本、`runtime/command_watch.py` | 按工具账本键复用命令 ID，完成通知并入输入队列（第 9 节） |
| ④ 协议与路由 | `protocol.py`、`factory.py`、`sessions/router.py` | `harness/app/sandbox_port.py`、组装根 | 不按会话 ID 前缀路由；评测这类专用沙箱以后作为另一个驱动实例接入 |
| ⑤ 进程管理 | `core/sandbox/processes/` | `harness/app/sandbox.py` 的 `SessionCommands`、命令助手 | 进程注册表不在后端内存里，在 VM 里（命令助手的状态目录） |
| ⑥ provider | `providers/opensandbox/`（约 5000 行） | `harness/adapters/sandbox/cube/` | 池、快照雪藏、准入名额、跨 worker 认领都去掉，或改由 PG 承担（见下表） |
| ⑦ OS 隔离 | `core/sandbox/oslayer/` | 无 | 非目标 |
| ⑧ 容器与控制器 | `docker/opensandbox-server/`、`docker/sandbox/` | Cube 集群、AgentOS 自建模板 | 不挂 `docker.sock`，不打控制器补丁 |

provider 层的机制逐项对照：

| HugAgentOS 机制 | 当初为什么需要 | AgentOS + Cube |
|---|---|---|
| 预热池、用户空闲池（`pool.py`、`user_pool.py`） | Docker 容器冷启动慢 | 不要。Cube 从模板快照启动 VM（V11） |
| 快照雪藏与恢复（`snapshots.py`、`snapshot_store.py` 与三张快照表） | 空闲容器占资源，`docker commit` 异步且慢 | 由 Cube 的 `lifecycle` 空闲自动暂停、请求自动恢复。只为「长期不用」另做一层归档（10.4 节） |
| 擦洗容器再入池（`lifecycle.py:28-87`） | 复用容器前要清掉上一个会话的痕迹 | 不复用 VM，也就不需要擦洗 |
| 容量名额账本（`admission.py`、`ledger.py`，存 Redis） | 多 worker 共用一台 Docker 主机 | 集群容量归 Cube 管；AgentOS 只管工作区配额，在认领创建的事务脚本里核对 |
| 会话绑定与认领心跳（`sessions/registry.py`，存 Redis） | 多 worker 可能同时为一个会话建容器 | `sandboxes` 表的部分唯一索引，加创建令牌与期限（7.2 节） |
| 重启接管（`adoption.py`、`tracking.py`） | 绑定与句柄都在 worker 内存里 | 绑定在 PG；句柄随用随连（`Sandbox.connect`）；孤儿 VM 按标签对账（10.5 节） |
| execd 直连与代理切换（`transport.py`） | 控制器代理慢 | SDK 自带 `proxy_node_ip`，用 `IPOverrideTransport` 绕过 DNS |
| `sandbox-init.c`（PID 1、回收孤儿进程） | 容器没有 init | 命令助手为每个命令起一个监护进程，按进程组回收（6.2 节）；VM 的 PID 1 是 cube-agent（V4） |
| 凭据经环境变量注入（`credential_dispatch.py`） | CLI 需要密钥 | 默认不进 VM；需要时用 Cube L7 出口规则在出站请求上注入（11.3 节） |

## 3. 架构总图

### 3.1 分层与依赖

```mermaid
flowchart TB
    subgraph IN["驱动侧"]
        direction LR
        API["session/api.py<br/>sandbox/api.py"]
        LIFE["main.py lifespan"]
    end

    subgraph RT["runtime/ 编排层"]
        direction LR
        LOOP["run_react_loop<br/>lead · 子代理 · 队友 · Workflow"]
        CALLS["RunCalls<br/>意图 → 执行 → 结果"]
        WATCH["SandboxMaintenance"]
    end

    subgraph TOOLS["harness/adapters/tools/builtin"]
        direction LR
        BASH["Bash · BashOutput<br/>BashStop · BashList"]
        FILES["Read · Write · Edit<br/>Glob · Grep"]
        SKILL["SkillRun"]
    end

    subgraph APP["harness/app 应用层"]
        FACADE["SessionSandbox<br/>（ctx.sandbox）"]
        SESS["SandboxSessions"]
        CMDS["SessionCommands"]
        DRIVER{{"SandboxDriver 端口"}}
    end

    subgraph DOM["harness/domain"]
        VAL["sandbox.py<br/>规格 · 命令 · 出口策略 · 错误"]
    end

    subgraph ADP["harness/adapters/sandbox"]
        CUBE["cube/<br/>唯一导入 cubesandbox"]
        HOST["host/<br/>开发用"]
        HELPER["helper/<br/>agentos-cmd 与编解码"]
    end

    subgraph FEAT["sandbox/ 业务域"]
        SVC["SandboxService<br/>事务脚本"]
    end

    BOOT["harness/bootstrap.py"]
    DB[("PostgreSQL")]
    CLUSTER["CubeSandbox 集群"]

    LOOP --> CALLS --> TOOLS
    TOOLS --> FACADE
    FACADE --> SESS
    FACADE --> CMDS
    SESS --> DRIVER
    CMDS --> DRIVER
    WATCH --> SVC
    WATCH --> DRIVER
    LIFE --> WATCH
    API --> SVC
    SESS --> SVC
    CMDS --> SVC
    SVC --> DB
    DRIVER -.->|实现| CUBE
    DRIVER -.->|实现| HOST
    CUBE --> HELPER
    HOST --> HELPER
    CUBE --> CLUSTER
    APP --> DOM
    BOOT -.->|注入| DRIVER
```

依赖只指向里圈：工具 → 应用层 → 领域层；适配层实现应用层的端口，只有组装根实例化它。

### 3.2 部署拓扑

```mermaid
flowchart LR
    subgraph AOS["AgentOS 后端（每个进程）"]
        RUN["运行时 + 工具"]
        W["SandboxMaintenance"]
        DRV["CubeSandboxDriver<br/>专用线程池"]
    end
    PG[("PostgreSQL")]

    subgraph CUBE["CubeSandbox 集群"]
        CAPI["CubeAPI :3000<br/>控制面"]
        CM["CubeMaster → Cubelet"]
        CPX["CubeProxy<br/>数据面"]
        subgraph VM["KVM MicroVM（一个会话一台）"]
            ENVD["envd"]
            HELP["agentos-cmd（root）"]
            PROC["命令进程组<br/>agent / agent-ro"]
            FS["/workspace<br/>/var/lib/agentos/cmd<br/>/opt/agentos/skills"]
        end
        EG["出口策略<br/>allow_out · deny_out · L7 规则"]
    end
    NET(("外网"))

    RUN --> DRV
    W --> DRV
    RUN --> PG
    W --> PG
    RUN -->|业务提交后| JS[("NATS JetStream")]
    JS -->|sandbox.watch · sandbox.release| W
    W -->|补发与对账| JS
    DRV -->|建 · 恢复 · 暂停 · 快照 · 销毁| CAPI --> CM --> VM
    DRV -->|commands.run · files| CPX --> ENVD
    ENVD --> HELP --> PROC --> FS
    PROC --> EG --> NET
```

- 控制面走 CubeAPI，数据面走 CubeProxy。后端不在集群节点上时，用 `proxy_node_ip` 直连 CubeProxy，不依赖 `*.cube.app` 的 DNS 解析。
- VM 里只有 envd、命令助手、命令进程和文件；AgentOS 的代码、配置和密钥都不进 VM。

### 3.3 角色

| 角色 | 位置 | 内容 |
|---|---|---|
| 领域层 | `harness/domain/sandbox.py`（新） | `SandboxSpec`、`EgressPolicy`、`CommandSpec`、`CommandProgress`、`SandboxUser`、`DriverCapabilities`，路径规范化，给模型的输出渲染，错误类型 |
| 应用层：被驱动端口 | `harness/app/sandbox_port.py`（新） | `SandboxDriver` |
| 应用层：编排 | `harness/app/sandbox.py`（新） | `SandboxSessions`、`SessionCommands`、`SessionSandbox` |
| 应用层：驱动端口 | `harness/app/sandbox_admin.py`（新，S4） | `SandboxAdminService`：管理视图、重置、停止命令 |
| 适配层 | `harness/adapters/sandbox/`（新） | `cube/`（唯一导入 SDK）、`host/`（开发用）、`helper/`（命令助手本体与编解码） |
| 业务域 | `sandbox/`（新 feature 包） | ORM、Repository、`SandboxService` 与脚本、HTTP 路由；不做网络 I/O |
| 编排层 | `runtime/command_watch.py`（新）、`runtime/operations/`（改） | 后台命令看护；轮次边界认领完成通知 |
| 工具 | `harness/adapters/tools/builtin/`（改） | Bash 改写、新增 BashOutput / BashStop / BashList、文件工具与 SkillRun 改经 `ctx.sandbox` |
| 组装根 | `harness/bootstrap.py`（改） | `Harness.sandbox_driver`、`sandbox_driver()` 进程单例、看护进程的装配 |
| 模板 | `deploy/cube-template/`（新） | Dockerfile：基于官方 `sandbox-code` 镜像，加用户、目录与命令助手 |

### 3.4 依赖规则

新增的静态检查见 14.1 节。

- `cubesandbox` 只能在 `harness/adapters/sandbox/cube/` 导入，规则与 anthropic / openai / mcp 相同，函数体与 `TYPE_CHECKING` 内的导入也算。
- runtime/、harness/app、harness/domain 不得导入 `harness.adapters.sandbox`。
- `sandbox/` 是普通 feature 包：除 api.py 外属数据层，受 R1～R8 约束；不导入 SDK，也不导入 `harness.adapters`。
  需要驱动的用例（管理员重置、停止命令）由应用层的 `SandboxAdminService` 编排。
- 工具不导入 runtime，也不导入驱动，只经 `ctx.sandbox`。
- 删除 `core/executor.py` 之后，工具模块里不得再出现 `subprocess` 与 `asyncio.create_subprocess_*`；
  只有 host 驱动可以在本机起进程。

### 3.5 一次 Bash 调用

```mermaid
sequenceDiagram
    autonumber
    participant L as ReAct 循环
    participant C as RunCalls（工具账本）
    participant B as Bash
    participant S as SessionSandbox
    participant DB as PostgreSQL（经网关）
    participant D as CubeSandboxDriver
    participant V as VM：agentos-cmd

    L->>C: tool_use(Bash)
    C->>DB: 意图（running，replay=reconcile，带围栏）
    C->>B: run(args, ctx)
    B->>B: shell_policy 静态校验
    B->>S: run_command(script, timeout, background)
    S->>DB: 读绑定
    alt 没有沙箱
        S->>DB: claim_sandbox_creation（令牌、期限、配额）
        S->>D: create(spec)
        D-->>S: SandboxRef
        S->>DB: bind_created_sandbox（按令牌条件写）
    else 已有沙箱
        S->>D: resume(ref)（暂停中则恢复）
    end
    S->>DB: open_command（按账本键取回或登记命令，带围栏）
    S->>D: start_command(id)
    D->>V: start（mkdir 占位，分离启动）
    loop 等待窗口内
        S->>D: poll_command(id, 游标)
        D->>V: poll
    end
    alt 窗口内结束
        S->>DB: finish_command
        S-->>B: 退出码与输出
    else 超过窗口
        S->>DB: detach_command（转后台）
        S-->>B: 已转后台与命令 ID
    end
    B-->>C: ToolOutput
    C->>DB: 结果（账本终态与结果消息）
```

## 4. 领域层：`harness/domain/sandbox.py`

全部是 frozen dataclass 与纯函数，不读进程状态。

```python
class SandboxUser(StrEnum):
    AGENT = "agent"        # uid 1000，/workspace 的属主
    AGENT_RO = "agent-ro"  # uid 1001，只读档位


def user_for(access: ShellAccess) -> SandboxUser: ...


@dataclass(frozen=True)
class EgressPolicy:
    allow_internet: bool
    allow_out: tuple[str, ...] = ()   # CIDR 或主机名
    deny_out: tuple[str, ...] = ()
    rules: tuple[EgressRule, ...] = ()  # L7 规则（S5），值里只放凭据引用，不放明文


@dataclass(frozen=True)
class SandboxSpec:
    template_ref: str
    idle_pause_seconds: int
    egress: EgressPolicy
    labels: Mapping[str, str]          # 写进沙箱 metadata，供对账识别归属

    def fingerprint(self) -> str: ...  # 模板与出口策略的 sha256，存 sandboxes.spec_hash


@dataclass(frozen=True)
class SandboxRef:
    driver: str
    external_id: str


@dataclass(frozen=True)
class DriverCapabilities:
    pause: bool
    fs_snapshot: bool
    egress_update: bool
    egress_rules: bool
    inventory: bool
    user_switch: bool                   # 能否以不同 uid 运行命令


@dataclass(frozen=True)
class CommandSpec:
    command_id: UUID
    script: str
    cwd: str
    run_as: SandboxUser
    timeout_seconds: int
    stdin: bytes | None = None
    env: Mapping[str, str] = field(default_factory=dict)


class CommandState(StrEnum):
    LAUNCHING = "launching"
    RUNNING = "running"
    EXITED = "exited"
    KILLED = "killed"
    TIMED_OUT = "timed_out"
    LOST = "lost"


@dataclass(frozen=True)
class OutputCursor:
    stdout: int
    stderr: int


@dataclass(frozen=True)
class CommandProgress:
    command_id: UUID
    state: CommandState
    exit_code: int | None
    stdout: str
    stderr: str
    cursor: OutputCursor               # 本次增量之后的游标
    omitted_bytes: int                 # 超出单次上限、没返回的字节数
    stop_reason: str | None = None     # output_limit / timeout / requested

```

错误类型继承一个 `SandboxError(Exception)`，消息用中文：

| 错误 | 含义 | 上层怎么处理 |
|---|---|---|
| `SandboxUnavailable` | 集群暂时不可达、超时、5xx | 工具返回错误文本，回合继续；HTTP 入口返回 503 |
| `SandboxGone` | 驱动确认 VM 已不存在 | 绑定标 lost，下次使用重建，并告诉模型工作区已重置 |
| `SandboxCapacityExceeded` | 工作区配额或集群容量已满 | 工具返回错误文本，提示稍后重试或关闭会话 |
| `SandboxUnsupported` | 用到了驱动没有声明的能力 | 原样报错，不换做法 |
| `SandboxMisconfigured` | 模板不存在、鉴权失败 | 启动自检就报；运行期出现说明配置被外部改了 |
| `SandboxFileTooLarge` | 读取的文件超过上限 | 工具返回错误文本，提示分段读取 |
| `CommandNotFound` | 命令 ID 不存在或不属于本会话 | 两种情况报同一条错误 |

不继承 `AgentException`：沙箱不可用属于基础设施故障，与 `DatabaseTimeoutError` 同类，不应被 `except AgentException` 当成业务结论吞掉。

## 5. 应用层

### 5.1 被驱动端口：`SandboxDriver`（`harness/app/sandbox_port.py`）

```python
class SandboxDriver(Protocol):
    name: str
    capabilities: DriverCapabilities

    # 生命周期
    async def create(self, spec: SandboxSpec, *, from_snapshot: str | None = None) -> SandboxRef: ...
    async def resume(self, ref: SandboxRef) -> None: ...          # 暂停中的恢复；不存在抛 SandboxGone
    async def destroy(self, ref: SandboxRef) -> None: ...         # 不存在视为成功
    async def snapshot_fs(self, ref: SandboxRef) -> str: ...      # 返回快照 ID
    async def delete_snapshot(self, snapshot_id: str) -> None: ...  # 不存在视为成功
    async def update_egress(self, ref: SandboxRef, egress: EgressPolicy) -> None: ...
    async def inventory(self, labels: Mapping[str, str]) -> list[SandboxInventoryItem]: ...

    # 命令（状态在 VM 内，按 command_id 幂等）
    async def start_command(self, ref: SandboxRef, spec: CommandSpec) -> CommandProgress: ...
    async def poll_command(
        self, ref: SandboxRef, command_id: UUID, cursor: OutputCursor, *, max_bytes: int
    ) -> CommandProgress: ...
    async def stop_command(self, ref: SandboxRef, command_id: UUID) -> None: ...
    async def inspect_command(self, ref: SandboxRef, command_id: UUID) -> CommandProgress | None: ...

    # 短调用与文件（不进命令账本）
    async def exec(self, ref: SandboxRef, argv: Sequence[str], *, run_as: SandboxUser,
                   cwd: str, deadline_seconds: int) -> ExecResult: ...
    async def write_files(self, ref: SandboxRef, files: Sequence[FileWrite], *,
                          owner: SandboxUser | None) -> None: ...
    def read_file(self, ref: SandboxRef, path: str, *, max_bytes: int) -> AsyncIterator[bytes]: ...
```

契约：

- **每个方法都有上界。** 驱动给每次远端调用设时限，超时抛 `SandboxUnavailable`；调用方被取消时，驱动不保证远端已停止。
- **幂等：** `start_command` 对同一个 `command_id` 幂等，状态目录已存在就返回现状、不再启动；`destroy`、`delete_snapshot` 遇到不存在视为成功。
- **只读：** `poll_command`、`inspect_command` 只读外部状态，没有副作用。
- **能力声明：** 驱动在 `capabilities` 里声明自己支持什么。编排层用到驱动没有的能力时直接抛 `SandboxUnsupported`，不改用别的做法
  （同 HugAgentOS oslayer 的 `unenforceable_reason`）。例如归档要 `fs_snapshot`，`READ_ONLY` 档位要 `user_switch`（D1）。
- **驱动不认识会话。** 它不读写数据库，会话、绑定和配额都是编排层的事。

端口粒度选在「命令」而不是「进程启动」：Cube 驱动用命令助手实现后台命令；将来换成有原生后台接口的技术
（例如 E2B 的 `commands.run(background=True)`），可以直接用原生接口实现同一组方法。

### 5.2 `SandboxSessions`：会话到沙箱

`acquire(session_id, workspace_id, user_id) -> BoundSandbox`，`BoundSandbox` 带 `row_id`、`ref`，以及可选的 `reset_notice`
（工作区被重置时给模型的一句话）。

```text
1. 读脚本 read_session_sandbox(session_id) 取现状
2. 按状态处理：
   active          本进程缓存的句柄仍有效 → 直接用
                   否则 driver.resume(ref)；Cube 的 connect 会恢复暂停中的沙箱并重置空闲计时
                   resume 抛 SandboxGone → 条件写 mark_sandbox_lost(row_id, external_id) → 回到 1
                                           （这次会走「没有」分支，并带上 reset_notice）
   creating 未到期 别的执行在建 → 按退避重读，最长等到期限
   archived        写脚本 claim_sandbox_creation 认领恢复（令牌写入同一行）
                   → 事务外 driver.create(spec, from_snapshot=snapshot_ref)
   没有 / 已过期   写脚本 claim_sandbox_creation 认领新建（插入 creating 行或接管过期行，核对配额）
                   → 事务外 driver.create(spec)
3. 建成后条件写 bind_created_sandbox(row_id, token, ref)：
   按令牌 CAS 成功 → active
   CAS 失败（令牌已被接管）→ 事务外 driver.destroy(刚建的 ref) → 回到 1
4. 建成但 bind 之前进程崩溃：VM 带着 creation-token 标签成了孤儿，由 10.5 节的对账销毁
```

- 绑定与认领由运行时操作在自己的 `AsyncSession` 中调用 `SandboxService`：会话沙箱是会话级资源，子代理、队友都会触发，不专属某个运行。
  命令写入沿用执行租约围栏（5.3 节），所以失租运行不会启动命令。
- **句柄缓存：** 以 `external_id` 为键，只存在于本进程，有效期短于空闲暂停阈值。丢了无害，下次 `resume` 即可。
- **规格漂移：** 现行 `spec.fingerprint()` 与行上的 `spec_hash` 不一致时，分两种情况：
  - 只有出口策略变了，且驱动支持 `egress_update`：调用 `update_egress`，再写回新的 hash（V6）。
  - 模板变了：继续用旧 VM，直到重置、释放或归档后恢复。不在用户使用中途换机器（10.6 节）。
- **最近使用时间：** 每次使用都记 `last_used_at`，供归档判断；本进程对同一沙箱每分钟最多写一次。

### 5.3 `SessionCommands`：命令

一次 Bash 调用：

```text
1. 写（本执行的网关，带围栏）open_command：
   锁定会话的 sandboxes 行，已有同一账本键的命令则返回原行。新命令需要先核对配额。
   新命令以 UUIDv7 为主键写入 sandbox_commands，初始状态为 launching。
2. 事务外 driver.start_command(ref, spec)        VM 内 mkdir 占位，分离启动
3. 写 record_command_started：launching → running（CAS）
4. 在等待窗口内轮询 driver.poll_command，间隔从 200ms 退避到 2s
5a. 窗口内结束 → 写 finish_command（终态、退出码、输出尾部）→ 把输出交给工具
5b. 窗口到期   → 写 detach_command（background = true）→ 返回「已转后台」和命令 ID，之后由看护进程接手
```

- 先写命令行再启动：VM 里出现的每个命令都能在表里找到，表里 launching 的行在 VM 里不一定存在（启动前崩溃）。
  看护进程按 `inspect_command` 区分这两种情况，见 9.1 节。
- 接收方 `recipient` 在第 1 步就按发起方定下来（9.2 节）。前台命令因为崩溃变成孤儿时，看护进程照样知道该通知谁。
- 给模型的输出只保留尾部，上限是 `AGENTOS_SANDBOX_OUTPUT_LIMIT_CHARS`，省略的部分写明字节数。
  完整日志在 VM 的 `/var/lib/agentos/cmd/<id>/stdout|stderr`，模型可以用 Read 分段读取。

### 5.4 `SessionSandbox`：工具看到的门面

`ToolContext` 新增 `sandbox: SessionSandbox | None`，由运行时经工具网关注入，做法与 `subagents`、`read` 相同。
缺失时工具报错，不回落到本机执行。

```python
class SessionSandbox(Protocol):
    async def run_command(self, script: str, *, cwd: str | None, timeout_seconds: int | None,
                          background: bool) -> CommandView: ...
    async def command_output(self, command_id: UUID, *, offset: OutputCursor | None,
                             wait_seconds: int) -> CommandView: ...
    async def stop_command(self, command_id: UUID) -> CommandView: ...
    async def list_commands(self) -> list[CommandView]: ...
    async def inspect_call(self) -> CommandView | None: ...   # 对账用，只读
    async def read_file(self, path: str, *, max_bytes: int) -> bytes: ...
    async def write_file(self, path: str, data: bytes) -> None: ...
    async def glob(self, pattern: str, base: str | None) -> list[str]: ...
    async def grep(self, pattern: str, path: str | None, **options: Any) -> str: ...
    async def ensure_skill(self, bundle: SkillBundleView) -> str: ...            # 返回 VM 内技能目录
```

- **按执行构造。** 门面绑定 session_id、workspace_id、user_id、本执行的网关与围栏、调用方（caller_key）。
  运行身份由 `ShellAccess` 换算成 `SandboxUser`，可写临时目录也随档位定下来（8.5 节）。
- **惰性建沙箱。** 第一次真正要用沙箱时才 `acquire`，从不调用沙箱工具的会话不会有 VM。
- **子代理共用父会话的沙箱，但身份按自己的档位。** Explore 子代理以 `agent-ro` 运行，同一台 VM 里的主 Agent 以 `agent` 运行。

### 5.5 驱动端口：`SandboxAdminService`（S4）

给 `sandbox/api.py` 用。功能包括：列出工作区的沙箱（库里的行加上 `driver.inventory` 的现场状态）、重置会话沙箱、停止命令、查看命令列表。
做法同 `McpAdminService`：经请求网关执行脚本，在事务之外调用驱动。

## 6. 适配层：`harness/adapters/sandbox/`

```text
harness/adapters/sandbox/
├── helper/
│   ├── agentos_cmd.py   命令助手本体：标准库 Python 单文件，构建模板时复制成 /usr/local/bin/agentos-cmd
│   └── codec.py         助手的 argv 组装与 JSON 结果解析，cube 与 host 驱动共用
├── cube/
│   ├── driver.py        CubeSandboxDriver
│   ├── config.py        由 Settings 构造 cubesandbox.Config
│   └── errors.py        SDK 异常 → 领域错误
└── host/
    └── driver.py        HostSandboxDriver（开发用，D1）
```

### 6.1 cube 驱动

SDK 的事实（源码核对）与对应处理：

| SDK 事实 | 处理 |
|---|---|
| 全同步：控制面用 `requests.Session`，数据面用 `httpx.Client`，没有 asyncio 接口（`sandbox.py` 的 `_build_session` / `_build_data_client`） | 全部经专用线程池（`run_in_executor`）执行，池大小 `AGENTOS_SANDBOX_IO_THREADS`，不占默认线程池 |
| `Config` 的各字段默认从 `CUBE_*` 环境变量读取（`_config.py:14-38`） | 一律显式传 `Config(...)`，值来自 `AGENTOS_CUBE_*`，不让 SDK 读进程环境 |
| `request_timeout` 默认 30s；pause、resume、connect、快照这类长路由下限 160s / 280s（`_config.py:40-46`） | 显式设置；长路由只出现在恢复与归档路径 |
| 数据面客户端没有读超时（`_commands.py` 注释） | 每次 `commands.run` 都传 `timeout`；命令助手使用 `AGENTOS_CUBE_HELPER_TIMEOUT_SECONDS`，重试时重新计时 |
| `commands.run` 省略 `user` 时以 root 身份请求 | 助手以 root 调用，由它把命令切到 agent / agent-ro；文件写入显式传 `user` |
| `commands.run` 只有前台执行，没有后台句柄、`list`、`kill`（`_commands.py:236-341`） | 后台由命令助手实现（6.2 节）。不用 PTY：PTY 合并 stdout/stderr，还带终端语义 |
| `files.read(path, format="stream")` 名义上返回迭代器，实际先把整个响应读进内存（`_filesystem.py:104-160`） | 先 `files.stat` 核对大小，超过上限不读 |
| `Sandbox.connect(id, timeout)` 会恢复暂停中的沙箱，并可重置空闲超时 | `resume` 的实现 |
| `create(lifecycle={"on_timeout": "pause", "auto_resume": True}, timeout=…)` | 空闲暂停交给平台（10.3 节） |
| `create_snapshot(mode="fs-only")`、`Sandbox.create(template=snapshot_id)`、`delete_snapshot` | 归档与恢复（10.4 节，V2） |
| `update_network(...)` | `update_egress` 的实现（V6） |
| `create(network={"allow_out", "deny_out", "allow_public_traffic", "rules"}, allow_internet_access=…)` | 出口策略（11.3 节） |
| `Sandbox.list_v2()` 列出运行中与已暂停的沙箱 | `inventory` 的实现，按 metadata 标签过滤 |

创建参数：

```python
Sandbox.create(
    template=spec.template_ref,
    timeout=spec.idle_pause_seconds,
    lifecycle={"on_timeout": "pause", "auto_resume": True},
    allow_internet_access=spec.egress.allow_internet,
    network={
        "allow_out": [...],
        "deny_out": [...],
        "allow_public_traffic": False,
    },
    metadata={
        "agentos-deployment": "<AGENTOS_SANDBOX_DEPLOYMENT_TAG>",
        "agentos-session": "<session_id>",
        "agentos-workspace": "<workspace_id>",
        "agentos-sandbox-row": "<sandboxes.id>",
        "agentos-creation-token": "<creation_token>",
    },
    envs={},            # 不注入任何密钥
    config=cube_config,
)
```

异常映射：

| SDK | 领域错误 |
|---|---|
| `SandboxNotFoundError`；控制面 404 / 410 | `SandboxGone` |
| `TemplateNotFoundError`、`AuthenticationError` | `SandboxMisconfigured` |
| `ApiError` 5xx；`requests` / `httpx` 的连接错误与超时 | `SandboxUnavailable` |
| 容量类 `ApiError`（状态码与 `ret_code` 待实测 V10） | `SandboxCapacityExceeded` |

- **句柄与线程安全：** 每个进程为每台 VM 缓存一个 `Sandbox` 对象。`requests.Session` 不保证线程安全，所以同一句柄上的控制面调用加锁串行；
  数据面调用（`httpx.Client` 线程安全）可以并发。V7 要确认数据面路径不改共享状态。
- **重试：** 只重试幂等的助手调用（同 ID 的 `start`、`poll`、`stop`、`inspect`）：数据面报沙箱暂停或不可达时，先 `connect` 一次再重试一次。
  `create` 从不自动重试，重复创建由令牌协议处理。
- **启动自检**（driver=cube）：必填配置缺失，或模板查询明确返回不存在，就让启动失败，报错写明配置键。
  集群暂时不可达只记 error 日志、不阻止启动，运行期每次调用照常报 `SandboxUnavailable`。
- **助手版本：** 每次助手返回的 JSON 都带协议版本，驱动核对主版本；不一致直接报 `SandboxMisconfigured`（模板过期），不尝试兼容。

### 6.2 命令助手 `agentos-cmd`

SDK 只有前台执行，而需求是分离运行、重启后能找回、按 ID 幂等、能取增量输出。HugAgentOS 的 OpenSandbox 用 execd 的后台命令加日志游标，
这里由模板里的助手提供同样的语义，状态放在 VM 的磁盘上。

状态目录 `/var/lib/agentos/cmd/<command_id>/` 放在磁盘而不是 tmpfs，所以暂停后还在，fs-only 快照后也还在：

```text
spec.json   cwd、run_as、timeout、stdin 是否存在
script.sh   命令文本
stdin       可选
pgid        监护进程写入的进程组 ID
stdout      完整标准输出
stderr      完整标准错误
exit.json   {"state": "exited|killed|timed_out", "exit_code": n, "reason": …, "finished_at": …}
            先写临时文件再 rename，读到就是完整的
```

目录归 root、权限 0755，文件 0644：命令以 agent 身份能读自己的日志（Read 工具也能读），但不能改任何命令的状态。

| 子命令 | 作用 |
|---|---|
| `start --id --run-as --cwd --timeout --script-b64 [--stdin-b64]` | `mkdir` 原子占位；目录已存在就返回现状（幂等）；否则写入 spec 与脚本，以 `setsid` 加双 fork 起监护进程，脱离调用方，立即返回 |
| `poll --id --out N --err M --max-bytes K` | 返回状态和两个流从游标起的增量（最多 K 字节，超出的计入 omitted）以及新游标 |
| `stop --id` | 向进程组发 SIGTERM，宽限期后 SIGKILL；监护进程写 `exit.json`（killed, requested） |
| `inspect --id` | 只返回是否存在与状态，不读输出 |
| `list` | 本 VM 全部命令的状态摘要，用于对账与管理视图 |
| `gc --older-than S` | 删除已终态且超期的目录 |

每个子命令都在 stdout 打一行 JSON；只有助手自身出错时退出码才非 0。

监护进程以 root 运行，依次：

1. 建进程组。
2. 子进程 `setgid` / `setuid` 到目标用户，设 `RLIMIT_NPROC`、`RLIMIT_NOFILE`。
3. `chdir`，环境变量取最小白名单（PATH、LANG、HOME）加 spec 里的 env。
4. stdin 接到文件或 `/dev/null`，stdout、stderr 写文件。
5. 墙钟超时先发 SIGTERM，宽限后 SIGKILL 整组，状态记 `timed_out`。
6. 任一日志超过 `AGENTOS_SANDBOX_COMMAND_LOG_MAX_BYTES` 时停整组，状态记 `killed`，reason 为 `output_limit`。
7. 等子进程退出，原子写 `exit.json`。

用 Python 标准库写成单文件：模板里本来就有 python3；单元测试可以直接在本机跑；host 驱动也用它。
它的正确性依赖 V3（分离进程在前台调用返回后仍存活）与 V4（孤儿回收）。

### 6.3 模板

`deploy/cube-template/Dockerfile` 以官方镜像 `cube-sandbox-cn.tencentcloudcr.com/cube-sandbox/sandbox-code` 为基础（固定 tag，不用 latest），在其上：

- 建用户 `agent`（1000）和 `agent-ro`（1001）。
- 建目录：`/workspace` 归 agent、权限 0755；`/var/lib/agentos/cmd` 与 `/opt/agentos/skills` 归 root、权限 0755。
- 安装 `/usr/local/bin/agentos-cmd`，内容复制自 `helper/agentos_cmd.py`。
- 确认 git、ripgrep、python3、node 在镜像里（Glob / Grep 依赖 ripgrep）。
- 不放任何密钥，也不放 AgentOS 的其他代码。

注册方式与 quickstart 相同：

```bash
cubemastercli tpl create-from-image \
  --image <AgentOS 模板镜像> \
  --writable-layer-size <按工作区大小定> \
  --expose-port 49999 --expose-port 49983 --probe 49999
```

得到的 template_id 写入 `AGENTOS_CUBE_TEMPLATE_ID`。每台沙箱都在 `sandboxes.template_ref` 记下所用模板。

### 6.4 host 驱动（开发用，D1）

在本机 `AGENTOS_SANDBOX_HOST_ROOT/<session_id>/` 下运行同一个命令助手。它没有隔离，声明的能力全部为 False（包括 `user_switch`）。
启动时打 warning「沙箱驱动为 host：命令在本机以后端用户身份执行，没有隔离」。
不能切换用户，所以 `READ_ONLY` / `TMP_WRITABLE` 档位只剩静态校验一道关。这是声明过的限制，不是静默降级。

## 7. 业务域：`sandbox/`

### 7.1 表

全部继承 `Base` 的审计字段与软删除列，列都带中文 comment，外键都写明 ondelete。新增迁移，并登记到 `database/registry.py`。

**`sandboxes`**：一行对应一台 VM 的一生。一个会话同一时刻最多一行处于存活状态。

| 列 | 类型 | 说明 |
|---|---|---|
| `id` | UUID PK | 登记沙箱时生成 UUIDv7 |
| `session_id` | FK sessions.id，RESTRICT | 所属会话 |
| `workspace_id` | FK workspaces.id，RESTRICT | 配额按工作区统计 |
| `user_id` | FK users.id，SET NULL | 触发创建的用户 |
| `driver` | VARCHAR(32) | cube / host |
| `state` | VARCHAR(16) | creating / active / archiving / archived / lost / failed / released |
| `external_id` | VARCHAR(128)，可空 | Cube sandbox_id |
| `snapshot_ref` | VARCHAR(128)，可空 | 归档快照 |
| `template_ref` | VARCHAR(128) | 所用模板 |
| `spec_hash` | CHAR(64) | 规格指纹 |
| `creation_token` | UUID，可空 | 当前创建者的令牌 |
| `creation_deadline` | TIMESTAMPTZ，可空 | 过期后可被接管 |
| `last_used_at` | TIMESTAMPTZ | 归档判断 |
| `error` | TEXT，可空 | 失败原因（不含敏感信息） |
| `version` | INT | 条件写 |

- 部分唯一索引 `uq_sandboxes_live_session (session_id) WHERE state IN ('creating','active','archiving','archived')`。
- 索引：`(state, last_used_at)` 供归档扫描，`external_id` 供对账。
- lost、failed、released 是终态。之后再用时建新行；同一行只在 creating、active、archiving、archived 之间流转。

**`sandbox_commands`**：每条命令一行。

| 列 | 类型 | 说明 |
|---|---|---|
| `id` | UUID PK | 登记命令时生成 UUIDv7 |
| `sandbox_id` | FK sandboxes.id，RESTRICT | |
| `session_id` | FK sessions.id，RESTRICT | |
| `user_id` | FK users.id，SET NULL | |
| `run_id`、`caller_key`、`tool_use_id` | 可空 | 发起调用的账本键，三列联合唯一，CHECK 要求三者同有同无 |
| `command` | TEXT | 命令文本（审计） |
| `cwd`、`run_as`、`timeout_seconds` | | |
| `state` | VARCHAR(16) | launching / running / exited / killed / timed_out / lost |
| `exit_code` | INT，可空 | |
| `stop_reason` | VARCHAR(32)，可空 | output_limit / timeout / requested / turn_cancelled / sandbox_lost |
| `background` | BOOL | 是否已转后台 |
| `recipient` | VARCHAR(160)，可空 | 完成通知的接收方：`lead` / `teammate:{成员名}`；空表示不通知 |
| `notice_state` | VARCHAR(16) | none / pending / consumed |
| `notice_turn_id` | UUID，可空 | 认领它的回合 |
| `output_tail` | TEXT | 有界的输出尾部 |
| `stdout_offset`、`stderr_offset` | BIGINT | 看护进程已读到的游标 |
| `started_at`、`finished_at` | TIMESTAMPTZ | |
| `watch_owner`、`watch_until` | 可空 | 看护租约 |

部分索引：

- `(session_id) WHERE state IN ('launching','running')`
- `(watch_until) WHERE state IN ('launching','running')`
- `(session_id, recipient) WHERE notice_state = 'pending'`

**JetStream 消息**随业务事务在内存中登记，提交后按顺序发送，回滚时丢弃。表中不保存回收任务。

| 主题（省略部署前缀） | 内容 | 去重依据 |
|---|---|---|
| `sandbox.watch` | `command_id` | 命令 ID 和触发原因，恢复补发带周期编号 |
| `sandbox.release` | `kind`、`driver`、`external_id` | 驱动、操作和外部资源 ID，释放与对账共用 |

### 7.2 脚本

`sandbox/service.py` 的服务方法与模块级脚本使用调用方传入的 `AsyncSession`。

| 脚本 | 网关 | 作用 |
|---|---|---|
| `read_session_sandbox` | 读 | 会话的存活行 |
| `claim_sandbox_creation` | 不属于执行 | 对工作区行加 `FOR NO KEY UPDATE`，串行化同一工作区的配额核对；再锁或插入会话的存活行。返回四选一：已有（active 的 ref）/ 等待（别人在建、期限）/ 新建（row_id、令牌、期限）/ 恢复（另带 snapshot_ref）。超配额抛 `SandboxCapacityExceeded` |
| `bind_created_sandbox` | 不属于执行 | 按 `state='creating' AND creation_token=?` CAS 写入 external_id、转 active；恢复成功后派发旧快照清理消息 |
| `fail_sandbox_creation` | 不属于执行 | 按令牌 CAS 转 failed |
| `mark_sandbox_lost` | 不属于执行 | 按 external_id CAS 转 lost；该沙箱运行中的命令全部转 lost，有接收方的置 pending 通知 |
| `touch_sandbox` | 不属于执行 | 写 last_used_at |
| `open_command` | 本执行（带围栏） | 插入或取回命令行，核对会话运行中命令数 |
| `record_command_started`、`detach_command`、`finish_command` | 本执行（带围栏） | 前台路径的状态推进 |
| `claim_command_watch` | 不属于执行 | 按消息中的命令 ID 加行锁，校验接管时间和现有租约，返回待看护命令、重试延迟或空值 |
| `record_command_progress` | 不属于执行 | 写尾部、游标，续租 |
| `finish_watched_command` | 运行时操作 | 校验运行状态和 `watch_owner` 后写终态；有接收方的置 pending，交回 WakeHint（9.2 节） |
| `claim_command_notices` | 由 `runtime/operations` 的认领脚本组合调用 | `SandboxService` 的公开方法：把本轮认领的通知标 consumed、记 notice_turn_id，返回渲染所需的值 |
| `SandboxService.release_session` | 由 session 域的删除脚本组合调用 | 存活行转 released，提交后派发销毁与快照删除消息 |
| `SandboxService.recover_watches` | 低频恢复 | 对已到接管时间且没有有效租约的命令补发看护消息 |
| `select_archive_candidates`、`begin_archive`、`complete_archive`、`abort_archive` | 不属于执行 | 归档（S4） |

### 7.3 锁顺序

轮次行（或激活行）→ 会话行 → 工作区行 → `sandboxes` 行 → `sandbox_commands` 行。

- 沙箱脚本不锁会话行，只依赖外键检查（KEY SHARE）。
- 完成通知的写入沿用 §8.3 的入队握手：先锁接收方未结束的轮次行（或激活行），再锁命令行。
  这样，与通知同时结束的回合要么看到 pending 通知并建后继回合，要么由 WakeHint 起自动回合，不会两边都错过。

## 8. 工具

### 8.1 Bash（改写）

| 入参 | 类型 | 说明 |
|---|---|---|
| `command` | str | |
| `timeout` | int，可空 | 执行期限（秒）。省略取 `AGENTOS_SANDBOX_COMMAND_DEFAULT_TIMEOUT_SECONDS`，最大 `…_MAX_TIMEOUT_SECONDS` |
| `run_in_background` | bool，默认 false | true 时立即转后台，不等待 |
| `cwd` | str，可空 | 沙箱内路径，默认 `/workspace` |

- **执行流程：** 先做 `shell_policy` 静态校验（路径按沙箱内 `/workspace` 解释），再调 `ctx.sandbox.run_command`，最后渲染结果。
  前台结束的结果保持现在的格式（`[退出码: n]`、`=== stdout ===`、`=== stderr ===`）。
  转后台的结果写明：命令 ID、完成后会通知、可用 BashOutput 查看、可用 BashStop 停止。
- **策略：** profiles、`requires_approval=True` 都不变；`replay` 由 never 改为 **reconcile**（D7）。
- **对账**（`reconcile(arguments, ctx)`，只读）：

```text
row = 按会话和工具调用账本键读取命令（read_call_command）
无行                       → not_applied   （open_command 没提交，命令一定没启动）
终态                       → applied(按行渲染)
launching / running：
    inspect_command 说沙箱已不存在 → unknown
    inspect_command 说 VM 里没有   → not_applied   （重新执行仍用同一个 ID，助手保证至多启动一次）
    VM 里已结束                    → applied(渲染)；终态由看护进程写回
    VM 里仍在运行                  → applied(「已转后台，命令 ID …」)；看护进程按孤儿前台命令接手
```

### 8.2 BashOutput、BashStop、BashList（新增）

| 工具 | 入参 | 行为 | replay |
|---|---|---|---|
| `BashOutput` | `command_id`，`offset`（可空），`wait_seconds`（0～30） | 不带 offset 时返回两个流的尾部和当前字节数；带 offset 时返回从该处起的增量。最多等 `wait_seconds` 秒，命令先结束就提前返回 | safe |
| `BashStop` | `command_id` | 停止命令；已结束的直接返回终态 | safe |
| `BashList` | 无 | 本会话运行中与最近结束的命令 | safe |

- BashOutput 不在服务端保存「模型已读到哪里」：游标由模型带回，或者干脆只看尾部。
  这样它是纯读操作，重放没有副作用；也不存在「推进了游标却没把结果交给模型」的空洞。
- 三个工具都校验命令属于本会话；不存在和不属于本会话报同一条错误。
- profiles 与 Bash 相同。BashStop 不需要审批，因为它只能停本会话的命令。

### 8.3 文件工具迁入沙箱

| 工具 | 改法 | replay |
|---|---|---|
| Read | `ctx.sandbox.read_file`，受 `AGENTOS_SANDBOX_FILE_MAX_BYTES` 约束 | safe |
| Write | `ctx.sandbox.write_file`，以运行身份写入 | safe |
| Edit | 经沙箱读、替换、写；对账也经沙箱读 | reconcile（规则不变） |
| Glob | `driver.exec` 在 VM 内调用 `rg --files` | safe |
| Grep | `driver.exec` 在 VM 内调用 `rg` | safe |

- 默认路径从 `Path.cwd()` 改为 `/workspace`；相对路径按 `/workspace` 解析，可以读写 VM 里运行身份有权限的任何位置。
- **不变量：同一会话里，所有碰文件的工具看到同一个文件系统。** 所以文件工具必须和 Bash 同一批切到沙箱（D3），
  否则模型用 Write 写的文件 Bash 看不见。
- 工具描述有变化，tool_spec 黄金测试要重新生成（14.6 节）。

### 8.4 SkillRun

1. 经 `ctx.read` 取 bundle（沿用 `read_script_source`），算内容 hash。
2. `ctx.sandbox.ensure_skill`：VM 里 `/opt/agentos/skills/<name>/.hash` 与内容一致就复用；
   否则以 root 写入 `/opt/agentos/skills/.<name>.<hash>.tmp/`，再原子改名。目录对 agent 只读。
3. 以 `CommandSpec` 启动：命令为 `<解释器> /opt/agentos/skills/<name>/<脚本相对路径> <args>`，
   cwd 为 `/workspace`，环境变量 `SKILL_DIR` 指向技能目录。stdin 经助手的 `--stdin-b64` 传入。
4. 前台等待，期限为 `AGENTOS_SKILL_EXEC_TIMEOUT`。replay 改为 reconcile，做法与 Bash 相同。

行为变化：cwd 原来是技能根目录（临时目录、可写），现在是 `/workspace`；技能目录只读。
`AGENTOS_SKILL_EXEC_MAX_OUTPUT` 删除，改用沙箱统一的输出上限；`AGENTOS_SKILL_EXEC_ENABLED`、`AGENTOS_SKILL_EXEC_TIMEOUT` 保留。

### 8.5 档位与 VM 内用户（D4）

| `ShellAccess` | 运行身份 | `/workspace` | 可写临时目录 |
|---|---|---|---|
| FULL | agent（1000） | 读写 | `/tmp` |
| READ_ONLY | agent-ro（1001） | 只读 | `/tmp`（静态校验已禁止重定向与写命令） |
| TMP_WRITABLE | agent-ro（1001） | 只读 | `/tmp/agentos/<子运行>`，归 agent-ro 所有 |

- 静态校验（`shell_policy.py`）仍是第一道关，并给模型可读的拒绝理由；文件权限是第二道关，由内核强制。
- `ToolContext.shell_tmp_root` 从宿主机 `Path` 改为沙箱内路径，由子运行在 VM 里分配。
- 残余：agent-ro 仍能写 `/tmp` 和自己的 home，但只影响这台 VM，碰不到 `/workspace`。

## 9. 后台命令与完成通知

### 9.1 `SandboxMaintenance`（`runtime/command_watch.py`）

每个 API 进程在 lifespan 启动时注册持久消费者。新建命令提交后发送 `sandbox.watch`，
前台提前转后台时再发一条，避免等到原定的接管时间。

1. 消费者按 `command_id` 调用 `claim_command_watch`。已结束或不存在的命令直接确认。
   尚未到 `watch_after` 或已有有效租约时，按剩余等待时间请求 JetStream 延迟重投。
2. 认领成功后提交租约，随后在事务外恢复沙箱，按 `AGENTOS_SANDBOX_WATCH_POLL_SECONDS`
   间隔向驱动查询这一条命令。长任务通过 `in_progress` 续期消息。
3. 命令仍在运行时，`record_command_progress` 写入输出尾部、游标并续租。若命令不存在，按 lost 收尾。
4. `finish_watched_command` 校验 `watch_owner` 和命令状态，提交终态与待通知记录后派发唤醒提示。
   如果恢复时确认沙箱已丢失，`mark_sandbox_lost` 将其运行中的命令转为 lost，并通知接收方。

启动时和每隔 `AGENTOS_TASK_RECOVERY_INTERVAL_SECONDS`，维护循环最多补发 128 条到期且无人看护的命令。
低频检查覆盖提交后进程退出、派发失败和消费者失租。重投时仍按命令 ID、状态和租约校验。

```mermaid
sequenceDiagram
    autonumber
    participant JS as NATS JetStream
    participant W as SandboxMaintenance
    participant DB as PostgreSQL
    participant D as SandboxDriver
    participant SCH as 调度器
    participant LEAD as lead 回合

    JS->>W: sandbox.watch（命令 ID）
    W->>DB: claim_command_watch（按 ID 认领）
    alt 尚未到接管时间或租约未过期
        W-->>JS: 延迟重投
    else 已认领
        loop 命令仍在运行
            W->>D: inspect_command / poll_command
            W->>DB: record_command_progress（尾部、游标、续租）
        end
        W->>DB: finish_watched_command（通知置 pending）
        W-->>SCH: 提交后交出 WakeHint
        W-->>JS: 确认消息
        SCH->>LEAD: 认领或起自动回合（计入上限）
        LEAD->>DB: 轮次边界认领通知并入史
    else 已结束或不存在
        W-->>JS: 确认消息
    end
```

### 9.2 通知：lead 与队友的第三种输入

接收方在 `open_command` 时按发起方确定（D6）：

| 发起方（caller_key） | recipient | 理由 |
|---|---|---|
| `lead` | `lead` | |
| `subagent:{id}` | `lead` | 子代理是一次性的，它结束后命令可能还在跑，通知回到会话的 lead |
| `teammate:{成员名}` | `teammate:{成员名}` | 经 team 域的公开方法唤醒该成员的激活 |
| Workflow 回合 | 空 | Workflow 没有自动回合；结果经 BashList / BashOutput 查看 |

- **lead 回合运行中：** 轮次边界的认领脚本（与 `session_inputs`、`team_messages` 同一个认领函数）经
  `SandboxService.claim_command_notices` 取走 pending 通知，按队友消息入史的同一写法，作为一条用户角色消息写入：
  `<command-finished id="…" state="exited" exit_code="0">输出尾部…</command-finished>`。格式由黄金测试固定。
- **lead 空闲：** 终态写交回 WakeHint，调度器起自动回合。这类回合与队友消息触发的回合一起计入 §8.4 的自动回合上限；
  到上限后通知停放，等用户下一次发言的回合一并认领。
- **入队握手：** 见 7.3 节。

### 9.3 取消与删除

- **回合取消**（停止按钮）：取消提交之后，动作层停止该运行发起的、尚未转后台的命令（stop_reason=turn_cancelled，D9）。
  已转后台的命令继续运行，用户可以用 BashStop 或管理接口停止。
- 删除会话时，`SandboxService.release_session` 在同一事务内将存活的沙箱转为 released、运行中的命令转为 lost，提交后派发回收消息，不再通知。

## 10. 生命周期

### 10.1 沙箱状态机

```mermaid
stateDiagram-v2
    [*] --> creating: 认领创建
    creating --> active: 按令牌绑定
    creating --> creating: 期限已过，被接管
    creating --> failed: 创建报错
    active --> active: 使用（Cube 侧运行 ⇄ 暂停）
    active --> lost: 驱动确认 VM 不存在
    active --> archiving: 长期空闲且无运行中命令
    archiving --> archived: fs-only 快照后销毁 VM
    archiving --> active: 快照失败，退避
    archived --> creating: 再次使用，从快照恢复
    active --> released: 会话删除或重置
    archived --> released: 会话删除或重置
    lost --> [*]
    failed --> [*]
    released --> [*]
```

### 10.2 命令状态机

```mermaid
stateDiagram-v2
    [*] --> launching: open_command
    launching --> running: VM 内已启动
    launching --> lost: VM 内查无此命令
    running --> exited: 正常退出
    running --> timed_out: 超过执行期限
    running --> killed: BashStop、输出超限或回合取消
    running --> lost: 沙箱丢失
```

### 10.3 空闲暂停（Cube 托管）

- 创建时设 `timeout=AGENTOS_SANDBOX_IDLE_PAUSE_SECONDS` 和 `lifecycle={"on_timeout": "pause", "auto_resume": True}`。
- AgentOS 不记录「已暂停」：下次使用时 `resume`（connect）即可，暂停中的数据面请求也会被自动恢复。
- 不需要 HugAgentOS 的 `keepalive.py`。HugAgentOS 保活是为了防止空闲回收销毁沙箱，而 Cube 的暂停不丢任何东西。

### 10.4 归档（S4，取决于 V1、V2）

- **触发：** 维护循环（任意进程，用 SKIP LOCKED 认领）选出 `active`、`last_used_at` 早于 `AGENTOS_SANDBOX_ARCHIVE_AFTER_SECONDS`、
  且没有运行中命令的行。
- **流程：** `begin_archive`（转 archiving，写令牌）→ `driver.snapshot_fs` → `driver.destroy` → `complete_archive`（转 archived，记 snapshot_ref）。
  快照失败时 `abort_archive` 转回 active，按退避时间再试。
- 从归档快照恢复并成功绑定新 VM 后，发送 `sandbox.release` 删除旧快照。若快照仍被引用，消费者请求延迟重投。
- **跳过条件：** 如果 V1 证明暂停的沙箱可以低成本地无限期保留，这一层推迟实现。

### 10.5 释放与孤儿对账

会话删除、重置或快照恢复成功后，`sandbox.release` 消费者按 `kind` 销毁 VM（`destroy_sandbox`）
或删除快照（`delete_snapshot`）。驱动确认资源不存在也算完成。可重试的驱动错误从 30 秒开始指数退避，
单次最多等待一小时，重投受 JetStream 消息保留期限制。

支持清单查询的驱动每 300 秒按部署标签执行一次对账。

- 若 VM 未关联存活记录，且标签没有指向尚在创建期限内的记录，重新派发销毁消息。
- 若存活记录对应的 VM 未列出，先尝试恢复。只有驱动确认资源丢失时才转为 lost。
- 若清单查询失败，本轮跳过。驱动清单只覆盖 VM，无法补发数据库提交后、消息发出前进程退出所遗漏的快照清理。

### 10.6 模板升级

- 配置换成新的 template_id 后，规格指纹随之改变，新建的沙箱用新模板。
- 正在用的沙箱继续用旧模板，直到重置、释放或归档后恢复；恢复时基于它自己的快照。
- 助手协议主版本不兼容时，驱动报 `SandboxMisconfigured`，由管理员重置。

## 11. 安全

### 11.1 隔离边界

MicroVM 有独立的内核、文件系统和网络。一台 VM 只属于一个会话，不跨会话、不跨用户、不跨工作区共享。

### 11.2 VM 内

- 命令从不以 root 运行，由助手降权。
- 助手的状态目录归 root，命令改不了；技能目录归 root 且只读。
- 命令的环境变量走白名单。
- AgentOS 的数据库与 Redis 地址、模型密钥、Cube API Key 都不进 VM。

### 11.3 网络

- **出站限制：** 创建时按 `AGENTOS_SANDBOX_ALLOW_INTERNET` 决定 `allow_internet_access`。
  `deny_out` 来自 `AGENTOS_SANDBOX_DENY_OUT`，必须覆盖 AgentOS 自身的内网段：数据库、Redis、后端、Cube 控制面。
- **入站限制：** `allow_public_traffic=False`，任何人不带每台沙箱的令牌都访问不到 VM 的端口。
- **凭据注入（S5）：** 需要凭据的出站请求（例如 git 走 HTTPS 推到 GitHub）用 Cube 的 L7 规则处理：
  `Rule(match=Match(host=…, sni=…), action=Action(allow=True, inject=[Inject(header="Authorization", …)]))`。
  密钥只存在于 Cube 的出口代理，VM 里看不到。注入只对 SNI 与 Host 都匹配的 HTTPS 请求生效，这一点由服务端强制。
  本文不定凭据来源，留到 S5 单独设计。

### 11.4 Volume（扩展点）

用户级持久空间可以用 Cube Volume（COS、NFS 插件）挂进沙箱，按授权设 `VolumeMount(vol, read_only=True)`。
这对应 HugAgentOS 的 myspace，但不需要 FUSE helper 和控制器补丁。

### 11.5 资源

- 磁盘：模板的可写层大小（`--writable-layer-size`）。
- CPU 与内存：由模板或集群配置决定，SDK 的 `create` 没有这两个参数（V10）。
- 每工作区存活沙箱上限：`AGENTOS_SANDBOX_MAX_PER_WORKSPACE`。
- 每会话运行中命令上限：`AGENTOS_SANDBOX_MAX_RUNNING_COMMANDS`。
- 单条命令的日志上限：`AGENTOS_SANDBOX_COMMAND_LOG_MAX_BYTES`。

### 11.6 审计

`sandbox_commands` 记录命令文本、运行身份、发起方、退出码与时间；完整日志留在 VM 里，直到 gc 清理。

### 11.7 Cube API Key

- 只放在 Settings，日志里不出现；SDK 的 `Config.__repr__` 也会掩码。
- 生产环境 `AGENTOS_CUBE_API_URL` 必须是 https，配置校验拒绝 http。SDK 在 http 下发送 key 只会告警，不会拒绝。

## 12. 待实测（S0）

| 编号 | 问题 | 为什么关键 | 验证方法 | 影响 |
|---|---|---|---|---|
| V1 | 暂停的沙箱保留多久、有没有上限、是否固定在某个节点 | 决定是否要做归档层 | 建沙箱后暂停，按 1h / 24h / 7d 检查 `list_v2` 并 `connect` | 10.4 |
| V2 | 目标集群能否做 fs-only 快照；从快照建沙箱的耗时 | 归档与恢复 | `create_snapshot(mode="fs-only")` 后 `Sandbox.create(template=快照 ID)`，计时 | 10.4 |
| V3 | 前台 `commands.run` 返回后，`setsid` 加双 fork 起的进程是否仍存活（envd 是否按 cgroup 回收） | 命令助手的根基 | 分离启动 `sleep 600`，关闭流后再 poll | 6.2 |
| V4 | PID 1（cube-agent）是否回收孤儿僵尸进程 | 监护进程退出后会不会留下僵尸 | 跑一批命令后看 `ps` | 6.2 |
| V5 | `commands.run(user="root")`、`files.write(user="agent")` 在自建模板上的行为 | 权限模型 | 实测文件属主与进程 uid | 6.2、8.5 |
| V6 | `update_network` 对运行中的沙箱是否立即生效 | 出口策略变更不重建 VM | 改策略前后 curl | 5.2 |
| V7 | 同一个 `Sandbox` 对象被多线程并发使用是否安全 | 句柄缓存 | 读 SDK 数据面源码，加并发压测 | 6.1 |
| V8 | 暂停中的数据面请求触发自动恢复的延迟；`connect` 恢复的耗时 | 用户感知的首个命令延迟 | 计时 | 5.2 |
| V9 | 「空闲」怎么判定：运行中的进程算不算活动，数据面请求是否重置计时 | 后台命令会不会被暂停 | 不轮询的长命令，配短 timeout | 9.1、10.3 |
| V10 | 集群满、配额类错误的状态码与 `ret_code`；每台沙箱的 CPU、内存怎么定 | 错误映射与资源 | 压测，查 CubeAPI 文档 | 6.1、11.5 |
| V11 | `create` 的典型延迟（含节点首次拉模板），50ms 的口径 | 是否需要预建 | 计时 | 2 |
| V12 | `cubesandbox` 0.8.0 在 Python 3.14 下能否安装和运行 | 依赖 | `uv add cubesandbox==0.8.0` 后跑 SDK 自带测试 | 6.1 |

## 13. 配置项

全部放进 `core/config.py` 的 Settings「沙箱」组，`.env` 与 `.env.example` 同步更新。

| 环境变量 | 默认值 | 说明 |
|---|---|---|
| `AGENTOS_SANDBOX_DRIVER` | 必填，无默认 | `cube` / `host`；取值不认识直接报错 |
| `AGENTOS_SANDBOX_DEPLOYMENT_TAG` | 必填 | 写进沙箱 metadata，多套 AgentOS 共用一个集群时区分归属 |
| `AGENTOS_CUBE_API_URL` | driver=cube 时必填 | CubeAPI 地址；生产必须 https |
| `AGENTOS_CUBE_API_KEY` | 可空 | |
| `AGENTOS_CUBE_TEMPLATE_ID` | driver=cube 时必填 | 6.3 节注册得到 |
| `AGENTOS_CUBE_PROXY_NODE_IP` | 后端不在集群节点上时必填 | 绕过 `*.cube.app` 的 DNS |
| `AGENTOS_CUBE_PROXY_PORT_HTTP` | 80 | |
| `AGENTOS_CUBE_SANDBOX_DOMAIN` | cube.app | |
| `AGENTOS_CUBE_REQUEST_TIMEOUT_SECONDS` | 30 | 控制面短路由时限 |
| `AGENTOS_CUBE_HELPER_TIMEOUT_SECONDS` | 15 | Cube 数据面单次调用命令助手的时限（正整数秒），不限制用户命令的运行时长 |
| `AGENTOS_SANDBOX_IO_THREADS` | 16 | 驱动专用线程池大小 |
| `AGENTOS_SANDBOX_IDLE_PAUSE_SECONDS` | 900 | Cube 空闲暂停阈值 |
| `AGENTOS_SANDBOX_ARCHIVE_AFTER_SECONDS` | 604800 | 归档阈值（S4） |
| `AGENTOS_SANDBOX_CREATE_DEADLINE_SECONDS` | 120 | 认领创建的期限，过期可被接管 |
| `AGENTOS_SANDBOX_MAX_PER_WORKSPACE` | 50 | 每工作区存活沙箱上限 |
| `AGENTOS_SANDBOX_MAX_RUNNING_COMMANDS` | 8 | 每会话运行中命令上限 |
| `AGENTOS_SANDBOX_ALLOW_INTERNET` | 必填 | 是否允许出公网 |
| `AGENTOS_SANDBOX_DENY_OUT` | 空 | 逗号分隔的 CIDR；部署时必须写上 AgentOS 自身的内网段 |
| `AGENTOS_SANDBOX_ALLOW_OUT` | 空 | 逗号分隔的 CIDR 或主机名 |
| `AGENTOS_SANDBOX_BASH_YIELD_SECONDS` | 60 | Bash 同步等待窗口 |
| `AGENTOS_SANDBOX_COMMAND_DEFAULT_TIMEOUT_SECONDS` | 600 | 省略 timeout 时的执行期限 |
| `AGENTOS_SANDBOX_COMMAND_MAX_TIMEOUT_SECONDS` | 7200 | 执行期限上限 |
| `AGENTOS_SANDBOX_OUTPUT_LIMIT_CHARS` | 30000 | 单次交给模型的输出上限 |
| `AGENTOS_SANDBOX_COMMAND_LOG_MAX_BYTES` | 67108864 | 单个日志文件上限，超出即停止命令 |
| `AGENTOS_SANDBOX_FILE_MAX_BYTES` | 104857600 | Read 与取回文件的上限 |
| `AGENTOS_SANDBOX_WATCH_POLL_SECONDS` | 2 | 已认领命令的驱动轮询间隔（秒） |
| `AGENTOS_TASK_RECOVERY_INTERVAL_SECONDS` | 300 | 到期且无人看护的命令补发周期（秒） |
| `AGENTOS_SANDBOX_WATCH_LEASE_SECONDS` | 30 | 看护租约 |
| `AGENTOS_SANDBOX_EXEC_TIMEOUT_SECONDS` | 60 | Glob、Grep 这类短调用的期限（实现时新增） |
| `AGENTOS_CUBE_ALLOW_INSECURE_HTTP` | false | 是否允许 http 的 CubeAPI 地址（实现时新增，取代「生产环境」的判断） |
| `AGENTOS_SANDBOX_HOST_ROOT` | driver=host 时必填 | host 驱动的会话目录根 |
| `AGENTOS_SANDBOX_HOST_HELPER_TIMEOUT_SECONDS` | 30 | host 驱动单次调用命令助手的时限（正整数秒） |

删除：`AGENTOS_SKILL_EXEC_MAX_OUTPUT`。保留：`AGENTOS_SKILL_EXEC_ENABLED`、`AGENTOS_SKILL_EXEC_TIMEOUT`。

Settings 的校验：按驱动检查必填项，错误信息点名配置键；`DENY_OUT` / `ALLOW_OUT` 逐项解析；cube 驱动的 URL 在生产环境必须是 https。

## 14. 测试策略

### 14.1 静态检查（`tests/test_import_isolation.py`）

- `cubesandbox` 只能在 `harness/adapters/sandbox/cube/` 导入，并断言该包确实导入了它，防止规则形同虚设。
- runtime/、harness/app、harness/domain 不得导入 `harness.adapters.sandbox`。
- 删除 `core/executor.py` 之后，工具模块不得出现 `subprocess` 与 `asyncio.create_subprocess_*`。
- `sandbox/` 的数据层自动纳入 R1～R8。

### 14.2 替身

`tests/fixtures/fake_sandbox_driver.py` 是内存版 VM，包括：文件字典、按脚本预设结果的命令、可模拟暂停与消失、可配置能力位。
测试经 `tests/fixtures/harness_factory.py`，以 `dataclasses.replace(default_harness(), sandbox_driver=fake)` 注入，不直接构造运行时。

### 14.3 命令助手

在本机临时目录直接运行 `agentos_cmd.py`，覆盖：

- `start` 幂等；
- `poll` 游标与 omitted 计数；
- 超时与 SIGKILL 整组；
- 输出超限；
- `exit.json` 原子写入；
- `stop` 对已结束的命令无副作用。

切换用户的分支需要 root，单独打标记。

### 14.4 PostgreSQL 集成

- 两个任务并发 `acquire` 同一会话：只建一台 VM，输的一方销毁自己建的那台。
- 创建期限过期后被接管；原创建者 `bind` 失败后销毁 VM。
- 配额并发：同一工作区并发建沙箱不超额。
- `open_command` 主键冲突返回已有行；失租的运行写不进命令行。
- 看护租约互斥；失租者写终态被拒。
- 完成通知与回合结束并发：要么入史，要么起自动回合，不丢失。
- 验证回收消息只在提交后派发，驱动暂时失败触发延迟重投，资源不存在时确认消息。

### 14.5 Cube 端到端

打 `cube` 标记，默认不跑。配置 `AGENTOS_TEST_CUBE_*` 后执行，把 V1～V12 里能自动化的写成测试。

### 14.6 黄金测试

以下变化先说明原因，再用改动后代码的实际产出重新生成：

- `test_tool_spec_golden.py`：Bash 入参与描述变化，新增三个工具，文件工具描述变化。
- `test_model_request_golden.py`：发给模型的 tools 列表变化。
- `test_react_loop_golden.py`：如果用例里有 Bash，结果格式会变化。
- 新增「命令完成通知入史」的格式黄金。

## 15. 阶段

| 阶段 | 内容 | 完成标志 |
|---|---|---|
| S0 | 在 Cube 集群上实测 V1～V12，结论回写本文；确认第 16 节的拍板项 | 本文去掉「待实测」中已证实的标注 |
| S1 | 骨架：领域值类型、端口、`sandbox/` 两张表与迁移、命令助手及其测试、替身驱动、导入规则、Settings | 全量测试通过，行为不变（工具尚未切换） |
| S2 | cube 驱动、`SandboxSessions`、`SessionCommands`；工具一起切换：Bash 与三个新工具、文件工具、SkillRun；模板；删除 `core/executor.py`；重新生成黄金测试 | 端到端：会话里 Bash 跑在 VM，Write 写的文件 Bash 看得见；Bash 超窗转后台，可用 BashOutput 查看 |
| S3 | `SandboxMaintenance`、完成通知、自动回合 | 后台命令完成后，lead 空闲时被唤醒，运行中时在轮次边界入史 |
| S4 | 会话删除接入 JetStream 回收消息、孤儿对账、归档层（看 V1）、`SandboxAdminService` 与管理 API | 删除会话后 VM 被销毁；对账能清掉孤儿 |
| S5 | 按工作区配置出口策略、L7 凭据注入、Volume | 另出设计 |

S2 必须一次切换全部碰文件的工具（8.3 节的不变量），不保留「Bash 在 VM、Read 在本机」的中间状态。

## 16. 待拍板

| 编号 | 问题 | 选项 | 推荐 |
|---|---|---|---|
| D1 | 是否保留 host 驱动 | 保留，只用于开发、显式配置 / 不保留，开发也连 Cube 集群 | **保留**。Cube 依赖 KVM，macOS 开发机跑不了；host 驱动声明自己没有隔离、不能切用户，不是静默降级 |
| D2 | 后台命令的状态放哪 | VM 内的命令助手 / 改用 E2B SDK 的后台命令接口（`commands.run(background=True)`、`connect(pid)`） | **命令助手**。只依赖 Cube 官方 SDK；状态按我们自己的 ID 落在 VM 磁盘上，对账直接可查；不依赖 envd 进程表在暂停、快照之后是否保留 |
| D3 | 文件工具是否与 Bash 同批切到沙箱 | 同批 / 先切 Bash | **同批**。否则同一会话里存在两个文件系统 |
| D4 | 档位是否落成 VM 内用户 | 落成用户 / 只保留静态校验 | **落成用户**。只读约束由内核强制，而不是靠命令文本分析 |
| D5 | 是否做归档层 | 做 / 只靠 Cube 暂停 | **看 V1 结果再定**，放在 S4 |
| D6 | 子代理、Workflow 发起的后台命令通知谁 | 见 9.2 节表格 | **子代理的通知给 lead，Workflow 不通知** |
| D7 | Bash、SkillRun 的重放策略 | reconcile / 维持 never | **reconcile** |
| D8 | 隔离粒度 | 每会话一台 VM / 每用户一台 | **每会话一台**，与 HugAgentOS 一致；同一用户的不同会话不互相看见文件 |
| D9 | 回合取消时是否停止该回合的前台命令 | 停止 / 不停止 | **停止尚未转后台的命令**，否则用户按了停止，命令还在 VM 里跑 |

## 17. 与上位文档、CLAUDE.md 的偏离

实现时同步修改以下各处；修改之前，以本文为准。

- **CLAUDE.md「Agent 核心约定」第 3 条（端口清单）：** 增加 `SandboxDriver`（`harness/app/sandbox_port.py`）。
- **CLAUDE.md「Agent 核心约定」第 9 条（导入禁令）：** 增加「在 `harness/adapters/sandbox/cube` 之外导入 `cubesandbox`」
  和「runtime/、harness/app、harness/domain 导入 `harness.adapters.sandbox`」。
- **CLAUDE.md「数据与工具」第 5 条：** 由「文件类工具使用 pathlib.Path、显式 UTF-8」改为「文件类工具经 `ctx.sandbox` 访问会话沙箱，
  先校验路径与参数」。
- **工具策略：** Bash、SkillRun 使用 reconcile；新增 BashOutput、BashStop、BashList，均为 safe。
- **命令完成通知：** 增加 `sandbox_commands` 的完成通知。
- **结束通知的事务边界：** 看护进程通过运行时操作调用 `SandboxService`，使用操作自身的 `AsyncSession`，并在提交后派发唤醒提示。
- **agent-architecture.md 第 1 节：** `Harness` 字段增加 `sandbox_driver`。
- **删除：** `core/executor.py`、`AGENTOS_SKILL_EXEC_MAX_OUTPUT`。

## 18. 实现记录（2026-11-27）

### 18.1 落地位置

| 部分 | 文件 |
|---|---|
| 领域值类型、渲染、错误 | `harness/domain/sandbox.py` |
| 端口 | `harness/app/sandbox_port.py`：`SandboxDriver`、`SessionSandbox`、`SandboxAccess`、`SandboxCallScope` |
| 编排 | `harness/app/sandbox.py`：`SessionSandboxes`（获取、丢失、句柄）、`CallSandbox`（门面）、`SandboxConfig` |
| 驱动 | `harness/adapters/sandbox/cube/`、`host/`；命令助手 `helper/agentos_cmd.py` 与编解码 `helper/codec.py` |
| 业务域 | `sandbox/`（两张表、服务与脚本），表定义见 `sandbox/models.py` |
| 维护循环 | `runtime/command_watch.py` 的 `SandboxMaintenance`：消费看护与回收消息、补发到期命令、孤儿对账，lifespan 启停 |
| 工具 | `bash.py`（Bash、BashOutput、BashStop、BashList）、Read、Write、Edit、Glob、Grep、SkillRun |
| 模板 | `deploy/cube-template/`（Dockerfile 与注册说明） |
| 测试 | `test_sandbox_helper.py`、`test_sandbox_host_driver.py`、`test_sandbox_pg.py`，替身 `tests/fixtures/fake_sandbox_driver.py`、`local_sandbox.py` |

### 18.2 与本文不同的地方

- **注入路径：** 门面不挂在 `ToolGateway` 上，挂在每个执行的 `RunCalls`（工具网关的 `CallBinding`）上：它本来就持有本执行的网关与围栏。
  `CallBinding` 新增 `sandbox(...)`，网关按调用构造门面；对账在 `resolve_dangling` 里统一补上。`AgentRuntime`、`SubAgentRunner`、
  `TeammateRunner` 各收一个 `sandboxes`（组装根的 `Harness.sandbox_access()`）。
- **`Harness` 字段：** `sandbox_driver` 与 `sandbox_config` 都是工厂，第一次真正用到沙箱时才取。lifespan 启动时主动取一次，
  没配置就启动失败；测试装配默认换成内存替身驱动。
- **端口：** `resume` 返回 `SandboxRef`；新增 `layout(ref)`（host 驱动每台沙箱的路径不同）与 `aclose()`；能力位加 `isolated`，
  `egress_rules` 留到 S5 再加。门面的 `glob`、`grep` 换成通用的 `run_short`：Glob、Grep 在沙箱里用 python3 执行，
  与原先本机实现的语义、输出格式一致，不依赖 ripgrep。`inspect_call()` 不带参数，账本键在作用域里。
- **表：** `sandboxes` 去掉 `version`（条件写按令牌与状态 CAS 已足够），加 `access_token`；`sandbox_commands` 的 `output_tail`
  拆成 `stdout_tail`、`stderr_tail` 加 `omitted_bytes`，加 `watch_after`（前台命令等待窗口加 30 秒宽限之后看护进程才接手）。
- **数据面令牌：** `allow_public_traffic=False` 时 Cube 只在创建响应里给 `trafficAccessToken`，`connect` 的响应里没有。
  令牌随 `SandboxRef` 落 `sandboxes.access_token`，驱动在 `connect` 之后补回句柄（写 SDK 内部字段 `_data`）。待实测：V5 加一项
  「connect 之后数据面是否必须带它」。
- **完成通知：** lead 侧作为第三种输入并进会话域的 `_claim_inputs`（与用户发言、队友消息按到达先后排序，同受自动回合上限）；
  队友侧在 `begin_round` 认领、`end_cycle` 判断未读时一并计入，唤醒规则与收到非 lead 的队友消息相同。通知不写进团队消息表，
  免得出现在团队消息列表里。
- 消费者取得租约后持续看护该命令，驱动轮询间隔与租约时长独立。任务完成或失去租约后结束本次处理。
- **错误：** 沙箱基础设施错误（不可用、容量满、丢失）在工具里以 `error:` 文本返回，回合继续；文件不存在、偏移越界仍按原来
  抛业务异常。工具抛出的异常会让整个回合失败，这是现有行为，没有改。
- **BashStop** 自己写终态（按命令状态 CAS），之后看护进程不会再为这条命令发完成通知。
- **R3：** 删除 `core/executor.py` 后，R3 名单里的 `core.executor` 一并删除；数据层起进程仍由 R2（禁 `subprocess`）拦住。

### 18.3 命令助手的已知限制

- 日志上限按 0.05 秒的间隔检查，写得极快的命令会明显超出（`yes` 配 1 MiB 上限实测写到约 50 MB 才停）。
- 脚本与 stdin 经命令行参数以 base64 传入，Linux 单个参数上限 128 KiB；超过的命令要先写文件再执行。
- 监护进程的命令行里带着脚本与 env，命令运行期间 VM 里其他用户可读，所以 env 里不放密钥（本来也不放）。
- uid 1000 / 1001 已被基础镜像占用时模板构建失败，可用 `--build-arg AGENT_UID / AGENT_RO_UID` 另选。

### 18.4 没做的部分

- S0 实测 V1～V12（V12 已确认：`cubesandbox` 0.8.0 在 Python 3.14 下能安装、导入）。
- 归档层（D5，看 V1）、`SandboxAdminService` 与管理 API。
- cube 驱动的启动自检只校验配置；没有查询模板是否存在。
- 沙箱里命令状态目录的定期 `gc`。
- 按工作区配置出口策略、L7 凭据注入、Volume（S5）。
- Cube 端到端测试（14.5 节）。

## 附录 A：CubeSandbox SDK 能力核对（cubesandbox 0.8.0）

| 能力 | 接口 | 本文用途 | 依据 |
|---|---|---|---|
| 创建 | `Sandbox.create(template, timeout, envs, metadata, network, lifecycle, volume_mounts, config)` | 新建、从快照恢复 | `sandbox.py:271` |
| 连接与恢复 | `Sandbox.connect(sandbox_id, timeout)` | `resume` | README API 表 |
| 暂停 | `sb.pause(wait, timeout, interval)` | 不直接用，交给 `lifecycle` | README |
| 空闲自动暂停与恢复 | `lifecycle={"on_timeout": "pause", "auto_resume": True}` | 10.3 节 | quickstart auto-resume |
| 销毁 | `sb.kill()` | `destroy` | README |
| 快照 | `create_snapshot(mode="full"/"fs-only")`、`list_snapshots`、`delete_snapshot`、`rollback` | 归档 | `sandbox.py:853` 起 |
| 分叉 / 克隆 | `sb.fork(count)`、`sb.clone(n)` | 不用（未来可做「从当前会话分叉」） | README |
| 前台命令 | `sb.commands.run(cmd, timeout, cwd, envs, user)` | 命令助手调用、`exec` | `_commands.py:240` |
| PTY | `sb.pty`（可断开重连、kill、send_stdin） | 不用 | `_pty.py` |
| 文件 | `files.read(format="stream")`、`write`、`write_files`、`list`、`stat`、`exists`、`remove`、`make_dir`、`watch_dir` | 文件工具、技能物化 | `_filesystem.py` |
| 出口策略 | `allow_internet_access`、`network={"allow_out", "deny_out", "rules", "allow_public_traffic"}`、`update_network` | 11.3 节 | README 网络策略、`sandbox.py:721` |
| 持久化卷 | `Volume.create/connect/list/destroy`、`VolumeMount(read_only=True)` | 扩展点 | README |
| 宿主机目录挂载 | `metadata={"host-mount": …}` | 不用（集群远端，宿主机路径无意义） | README |
| 列表与健康检查 | `Sandbox.list()`、`list_v2()`、`health()` | 对账、启动自检 | README |
| 远程访问 | `Config(proxy_node_ip=…)`（`IPOverrideTransport`） | 后端不在集群节点上时 | README DNS 绕过 |
| 异常 | `SandboxNotFoundError`、`TemplateNotFoundError`、`ApiError`、`AuthenticationError` 等 | 6.1 节映射 | `_exceptions.py` |
| 运行时形态 | 同步：`requests` + `httpx`；`requires-python>=3.9` | 专用线程池 | `pyproject.toml`、`sandbox.py` |
