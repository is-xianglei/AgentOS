# AgentOS MCP 接入设计

> 状态：设计稿（2026-11-11），M0～M3 已实现（M1、M2、M3 于 2026-11-13 完成），M4 待实现，阶段见第 13 节。拍板过的决策记在第 14 节，并已写入正文。实现阶段细化出的签名回写到本文。
> 上位文档：[agent-architecture.md](agent-architecture.md)（分层规则、端口约定、组装根）。本文只写 MCP 的增量。
> 本文推翻了上位文档和 CLAUDE.md 里关于 MCP 的几条预设，具体列在第 15 节；M0 开始时同步修改那几处，
> 修改之前以本文为准。其余分层规则仍以上位文档为准。
> 调研依据：HugAgentOS 源码、8 个 Agent 框架、5 个多租户平台、MCP 规范 2026-07-28，出处见附录 A。

## 术语

| 术语 | 含义 |
|---|---|
| MCP server | 按 MCP 协议对外提供工具的远程服务。例如 GitHub 的 MCP server 提供「建 issue」「查 PR」等工具。AgentOS 是连接它的客户端 |
| server | 本文里指工作区中配置好的一个 MCP server，即 `mcp_servers` 表的一行：地址、认证方式、审批模式、工具过滤 |
| server_key | 添加 server 时起的短标识，如 `github`、`jira`，工作区内唯一。它是工具名的中段：GitHub server 的 `create_issue` 工具，发给模型时叫 `mcp__github__create_issue`。创建后不能改，因为权限规则和审批记录都按工具名保存，改了就对不上 |
| 共享 server / 私有 server | 共享 server 由管理员配置，工作区成员都能用；私有 server 由成员自己配置，只有本人能看到和使用（7.2 节） |
| 作用域工具 | 随工作区和用户变化的工具，目前就是 MCP 工具。内置工具是进程级的，对所有人都一样 |
| 授权分区 | 凭证归谁：共享 server 的静态请求头归工作区（`ws:{id}`），OAuth token 和私有 server 的凭证归用户（`user:{id}`）。连接池和缓存都按它隔离 |

## 0. 结论速览

- AgentOS 作为 **MCP 客户端**，按工作区接入远程 MCP server。远程工具包装成领域层的 `Tool`，
  与内置工具走同一条审核、执行、落库、SSE 链路。本期不把 AgentOS 暴露成 MCP server。
- server 分两种：管理员配置、全工作区共用的共享 server，以及成员自己配置、只有本人可见的私有 server。
- 沿用 harness 的六边形分层（端口与适配器）：
  - 领域层新增 `harness/domain/mcp.py`：命名算法、注解到审核策略的映射、server 配置值类型，全是纯函数。
  - 应用层新增出站端口 `ScopedToolProvider`（按身份异步列工具）、`McpServerConnector`（探测与授权）和 `McpServerRegistry`（配置读写），
    新增编排 `TurnToolResolver`（每回合解析工具集）和入站服务 `McpAdminService`（管理入口）。
    应用层不认识 MCP SDK。
  - 适配层新增 `harness/adapters/mcp/`，这是全仓唯一导入 `mcp` SDK 的地方，包含：
    连接池、结果转换、带 SSRF 防护的出站 HTTP，以及 OAuth（token 读取、持租约刷新、两段式授权）。
  - 业务域新增 feature 包 `mcp_server/`：server 配置、凭证、OAuth token 的持久化与管理接口。
    **包名不能叫 `mcp`**，否则会遮蔽 SDK。
  - 组装根持有进程级的 MCP 运行时单例（惰性创建，在 lifespan 里关闭）；`Harness` 新增作用域工具来源字段。
- 工具集从「进程级、静态」变为「平台工具（静态）+ 作用域工具（每回合异步解析）」。
  作用域工具在后台执行体里每回合解析一次，并冻结到回合配置。
- 只支持 Streamable HTTP，不对用户开放 stdio。
- 工具名为 `mcp__{server_key}__{tool}`：不超过 64 字符，只含 `[A-Za-z0-9_-]`，由 (server_key, 原名) 唯一决定，
  不受同一 server 上其他工具的影响。清洗有损或超长时，加上由原名算出的哈希后缀。
- 审批：server 级三档模式，默认全部需要审批。只有管理员显式选择「信任注解」时，注解才参与判定；
  工作区权限规则照旧可以覆盖。
- 必须先做前置重构 M0，分三件事：
  - 按名查策略的来源，从「进程级工具集」改成「本回合的策略全集」，即平台工具加上本回合解析出的全部作用域工具，**不按档位裁剪**；
  - 作用域工具对象能一路传到子代理、队友和委派；
  - `Tool.execute` 和 `ToolService.run` 改为返回 `ToolOutput`，用来承载 `is_error`。

  M0 不改变任何对外行为，七份黄金测试的期望字面量保持不变。需要改动的测试驱动段在 12.3 节逐条列出，并写明理由。

## 1. 目标与非目标

目标：
1. 工作区 owner/admin 配置共享 server（地址、认证、审批模式、工具过滤），工作区成员在对话中使用；
   成员也可以配置只有自己可见的私有 server（7.2 节）。
2. 默认 Agent 和自建 Agent 都能调用 MCP 工具。自建 Agent 按 server 绑定，可选再配工具白名单。
3. MCP 工具经现有 `ToolCallReviewer` 审核；需要审批时，走现有的 ask 挂起与恢复。
4. 支持两种认证：静态请求头（工作区共享）和 OAuth 2.1（按用户授权）。
5. 任何一个 server 不可用都不影响回合，本回合只是缺少它的工具。
6. 多实例部署不需要会话亲和。凭证明文存储（7.1 节），不进日志，接口不回显。

非目标（本期不做，部分列入后续阶段）：
- 把 AgentOS 暴露为 MCP server；MCP 市场、server 版本管理与审核提交。
- stdio 传输和用户自定义命令；旧的 HTTP+SSE 传输（规范已标为 Deprecated）。
- sampling、roots、logging（规范 2026-07-28 已弃用这三项）。
- resources、prompts 能力；把工具结果里的图片发给模型。
- 渐进式工具发现（工具很多时先只给模型一个检索工具，按需再加载工具定义）。本期工具数量靠 server 绑定和
  `tool_allowlist` / `tool_denylist` 控制，出处见附录 A。

## 2. 六边形视图

MCP 接入不新开架构，只是在 harness 这个六边形上新增一个驱动端口（`McpAdminService`）和三个被驱动端口
（`ScopedToolProvider`、`McpServerConnector`、`McpServerRegistry`）。
里圈是领域层，中圈是应用层，外圈是适配器。依赖一律指向里圈，SDK 只出现在最外圈。

```text
        ┌───────────────── 驱动侧适配器（入站） ─────────────────┐
        │ session/api.py      发消息、答复审批                    │
        │ mcp_server/api.py   server 管理、探测、OAuth 授权       │
        │ main.py lifespan    关闭 MCP 运行时                     │
        └──────┬──────────────────────┬──────────────────────────┘
               ▼                      ▼
        AgentService            McpAdminService                    ← 应用层入口（驱动端口）
               │                      │
        runtime/（编排层）            │
               ▼                      │
        TurnToolResolver              │                            ← 应用层编排
               │                      │
     ┌─────────┴──────┐        ┌──────┴────────────┐
     ▼                ▼        ▼                   ▼
 ToolProvider   ScopedToolProvider  McpServerConnector  McpServerRegistry   ← 被驱动端口（harness/app）
     │                │        │                   │
     ▼                ▼        ▼                   ▼
 BuiltinTool-   McpToolProvider  McpConnector     McpServerService         ← 适配器 / 业务域
 Provider             └────┬─────┘                 │（mcp_server/）
                           ▼                       ▼
            McpRuntime（进程单例：连接池、共享响应缓存、      PostgreSQL
            带 SSRF 防护的出站 HTTP、OAuth token 刷新）
                           ▼
                  远程 MCP server（Streamable HTTP）

 领域层 harness/domain：Tool、ToolPolicy、ToolOutput、mcp.py（命名、注解→策略）；所有层都依赖它，它不依赖任何层
```

| 角色 | 位置 | 内容 |
|---|---|---|
| 领域层 | `harness/domain/mcp.py`（新）、`tool.py`（改） | `mcp.py`：命名算法、注解到 `ToolPolicy` 的映射、server key 校验、`McpToolRef`；`tool.py`：`ToolOutput`、`ToolScope`、`ToolBinding` 与 `select_scoped`、`ScopedGrant`（这几项 M0 就要用） |
| 应用层：驱动端口 | `harness/app/mcp_admin.py`（新） | `McpAdminService`：server 增删改、探测、工具列表、OAuth 发起与完成 |
| 应用层：编排 | `harness/app/tool_resolver.py`（新） | `TurnToolResolver`：合并平台工具与作用域工具，产出本回合的策略全集、可见集和故障清单 |
| 应用层：被驱动端口 | `harness/app/ports.py`（改）、`harness/app/mcp_port.py`（新） | `ScopedToolProvider`、`McpServerConnector`、`McpServerRegistry` |
| 适配层 | `harness/adapters/mcp/`（新） | 全仓唯一导入 `mcp` SDK 的包，内容见第 5 节 |
| 业务域 | `mcp_server/`（新 feature 包） | ORM、Repository、`McpServerService`、HTTP 路由；不做网络 I/O |
| 组装根 | `harness/bootstrap.py`（改） | `mcp_runtime()` 进程单例、`Harness.scoped_tools` / `mcp_connector`、`mcp_admin_service(db, ...)` |
| 编排层 | `runtime/`（改） | 回合开始时解析工具，把作用域工具传给子执行，挂起时记录 `mcp_refs`，恢复时核对；不导入任何 MCP 相关模块 |

依赖规则（新增的静态检查见第 12 节）：
- `mcp` SDK 只能在 `harness/adapters/mcp/` 导入，规则同 anthropic / openai。实测 `import mcp` 会连带加载
  starlette、uvicorn、httpx2，放进应用层或领域层会破坏现有的分层检查。
- `mcp_server/` 是普通 feature 包，遵守 API → Service → Repository。它只做持久化和业务规则，
  不导入 SDK，也不导入 `harness.adapters`；需要网络的用例由应用层的 `McpAdminService` 编排。
- `McpAdminService` 经 `McpServerRegistry` 端口读写 server 配置。实现是 `mcp_server/actions.py` 的
  `McpServerGatewayRegistry`：每个方法经请求的工作单元网关执行 `mcp_server/service.py` 末尾的一个事务脚本
  （docs/short-transaction-design.md §18 第 10 步）。设这个端口是为了让应用层测试可以换成内存替身。
- 适配器 `McpToolProvider` 不持有回合的数据库会话：每回合解析时，经组装根注入的独立网关执行读脚本
  `list_usable_servers` 读配置和凭证，读完事务即结束，不占用回合的事务。
  这和 `BuiltinMemoryProvider` 不同，后者直接用调用方传进来的 db。

## 3. 领域层（harness/domain）

全部是纯函数和不可变值类型：不做 I/O，不读配置，不读进程状态，不导入 `mcp` SDK。

### 3.1 `tool.py` 的改动

```python
@dataclass(frozen=True)
class ToolOutput:
    """工具执行结果。is_error 表示执行失败，但失败内容仍交给模型自行纠正（MCP isError 也走这里）。"""
    text: str
    is_error: bool = False

    @classmethod
    def ok(cls, text: str) -> ToolOutput: ...
    @classmethod
    def error(cls, text: str) -> ToolOutput: ...

class Tool(ABC):
    ...
    source: str | None = None        # 新增：None 表示内置；MCP 工具为 "mcp:{server_key}"
    @abstractmethod
    async def execute(self, arguments: dict[str, Any], ctx: ToolContext) -> ToolOutput: ...

@dataclass(frozen=True)
class ToolScope:
    """解析作用域工具所需的身份，由运行时从可信的回合身份构造。"""
    workspace_id: int
    user_id: int
```

- `source` 用 None 表示内置工具，和 `ToolInfo.source`、`tool_calls.source` 采用同一种表示，不需要来回映射。
- `ToolScope` 只放身份。按档位和 Agent 绑定选择哪些工具，由 `ToolBinding` 表达（见 6.2 节）。
  这样同一个身份解析出的「策略全集」可以在一个回合里共用。
- `PydanticTool.run` 仍返回 `str`，由 `PydanticTool.execute` 包成 `ToolOutput.ok(...)`，参数校验失败的提示文本也用 `ok`。
  26 个内置工具的实现和描述一律不改，`tool_spec` 黄金测试不受影响。
- `ToolOutput` 已在 M0a 落地，放在 `harness/domain/tool.py`，`ToolContext` 之前。`Tool.source` 和 `ToolScope` 在 M0b 落地：
  `source` 是 `Tool` 的类属性，默认 None；`ToolScope` 与 `ToolBinding`、`ScopedGrant`、`select_scoped` 一起放在
  `tool.py` 末尾的「作用域工具」一节。
- 主路径 `execute_one`（`runtime/tool_execution.py:207,219`）和子代理路径（`runtime/subagent.py:626-636`）的 `is_error` 现在都写死为 False。
  改成取 `ToolOutput.is_error` 后，内置工具在任何情况下都得到 False，行为不变。
  `ToolService` 自己生成的能力拒绝和 Hook 拦截文本（`tools/service.py:397-420,452-456`）**继续用 `ok`**，不改变现有输出。
- `ToolResult.content` 仍是 `str`。MCP 结果中的非文本内容由适配器转成文本（见 5.5 节），
  图片进模型属于后续阶段，届时再扩展 content 的类型。

### 3.2 `mcp.py`（新）

```python
SERVER_KEY_PATTERN = r"^[a-z](?:_?[a-z0-9])*$"  # 小写字母开头，不允许连续或结尾下划线
SERVER_KEY_MAX = 24                               # 工作区内唯一，不可修改；决定工具名前缀
MODEL_TOOL_NAME_MAX = 64                        # 取两家上限中较小的：OpenAI Chat Completions 为 64
MCP_PREFIX = "mcp__"

class ApprovalMode(StrEnum):
    ALWAYS = "always"               # 每次调用都需要审批（默认）
    TRUST_ANNOTATIONS = "trust_annotations"  # 按注解推导：只读免审，其余需审批
    NEVER = "never"                 # 全部免审（仅限可信的内部 server）

@dataclass(frozen=True)
class McpToolAnnotations:
    """MCP ToolAnnotations 的领域投影。None 表示 server 没给，判定时按规范默认值处理。
    只保留参与判定的两项；idempotentHint、openWorldHint 本期不影响任何行为，不建模。"""
    read_only: bool | None = None
    destructive: bool | None = None

@dataclass(frozen=True)
class McpToolRef:
    """模型可见名到远程工具的路由键。调用时用 remote_name，不反解 model_name。"""
    server_id: int
    server_key: str
    config_rev: int
    remote_name: str
    model_name: str
    schema_sha256: str              # inputSchema 规范化序列化后的摘要，挂起快照核对用

@dataclass(frozen=True)
class McpToolNaming:
    names: dict[str, str]               # 原名 → 模型名，已去掉相撞的工具，按原名排序
    collided: tuple[str, ...] = ()      # 模型名相撞（含原名重复）被剔除的原名，调用方记 invalid fault

def model_tool_names(server_key: str, remote_names: Iterable[str]) -> McpToolNaming:
    """把一个 server 的工具原名映射为模型可见名，结果与输入顺序无关；server_key 不合法时抛中文异常。"""

def requires_approval(mode: ApprovalMode, annotations: McpToolAnnotations) -> bool:
    """审批模式与注解 → ToolPolicy.requires_approval。"""

def mcp_tool_policy(model_name: str, *, requires_approval: bool) -> ToolPolicy:
    """MCP 工具的能力策略：category="mcp"，callable_profiles = ALL_PROFILES_AND_DELEGATE
    （即全部 7 个档位，含 orchestrator 和 delegate），bindable_profiles 为空。
    哪些档位能看到 MCP 工具由 ToolBinding 决定（见 6.2 节），不靠档位策略。Agent 按 server 绑定，
    不经 tools 表的 tool_id 绑定，所以不需要 bindable。"""

def validate_server_key(server_key: str) -> str: ...           # 不合法抛中文 AgentException，合法原样返回
def mcp_source(server_key: str) -> str: ...                    # "mcp:{server_key}"
def schema_digest(schema: Mapping[str, Any]) -> str: ...       # 键排序、紧凑分隔后的 SHA-256
def validate_static_headers(headers: Mapping[str, str]) -> None: ...  # 8.1 节的请求头规则，错误不带值
```

M1a 落地的签名（`harness/domain/mcp.py`）：
- `model_tool_names` 不返回 `dict`，改返回 `McpToolNaming`，把第 5 条「碰撞两个都剔除」的结果交给调用方记 fault，领域层不记日志。
- 值类型（4.1 节提到的三项，外加 `McpServerEntry`、`McpToolSummary`、`McpAuthType`）：

```python
class McpAuthType(StrEnum): NONE = "none"; STATIC_HEADERS = "static_headers"; OAUTH = "oauth"

@dataclass(frozen=True)
class McpServerConfig:
    server_id: int | None                 # None 表示尚未落库（创建前的探测）
    workspace_id: int
    owner_user_id: int | None             # None 为共享 server
    server_key: str
    url: str
    auth_type: McpAuthType = McpAuthType.NONE
    approval_mode: ApprovalMode = ApprovalMode.ALWAYS
    tool_allowlist: tuple[str, ...] = ()
    tool_denylist: tuple[str, ...] = ()
    call_timeout_seconds: float | None = None
    config_rev: int = 1
    is_enabled: bool = True
    # is_private / source 属性；require_id()、allows(remote_name)、call_timeout(global_cap) 方法

@dataclass(frozen=True)
class McpSecret:                          # 只经 McpSecret.from_headers(...) 构造，构造时按 8.1 节校验；repr 不输出值
    headers: tuple[tuple[str, str], ...]

@dataclass(frozen=True)
class McpServerEntry:                     # McpServerSource 的返回元素：配置加凭证
    config: McpServerConfig
    secret: McpSecret | None = None

@dataclass(frozen=True)
class McpToolSummary:                     # tools_snapshot 的元素，to_dict() 即落库形状
    name: str; description: str; input_schema_sha256: str; annotations: McpToolAnnotations

@dataclass(frozen=True)
class McpProbeResult:                     # success(...) / failure(error) 两个工厂方法
    ok: bool
    error: str | None = None
    server_name: str | None = None
    server_version: str | None = None
    protocol_version: str | None = None
    tools: tuple[McpToolSummary, ...] = ()
```

- 授权分区（5.2 节）：`workspace_partition(id) -> "ws:{id}"`、`user_partition(id) -> "user:{id}"`，以及
  `auth_partition(config, *, workspace_id, user_id) -> str`：私有 server 取 `user:{owner_user_id}`，共享 server 的 OAuth 取
  `user:{user_id}`（M3 已接入），共享 server 的静态请求头和无认证取 `ws:{workspace_id}`。身份与配置不符（跨工作区、别人的私有 server）
  抛中文 AgentException，不回落。

**命名算法 `model_tool_names`**（参考 codex `codex-mcp/src/tools.rs` 与 openai-agents `mcp/util.py`）：

1. 清洗：原名中 `[A-Za-z0-9_-]` 以外的字符（包括 `.`）一律替换为 `_`，结果记为 `clean`。
2. 拼接：`candidate = f"mcp__{server_key}__{clean}"`。
3. 只要满足以下任一条件，就在末尾加后缀 `_{h}`，其中 `h = sha1(remote_name).hexdigest()[:8]`：
   - 清洗有损，即 `clean != remote_name`；
   - `candidate` 超过 64 个字符。这种情况先从右侧截短 `clean`，再加后缀，保证总长不超过 64。
4. 一个工具的模型名**只由 `(server_key, 它自己的原名)` 决定**，与同一 server 上的其他工具无关，也与 server 返回工具的顺序无关。
   这样 server 新增或删除工具时，已有工具的模型名不会变，按模型名配置的权限规则（9.1 节）也不会悄悄失效。
5. 同一 server 内两个原名算出相同的模型名，比如 `a.b` 和 `a_b_{同样的哈希}` 这种极端情况，就把这两个工具都剔除，
   记一条 invalid fault 和一条日志，不靠重新哈希来消歧。重新哈希会让模型名依赖整组工具，违背第 4 条。
6. `server_key` 最长 24 个字符，前缀 `mcp__{key}__` 因此最多 31 个字符，给工具名留出至少 33 个字符。

这样做的结果：
- 模型名可以直接当 `ToolSet` 的唯一键。内置工具不以 `mcp__` 开头，不会和内置工具撞名。
- 两个不同的 server_key 不可能产生相同的模型名：前缀里用 `__` 分隔，而 server_key 里不允许出现 `__`
  （`SERVER_KEY_PATTERN` 不允许连续下划线，也不允许以下划线结尾）。
- 路由只查映射表，不对模型名做字符串拆分。

**审批推导 `requires_approval`**：

| 模式 | 规则 |
|---|---|
| `always` | 一律需要审批 |
| `never` | 一律不需要审批 |
| `trust_annotations` | `destructive is True` 需要审批；否则 `read_only is True` 不需要审批；其余情况按规范默认值（destructive 和 open_world 缺省都为 true）需要审批，也就是只有显式标了只读的工具才免审 |

规范要求把来自不可信 server 的注解视为不可信，所以注解只在管理员显式选择 `trust_annotations` 时才用。
私有 server 的审批模式由创建者自己选，三档都可以，只影响本人。
`idempotentHint` 本期不影响任何行为：超时一律判为「结果未知」，不自动重试（见 5.4 节）。
工作区权限规则（`permission_rules`）对 MCP 工具同样生效，而且优先级高于这里推导出的默认值。
推导结果在每回合解析工具时现算，不进工具目录缓存，所以管理员改了审批模式，所有实例从下一回合起都会生效。

## 4. 应用层（harness/app）

应用层只认端口，不认识 MCP SDK，也不认识 `mcp_server` 包里的 ORM。

### 4.1 被驱动端口

`ports.py` 新增 `ScopedToolProvider`；`ToolProvider` 保持同步、无参数，只给内置这类进程级来源用。

```python
class ScopedToolProvider(ABC):
    """按身份异步列出工具的来源（MCP）。每回合调用一次，结果冻结进回合配置。
    返回该身份能用的全部工具，不按档位和绑定裁剪；超时由实现按来源内部的单个 server 控制。"""

    @property
    @abstractmethod
    def name(self) -> str: ...      # M0b 补上：整个来源失败或超时时，解析器记进 fault 的 source

    @abstractmethod
    async def list_tools(self, scope: ToolScope) -> ScopedTools: ...

@dataclass(frozen=True)
class ToolSourceFault:
    """某个来源本回合不可用的原因，只放能给用户看的文本，不放异常细节和凭证。"""
    source: str                  # "mcp:{server_key}"；整个来源失败时为 ScopedToolProvider.name
    server_id: int | None        # 前端据此发起授权或跳到管理页；后台不预先生成授权地址；来源整体失败时为 None
    kind: Literal["unavailable", "auth_required", "timeout", "invalid"]
    message: str                 # 中文，可以直接展示

@dataclass(frozen=True)
class ScopedTools:
    tools: tuple[Tool, ...]
    faults: tuple[ToolSourceFault, ...] = ()
```

不另设 `ToolProvider.list_tools(scope)` 的异步版本，原因是：
- 内置工具是进程级的纯内存对象，启动时还要用同一份清单同步工具目录和官方预置。改成异步会把 lifespan、
  `platform_tools()` 这些同步调用点全部牵连进去。
- 两类来源的生命周期不同：一个是进程级、全局唯一的静态集合，另一个是按回合、按身份解析的动态集合。
  分成两个端口，这个区别在类型上就能看出来。

`mcp_port.py`（新）放 MCP 专属、不涉及 SDK 类型的端口：

```python
class McpServerConnector(ABC):
    """对远程 server 的一次性动作：探测、OAuth 的两个半程、缓存失效。连接池与目录缓存不在这里暴露。"""

    async def probe(self, config: McpServerConfig, secret: McpSecret | None) -> McpProbeResult: ...
    async def begin_oauth(self, config: McpServerConfig, *, workspace_id: int, user_id: int) -> str: ...
    async def complete_oauth(self, callback: OAuthCallback, *, workspace_id: int, user_id: int) -> int: ...
    async def invalidate(self, server_id: int) -> None: ...   # 配置变更后让本进程的缓存和连接失效

class McpServerRegistry(Protocol):
    """server 配置的读写，McpServerService 结构化满足；方法签名以它为准，阶段 M1 回写到本文。"""
```

- `begin_oauth` 返回授权地址，流程状态由适配器写进 Redis。
- `OAuthCallback(state, code, iss)` 是前端从授权回跳地址上取下、再转交给后端的参数。
  `complete_oauth` 核对 state 里记录的工作区和用户与当前登录身份是否一致，成功后返回 server_id（流程见 8.2 节）。
- `invalidate` 只作用于当前进程。其他实例靠 `config_rev` 变化让旧键自然失效：每回合解析时都会读取最新的 `config_rev`。

`McpServerConfig`（地址、认证方式、审批模式、工具过滤、超时、`owner_user_id`）、`McpSecret`（静态请求头）、
`McpProbeResult`（server 信息、工具清单摘要、错误）都是领域值类型，放在 `harness/domain/mcp.py`。

M1a 落地（`harness/app/mcp_port.py`）：
- `McpServerConnector` 只有 `probe` 和 `invalidate` 两个抽象方法，OAuth 的两个半程留到 M3（已加，见本节末尾 M3 落地）；`McpServerRegistry` 在 M1b 加入（见本节末尾）。
  `probe` 失败不抛异常，结果里带中文错误；只有地址不合法（SSRF 校验不通过）抛中文 AgentException，属于调用方输入错误。
- 新增窄接口 `McpServerSource`，是 `McpToolProvider` 唯一的数据来源，**M1b 由 mcp_server 域按它实现**：

```python
class McpServerSource(Protocol):
    """按身份列出可用 server 配置与凭证的窄接口，M1b 由 mcp_server 域实现。

    返回 scope 所在工作区已启用的共享 server，加上 scope.user_id 本人的私有 server；
    server_id 一律非空。实现自己开短数据库会话，读完即关，不占用回合的事务。
    """

    async def list_servers(self, scope: ToolScope) -> Sequence[McpServerEntry]: ...
```

  放在应用层而不是适配层：mcp_server 域不能导入 `harness.adapters`（12.1 节），而它要满足这个协议、构造 `McpServerEntry`。
  实现是 `mcp_server/actions.py` 的 `McpServerCatalog`，每次经不属于任何执行的网关执行一个读脚本（第 10 步前半起，
  不再经 run_sync 转发给绑定会话的 `McpServerService`）。第 2 节说的「经 `session_factory` 开短会话」由网关负责，
  适配器只认这个协议。

M3 落地（`harness/app/mcp_port.py`、`harness/domain/mcp_oauth.py`）：
- `McpServerConnector` 新增五个抽象方法：`begin_oauth(config, *, workspace_id, user_id) -> str`；
  `complete_oauth(callback, *, workspace_id, user_id, config_for) -> McpOAuthGrant`，比上文多了 `config_for(server_id)`：
  state 里只有 server_id，换 token 的请求要按该 server 的地址规则走 SSRF 防护，配置由 `McpAdminService` 经 registry 取（看不到即 404）；
  返回值不是上文的 `int` 而是 `McpOAuthGrant(server_id, config_rev, token)`：连接器只做网络动作，token 由 registry 写进请求事务；
  `refresh_oauth_snapshot(config, user_id, token) -> bool`（授权成功后拉清单回写快照）；`forget_user(server_id, user_id)`（撤销后本进程缓存作废）。
- 新增两个端口：
  - `McpOAuthStore`（`Protocol`）：`get_client` / `save_client` / `get_token` /
    `refresh_token_leased(server_id, user_id, stale_access_token, refresh)` / `invalidate_token(server_id, user_id, access_token) -> bool` /
    `record_tools_snapshot(server_id, config_rev, tools) -> bool`。实现是 `mcp_server/actions.py` 的
    `McpOAuthCatalog(uow: DetachedUnitOfWork, *, refresh_timeout, lease_owner)`，经不属于任何执行的工作单元网关（组装根 `detached_unit_of_work`，脚本直接返回值）
    每次调用开独立短事务并提交；适配器只认这个协议。刷新租约见 8.2 节第 2 条。
  - `OAuthStateStore`（ABC）：`put(state, pending, *, ttl_seconds)`、`take(state)`（一次性读删）、`aclose()`。实现见 8.2 节末尾。
- `McpServerRegistry` 新增 `require_oauth_server` / `save_oauth_token` / `revoke_oauth_token`（签名见第 7 节 M3 落地）。
- 领域值类型放在新模块 `harness/domain/mcp_oauth.py`：`McpOAuthToken`（凭证字段不进 repr，`payload()` 即落库形状）、`McpOAuthClient`、
  `McpOAuthPending`（state 记录）、`OAuthCallback(state, code, iss)`（code 不进 repr）、`McpOAuthGrant`、`McpOAuthStatus` / `McpOAuthAuthorization`
  （接口回显的授权状态）、`McpTokenRefresh` 回调类型、`oauth_authorization(token, now)`，以及回跳地址与 CIMD 文档的纯函数。当前时间由调用方传入。
  `McpServerEntry` 新增 `oauth_token`（repr 不输出），`McpProbeResult` 新增 `tools_listed` 与工厂 `metadata_only()`，`McpServerView` 新增 `oauth`。

M1b 落地（`harness/app/mcp_port.py`、`harness/domain/mcp_config.py`）：
- **`McpServerSource` 的生产实现**是 `mcp_server/actions.py` 的 `McpServerCatalog(uow)`：每次 `list_servers(scope)`
  经不属于任何执行的网关执行读脚本 `list_usable_servers`（调 `McpServerService.list_usable`）读配置与凭证。放在 mcp_server 包而不是
  组装根旁边：它只依赖本域脚本和应用层端口，不碰适配器；组装根只负责注入网关。
- **`McpServerRegistry`** 是 `Protocol`，实现是 `mcp_server/actions.py` 的 `McpServerGatewayRegistry(uow)`：每个方法经请求的网关
  执行一个事务脚本（docs/short-transaction-design.md §18 第 10 步），探测在两次工作单元之间、不持有事务。工作区和当前用户按参数传入，
  与仓库里其他 Service 的写法一致；看不到的 server（别人的私有 server、别的工作区、已删除、普通成员眼里停用的共享 server）一律 404：

```python
class McpServerRegistry(Protocol):
    async def list_servers(self, workspace_id: int, actor_user_id: int) -> list[McpServerView]: ...
    async def get_server(self, workspace_id: int, actor_user_id: int, server_id: int) -> McpServerView: ...
    async def prepare_create(self, workspace_id: int, actor_user_id: int, draft: McpServerDraft) -> None: ...
    async def create_server(self, workspace_id: int, actor_user_id: int, draft: McpServerDraft,
                            probe: McpProbeResult) -> McpServerView: ...
    async def load_for_write(self, workspace_id: int, actor_user_id: int, server_id: int) -> McpWritableServer: ...
    async def apply_update(self, workspace_id: int, actor_user_id: int, server_id: int,
                           update: McpServerUpdate, probe: McpProbeResult | None) -> McpServerView: ...
    async def delete_server(self, workspace_id: int, actor_user_id: int, server_id: int) -> None: ...
    async def record_probe(self, workspace_id: int, actor_user_id: int, server_id: int,
                           probe: McpProbeResult, base_rev: int) -> McpServerView: ...
```

- 端口用到的值类型放在领域层新模块 `harness/domain/mcp_config.py`，应用层因此不认识 ORM，业务域也不认识 HTTP Schema。
  都是纯函数和不可变值类型：
  - `McpServerDraft.create(...)`：新建输入。构造时完成规范化与校验，包括 `validate_server_key`、`canonical_server_url`、请求头、过滤名单、超时；
    凭证不进 repr。`probe_config(...)` 给出创建前探测用的配置。
  - `McpServerChanges`：更新时只含显式提交字段的 TypedDict。
  - `plan_update(current, changes) -> McpServerUpdate`：算出更新后的配置。规则如下：
    - server_key 不可改，不能在共享和私有之间切换；
    - 请求头的值为 `********` 时沿用原值；
    - 地址、认证（含请求头）、过滤、超时、启用状态任一变化，`config_rev` 加一；
    - 只有地址或认证变化才要重新探测（`needs_probe`）。
  - `McpServerView`：展示视图，不含凭证；`writable` 表示当前用户能否修改，`header_names` 只在读过凭证表的写操作里填。
  - `McpWritableServer(view, secret)`：写操作读到的配置与凭证。
  - `diff_tools(before, after) -> McpToolDiff(added, removed, schema_changed)`：按原名比较，schema 变化按 `input_schema_sha256` 判断。
  - `list_server_tools(config, tools)`：管理界面的工具展示，与回合用同一套命名、过滤和审批推导。
  - `canonical_server_url`、`merge_secret_headers`、`masked_headers`、`redact_url_query`。
- `harness/domain/mcp.py` 补了 `server_key_of(tool_name)`，从模型名取出 server_key，不是 MCP 工具名时返回 None，权限规则校验用；
  另补了 `McpToolSummary.from_dict`、`McpToolAnnotations.from_dict`，用来还原 `tools_snapshot`。
  `validate_server_key`、`validate_static_headers` 的错误改为 400：它们校验的是调用方输入，原来的默认值 500 不对。

### 4.2 编排：`TurnToolResolver`

两者都在 `harness/app/tool_resolver.py`（M0b 落地）。

```python
@dataclass(frozen=True)
class ResolvedScope:
    """一个身份在本回合解析出的作用域工具，同一回合的主执行和子执行共用。"""
    policies: ToolSet                       # 策略全集：平台工具 + 本身份的全部作用域工具，不裁剪
    scoped: tuple[Tool, ...]                # 本身份的全部作用域工具，按模型名排序
    faults: tuple[ToolSourceFault, ...] = ()

    @classmethod
    def platform_only(cls, platform: ToolSet) -> ResolvedScope: ...   # 无作用域来源时用：policies 就是 platform

class TurnToolResolver:
    def __init__(self, platform: ToolSet, sources: Sequence[ScopedToolProvider],
                 *, total_timeout: float) -> None: ...

    async def resolve(self, scope: ToolScope) -> ResolvedScope: ...
```

- **为什么要把 `policies` 和可见集分开**：
  - 现在的审核员和执行层是故意按「完整工具集」查策略的，见 `policy_reviewer.py:160-162` 和 `tools/service.py:253-255` 的注释：
    被裁掉的工具如果按可见集去查，会被当成未知工具，从而跳过能力检查。
  - 黄金用例 `subagent/skill_in_allowlist` 固化了这个行为：Explore 子代理调用不在自己可见集里的 SkillRun 时，
    能力检查放行，调用交给网关。
  - 所以按名查策略只能查 `policies`。对内置工具，它就是进程级工具集，查出的结论和现在完全一样；
    对 MCP 工具，它能查到这个身份可以使用的全部 MCP 工具。
- **可见集仍然叫 `TurnConfiguration.tools`**，不改名：`test_model_request_golden.py:698` 用 `replace(runtime.configuration, tools=...)`
  替换可见集，改名会打破这份黄金测试。`TurnConfiguration` 只新增两个字段：`policies` 和 `scoped: ResolvedScope`。
  `scoped` 实际落地为必填字段、不设 dataclass 默认值，和 `policies` 一样只在 `_assemble` 里填：
  `ResolvedScope.platform_only(...)` 需要平台工具集作参数，写不成字段默认值；仓库里也没有在 `_assemble` 之外构造它的地方，
  黄金测试只用 `replace(...)`，不受影响。「默认 `platform_only`」落在入参上：`resolved` 为 None 时 `_assemble` 用
  `ResolvedScope.platform_only(tools)`。
  `policies` 在 M0a 落地为必填字段，由 `_assemble` 填入裁剪之前的工具集，不能默认等于可见集 `tools`，
  否则又回到「被裁掉的工具查成未知工具」；签名见 6.1 节第 1 步。
- **`resolve` 只管解析，不管裁剪**：
  - 各个来源并发解析，总时长上限是 `total_timeout`。单个 server 的超时由 `McpToolProvider` 自己控制（5.3 节），
    一个慢 server 不会拖垮其他 server。超时或失败只记一条 fault，不会让回合失败。
  - 按档位、模式和 Agent 绑定来裁剪可见集，仍然放在现有的 `TurnConfiguration._assemble`（`runtime/turn_config.py:121-188`）
    和 `tools_for_mode` 里。`_assemble` 多接收一个 `ResolvedScope` 参数，用 `select_scoped(resolved.scoped, binding)` 选出作用域工具，
    再并入可见集，不另写第二套裁剪逻辑。
  - `configure_turn` 多接收一个 `resolved: ResolvedScope` 参数，默认值为 `platform_only`；user_agent 的绑定在这里拿到，再传给 `_assemble`。
  - M0b 落地的签名：`configure_turn(db, session, *, user_id, workspace_id, models, tools, subagents, injected=None,
    resolved: ResolvedScope | None = None)`，`for_lead` / `for_agent` 同样新增 `resolved: ResolvedScope | None = None`，
    None 即 `platform_only(tools)`。用 None 而不是 `platform_only(...)` 作默认值，是因为后者依赖 `tools` 参数。
    绑定按档位在 `turn_config._scoped_binding(profile, mode_slug)` 里定：`lead` 为 `ToolBinding.all()`，
    turbo 与 `user_agent` 为 `ToolBinding.none()`；`user_agent` 改读 Agent 绑定留到 M2。
    **M2 落地**：签名改为 `_scoped_binding(agent: AgentRuntimeConfig | None, mode_slug)`：turbo 为 `none()`；
    `agent is None`（默认 Agent）为 `all()`；否则为 `agent.tool_binding()`，即按 `mcp_bindings` 构造的 `ToolBinding.servers(...)`，
    没有绑定时等于 `servers({})`，一个都不选。orchestrator 档位不经 `_assemble`，本来就不加载。
    极速模式删除后，`_scoped_binding` 去掉 `mode_slug` 参数，只按 `agent` 决定（`ToolBinding.none()` 随之删除）。
  - `_assemble` 还把 `ScopedGrant(tools=resolved.scoped, visible=可见的作用域工具名)` 作为网关的 `scoped` 字段；
    `resolved.scoped` 为空时网关的 `scoped` 为 None。
- **合并顺序**：内置工具在前，作用域工具在后，作用域工具内部按模型名排序，保证工具定义逐字节稳定。对提示缓存的影响见 6.4 节。
- **重名**：作用域工具和平台工具重名时直接报错。命名算法保证正常情况下不会发生，真发生了就说明有 bug，
  按「无静默兜底」的约定处理。
- **谁持有解析器**：只有 `AgentRuntime` 和 `WorkflowRuntime` 持有 `TurnToolResolver`。子代理、队友、委派不重新解析，
  直接用父执行传下来的结果（6.3 节）。M0b 只接入 `AgentRuntime`（构造参数 `tool_resolver` 必填）；
  `WorkflowRuntime` 的解析推迟到 M2（第 13 节）。M2 已接入：`WorkflowRuntime` 新增必填构造参数 `tool_resolver: TurnToolResolver`，
  两个运行时都经组装根新增的 `Harness.tool_resolver()` 取得。
- **M0b 落地的解析细节**：`sources` 为空时直接返回 `platform_only(platform)`，不建任务、不做 I/O；
  否则每个来源一个任务，用 `asyncio.wait(timeout=total_timeout)` 等待，到时未完成的取消并等其收尾。
  抛异常的来源记 `kind="unavailable"`、超时的记 `kind="timeout"`，`source` 取 `ScopedToolProvider.name`，`server_id` 为 None，
  `message` 是固定中文文案，异常类型只进服务端日志。作用域工具之间重名同样抛中文异常。

### 4.3 驱动端口：`McpAdminService`

供 `mcp_server/api.py` 调用的应用层入口，负责编排「持久化 + 网络」两件事：

| 方法 | 编排 |
|---|---|
| `create_server(workspace_id, actor, request)` | 校验角色（共享 server 要 owner / admin；私有 server 要活跃成员，且没超过每人上限）、重名和地址（SSRF）→ 探测 → 探测成功才写库 → 返回工具清单摘要 |
| `update_server(...)` | 地址或认证有变化时重新探测 → 写库（`config_rev` 加一）→ `connector.invalidate` |
| `delete_server(...)` | 软删 server 并级联软删 Agent 绑定 → `invalidate`；已绑定的 Agent 从下一回合起就看不到这个 server |
| `refresh_tools(...)` | 强制重新拉取工具清单，返回和上次快照的差异（新增、删除、schema 变化） |
| `begin_oauth(...)` / `complete_oauth(...)` | 见第 8 节 |

管理接口的顺序固定为：先在库里校验角色和重名（读脚本），再做网络探测，最后写库（写脚本，按 `config_rev` 条件写回）。

- 探测包括建连和翻页拉取工具清单，整体用 `mcp_probe_timeout_seconds` 设上限。第 10 步起探测夹在两次工作单元之间，
  期间不持有事务（初稿让请求事务空闲挂着跨过探测，docs/short-transaction-design.md §5.6 改掉了）。
- 和 HugAgentOS 一样，探测成功之后才写库，失败的探测不会留下半条配置。
- 「先查重名 → 探测 → 写库」之间存在并发竞态：两个请求可能都通过了重名检查。
  最后由部分唯一索引兜底，Service 捕获 `IntegrityError` 后转成 `AgentException.message("server_key 已被占用", status_code=409)`，
  不让它变成 500。

M1b 落地（`harness/app/mcp_admin.py`）：

```python
class McpAdminService:
    def __init__(self, *, registry: McpServerRegistry, connector: McpServerConnector,
                 workspace_id: int, user_id: int) -> None: ...
    async def list_servers(self) -> list[McpServerView]: ...
    async def get_server(self, server_id: int) -> McpServerView: ...
    async def list_tools(self, server_id: int) -> list[McpToolListing]: ...        # 读快照，不连 server
    async def create_server(self, draft: McpServerDraft) -> McpServerView: ...
    async def update_server(self, server_id: int, changes: McpServerChanges) -> McpServerView: ...
    async def delete_server(self, server_id: int) -> None: ...
    async def refresh_tools(self, server_id: int) -> McpRefreshResult: ...          # (server, diff, error)
```

- 角色、可见性、上限和重名都放在数据所属域的 `McpServerService`，`McpAdminService` 只编排，不重复校验（CLAUDE.md 第 9、11 条）。
  各操作的编排顺序：
  - `create_server`：`prepare_create` → `connector.probe(draft.probe_config(...), draft.secret)` → 探测失败抛 400「MCP server 探测失败」，
    `details.error` 是连接器给的中文错误 → `create_server`。新建不调 `invalidate`：此前没有连接。
  - `update_server`：`load_for_write` → `plan_update` → 地址或认证有变化时探测，失败抛 400 → `apply_update` → `config_rev` 变化时 `invalidate`。
    改名、改描述、改审批模式都不探测，也不让连接失效。
  - `delete_server`：软删 server 与凭证 → `invalidate`。软删时级联解除 Agent 绑定，要等 M2 建了绑定表才有。
    **M2 已接**：`McpServerService.delete_server` 在软删 server 与凭证之后，于函数体内局部导入 `AgentDefinitionService`，
    调用 `unbind_mcp_server(server_id)` 软删全部 Agent 对它的绑定，三者在同一个写脚本里。
  - `refresh_tools`：`load_for_write` → 探测 → `record_probe(..., base_rev)`。探测成功时替换快照，返回与旧快照的差异；
    失败时只记 `last_probe_at` / `last_probe_error`、保留快照，返回 `error`，不抛异常。探测期间配置被改过（`config_rev` 不是
    探测所用的版本）报 409「MCP server 配置已被修改，请刷新后重试」，旧配置的清单不记（第 10 步起探测不在事务里）。
- 与上表不同的两处：
  - `refresh_tools` 只换快照、不改 `config_rev`，也**不调用 `invalidate`**。快照只用于管理界面和权限规则校验，回合不读它（第 7 节）；
    `McpRuntime.invalidate` 清不掉 SDK 响应缓存里的条目（键是 `target_id = {server_id}#rev={config_rev}`），调了也不会让下一回合立刻看到新清单。
    回合里的清单仍按 `mcp_tools_cache_seconds` 过期后再刷新。要做到「管理员手动刷新后立即生效」，需要在 M1c 给运行时补一个清 SDK 缓存条目的入口。
    **M1c 已补**：`McpServerConnector.drop_cached_tools(server_id)`（`McpConnector` 转给 `McpRuntime.drop_cached_tools`），
    `refresh_tools` 探测成功后调用，失败时不调用；仍不改 `config_rev`、不让连接失效。只作用于本进程，其他实例照旧按 TTL 过期。实现见 5.3 节末尾。
  - 停用状态下改地址也会探测，不留「重新启用时从没验证过新地址」的口子。
- 写脚本先给 server 行加锁（`SELECT ... FOR UPDATE`），同一个 server 的写因此串行执行。第 10 步起 `load_for_write` 是读脚本、
  不加锁（探测在两次工作单元之间，不持有事务）；`apply_update` 与 `record_probe` 在锁内核对 `config_rev` 与计划或探测所依据的
  版本是否一致，不一致报 409「MCP server 配置已被修改，请刷新后重试」，不覆盖对方的改动。
- 私有 server 的上限查两次：`prepare_create` 先查一次，写库时在按用户的事务级咨询锁 `pg_advisory_xact_lock(0x4D435053 /* "MCPS" */, user_id)` 里再查一次，
  防止同一用户的并发请求越过上限。共享 server 的角色在写库时也重新查一次，因为探测可能持续数十秒。

## 5. 适配层（harness/adapters/mcp）

```text
harness/adapters/mcp/
├── runtime.py        McpRuntime：进程单例，持有连接池与共享的响应缓存，提供 aclose()
├── pool.py           ConnectionPool：按身份持有 SDK Client，每个 Client 由一个专属 task 托管
├── provider.py       McpToolProvider（ScopedToolProvider 的实现）：按 server 并发列工具、命名、过滤、推导策略
├── tool.py           McpTool（Tool 的子类）：调用时按 McpToolRef 路由
├── results.py        CallToolResult → ToolOutput
├── connector.py      McpConnector（McpServerConnector 的实现）：探测与 OAuth 的两个半程
├── http.py           出站 HTTP 客户端工厂：SSRF 校验、按 IP 连接、请求头清洗
└── oauth.py          OAuth：授权的两个半程、McpTokenAuth（httpx2.Auth）、持租约刷新的回调
```

### 5.1 SDK 版本

- 现在锁定的是 `mcp 1.28.1`，仓库里还没有任何代码导入它。实现前改为 `mcp>=2.3,<3`。v2 原生支持 2026-07-28 规范，
  并能向下协商旧版本；v1 的 `streamablehttp_client` 在 v2 里已删除，只能用 `streamable_http_client(url, http_client=...)`。
  请求头、超时和认证都配在 SDK 依赖的 `httpx2.AsyncClient` 上。
- v2 依赖 `httpx2`，和 openai 3.0.0 依赖的是同一个包，不会多引入一套 HTTP 栈。
- 依赖从 `mcp[cli]` 改成 `mcp`：服务端用不到 CLI 那一套。
- 升级前，先在 uv.lock 里核对新增和变化的传递依赖：`mcp-types`、`opentelemetry-api`、starlette、sse-starlette、uvicorn，
  确认与项目现有版本不冲突。
- `jsonschema` 要在 `ArgumentsRule` 里直接使用（9.1 节），改成直接依赖。`pyjwt` 现在是 mcp 带进来的传递依赖，
  而 `auth/service.py`、`api/deps.py` 直接 `import jwt`，借这次改依赖一并补成直接依赖。
- 本文写到的 SDK 行为都以 v2.3 源码为准（本地克隆 commit `77001c9`），升级到新的小版本时要重新核对 5.3、5.6 和 8.2 节。
- **M1a 实际安装与核对**（2026-11-12）：
  - `pyproject.toml` 改为 `mcp>=2.3,<3`、`jsonschema>=4.26.0`、`pyjwt>=2.13.0`，`uv lock` 解析到 `mcp 2.3.0`。
    lock 的变化：新增 `mcp-types 2.3.0`、`opentelemetry-api 1.45.2`；去掉 `mcp[cli]` 带进来的 `typer`、`rich`、`shellingham`、
    `markdown-it-py`、`mdurl`，以及 v1 的 `httpx-sse`。starlette 1.3.0、sse-starlette 3.4.5、uvicorn 0.49.0、httpx2 2.10.0、
    anyio 4.13.0、jsonschema 4.26.0、pyjwt 2.13.0 版本都没变，没有冲突。
  - 已安装的 2.3.0 与克隆 `77001c9` 的差异只在 client extension（`Client.extension()`、`ClientExtensionBinding`、`client/extensions/`）、
    `server/skills.py` 和若干 server 端文件；本文引用的 `client/streamable_http.py`、`client/caching.py`、`shared/_httpx_utils.py`、
    `shared/inbound.py`、`client/auth/oauth2.py`、`client/auth/utils.py` 两边逐字节相同，`client/client.py`、`client/session.py`
    里本文引用的段落也没变，不影响设计。
  - SDK 的 `mcp` 日志器在 DEBUG 档会打出完整的 server 地址（`client/streamable_http.py:756`）和请求体（`:635`），
    已加进 `core/logging.py` 的第三方日志下限，与 openai、anthropic、httpx2 同一处理。

### 5.2 连接生命周期

规范 2026-07-28 去掉了协议级会话（`Mcp-Session-Id`）和 `initialize` 握手，每个请求自带协议版本。
连接因此只是一个「复用 HTTP 连接池加上协商结果」的句柄，不承载会话状态。对旧版 server，SDK 仍然会握手，
并在连接上保存 session id。

- **连接池的键**：`(server_id, config_rev, auth_partition)`。
  - `config_rev` 是配置版本号，地址、认证、过滤、超时、启用状态任一变更就加一，旧连接随之作废。
    审批模式不参与，它每回合现算（3.2 节）。
  - `auth_partition` 是授权分区：共享 server 的静态请求头取 `ws:{workspace_id}`，私有 server 和 OAuth server 取 `user:{user_id}`，
    与 SDK 响应缓存的 `partition` 是同一个值（5.3 节）。
  - 不同用户的凭证绝不共用一条连接。
- **由专属 task 托管**：anyio 要求 `async with` 的进入和退出在同一个 task 里。每条连接由 `pool.py`
  起一个专属 task，在这个 task 里 `async with Client(...)` 并一直持有；调用方通过队列提交请求，
  等待结果时同时监控「结果返回」和「托管 task 结束」，谁先发生算谁。这样连接在后台断掉时，调用方会马上收到错误，
  而不是等到读超时。参考 FastMCP 的 `_await_with_session_monitoring` 和 HugAgentOS 的 `session.py:112-151`。
- **建连**：在托管 task 内用 `anyio.fail_after(mcp_connect_timeout_seconds)` 包住，和 SDK 内部的 cancel scope 保持同一套机制。
  建连过程一律在 `AsyncExitStack` 里完成，全部成功才 `pop_all()` 交出去，中途失败的部分会被自动清理
  （参考 pydantic-ai `mcp.py:1384-1461`）。
- **回收**：空闲超过 `mcp_idle_seconds`（默认 300）就关闭；有调用正在执行的连接不回收。
  池的总容量是 `mcp_pool_max_connections`，超出时按 LRU 淘汰空闲连接；全部连接都忙时，新请求等待，
  不会无限新建。
- **不自动重连，也不重放**：连接断开后标记为失效，下一次调用新建连接；已经发出的调用不重发。
  重发的条件见 5.4 节。规范 2026-07-28 已删除 `ping`，所以不做周期性心跳。
- **关闭**：`McpRuntime.aclose()` 通知所有托管 task 退出，关闭时用 `CancelScope(shield=True)` 加
  `move_on_after(3)` 收尾，避免关闭过程被外层的取消打断。lifespan 退出时，在 `shutdown_executions()` 之后调用它。
- **多实例**：连接和缓存都是进程本地的，不需要会话亲和。同一个用户的两个回合落在不同实例上，各自建连。

M1a 落地（`pool.py`、`runtime.py`），与上文不同的三处：
- **不用队列**：托管 task 只负责 `async with` 的进入与退出，调用方在自己的 task 里直接用 `Client` 发请求，
  经 `Lease.run(awaitable)` 同时等「结果」和「托管 task 结束」；后者先到就取消调用并抛 `McpConnectionLost`。
  实测 SDK v2 允许跨 task 在同一个 `Client` 上并发发请求（anyio 只约束 `async with` 的进出），
  调用方被取消时请求也随调用方的 task 取消，不用再经队列转一手。
- **`fail_after` 包在 `AsyncExitStack` 外面**：写成 `async with AsyncExitStack(): with fail_after(...): enter_async_context(Client)`
  时，SDK 在栈里开的 task group 与 `fail_after` 的 cancel scope 交错退出，anyio 报
  「Attempted to exit a cancel scope that isn't the current tasks's current cancel scope」。所以改成 `fail_after` 在外、
  建连成功后把 deadline 设为无穷大，关闭时再设成 3 秒后。
- **关闭**：在 asyncio 后端上，anyio 的 `CancelScope(shield=True)` 挡不住原生 `task.cancel()`（实测），
  所以 `aclose()` 把收尾放进独立任务，再用 `asyncio.shield` 等它，3 秒后仍未退出的托管 task 直接取消。
- 排队等空闲连接最多等 `mcp_connect_timeout_seconds`，到时报「连接数已满」，不无限挂起。
- 池与 SDK 无关（`ConnectionPool[C]`，Client 类型是泛型参数），容量、LRU 和空闲回收可以脱离 SDK 单测。

### 5.3 工具发现与缓存

SDK v2 的 `Client` 按会话维护工具状态：
- `x-mcp-header` 到 `Mcp-Param-*` 请求头的映射、outputSchema 校验，都要求这个工具在当前会话里列出过
  （`client/session.py:1067-1070,1110-1133`）；
- `Client.list_tools` 自带按授权分区隔离的响应缓存，缓存命中时会把结果回灌给会话（`client/client.py:967-987`）。

所以**不自建工具目录缓存**，直接用 SDK 的缓存：

- **缓存**：所有 Client 共用一个进程级的 `InMemoryResponseCacheStore`，通过 `CacheConfig(store=..., partition=...)` 传入。
  - `partition` 就是授权分区，由可信身份派生，取值同 5.2 节。
  - `default_ttl_ms` 取 `mcp_tools_cache_seconds`；server 返回了 `ttlMs` 时以 server 为准，但不超过这个上限。上限由适配器包装 store 时截断。
  - SDK 会按 `cacheScope` 区分 public 和 private 条目，不同用户之间不会串数据。
  - AgentOS 要自己构造 httpx2 客户端（SSRF 防护和认证都挂在上面），所以传给 `Client` 的是 Transport，不是 URL。
    这种情况下，共享 store 必须显式给 `CacheConfig.target_id`，否则 SDK 直接抛 ValueError（`client/client.py:408-421`）。
    取值为 `target_id = f"{server_id}#rev={config_rev}"`：任何配置变更都会让 `config_rev` 加一，从而换一个缓存键，
    旧条目不用等 TTL 过期就不会再被用到。
    `target_id` 里不放 URL，也就不会把 URL 里可能带的凭证混进缓存键。
- **时机**：每个回合开始时，`McpToolProvider.list_tools(scope)` 并发对每个可用的 server 调用 `Client.list_tools`（缓存命中就不发请求），
  单个 server 用 `mcp_list_timeout_seconds` 控制超时。
  这个超时必须大于 `mcp_connect_timeout_seconds`，否则建连还没超时就先被它打断了。
- **分页**：沿着 cursor 翻页，上限 50 页、1000 个工具，遇到重复的 cursor 就记一条 invalid fault，不会死循环。
  这里不用 SDK 的 `ClientSessionGroup`，它只取第一页。
- **list_changed**：本期不订阅（2026 版需要通过 `subscriptions/listen` 订阅长连接）。
  工具变化靠 TTL 过期和管理员手动刷新感知，回合内的工具集冻结不变，见 6.3 节。
- **刷新失败时保留旧目录**：适配器在进程内为每个 `(server_id, partition)` 保存最近一次成功的工具清单。
  缓存过期后重新拉取失败，就继续用这份旧清单，同时记一条 `unavailable` fault（参考 codex `tool_list_changes.rs`）。
  只有从来没成功拉到过清单时，这个 server 才在本回合缺席。
  用旧清单发起的调用，如果连接上的会话没列出过这个工具，`x-mcp-header` 映射会缺失；
  这种情况由 SDK 自己按需重新列出（`_relist_tool`），适配器不另做处理。
- **schema 预处理**：
  - `inputSchema` 缺少 `properties` 时补上空对象；
  - 不做 OpenAI strict 转换，客户端本来就不开 strict；
  - 单个 schema 序列化后超过 `mcp_max_schema_bytes`（默认 16 KiB）就剔除这个工具，记一条 invalid fault 和一条日志；
  - `description` 超过 2000 个字符就截断；
  - 存在 `x-mcp-header` 映射但不合法的工具定义，按规范要求剔除。
- **过滤**：管理员配置的 `tool_allowlist` / `tool_denylist` 按 **MCP 原名**匹配，在命名之前就过滤掉。

M1a 落地（`provider.py`、`runtime.py`）：
- 构造签名 `McpToolProvider(*, runtime: McpRuntime, servers: McpServerSource, limits: McpProviderLimits)`，三项都必填；
  `McpProviderLimits(list_timeout, call_timeout, max_output_chars, max_schema_bytes)`、
  `McpRuntimeLimits(connect_timeout, idle_seconds, pool_max_connections, tools_cache_seconds)` 由组装根从 Settings 读好后传入，
  适配器内部不读配置。`ScopedToolProvider.name` 为 `"mcp"`。
- 「最近一次成功的清单」按 `(server_id, config_rev, partition)` 存在 `McpRuntime` 里（不是上文的 `(server_id, partition)`），
  `config_rev` 变化或 `invalidate` 后旧清单立即作废：配置已变，旧清单不可信。
- server 给的 `ttlMs` 由 `_CappedTtlStore`（`InMemoryResponseCacheStore` 的子类）在 `set` 时截断，过期时间不超过写入时刻加
  `mcp_tools_cache_seconds`。SDK 自己还有 24 小时的硬上限（`client/caching.py` 的 `MAX_TTL_MS`）。
- 非法 `x-mcp-header`：2026-07-28 的连接上 SDK 在 `_absorb_tool_listing` 里直接剔除（只记 SDK 日志，`client/session.py:1291-1302`），
  适配器看不到；旧版协议的连接 SDK 不查，适配器再用 SDK 的 `find_invalid_x_mcp_header` 查一次，剔除时记 invalid fault。
- 翻页上限、重复 cursor 判定由 `list_all_tools(client, *, refresh=False)` 实现，探测（`refresh=True`）与回合解析共用。
- 来源返回了不属于该身份的 server（`auth_partition` 抛异常）时，只让这一个 server 缺席并记 invalid fault，不让整个来源失败。

M1c 落地的清缓存入口（`runtime.py`）：
- `async McpRuntime.drop_cached_tools(server_id) -> int`：删掉这个 server 在本进程的 SDK 响应缓存条目（全部授权分区、全部协议版本）
  和最近一次成功的清单，返回删掉的缓存条目数。`connection(...)` 每次借连接时记下用过的 `target_id`（`{server_id}#rev={config_rev}`）。
- SDK 的 `CacheKey.partition` 是它内部编码的缓存臂，里面带着 `sha256(target_id)`（`client/client.py` 的 `arm_id`，`client/caching.py` 的 `_arm`），
  `InMemoryResponseCacheStore` 也不提供按前缀删除。所以 `_CappedTtlStore` 另记一份写过的键，`evict_arms(arm_ids)` 删掉 partition 里含有这些
  `arm_id` 的条目；只做子串匹配，不解析 SDK 的编码格式。记录与 store 同一上限，超出时丢最早的。
- 没有采用「刷新时把 `config_rev` 加一」的做法：`config_rev` 是挂起快照核对的依据，只刷新清单就加一，会让所有挂起中的审批在恢复时被判为已变更。

### 5.4 调用

`McpTool.execute(arguments, ctx)` 的流程：

1. 用 `ctx.workspace_id`、`ctx.user_id` 重新算出授权分区（同时核对 server 归属），取得连接。`McpToolRef` 只决定路由；
   调用闭包里带着本回合解析时读到的配置和静态请求头，工具对象只在本回合（含子执行）内使用，不落库、不进续跑状态。
2. `call_tool(remote_name, arguments, read_timeout_seconds=...)`。超时取 server 配置和全局 `mcp_call_timeout_seconds`
   中较小的那个。超时或者被取消时，SDK 会按传输方式通知 server：HTTP 关闭响应流，stdio 发 `notifications/cancelled`。
3. 结果交给 `results.py` 转换，见 5.5 节。
4. 失败按下表映射，**全部转成 `ToolOutput.error(...)` 交给模型，不往外抛异常**。这样单个 server 故障不会让回合变成 failed：

| 情况 | 返回给模型的文本 | 是否重试 |
|---|---|---|
| `isError: true` | server 返回的错误内容 | 否 |
| 调用超时 | 「MCP 工具 {model_name} 调用超时（{n} 秒），结果未知」 | 否，是否重调由模型自己决定 |
| 连接断开或传输错误 | 「MCP server {key} 连接失败」 | 只有请求确实没有发出去（建连阶段就失败）时，才自动重试 1 次 |
| 401 且 OAuth 刷新失败 | 「需要重新授权 MCP server {key}」，同时把这个用户在这个 server 上的 token 标记为失效 | 否 |
| JSON-RPC 协议错误 | 错误码和错误信息 | 否 |
| outputSchema 校验失败 | 「MCP 工具返回的结构不符合其声明的 outputSchema」 | 否 |

- 写操作超时就判为「结果未知」，绝不自动重发。HugAgentOS 和 ADK 都是这么做的，因为写操作有副作用，重发可能执行两次。
- 本回合人工审批等待期间不计时：审批挂起时，回合已经结束，工具根本没有发出调用；恢复之后才真正调用，
  超时从那时开始算。MRTR 的 `input_required` 本期不支持（见 9.2 节）。
- 本期不发进度通知。规范规定进度只能由 server 发给 client，收到的进度通知只记 debug 日志。
- 落库：`isError` 和表里其他错误一样，经 `ToolOutput.error` 返回。`ToolService` 遇到 `is_error=True` 时，
  把 `tool_calls.status` 记为 `failed`，`error_message` 存截断后的文本，PostToolUse 钩子的载荷里带上 `is_error`。
  这样按 `source` 就能统计每个 server 的调用失败率。「工具执行完成」日志里的状态字段也按 `is_error` 取值。
  内置工具不会返回 `is_error=True`，现有的落库和日志都不变。

M1a 落地（`tool.py`），按 SDK 2.3.0 的实际行为细化了上表：
- 构造签名 `McpTool(*, ref, description, parameters, policy, call, call_timeout, max_output_chars)`；`call` 是
  `(McpToolRef, arguments, ToolContext, timeout) -> CallToolResult` 的回调，由 `McpToolProvider` 给出，按回合身份算分区、借连接。
  调用超时从借到连接之后才开始计，建连另受 `mcp_connect_timeout_seconds` 限制，建连慢不会被误报成「结果未知」。
- 超时：SDK 读超时到期抛 `MCPError(REQUEST_TIMEOUT)`（`shared/jsonrpc_dispatcher.py:442`），不是 `TimeoutError`，两种都映射成上表的超时文本。
  实测超时后 server 端的处理会被取消（HTTP 关闭响应流）。
- 连接断开：调用中后台断开得到 `McpConnectionLost`，或 SDK 的 `MCPError(CONNECTION_CLOSED)`，或 httpx2 的 `TransportError`，
  一律是「连接失败」、不重试；只有建连阶段的 `McpConnectFailed(retryable=True)` 自动重试 1 次。地址不合法（SSRF）属于不可重试的建连失败。
- 401：静态请求头和无认证的 server 收到 401 / 403 / 5xx 时，SDK 把它们合成为 `MCPError(INTERNAL_ERROR, "Server returned an error response")`
  （`client/streamable_http.py:400-432`），按「JSON-RPC 协议错误」返回。
- **M3 落地「401 且 OAuth 刷新失败」**：OAuth server 的调用经 `McpToolProvider._call_oauth`，连接挂 `McpTokenAuth`；认证插件把结论写进
  contextvar `AuthOutcome`（插件不能抛异常，见 8.2 节 spike），SDK 照常合成上面那个错误，调用方看到 `auth_required` 就把它换成
  `McpAuthRequiredError`，`McpTool` 映射成「需要重新授权 MCP server {key}」，同时经 `McpOAuthStore.invalidate_token` 把被拒的那份 token
  标记为失效（库里已被别处换成新 token 时不动）。403 `insufficient_scope` 同样返回这句话，但不标记失效（token 本身有效，只是 scope 不够）。
- outputSchema：SDK 校验失败抛 `RuntimeError("Invalid structured content ...")`（`client/session.py:1118-1154`），映射成上表文本。
- `input_required`：`Client(input_required_max_rounds=0)`，SDK 一轮都不自动应答，直接抛 `InputRequiredRoundsExceededError`，
  映射成「该工具需要交互输入，暂不支持」（9.2 节）。SDK 默认会把 elicitation 交给回调，这里不声明该能力。
- 回合身份与 server 不符（别人的私有 server、跨工作区）由 `auth_partition` 抛中文 AgentException，转成 `ToolOutput.error`，不发请求。
- `normalize_arguments`：按 schema 声明的方言编译校验器，未声明时用 2020-12（`Draft202012Validator`），`$ref` 只在 schema 文档内解析，
  不联网（`registry=Registry()`）；不合法抛 `AgentException.message("工具参数校验失败", {tool_name, path, error})`，
  `ArgumentsRule` 据此拒绝。入参原样返回，不做规范化。

### 5.5 结果转换（`results.py`）

| MCP 内容类型 | 转成的文本 |
|---|---|
| `text` | 原文 |
| `image` / `audio` | 占位文本 `[图片 image/png，约 12 KB，未发送给模型]`，二进制数据丢弃 |
| `resource_link` | `[资源链接 {name}: {uri}]` |
| 内嵌 `resource` | 文本资源取它的 text；二进制资源用占位文本 |
| `structuredContent` | 只在 `content` 里没有文本块时，才用 `json.dumps(ensure_ascii=False)` 补成文本，避免内容重复 |

多个块之间用空行连接。总长度超过 `mcp_max_output_chars`（默认 20000）时，保留开头和结尾，中间截掉，
并注明「已截断 N 字符」。其余内容类型一律用 `model_dump_json()` 序列化，不能用 `str()`，后者会输出 Python repr。

### 5.6 出站 HTTP 与 SSRF（`http.py`）

用户填写的地址会由服务端去连接，所以必须做 SSRF 防护。只有 mcp-context-forge 做得比较完整，
HugAgentOS 漏掉了 `100.64.0.0/10`（阿里云元数据地址 `100.100.100.200` 就在这个段里）。

- **只允许 https**。开发环境可以通过 `mcp_allow_insecure_http=true` 放开 http，生产环境必须为 false。
- 地址中不允许出现 userinfo、片段，也不允许 `${VAR}` 这样的占位符（参考 LibreChat GHSA-4pcc）。
- **地址判定**：DNS 解析出的**每一个**地址都必须通过 `is_public_address(a)`，用白名单思路判定：
  1. 先还原内嵌的 IPv4 地址：IPv4 映射地址（`::ffff:a.b.c.d`）、IPv4 兼容地址（`::a.b.c.d`）、
     NAT64 地址（`64:ff9b::/96`、`64:ff9b:1::/48`）、6to4 地址（`2002::/16`）、Teredo 地址；
  2. 还原后的地址要满足 `is_global`，同时不能是 `is_multicast`、`is_reserved`、`is_unspecified`。
  
  只看 `is_global` 不够。在 Python 3.14.4 上实测：
  - `224.0.0.1`（组播）的 `is_global` 为 True；
  - `64:ff9b::a9fe:a9fe`（NAT64 映射到元数据地址 169.254.169.254）、`::7f00:1` 的 `is_global` 也为 True，只有 `is_reserved` 能把它们识别出来；
  - `100.100.100.200`、`169.254.169.254`、`10.0.0.1`、`::ffff:127.0.0.1`、`fd00::1` 的 `is_global` 为 False。
  
  这组地址全部写进测试用例。
- **按 IP 连接，防 DNS rebinding**：校验用的那份解析结果，就是连接时用的地址。传输层固定连到校验过的 IP，
  同时保留原主机名用于 SNI 和 Host 头。M1a 选定自定义 `httpx2` transport（见本节末尾），
  固定 IP 按主机生效：OAuth 元数据、授权服务器这类不同主机的请求，各自解析、各自校验、各自固定。
- **重定向**：SDK v2 不看客户端的 `follow_redirects`，自己决定怎么跟随（`client/streamable_http.py:725-733`）。规则是：
  - 只跟随同源、且请求方法不变的重定向（POST 只认 307/308）；
  - 其他重定向一律不跟随，并报错；
  - SDK 的 OAuth provider 也用同一条规则。
  
  因为只跟随同源重定向，目标主机和已经校验、固定的主机是同一个，不会因此出现新的 SSRF 面。
  适配器自己发出的请求（探测元数据、换取 token）把 `follow_redirects` 设为 False，收到 3xx 就当作失败。
- 内网 server 需要运维显式放行：`mcp_allowed_private_hosts` 是一份主机名精确匹配的白名单，默认为空。
  白名单只对共享 server 生效，私有 server 的地址必须是公网地址。
- 每个请求的请求头只来自 server 配置和 OAuth，不转发入站请求的任何头。请求头的值禁止包含 CR 或 LF。

M1a 落地（`http.py`）：**选定自定义 httpx2 transport**，不做自定义 resolver。
- httpx2 没有可注入的 resolver 接口，`AsyncHTTPTransport` 也不接受 httpcore2 的 `network_backend`（`httpx2/_transports/default.py:274-305`），
  自定义 resolver 只能改 httpcore2 的私有构造，所以选 transport 包装：
  `PinnedTransport(inner, *, policy, resolver, pinned=None)` 是一个 `httpx2.AsyncBaseTransport`，把请求 URL 的主机换成校验过的 IP，
  原主机名留在 Host 头（客户端构造请求时已写好）和 `sni_hostname` 请求扩展里。httpcore2 建 TLS 时优先用 `sni_hostname`
  （`httpcore2/_async/connection.py:136`），证书照常按主机名校验。响应的 `request` 换回原请求，上层看到的仍是主机名，
  SDK 的同源重定向判定按主机名做。
- 固定结果按 `(主机, 端口)` 缓存在 transport 实例上，即跟着连接池里的一条连接走：
  - `McpHttpFactory.check(config) -> PinnedOrigin` 做完整校验（地址格式加 DNS），返回的 IP 经 `create(config, secret, pinned)`
    预置进 transport，建连时直接连这个 IP，不再解析第二次；
  - 其他主机（OAuth 元数据、授权服务器）首次请求时由 transport 自己解析、校验、固定，校验不通过抛 `httpx2.ConnectError`，请求不发出。
- 内层 transport 是 `httpx2.AsyncHTTPTransport(proxy=None, trust_env=False)`，客户端也 `trust_env=False`：环境代理会替我们解析主机，
  固定 IP 就失效了；`.netrc` 也不读，凭证只来自配置。测试把内层换成挂着假 server 的 `httpx2.ASGITransport`。
- DNS 经构造参数注入的 `Resolver = Callable[[str, int], Awaitable[Sequence[str]]]`，生产用 `system_resolver`（`anyio.getaddrinfo`），
  测试用固定结果。多条记录里混有任一非公网地址就整体拒绝；IP 字面量不做 DNS。
- 内嵌 IPv4 的还原：IPv4 映射、IPv4 兼容（`::/96`）、NAT64 `64:ff9b::/96`、6to4、Teredo（服务器和客户端地址都查）。
  本地 NAT64 前缀 `64:ff9b:1::/48` 的前缀长度由运营方决定，按 RFC 6052 的 48、56、64、96 各还原一次，任一结果不是公网就拒绝。
- URL 校验另外拒绝空白和控制字符：URL 解析器会悄悄剥掉它们，造成校验与连接看到的地址不一致。
- 白名单经 `AddressPolicy.for_server(config, ...)` 生效，私有 server 一律传空集合；命中白名单的主机跳过公网校验，但仍固定 IP。

## 6. 回合内的工具集

### 6.1 现状假设与必须先拆掉的地方（M0）

现在的代码默认工具集是**进程级、静态、同步**的，而且执行路径和审核路径都**按名字查进程级的 `platform_tools()`**。
一个只在某个工作区存在的 MCP 工具，即使放进了本回合的 ToolSet，也会被下面这些地方挡住：

| 位置 | 现在的行为 | 对 MCP 工具的后果 |
|---|---|---|
| `tools/gateway.py:165` `from_registry`（严格模式） | 先按 `platform_tools().callable_names` 过滤 | 抛 `ValueError`，回合配置失败 |
| `tools/gateway.py:83` `__post_init__` | 用非严格模式过滤 | 静默丢掉 MCP 工具 |
| `tools/gateway.py:111` `create` | 以 `platform_tools()` 为底，取 `bindable_names` | 未知工具抛「工具不存在或未注册」 |
| `tools/service.py:255` `ToolService.policy_source` | 执行层兜底时按进程级工具集查策略 | 查到 `unknown_tool_policy`，判为不能调用 |
| `permission/service.py:59` `default_behavior` | 按 `platform_tools()` 查 `requires_approval` | 未知工具默认 **allow**，MCP 工具自带的审批要求失效 |
| `permission/service.py:23` `dangerous_tools()`，调用方 `runtime/interaction_flow.py:212` | 同上，用来生成审批原因文案 | MCP 工具的审批原因一律显示「该工具已被配置为需审批」 |
| `bootstrap.py:277-282` 两个审核员的 `policy_source=tools` | 构造时就冻结成进程级工具集 | `CapabilityRule` 判为不能调用 |
| `policy_reviewer.py:60-61,84-85` | `policy_source is None` 时回落到 `builtin_tool_set()` | 违反「端口依赖必填、不写 None 回落」，M0 一并删掉 |
| `runtime/tool_execution.py:207,219`、`runtime/subagent.py:626-636` | `is_error` 写死为 False | MCP 的 `isError` 无法传给模型 |
| `tools/gateway.py:238`、`tools/service.py:352` | `run` 返回 `str` | 没有通道把 `is_error` 带出执行层 |
| `runtime/subagent.py:324-336` `_resolve_tools`、`:420-425` 档位二次裁剪 | 以 `self.tools`（进程级）为底 | 子代理、委派、Workflow 成员看不到 MCP 工具 |
| `runtime/agent.py:758-767` 唤醒队友 | 只传 `parent_allowed_tool_names`（名字） | 队友拿不到 MCP 工具对象 |
| `harness/app/ports.py:323-335` `SubAgentLauncher.run`、`ToolContext`（`harness/domain/tool.py:140-143`） | 只带工具名 | Agent 工具没法把父回合的 MCP 工具对象交给子代理 |
| `runtime/agent.py:404-425` → `runtime/interaction_flow.py:298-321` | 审批响应的请求路径只用平台工具配置回合，再 `validate_input` | MCP 工具的改参审批抛「工具不存在」 |

M0 是纯重构，不引入任何 MCP 代码，对外行为不变，七份黄金测试的期望字面量保持不变：

1. **按名查策略改用「本回合的策略全集」**（4.2 节的 `ResolvedScope.policies`），不再查进程级工具集：
   - `ReviewRequest` 新增 `policies: ToolPolicyLookup | None = None`。`ToolPolicyLookup` 是一个只有 `policy_for(name)` 一个方法的 Protocol，
     放在 `harness/domain/review.py`，与 `ToolInputValidator` 并列，ToolSet 天然满足。新字段放在最后并带默认值，现有构造它的测试不用改。
     两处生产代码要显式传值：主路径 `runtime/tool_execution.py:100` 传 `configuration.policies`，
     子代理路径 `runtime/subagent.py:613` 传 `SubAgentRunner.policies`（M0a 新增的属性，取值同下文）。
     子代理路径不读网关的 `policies` 字段：tool_review 黄金测试把 `_FakeGateway` 直接交给 `_execute_tool_calls`，
     这个替身在「不许改」段里，只有 `context`、`run`、`start_call`。两者是同一个对象，网关构造时传的就是 `self.policies`。
   - `CapabilityRule` 改为从请求中取 `policies`；请求里没有时，用审核员构造时注入的平台工具集。审核员的 `policy_source` 改为必填，
     删掉 `policy_reviewer.py:60-61,84-85` 里 None 时回落到 `builtin_tool_set()` 的分支。实现后的签名：
     - `PolicyReviewer.for_main_agent(permission_service, *, policy_source: ToolPolicyLookup)`，`for_subagent` 相同；
     - `CapabilityRule(policy_source)`、`PermissionRule(permission_service, policy_source)`，两条规则都经
       `_policy_for(request, policy_source, name)` 查策略：先查 `request.policies`，为 None 时查 `policy_source`。
   - `PermissionService.evaluate` 新增**必填**关键字参数 `policy: ToolPolicy`，由 `PermissionRule` 查好后传入；
     `default_behavior` 改为读这个参数，不再查 `platform_tools()`。生产代码里调用 `evaluate` 的只有 `policy_reviewer.py:230` 一处。
     实现后的签名：`evaluate(session_id, tool_name, tool_input=None, agent_type=None, workspace_id=None, *, policy)`，
     `default_behavior(tool_name, agent_type=None, *, policy)`，`_coerce` 同样补上 `*, policy`。
     `tests/test_permission_service.py` 的两处 `evaluate` 调用和 `default_behavior` 的调用同步补上这个参数。
   - 删掉 `dangerous_tools()`（`permission/service.py:23-30`）。它唯一的调用方 `interaction_flow.py:212` 的审批原因文案，
     改为按 `configuration.policies.policy_for(name).requires_approval` 判断。对内置工具，两种判断给出的结果相同。
   - `TurnConfiguration` 新增字段 `policies: ToolSet`，**必填、不带默认值**，紧跟可见集 `tools`。
     它只在 `_assemble` 里构造，M0a 取运行时注入的进程级工具集（`_assemble` 的 `base_tools`，即裁剪之前的那份），
     M0b 起改取 `ResolvedScope.policies`。仓库里没有在 `_assemble` 之外直接构造它的地方，
     测试都走 `for_lead` / `for_agent` 或 `replace(...)`，`replace(configuration, tools=...)` 会保留原来的 `policies`。
   - **`ToolGateway` 把 `policies` 和 `scoped` 作为构造字段**，和现有的 `subagents` 字段一样（`tools/gateway.py:42`）。
     `__post_init__`、`create`、`from_registry` 改为查 `policies`，`ToolService` 的 `policy_source` 也从网关取这个字段。
     **`gateway.run` 和 `gateway.start_call` 的签名一律不加参数**：tool_review 黄金测试的 `_FakeGateway.run` 会把所有关键字参数
     原样记进字面量（`test_tool_review_golden.py:481`）。
     网关由 `TurnConfiguration._assemble`、`SubAgentRunner.run` 和 `run_teammate` 构造，在构造时传入这两个字段。
     M0a 落地的签名（`scoped` 留到 M0b）：
     - 字段 `policies: ToolSet` 必填、无默认值，排在 `principal_name` 之后；
     - `create(db, profile, *, principal_name, policies, requested_names=None, strict=True, ...)`，`policies` 同时是裁剪的底集；
     - `from_registry(db, registry, profile, *, principal_name, policies, strict=True, ...)`；
     - `ToolService(db, registry, policy_source: ToolPolicyLookup)`，第三个参数必填，网关传 `self.policies`；
       `AgentRuntime.tool_service` 只做调用记录的状态流转，传 `ToolService(db, tools, tools)`。
   - `SubAgentRunner._resolve_tools` 和 `:420-425` 的档位二次裁剪中的 `callable_names`，改为查 `policies`。
     M0a 给 `SubAgentRunner` 加了属性 `policies`，取值就是注入的 `self.tools`；M0b 再按 `scoped` 合并作用域工具。
2. **`platform_tools()` 只留给「只有工具名、没有回合」的管理场景**：工具目录同步、Agent 的 tool_id 绑定校验、
   市场与预置的 tool_key 解析、权限规则配置接口、`ToolResponse.bindable_profiles`。这些场景只涉及内置工具，
   MCP 工具不走这些路径（6.2 节、9.1 节）。12.1 节新增的静态检查会限制它的调用位置。
3. **执行结果带上 `is_error`**：
   - `Tool.execute`、`ToolGateway.run`、`ToolService.run` 都改为返回 `ToolOutput`；
   - 主路径和子代理路径改为读取 `output.is_error`；
   - `ToolService` 落库时把 `ToolOutput.text` 交给 `tool_repo.succeed`，落库内容不变；PostToolUse 钩子的 `tool_output` 同样取 `.text`。
   - `LeadToolExecutor.execute_one` 对外仍返回 `str`（即 `.text`），它的调用方 `InteractionFlow` 不用改。
4. **作用域工具对象的传递通道**（6.3 节）：
   - `ToolContext` 新增 `scoped: ScopedGrant | None = None`，由 `ToolService.run` 从网关字段读出后放进去；
   - `SubAgentLauncher.run`、`IsolatedSubAgentLauncher.run`、`SubAgentRunner.run` / `run_teammate` 新增关键字参数 `scoped`，默认 None；
   - `SubAgentRunner` 用两份工具集：
     - 查策略用 `self.tools.with_tools(*scoped.tools)`；
     - 可见集在平台工具裁剪结果的基础上，加上 `scoped.visible` 里列出的作用域工具；
   - `BaseOrchestrator`（Workflow）新增参数 `resolved`，带默认值。`test_model_request_golden.py:754-758` 直接构造了编排器，不能因此报错。
     **M0b 调整**：这一项推迟到 M2，见第 13 节。**M2 已落地**：关键字参数 `resolved: ResolvedScope | None = None`，排在 `context` 之后。
   - 所有新参数为 None 时，行为和现在完全一样。
   - M0b 落地的形状：
     - `ToolGateway` 新增构造字段 `scoped: ScopedGrant | None = None`，`create`、`from_registry` 同样新增关键字参数 `scoped`；
       `ToolService.run` 新增关键字参数 `scoped`，由网关 `run` 内部传 `self.scoped`，网关的 `run` / `start_call` 签名不变；
     - `SubAgentRunner._policies(scoped)` 给出策略全集（`scoped` 为 None 时就是 `self.policies`），
       `_with_scoped(registry, scoped)` 在平台工具裁剪结果之后接上 `scoped.visible_tools()`；
       策略全集经 `SubAgentLoopRun.policies` 传给 `_execute_tool_calls(..., policies=...)`，它同时是 `ReviewRequest.policies`
       和网关的 `policies`。`_execute_tool_calls` 的 `policies` 默认 None 即 `self.policies`：tool_review 黄金测试直接调用它，不传这个参数；
     - Agent 工具本阶段不往下传 `scoped`，各子执行继承什么在 M2 按 6.2 节决定（M2 已实现，见 6.3 节）。
5. **回合工具解析的接口**：
   - 新增 `ToolScope`、`ToolBinding`、`ScopedGrant`（都放在 `harness/domain/tool.py`，M0 就要用到）、`ScopedToolProvider`、`ResolvedScope`、`TurnToolResolver`；
   - `AgentRuntime._produce` / `_produce_resume` 和 WorkflowRuntime 在 `_configure_agent` 之前先 `resolve`；
     M0b 落地为 `AgentRuntime._resolve_scope()`：用运行时可信的 `user_id` / `workspace_id` 构造 `ToolScope`，
     结果作为 `_configure_agent(session, resolved)` 的第二个参数；WorkflowRuntime 推迟到 M2，M2 落地为同名的
     `WorkflowRuntime._resolve_scope()`，在 `_produce` 里 `_build_orchestrator` 之前调用；
   - `Harness.scoped_tools` 默认 `()`，此时 `resolve` 直接返回 `ResolvedScope.platform_only`，没有任何 I/O。

替换之后，内置工具查到的策略和原来一样：`scoped_tools=()` 时，`policies` 就是进程级工具集本身。
M0 必须修改的测试见 12.3 节。

### 6.2 绑定模型：哪些作用域工具进入本回合

MCP 工具**不进** `tools` 表。这张表是全局的，`tool_key` 和 `runtime_name` 全局唯一，没有 workspace_id，
启动时 `sync_builtins` 还会软删不在名单里的 builtin 行。把按工作区动态变化的远程工具塞进去，
会和这三条全部冲突。所以绑定放在 server 这一级：

| 档位 | 本回合可见的作用域工具 | 由谁决定 |
|---|---|---|
| `lead`（默认 Agent） | 工作区里所有已启用的共享 server，加上本人的私有 server，且当前用户能用（OAuth 已授权）；受 `tool_allowlist` / `tool_denylist` 约束 | `ToolBinding.all()` |
| `user_agent`（自建 Agent） | 只包括 `agent_mcp_servers` 里绑定的共享 server；一条绑定可以再带 `tool_names` 白名单（MCP 原名），NULL 表示该 server 的全部工具 | 该 Agent 的绑定 |
| `delegate`（委派自建 Agent） | 被委派 Agent 自身的绑定，与父回合本轮可见的工具取交集（与现有「三者取交集」一致） | Agent 工具按被委派 Agent 的绑定选出 |
| `workflow_node` | 成员 Agent 自身的绑定 | WorkflowRuntime 按成员的绑定选出 |
| `subagent`（一次性子代理） | 规格没有工具白名单（general-purpose）时，继承父回合本轮可见的 MCP 工具；有白名单（Explore、Plan、Verification）时一个都不给 | Agent 工具按规格决定 |
| `teammate` | 规则同 `subagent`，取决于队友成员的规格 | AgentRuntime 唤醒队友时决定 |
| `orchestrator` | 不加载 | 不经 `_assemble`，不构造绑定 |
| Plan 模式 | 解析照常进行，但按 `PLAN_MODE_ALLOWED_TOOLS` 白名单裁剪可见集时会被剔除，所以 Plan 模式下不可用 | 现有的 `tools_for_mode` |

- `ToolBinding` 是领域值类型，M0b 落地时有三种构造：`ToolBinding.all()`、`ToolBinding.servers(...)`、`ToolBinding.none()`；
  `none()` 已随极速模式删除，空绑定用 `servers({})`。
  选择函数 `select_scoped(tools, binding) -> tuple[Tool, ...]` 是纯函数。两者都放在 `harness/domain/tool.py`，M0 就要用到。
  M0b 落地的签名：

  ```python
  @dataclass(frozen=True)
  class ToolBinding:
      grants: tuple[tuple[str, frozenset[str] | None], ...] | None   # None 即 all()，() 即 none()

      @classmethod
      def all(cls) -> ToolBinding: ...
      @classmethod
      def servers(cls, grants: Mapping[str, Iterable[str] | None]) -> ToolBinding: ...  # 键为 Tool.source
      @classmethod
      def none(cls) -> ToolBinding: ...

  @dataclass(frozen=True)
  class ScopedGrant:
      tools: tuple[Tool, ...]
      visible: frozenset[str]
      def visible_tools(self) -> tuple[Tool, ...]: ...     # tools 中名字在 visible 里的，保持顺序

  def select_scoped(tools: Iterable[Tool], binding: ToolBinding) -> tuple[Tool, ...]: ...
  ```

  - 键用 `Tool.source`（`mcp:{server_key}`），不用 server_id：领域层的 `Tool` 不认识 server_id，而 `server_key` 创建后不可改，
    source 稳定。M2 构造绑定时由 agent 域按 `agent_mcp_servers` 的 server_id 查出 server_key，拼成 `mcp:{server_key}`。
  - 值是**模型可见名**的集合，None 表示该来源全部工具；空集合表示一个都不给，不等于全部。`agent_mcp_servers.tool_names`
    存的 MCP 原名，由构造方经 `model_tool_names(server_key, 原名)` 换算成模型名再放进来；换算只依赖 `(server_key, 原名)`，
    结果稳定。这样 `select_scoped` 只做集合匹配，领域层的 `Tool` 不用多带原名字段。
  - `servers(...)` 按来源排序后存成元组，同样的绑定相等、可哈希；`select_scoped` 保持输入顺序，来源不在绑定里的工具一律不选。
- 主回合的绑定，由 `configure_turn` 根据 `AgentDefinitionService.get_runtime_config` 的结果构造。
  `AgentRuntimeConfig` 新增字段 `mcp_bindings`，必须带默认值：四份黄金测试会用全部字段构造这个类型，
  分别在 react_loop :1141、tool_review :344、role_context :225、model_request :660，而且都在「不许改」段里。
- MCP 绑定**不放进 `SubAgentSpec`**。`role_context` 黄金测试逐字段固化了 `fields(SubAgentSpec)`；
  而且绑定是运行时数据，不是规格的一部分。
- 规格白名单（`allowed_tools`）只对平台工具生效，作用域工具由调用方按上表选好后再传进来。
  这样「Explore 不带 MCP」和「委派 Agent 只带它绑定的 MCP」都由调用方一处决定，`SubAgentRunner` 不用区分档位。
- 自建 Agent 的绑定存在新表 `agent_mcp_servers`（见第 7 节）。市场快照和官方预置**本期不导出 MCP 绑定**：
  server 是工作区私有的，地址和凭证都不能跨工作区带走。Agent 导出导入的方案目前搁置，到时再一起设计。
- **M1 到 M2 之间的过渡**：M1 还没有绑定表，这段时间只有 `lead` 用 `ToolBinding.all()`，其他所有档位一律 `ToolBinding.none()`。
  M0b 已按此实现主回合的绑定；子执行（子代理、队友、委派）本阶段都收不到 `scoped`，等同 `none()`。
- **M2 落地的形状**（`agent/service.py`）：

  ```python
  @dataclass(frozen=True)
  class AgentMcpBinding:                      # 运行时用的一条绑定
      source: str                             # Tool.source，即 mcp:{server_key}
      tool_names: frozenset[str] | None = None  # 模型可见名；None 表示该 server 全部工具

  @dataclass(frozen=True)
  class AgentRuntimeConfig:
      ...                                     # 原有八个字段不变
      mcp_bindings: tuple[AgentMcpBinding, ...] = ()   # 按 source 排序
      def tool_binding(self) -> ToolBinding: ...       # ToolBinding.servers({source: tool_names})
  ```

  - `get_runtime_config` 只返回仍可用的绑定：经 `McpServerService.enabled_shared_keys(workspace_id, server_ids)` 取出本工作区、未删除、
    已启用的共享 server 的 `server_id → server_key`，查不到的直接略过、不报错（停用的 server 绑定保留，重新启用后恢复）；
    `source = mcp_source(server_key)`，原名经领域层新增的 `bound_model_names(server_key, 原名) -> frozenset[str] | None`
    换成模型名，内部就是去重后调用 `model_tool_names`，每个名字只由 `(server_key, 原名)` 决定。
  - 领域层新增两个收窄方法，都只动 `visible`、保留 `tools`（子执行仍按全部作用域工具查策略）：
    `ScopedGrant.narrowed(names) -> ScopedGrant`（与 names 取交集）、`ScopedGrant.bound(binding) -> ScopedGrant`（只留绑定选中的）。
  - 子代理与队友的继承规则放在规格上：`SubAgentSpec.inherit_scoped(grant, parent_names) -> ScopedGrant | None`。
    `grant` 为 None 时返回 None；`allowed_tools` 非 None（Explore、Plan、verification）时 `visible` 为空；
    否则（general-purpose）与 `parent_names` 取交集，`parent_names` 为 None 时原样返回。它是方法不是字段，`fields(SubAgentSpec)` 不变。

### 6.3 解析时机、冻结、传递与恢复

**在哪里解析**：后台执行体里每个回合解析一次。

- 位置在 `AgentRuntime._produce` 里，那次 `_configure_agent` 之前：先 `resolver.resolve(scope)` 得到 `ResolvedScope`，
  再把它作为参数传给 `_configure_agent` → `configure_turn` → `_assemble`。`_assemble` 按绑定选出作用域工具，并入可见集，
  结果写进 `TurnConfiguration`：`tools` 是可见集，另有 `policies` 和 `scoped` 两个字段；faults 留给发事件用（4.2 节）。
- 请求路径（`start`）不解析：`start` 要尽快返回 `run_started`，而解析远程工具可能要几秒；后台执行体本来就是流式的。
  `start` 里那次 `_configure_agent` 用的是 `ResolvedScope.platform_only`，只做准入校验，不触发任何 MCP I/O。
- 恢复路径 `_produce_resume` 同样在 `_configure_agent` 之前解析。WorkflowRuntime 在自己的执行体开头解析一次，全部成员共用这一份结果
  （M0b 调整：WorkflowRuntime 的解析推迟到 M2，本阶段 Workflow 成员一律只用平台工具，见第 13 节；M2 已按原设计接入，见本节「传给子代理、队友、委派」）。
- 请求路径里保存人工响应的 `prepare_interaction_response` 同样不解析，用 `platform_only`，与 `start` 一致。
  （短事务第 8 步起：决定由 `runtime/scripts/interaction.py` 的决定脚本记录，按平台工具集校验改参，不解析作用域工具；
  恢复改由调度器认领已决定的回合后的执行体 `_produce_interaction` 在 `_configure_agent` 之前解析，`_produce_resume`、
  `prepare_interaction_response` 删除。）

**回合内冻结**：一个回合里的多轮 ReAct 共用同一份工具集，中途不重新拉取。这对应 HugAgentOS 的「run 内冻结 schema」。

**故障通知**：有 fault 时，在 `turn_start` 之后发一条新事件 `RuntimeEvent.tool_sources`，内容是 `faults[{source, server_id, kind, message}]`。
- `auth_required` 不携带授权地址。授权地址只能由用户自己发起请求来获取（8.2 节），前端拿到 `server_id` 后调用授权接口。
- 这是新增的事件类型，现有事件不变。
- M1c 落地：`RuntimeEvent.tool_sources(session_id, faults: list[dict])`（`core/events.py`），帧形如
  `{"type": "tool_sources", "data": {"session_id": 7, "faults": [{"source": "mcp:jira", "server_id": 12, "kind": "timeout", "message": "..."}]}, "sequence": n}`；
  每项由 `ToolSourceFault.to_dict()` 给出。发出点在 `runtime/lead_loop.py` 的 `run_lead_turn`：`turn_start` 之后紧接着发，取
  `TurnConfiguration.scoped.faults`。恢复执行也走 `run_lead_turn`，所以恢复后的续跑回合同样会发。没有 fault 时不发，事件序列不变。

**传给子代理、队友、委派**：同一个回合里身份不变，所以这些子执行都不重新解析。
- 父回合把本身份的全部作用域工具（`ResolvedScope.scoped`），连同按 6.2 节为子执行选出的可见名单，一起往下传，
  打包成值类型 `ScopedGrant(tools: tuple[Tool, ...], visible: frozenset[str])`，放在 `harness/domain/tool.py`。
- 传递通道是 M0 新增的那几个参数：
  - `ToolContext.scoped`：父回合的 `ScopedGrant`，交给 Agent 工具使用；
  - `SubAgentLauncher.run(..., scoped=...)`、`SubAgentRunner.run / run_teammate(..., scoped=...)`：子执行收到的 `ScopedGrant`。
- `SubAgentRunner` 用两份工具集：
  - 查策略用 `self.tools.with_tools(*scoped.tools)`；
  - 可见集是「平台工具按规格和父名单裁剪的结果」，再加上 `scoped.tools` 里名字在 `scoped.visible` 中的那些工具。
- 来自 Workflow 的成员调用时，由 WorkflowRuntime 按成员的绑定构造 `ScopedGrant`。
- **M2 落地**：
  - Agent 工具（`harness/adapters/tools/builtin/agent.py`）的 `_dispatch` 新增必填关键字参数 `scoped: ScopedGrant | None`，原样交给
    `SubAgentLauncher.run(..., scoped=...)`。父回合名单统一取 `_round_names(ctx)`：`ctx.round_tool_names`，未注入时退回 `ctx.allowed_tool_names`。
    - 一次性子代理：`spec.inherit_scoped(ctx.scoped, _round_names(ctx))`；
    - 委派：`ctx.scoped.bound(config.tool_binding())`，再 `.narrowed(_round_names(ctx))`；`ctx.scoped` 为 None 时传 None。
  - 队友：`AgentRuntime._wake_team_members` 对每个成员规格调用 `spec.inherit_scoped(self.configuration.gateway.scoped, self.configuration.tools.names)`，
    经 `run_teammate(..., scoped=...)` 交给队友。父名单与原来传的 `parent_allowed_tool_names` 是同一份。
  - Workflow：`WorkflowRuntime._produce` 在 `_build_orchestrator` 之前调用一次 `_resolve_scope()`，结果作为 `_build_orchestrator` 新增的第四个参数
    `resolved`，再作为 `BaseOrchestrator(resolved=...)` 交给编排器；`turn_start` 之后有 fault 时发 `tool_sources`，与主回合一致。
    编排器的 `_member_scoped(config)` 按成员自己的 `config.tool_binding()` 选可见集，构造 `ScopedGrant(tools=resolved.scoped, visible=...)`，
    经 `SubAgentRunner.run(scoped=...)` 交给成员；`resolved` 为 None 或没有作用域工具时传 None。
  - Plan 模式：主回合的 `round_tool_names` 按 `PLAN_MODE_ALLOWED_TOOLS` 裁剪，本来就不含 MCP 工具，上面的交集自然为空。
    另外审核链在 Plan 模式下只放行 Explore / Plan 子代理（都带白名单），委派与 general-purpose 在派发前就被拒，所以实际上 Plan 模式下
    任何子执行都拿不到 MCP 工具。

**挂起与恢复**：
- ask 挂起时，只有当待执行的调用里有 MCP 工具，`continuation` 才新增 `mcp_refs` 这个键，
  值是这些调用的 `McpToolRef`，包括 `config_rev` 和 `schema_sha256`。没有 MCP 调用时，`continuation` 的形状和现在完全一样，
  黄金测试里固化的形状不受影响。
- M1c 落地的形状：`mcp_refs = {tool_use_id: McpToolRef.to_dict()}`，即
  `{"call-1": {"server_id": 11, "server_key": "github", "config_rev": 1, "remote_name": "delete_repo", "model_name": "mcp__github__delete_repo", "schema_sha256": "..."}}`，
  覆盖 `pending` 里**全部** MCP 调用（不只是当前审批的那一个）。在同一暂停点上再次挂起时，已冻结的调用沿用原快照。
  - 运行时不认识 `McpToolRef`：领域层 `Tool` 新增 `route_snapshot() -> dict | None`（内置工具为 None），`McpTool` 返回 `ref.to_dict()`；
    `ToolSet.route_snapshot_of(name)` 按名取。runtime 只比对字典。
  - 核对：`runtime/tool_execution.py` 的 `route_changed(configuration, call, expected_routes)`，用本回合 `policies` 里同名工具的快照与冻结值整体比较，
    工具不在了也算不一致。被审批的那个调用在 `InteractionFlow._apply_tool_approval` 里核对（不一致时不写「始终允许」规则，审批记录记为 rejected）；
    剩余调用经 `run_tool_calls(..., expected_routes=...)` → `LeadToolExecutor.execute(..., expected_routes=...)` 在审核之前核对。
    不一致的调用记 `is_error=True` 的 tool_result，文本为 `ROUTE_CHANGED_MESSAGE`「MCP 工具已变更，本次审批的调用未执行」，并打一条 warning 日志。
- 恢复时重新解析，通常命中缓存，不需要网络 I/O。然后逐个核对每个待执行的 MCP 调用：它的路由键是否还在，
  `config_rev` 和 schema 摘要是否都一致。
  - 不一致的情况包括：server 已删除、地址或认证改了、工具已下线、schema 已变化。
  - 遇到不一致，这个调用记为拒绝，文本为「MCP 工具已变更，本次审批的调用未执行」，然后继续处理剩下的调用。
  - 不会在用户没批准过的地址或 schema 上执行。
- 现在审批通过之后**不再重新审核**，这是已知行为，黄金测试也已固化。MCP 工具同样沿用这个行为，
  靠上面的核对，保证「批准的」和「执行的」是同一个工具、同一个地址、同一份 schema。

**审批时改参数**：
- 审批响应这条请求路径只装配了平台工具（`runtime/agent.py:404-425`），没法对 MCP 工具做 `validate_input`。
- 所以本期 MCP 工具的 `tool_approval` 载荷里，`can_update_input` 为 False。
- 检查放在 `InteractionFlow._normalize_response`（`runtime/interaction_flow.py:298-321`）：这个函数本来就会读出已落库的
  `request_payload`。如果载荷里 `can_update_input is False`，而请求又带了 `updated_input`，就抛
  `AgentException.message(..., status_code=422)`。判断依据是载荷里的标志，不是工具名前缀；检查也不放在路由层，
  这样不会碰到 agent_service 黄金测试替身化的路由依赖。
- 内置工具的载荷不变，`can_update_input` 仍为 True。要支持修改 MCP 工具的参数，需要把校验推迟到后台恢复时再做，这一项列入 M4。
- 短事务第 8 步起这项检查与全局「始终允许」的角色核对移到决定脚本的 `normalize_decision`（`runtime/scripts/interaction.py`），
  判断依据仍是已落库的请求载荷；「始终允许」规则改由执行体核对路由快照之后、执行已批准调用之前写入（`grant_always_allow`）。
- M1c 落地：`_build_payload` 按 `configuration.policies.source_of(name)`（`ToolSet.source_of`）判断，来源非 None 时 `tool` 里多一个 `source`，
  `can_update_input = source is None`。`_normalize_response(request, kind, response_payload)` 改为接收 `save_response` 已读出的请求，不再多查一次库；
  422 的文案为「该工具不支持在审批时修改参数」，`details={"tool_name": ...}`。

### 6.4 提示缓存

- Anthropic 渲染请求的顺序是 tools → system → messages，现有的缓存断点只打在 system 段上
  （`harness/adapters/models/anthropic_client.py:430-447`）。所以只要 `tools` 有任何变化，整段前缀缓存都会失效，
  MCP 工具排在内置工具后面也带来不了局部收益。
- 能做到的是让 `tools` 尽量不变：
  - 回合内冻结；
  - 顺序确定：内置工具按 BuiltinToolProvider 的顺序在前，MCP 工具按模型名字典序在后；
  - 命名与 server 返回工具的顺序无关。

  同一个用户连续两个回合，只要 MCP 工具没有变化，`tools` 就逐字节相同，跨回合的缓存仍然有效。
- MCP 工具的描述只放在 `tools` 里，不进系统提示。server 的使用说明（`instructions`）本期不注入，原因见 9.3 节。

## 7. 数据模型（mcp_server 域）

所有表都继承 Base 的审计字段和软删除，带中文 comment，外键显式写 `ondelete`，在 `database/registry.py` 登记，
用新的 Alembic 迁移创建。

**`mcp_servers`**：server 配置，共享 server 和私有 server 都在这张表里，不放凭证。

| 列 | 类型 | 说明 |
|---|---|---|
| id | PK | |
| workspace_id | FK workspaces，CASCADE，索引 | 租户 |
| owner_user_id | FK users，CASCADE，可空，索引 | NULL 表示共享 server；非空表示私有 server，值为创建者（7.2 节） |
| server_key | String(24) | 工作区内唯一（部分唯一索引，`is_deleted = false`），共享和私有一起算，创建后不可修改，决定工具名前缀 |
| name / description | String(120) / Text | 展示用；description 由配置者填写，不取 server 自报的内容 |
| url | String(2048) | 规范化后的 https 地址（canonical URI，不带尾斜杠） |
| auth_type | String(16) | `none` / `static_headers` / `oauth` |
| approval_mode | String(24) | `always`（默认）/ `trust_annotations` / `never` |
| tool_allowlist / tool_denylist | JSONB，MutableList，default=list | MCP 原名；allowlist 为空表示不限制 |
| call_timeout_seconds | Integer，可空 | 为空时用全局配置，非空时与全局配置取较小值 |
| config_rev | Integer，默认 1 | 地址、认证、过滤、超时、启用状态任一变更就加一，作为连接池的键和挂起快照的核对依据 |
| is_enabled | Boolean | |
| last_probe_at / last_probe_error | 时间戳 / Text | 最近一次探测的时间和结果，错误文本已脱敏 |
| tools_snapshot | JSONB，MutableList，default=list | 最近一次成功拉到的 `[{name, description, input_schema_sha256, annotations}]`，只用于管理界面展示、差异对比和权限规则的工具名校验，**运行时不读** |
| created_by | FK users，SET NULL | |

`tools_snapshot` 的来源：
- 静态请求头或无认证的 server，由管理员探测时写入；
- OAuth server 的管理员探测不带 token（8.4 节），拿不到工具清单。所以每当有用户授权成功或者回合解析成功时，
  只要清单和快照不一致，就由 `McpServerService.record_tools_snapshot` 在独立短事务里回写快照，
  内容只有工具元数据，不含任何用户数据。快照为空时，权限规则改为按 server 前缀校验（9.1 节）。

**`mcp_server_secrets`**：静态请求头，一个 server 一行。

| 列 | 说明 |
|---|---|
| server_id | FK mcp_servers，CASCADE；部分唯一索引（`is_deleted = false`） |
| headers | JSONB，MutableDict，default=dict；`{header_name: value}`，明文 |

**`mcp_oauth_clients`**：OAuth 客户端注册信息，一个 server 一行。issuer 的绑定和校验由 SDK 处理：issuer 记在 client_info 里，
授权服务器一换，SDK 会清空旧的 client_info 并重新注册（`auth/oauth2.py:684-694`）。SDK 的 `TokenStorage` 接口不带 issuer 参数，
所以表上不以 issuer 作键。

| 列 | 说明 |
|---|---|
| server_id | FK mcp_servers，CASCADE；部分唯一索引（`is_deleted = false`） |
| issuer | String，普通列，用于排查问题和展示 |
| client_info | JSONB；内容是 SDK 的 `OAuthClientInformationFull`，可能包含 client_secret，明文 |

**`mcp_oauth_tokens`**：按用户保存的 token。

| 列 | 说明 |
|---|---|
| server_id | FK mcp_servers，CASCADE |
| user_id | FK users，CASCADE；与 server_id 组成部分唯一索引（`is_deleted = false`），撤销授权（软删）之后可以重新授权 |
| issuer | String，普通列 |
| token | JSONB；内容是 SDK 的 `OAuthToken`，明文 |
| expires_at / scope | 明文，用于提前刷新和排查问题 |

**`agent_mcp_servers`**：自建 Agent 绑定的 server。按「表归谁就由谁的域管」的约定，这张表归 **agent 域**，
和 `agent_tools` 放在一起（`agent/models.py`）。

| 列 | 说明 |
|---|---|
| agent_id | FK agents，CASCADE |
| server_id | FK mcp_servers，CASCADE；与 agent_id 组成部分唯一索引 |
| tool_names | JSONB，MutableList，可空；MCP 原名白名单。只有 NULL 表示这个 server 的全部工具，写入空列表 `[]` 时报中文错误，避免「空等于全部」这种放权方向的歧义 |

跨域调用和导入方向：
- agent → mcp_server：写入绑定时，`AgentDefinitionService` 调用 `McpServerService.require_usable(workspace_id, server_ids)`，
  校验这些 server 都属于本工作区、已启用，并且是共享 server（私有 server 不能绑定到 Agent，7.2 节）。这是模块级导入。
- mcp_server → agent：软删 server 时，`McpServerService` 调用 `AgentDefinitionService.unbind_mcp_server(server_id)`，
  由 agent 域软删相关绑定。这条在函数体内局部导入，用来打破导入环，仓库里已有先例 `harness/adapters/tools/builtin/agent.py:140-141`。
  `tests/test_import_isolation.py` 只检查模块级导入环。

M2 落地（`agent/`，迁移 `alembic/versions/0033_agent_mcp_servers.py`，revision `0033_agent_mcp_servers`）：
- ORM `AgentMcpServerRecord`（`agent/models.py`），`AgentRecord.mcp_bindings` 关系，已在 `database/registry.py` 登记。列按上表实现，另外：
  - `tool_names` 用 `json_type(none_as_null=True)`（`database/base.py` 的 `json_type` 新增这个关键字参数，默认 False，其他列不受影响），
    Python 的 None 写成 SQL NULL，而不是 JSON 的 `null`；
  - 部分唯一索引 `uq_agent_mcp_servers_active_agent_server (agent_id, server_id) WHERE is_deleted = false`；
  - CHECK `ck_agent_mcp_servers_tool_names`：`tool_names IS NULL OR tool_names <> '[]'::jsonb`，给 Service 层的空列表校验兜底；
  - 普通索引 `agent_id`、`server_id`、`is_deleted`。
- 迁移在开发库上执行过 `upgrade head` → `downgrade -1` → `upgrade head`；用 alembic 的 `compare_metadata` 比较，库表结构与 ORM 无差异。
- 全量替换的写法与 `agent_tools` 不同：解除绑定是软删，重新绑定插新行，不复活旧行（`agent_tools` 是唯一约束，只能复活）。
  `AgentRepository.soft_delete`（删 Agent）同时软删 MCP 绑定。
- 跨域方法：
  - `McpServerService.require_usable(workspace_id, server_ids, *, actor_user_id) -> dict[int, str]`（server_id → server_key）：
    本工作区查不到（别的工作区、已删除、不存在）和别人的私有 server 一律 404「MCP server 不存在」，`details={"server_ids": [...]}`；
    本人的私有 server 400「私有 MCP server 不能绑定到 Agent，只能绑定工作区共享的 server」；停用的共享 server 409「MCP server 已停用，不能绑定」。
    多了 `actor_user_id`：要区分「本人的私有 server」（可以明说不能绑）和「别人的私有 server」（只能说不存在）。
  - `McpServerService.enabled_shared_keys(workspace_id, server_ids) -> dict[int, str]`：运行配置用，只返回已启用的共享 server，不报错。
  - `AgentDefinitionService.replace_mcp_bindings(workspace_id, agent_id, actor_user_id, bindings: list[AgentMcpBindingInput]) -> AgentRecord`：
    权限与行锁同 `replace_tool_bindings`（owner / admin，`_get_required_for_update`）；`AgentMcpBindingInput(server_id, tool_names: tuple[str, ...] | None = None)`。
    同一 server 出现两次报 400「同一个 MCP server 只能绑定一次」；`tool_names=()` 报 400「MCP 工具白名单不能为空列表；要绑定该 server 的全部工具请传 null」；
    白名单去重保序。规范化在 `require_usable` 之前，失败时不查 server。
  - `AgentDefinitionService.unbind_mcp_server(server_id) -> None`：按 server_id 软删全部有效绑定（server_id 全局唯一，不再限定工作区）。
  - 依赖方向：`agent.service` 在模块级导入 `mcp_server.service`；`mcp_server.service` 在 `delete_server` 函数体内导入 `agent.service`。
    `tests/test_import_isolation.py` 的模块级导入环检查通过。

M1b 落地（`mcp_server/`，迁移 `alembic/versions/0031_mcp_servers.py`，revision `0031_mcp_servers`）：
- 只建 `mcp_servers`（ORM `McpServerRecord`）和 `mcp_server_secrets`（`McpServerSecretRecord`）两张表，已在 `database/registry.py` 登记。
  OAuth 的两张表留到 M3（已建，见本节 M3 落地），`agent_mcp_servers` 留到 M2（已建，见本节末尾 M2 落地）。
- 列按上表实现，另外：
  - 两个 CHECK 约束 `ck_mcp_servers_auth_type`、`ck_mcp_servers_approval_mode`；
  - 部分唯一索引 `uq_mcp_servers_active_workspace_key (workspace_id, server_key) WHERE is_deleted = false`，共享和私有 server 一起算；
  - `uq_mcp_server_secrets_active_server (server_id) WHERE is_deleted = false`；
  - 普通索引：`workspace_id`、`owner_user_id`、`created_by`、`server_id`、`is_deleted`。
- 凭证变更时软删旧行再插新行，有效行始终只有一行。
- 迁移在开发库上执行过 `upgrade head` → `downgrade -1` → `upgrade head`。用 alembic autogenerate 比较两张新表，库表结构与 ORM 无差异。
- 包结构：`models.py`、`schemas.py`、`repository.py`、`service.py`、`source.py`（`McpServerSource` 的实现，见 4.1 节）、`api.py`。
- `McpServerService(db)` 的公开方法。前八个就是 `McpServerRegistry`，签名见 4.1 节；后两个给回合和 permission 域用：

| 方法 | 规则 |
|---|---|
| `list_servers(workspace_id, actor_user_id)` | 活跃成员可调。owner / admin 看全部共享 server，成员只看已启用的；另加本人的私有 server，共享在前。不读凭证表 |
| `get_server(workspace_id, actor_user_id, server_id)` | 可见规则同上，看不到一律 404。不读凭证表 |
| `prepare_create(workspace_id, actor_user_id, draft)` | 共享 server 要 owner / admin（403）；私有 server 要活跃成员，且没超过 `mcp_max_private_servers_per_user`（409，`details={"limit": n}`）；server_key 被占用报 409「server_key 已被占用」，`details` 只有 `server_key` |
| `create_server(workspace_id, actor_user_id, draft, probe)` | 重新核对角色；私有 server 在咨询锁里重新核对上限。写入配置、快照、探测时间、`config_rev=1`，有请求头时写凭证行；`IntegrityError` 转 409「server_key 已被占用」 |
| `load_for_write(workspace_id, actor_user_id, server_id)` | 读脚本，不加锁。看不到报 404，看得到但不能改报 403（成员对共享 server）；读出凭证 |
| `apply_update(workspace_id, actor_user_id, server_id, update, probe)` | 加行锁，核对 `config_rev`（409）；写入计划，带探测结果时一并刷新快照；凭证有变化时替换 |
| `delete_server(workspace_id, actor_user_id, server_id)` | 加行锁，软删 server 与凭证 |
| `record_probe(workspace_id, actor_user_id, server_id, probe, base_rev)` | 加行锁，核对 `config_rev` 仍是 `base_rev`（409）；写探测时间；成功时清空错误、替换快照，失败时记错误、保留快照；不改 `config_rev` |
| `list_usable(workspace_id, user_id) -> list[McpServerEntry]` | `McpServerSource` 的数据：已启用的共享 server 加本人已启用的私有 server，带凭证。身份来自可信的回合，不再校验成员 |
| `is_known_shared_tool(workspace_id, tool_name) -> bool` | 9.1 节的工具名校验：用 `server_key_of` 取出 key，只查共享 server（停用的也算）；有快照时按快照原名算出模型名精确匹配，快照为空的 OAuth server 按前缀匹配；私有 server 不参与 |

- 地址存规范化后的形式（`canonical_server_url`）：协议和主机名转小写，去掉默认端口和路径末尾的斜杠，空白与控制字符直接拒绝。
  https、userinfo、片段和内网地址的安全校验仍由适配层探测时做（5.6 节）。
- 本阶段 `auth_type` 只开放 `none` 和 `static_headers`。Schema 层拒绝 `oauth`，返回 422；领域层 `McpServerDraft` 也拒绝它，返回 400「OAuth 认证尚未开放」。
  原因是 OAuth server 的授权流程与探测方式要到 M3 才有。**M3 已放开**：Schema 的 `auth_type` 接受 `oauth`，删除领域层的 `_reject_oauth`；
  OAuth server 与 `none` 一样不能带静态请求头（400「只有 static_headers 认证方式可以配置请求头」）。

M3 落地（`mcp_server/`，迁移 `alembic/versions/0034_mcp_oauth.py`，revision `0034_mcp_oauth`）：
- ORM `McpOAuthClientRecord`（`mcp_oauth_clients`）、`McpOAuthTokenRecord`（`mcp_oauth_tokens`），已在 `database/registry.py` 登记。列按上表实现：
  - `issuer` 为 `String(2048)`、可空；`client_info`、`token` 为 JSONB（`MutableDict`，`default=dict`）；`expires_at` 带时区、可空；`scope` 为 Text、可空；
  - 部分唯一索引 `uq_mcp_oauth_clients_active_server (server_id)`、`uq_mcp_oauth_tokens_active_server_user (server_id, user_id)`，都是 `WHERE is_deleted = false`；
  - 普通索引 `server_id`、`user_id`、`is_deleted`；外键 `server_id → mcp_servers` CASCADE、`user_id → users` CASCADE。
- 迁移在开发库上执行过 `upgrade head` → `downgrade -1` → `upgrade head`；用 alembic 的 `compare_metadata` 比较，库表结构与 ORM 无差异。
- 写法：客户端注册与 token 变更都是软删旧行再插新行，有效行始终只有一行（同 `mcp_server_secrets`）。
- `McpServerService` 新增的方法（前三个是 `McpServerRegistry`，走请求事务；其余由 `McpOAuthCatalog` 经网关在独立短事务里调用，事务脚本在 `mcp_server/service.py` 末尾）：

| 方法 | 规则 |
|---|---|
| `require_oauth_server(workspace_id, actor_user_id, server_id) -> McpServerConfig` | 可见规则同 `get_server`，看不到一律 404（别人的私有 server 因此只有 owner 本人能授权）；不是 OAuth 400；停用 409 |
| `save_oauth_token(workspace_id, actor_user_id, grant) -> McpServerView` | 同上的校验，再核对 `config_rev` 与授权发起时一致（409）；软删本人旧 token 再插新行；撞部分唯一索引转 409。不给 server 行加锁，原因见 10.1 节 M3 落地 |
| `revoke_oauth_token(workspace_id, actor_user_id, server_id) -> bool` | 看不到 404、不是 OAuth 400；停用的也能撤销；软删本人的有效 token，返回是否确有 token |
| `get_oauth_client(server_id)` / `save_oauth_client(server_id, client)` | 读写客户端注册；写入是软删旧行再插新行 |
| `get_oauth_token(server_id, user_id) -> McpOAuthToken \| None` | 读有效 token；payload 缺 `access_token` 按没有处理 |
| `claim_token_refresh(server_id, user_id, stale_access_token, owner, lease_seconds) -> TokenRefreshClaim` | 8.2 节第 2 条的第一段：`FOR NO KEY UPDATE SKIP LOCKED` 锁 token 行，行被别的事务锁着就按「别人在刷」返回（不等锁）；库里已不是 `stale_access_token`（或没有有效 token）直接返回库里的；否则 CAS 取刷新租约（版本未变，租约空闲、已过期或本就属于 owner），取不到也按「别人在刷」返回 |
| `finish_token_refresh(lease, refreshed) -> bool`、`release_token_refresh(lease) -> bool` | 第三段：仍持租约、`version` 未变、未被软删时写回新 token、`version + 1`、清租约；`refreshed` 为 None（授权服务器明确拒绝）同条件软删；返回是否写入，落空由调用方丢弃结果重读。刷新没有结果（网络错误、超时、取消）时只清自己的租约 |
| `invalidate_oauth_token(server_id, user_id, access_token) -> bool` | 调用中 401 且刷新失败时用。条件写：库里仍是这份 `access_token`、且没有未过期的刷新租约才软删；别的实例刚刷新出的新 token、正在刷新的那一份都不受影响 |
| `record_tools_snapshot(server_id, config_rev, tools) -> bool` | 第 7 节的快照回写：server 行 `FOR UPDATE SKIP LOCKED`（管理员正在改就跳过，下次再写）；不是 OAuth、`config_rev` 已变或清单与快照一致都不写 |

- 既有方法的变化：
  - `list_servers` / `get_server` 给 OAuth server 附带当前用户的授权状态（`McpServerView.oauth`），只读 token 表，不回显 token；
  - `list_usable` 给 OAuth server 附带调用用户本人的 token（`McpServerEntry.oauth_token`）；
  - `apply_update` 在地址或认证方式变化时软删这个 server 的全部 token：旧 token 的受众（resource）已不是它；
  - `delete_server` 同时软删客户端注册与全部 token；
  - `_apply_probe` 遇到 `tools_listed=False`（OAuth server 的探测）不覆盖快照。

### 7.1 凭证存储

MCP 凭证明文存储，与 `model_providers.api_key` 的做法一致（2026-11-12 拍板）。涉及三样东西：
静态请求头的值、OAuth 的 access_token 和 refresh_token、OAuth 客户端注册信息里的 client_secret。

- 凭证单独放在 `mcp_server_secrets`、`mcp_oauth_clients`、`mcp_oauth_tokens` 三张表里，不和 `mcp_servers` 放在一起。
  列表、详情这类展示接口只读 `mcp_servers`，响应 Schema 用 `from_attributes` 转换时不会把凭证带出去；
  只有建连和 OAuth 流程才读凭证表。
- 凭证不写日志、API 错误响应、SSE 事件、`tool_calls` 和测试快照。
- 已知风险：能读数据库或备份的人可以直接拿到这些凭证。规范要求客户端在传输和存储中对 refresh token 保密
  （`basic/authorization/index.mdx:304-306`，MUST），明文存储时这一条只能靠数据库的访问控制来保证。
  以后如果要加密，改动集中在这三张表和 `McpServerService` 读写凭证的几个方法上，外加一次数据迁移。

接口回显：
- 请求头只返回名字，值统一显示为 `********`；更新时如果客户端回传的是掩码，就保留原值。
- OAuth 只返回「已授权 / 未授权 / 已过期」和 scope，不返回 token。

### 7.2 私有 server

工作区成员可以给自己配置 MCP server，只有本人能看到和使用（2026-11-11 拍板）。私有 server 和共享 server 在同一张表里，
`owner_user_id` 非空即为私有。

**可见性**：

- 私有 server 只出现在 owner 本人的回合里，`lead` 档位通过 `ToolBinding.all()` 加载（6.2 节）。
  回合的身份是发起人：会话只有创建者能写（`session/service.py:168-177`），审批恢复也会核对发起人
  （`runtime/interaction_flow.py:287`），所以私有 server 不会被别人的回合用到。
- 管理接口只对 owner 本人返回私有 server；工作区管理员也看不到别人的私有 server，因为它的地址可能带着个人信息。
- **自建 Agent 不能绑定私有 server**：Agent 是工作区共享资源，别的成员用这个 Agent 时并没有这个 server。
  `McpServerService.require_usable` 遇到私有 server 直接报中文错误。
- 子代理、队友、委派沿用 6.2 节的规则，从父回合继承，所以只会出现在 owner 本人的执行链里。

**凭证**：

- 私有 server 的静态请求头属于个人凭证，授权分区取 `user:{owner_user_id}`，不与工作区共享（5.2 节）。
- 私有 server 也可以用 OAuth，流程同 8.2 节，只有 owner 本人能发起授权。
- 凭证同样存在 `mcp_server_secrets`，按 server_id 一行。server 本身已经归属到人，不需要再按用户分行。

**安全约束**：

- SSRF 规则相同，但私有 server **不适用** `mcp_allowed_private_hosts` 白名单，地址必须是公网地址。
  白名单是运维为共享 server 放行内网服务用的，普通成员不能借它访问内网。
- 审批模式由 owner 自己选（3.2 节），只影响本人。
- 每人的私有 server 数量上限为 `AGENTOS_MCP_MAX_PRIVATE_SERVERS_PER_USER`（默认 10），避免回合开始时并发列工具的数量失控。
- 权限规则：私有 server 的工具名同样以 `mcp__{server_key}__` 开头。工作区管理员不知道私有 server 的存在，
  不会给它的工具配全局规则；owner 在审批时选 `always_scope=global` 仍按 9.1 节，需要 owner / admin 身份。
- `server_key` 和共享 server 在同一个命名空间里唯一。这样不同 server 的工具名不会重复，权限规则也不会误伤。
  代价是建 server 时可能因为 key 已被别人的私有 server 占用而失败，管理员建共享 server 时也一样。错误信息只说「已被占用」，不透露是谁。

**成员离开工作区**：私有 server 保留在库里但不再生效，因为每个请求都会实时校验工作区成员身份（`api/deps.py:55-80`）。用户被删除时按外键 CASCADE 清理。

## 8. 认证

### 8.1 静态请求头（`auth_type=static_headers`）

- 共享 server 由管理员配置，整个工作区共用，授权分区是 `ws:{workspace_id}`，适合 API Key 这类服务账号凭证。
  私有 server 的请求头归 owner 个人，授权分区是 `user:{owner_user_id}`（7.2 节）。
- 请求头名称不能是 `Host`、`Content-Length`、`Mcp-*`、`Cookie`，值不能包含 CR 或 LF。
- 请求头里不支持 `{{user_id}}` 这类模板变量：这是请求头注入和凭证窃取的常见入口（LibreChat GHSA-pmw7）。
  需要按用户区分身份的 server，请走 OAuth。

### 8.2 OAuth 2.1（`auth_type=oauth`）

授权分两条路径，复用 SDK 的程度不一样。下文提到的 SDK 行为都以 v2.3 源码（`client/auth/oauth2.py`）为准。

**为什么不能把调用路径整个交给 `OAuthClientProvider`**：

- SDK 的 provider 初始化时，用 `_initialize` 从存储读出 token（`:564-568`），但没有设置过期时间。
  `is_token_valid` 又把「没有过期时间」当成有效（`:186-192`），结果库里读出来的过期 token 会被原样发出去。
- 收到 401 后，SDK 直接走完整授权流程，不先尝试刷新。这个过程中还会重新发现元数据；如果发现 issuer 对不上，
  会清空 client_info 并重新做 DCR，改写共享的 client 记录。最后才因为缺少 `redirect_handler` 报错（`:385-443,624-787`）。
- provider 初始化后把 token 缓存在内存里，只有刷新失败时才重新读存储（`:620`）。别的实例刷新过的 token，它看不到。
- 浏览器授权码流程在同一个协程里先调 `redirect_handler(url)`，再 `await callback_handler()` 等授权码（`:385-443`）。
  这是为桌面客户端设计的：本地起一个回调服务器。到了多 worker 的服务端，发起授权和收到回调是两次独立的 HTTP 请求，
  可能落在不同进程上。如果让发起授权的协程挂着等，就会退化成 HugAgentOS 那种「worker 轮询 Redis、一重启流程就丢」的做法。

**AgentOS 的做法**：token 的生命周期（读取、刷新、写回）由 AgentOS 自己掌握。协议细节则复用 SDK 导出的工具函数
（`auth/utils.py` 里构造 PRM / AS 元数据发现 URL 的函数、`validate_metadata_issuer`、`validate_authorization_response_iss`、
`create_client_registration_request`、`should_use_client_metadata_url`，以及 `auth/oauth2.py:115` 的 `PKCEParameters`），不自己重写协议。
M3 开始时先做一次 spike，确认具体能复用哪些函数，结论回写到本文。

**M3 spike 结论**（2026-11-13，已安装的 mcp 2.3.0；`client/auth/oauth2.py`、`client/auth/utils.py`、`shared/auth.py`、
`shared/auth_utils.py`、`shared/_httpx_utils.py` 与克隆逐字节相同）：

- 直接复用的函数（均为公开名，只有 `check_registration_usable` 在 `oauth2.py` 里没进 `__all__`，但同样是模块级公开函数）：

| 用途 | SDK 函数与签名 |
|---|---|
| PRM 发现 URL | `utils.build_protected_resource_metadata_discovery_urls(www_auth_url: str \| None, server_url: str) -> list[str]` |
| AS 元数据发现 URL | `utils.build_oauth_authorization_server_metadata_discovery_urls(auth_server_url: str \| None, server_url: str) -> list[str]` |
| 元数据请求 | `utils.create_oauth_metadata_request(url: str) -> httpx2.Request`（带 `MCP-Protocol-Version`） |
| 解析 PRM / AS 元数据 | `async utils.handle_protected_resource_response(resp) -> ProtectedResourceMetadata \| None`；`async utils.handle_auth_metadata_response(resp) -> tuple[bool, OAuthMetadata \| None]`（3xx～4xx 换下一个 URL，5xx 停止） |
| 401 挑战 | `utils.extract_resource_metadata_from_www_auth(resp)`、`utils.extract_scope_from_www_auth(resp)`、`utils.extract_field_from_www_auth(resp, name)` |
| issuer 校验 | `utils.validate_metadata_issuer(oauth_metadata: OAuthMetadata, expected_issuer: str) -> None`；`utils.issuers_match(a, b) -> bool` |
| RFC 9207 | `utils.validate_authorization_response_iss(iss: str \| None, oauth_metadata: OAuthMetadata \| None) -> None` |
| resource（RFC 8707） | `shared.auth_utils.resource_url_from_server_url(url) -> str`、`check_resource_allowed(requested_resource, configured_resource) -> bool` |
| scope 选择 | `utils.get_client_metadata_scopes(www_authenticate_scope, protected_resource_metadata, authorization_server_metadata=None, client_grant_types=None) -> str \| None` |
| CIMD | `utils.should_use_client_metadata_url(oauth_metadata, client_metadata_url) -> bool`、`utils.is_valid_client_metadata_url(url) -> bool`、`utils.create_client_info_from_metadata_url(client_metadata_url, redirect_uris=None) -> OAuthClientInformationFull` |
| DCR | `utils.create_client_registration_request(auth_server_metadata, client_metadata: OAuthClientMetadata, auth_base_url: str) -> httpx2.Request`、`async utils.handle_registration_response(resp) -> OAuthClientInformationFull`（丢弃线上的 issuer）、`oauth2.check_registration_usable(client_info) -> None` |
| 客户端与 issuer 绑定 | `utils.credentials_match_issuer(client_info, issuer: str, client_metadata_url: str \| None) -> bool` |
| PKCE | `oauth2.PKCEParameters.generate() -> PKCEParameters`（`code_verifier` 128 字符，S256） |
| token 响应 | `async utils.handle_token_response_scopes(resp) -> OAuthToken` |

- 不复用的：`OAuthClientProvider` 与 `TokenStorage`（理由见上）；`OAuthContext.prepare_token_auth` 是 `OAuthContext` 的方法，
  构造它要给 `storage`、`client_metadata` 等整套上下文，所以照它的三个分支（`client_secret_basic` 用 URL 编码后的 Basic 头并从表单去掉 secret、
  `client_secret_post` 放表单、`none` 不带）在适配器里写了十几行；未知方法在注册时已被 `check_registration_usable` 拒绝。
  `calculate_token_expiry` 读 `time.time()`，改用注入的时钟算 `expires_at`。
- SDK 没做、AgentOS 补上的：规范要求 AS 元数据的 `code_challenge_methods_supported` 含 `S256`，否则拒绝继续（MUST），SDK 不查；
  `authorization_endpoint` 只交给浏览器，不经 `PinnedTransport`，单独按 https 规则校验。
- **换 token 与刷新的请求怎样组装最省事**：表单字段照抄 SDK 的 `_exchange_token_authorization_code` / `_refresh_token`
  （`grant_type`、`code` / `refresh_token`、`redirect_uri`、`client_id`、`code_verifier`），`resource` 一律带（规范要求「不论 AS 是否支持都要带」，
  SDK 只在有 PRM 时带，AgentOS 必有 PRM，结果相同）；客户端认证按上面三个分支；响应交给 `handle_token_response_scopes`；
  刷新响应缺 `refresh_token` / `scope` 时沿用旧值，同 SDK 的 `_handle_refresh_response`。
- **自己发出的请求怎么走 SSRF 防护**：`McpHttpFactory.oauth_client(config)` 另建一个不带任何默认请求头的 httpx2 客户端，
  transport 是不预置固定 IP 的 `PinnedTransport`：MCP server、PRM、AS 元数据、注册与 token 端点各自首次请求时解析、校验、固定，
  地址规则与该 server 相同（私有 server 不适用内网白名单）。`follow_redirects=False`、`trust_env=False`；元数据请求遇 3xx 当作「此处没有」
  换下一个候选 URL，注册与 token 请求遇 3xx 当作失败。响应体读取有上限（1 MiB）。
- **实测**（`httpx2.ASGITransport` 挂假 server）：
  - 在 `httpx2.Auth.async_auth_flow` 里抛异常，会让 SDK Streamable HTTP 的 `post_writer` 任务组整体退出，调用方只拿到 `CancelledError`，
    连接随之报废。所以 `McpTokenAuth` 绝不抛异常：失败时不带 token 照常发出（server 回 401），失败原因经 contextvar 交给调用方。
  - contextvar 能到达认证插件：SDK 的 `ContextSendStream` 在 `send` 时拷贝发送方上下文，`post_writer` 用 `sender_ctx.run(...)` 起处理任务。

1. **`McpTokenAuth(httpx2.Auth)`**：调用路径上的认证插件，按 `(server, user)` 构造，挂在这个用户的 MCP 连接上。
   - 首次请求时从 `McpServerService` 读出 token 缓存在内存里，后续请求直接用缓存；发现 `expires_at` 已过期就先刷新。
     收到 401 时，先**重新读库**：如果别的实例已经刷新过，直接换用新 token 重发；否则自己刷新一次再重发。
     这样不用每个请求都查一次库，又能感知其他实例的刷新。
   - 收到 401 就刷新一次再重发；刷新也失败，就返回 401。适配器把它映射成 `auth_required`（5.4 节）。
     这里不发起完整授权，因为服务端不能替用户打开浏览器。
   - 收到 403 `insufficient_scope`（step-up）同样映射成 `auth_required`，提示用户重新授权更大的 scope。
2. **刷新租约**（M3 原为持行锁跨 HTTP，docs/short-transaction-design.md §12.1 第 4 步改为租约）：
   - 不借用回合的会话，也不在任何事务里跨 HTTP。三段：
     1. 短事务：读 token，库里已不是手里那份（别的实例刷新过）就直接用；否则 CAS 写 `refresh_lease_owner`、
        `refresh_lease_expires_at`（数据库时钟）后提交。token 行正被别的事务锁着时不等锁（`SKIP LOCKED`），按别人在刷处理；
     2. 事务外向授权服务器发刷新请求，总时限 `AGENTOS_MCP_OAUTH_REFRESH_TIMEOUT_SECONDS`（默认 10 秒），
        租约时长为它加 5 秒，活着的刷新者不会失租；
     3. 短事务：按租约持有者与 `version` 条件写回、`version + 1`、清租约；落空（租约被接手、token 已被更新或撤销）丢弃结果、
        回到第 1 段重读，重读时 token 未变且租约空闲就用已拿到的结果写回，不发第二次刷新请求。授权服务器明确拒绝时同条件软删。
   - 取不到租约的一方每 200 毫秒重读：持有者写回就用新 token，失联、租约过期就接手；总等待不超过租约时长，超过报 `auth_required`。
     刷新失败、超时或被取消时放手租约，等待者不必等到期。
   - 职责划分：租约与条件写的 SQL 放在 mcp_server 的 Repository；刷新的 HTTP 请求由适配器以回调形式传给
     `McpOAuthStore.refresh_token_leased(server_id, user_id, stale_access_token, refresh)`。mcp_server 域自己不做网络 I/O。
   - 新 token 必须落库，不能随回合回滚而丢：授权服务器那边旧的 refresh_token 可能已经失效。
   - 串行是为了防止多个实例同时用同一个 refresh_token 刷新，被授权服务器当成重放攻击而吊销整组授权（LibreChat #15977）。
   - 提前刷新：回合开始解析工具时，如果离过期不到 `mcp_oauth_refresh_skew_seconds`（默认 300），就主动刷新，
     并加 0～30 秒的随机抖动，避免大量用户同时到期时集中刷新（LibreChat #12802）。
3. **授权的两个半程**：
   - 回跳地址指向**前端路由** `{AGENTOS_PUBLIC_BASE_URL}/mcp/oauth/callback`，不指向后端。
     后端只认 Bearer 认证（`api/deps.py:17-29`），仓库里没有 cookie 会话，浏览器从授权服务器跳回来时也不会带 Bearer，
     所以「核对当前登录用户」这一步只能由前端带着 Bearer 来完成。
   - `POST /api/mcp/servers/{id}/oauth/authorize`（前半程，Bearer 鉴权）：
     - 依次做 PRM 发现、AS 元数据发现和 issuer 校验、客户端注册（优先 CIMD，其次 DCR，结果写入 `mcp_oauth_clients`），
       最后生成 PKCE 参数和 state；
     - 把 `{state → (workspace_id, user_id, server_id, issuer, code_verifier)}` 写入 Redis，TTL 10 分钟；
     - 返回授权地址，地址里带 `resource` 参数（RFC 8707）。
   - `POST /api/mcp/oauth/complete {state, code, iss}`（后半程，Bearer 鉴权）：
     - 前端从回跳地址上取下这三个参数，带着 Bearer 调用这个接口；
     - 后端从 Redis 用 GETDEL **一次性取出** state，**核对 state 里记的 workspace_id、user_id 是否就是当前登录用户**，
       一致才继续，以此防止「把受害者的授权绑到攻击者账户上」（LibreChat GHSA-vf7j）；
     - 校验 `iss`（RFC 9207），再带着 code_verifier 和 `resource` 换 token，写入 `mcp_oauth_tokens`；
     - 哪个 worker 收到这次请求，就由它完成后半程。
   - 新增配置项 `AGENTOS_PUBLIC_BASE_URL`（前端的对外地址），用到 OAuth 时必填，要同步更新 `.env`、`.env.example` 和 Settings。
   - Redis 在项目里已经是必需依赖（run 事件流，启动时自检）。`disable_redis_events=true` 时 run 事件流退回进程内后端，
     这时 OAuth state 也退回进程内存储，只适合单进程本地调试，和 run 事件流的取舍一致。
4. **不实现 SDK 的 `TokenStorage`**：调用路径用的是 `McpTokenAuth`，授权的两个半程复用的是 `auth/utils.py` 里的工具函数，
   这些函数都不读写存储，所以两条路径都用不到 `TokenStorage` 协议。

**M3 落地**（`harness/adapters/mcp/oauth.py`、`oauth_state.py`）：
- 进程级 `McpOAuth(*, http, store, states, settings, clock=time.time)`，挂在 `McpRuntime(oauth=...)` 上，探测、回合解析、调用与管理入口共用：
  - `begin(config, *, workspace_id, user_id) -> str`：401 挑战（不带 token 发一个 `server/discover`，取 `WWW-Authenticate` 的 `resource_metadata`）→
    PRM 发现 → resource 校验 → AS 元数据发现与 issuer 校验 → 要求 `code_challenge_methods_supported` 含 S256 → 注册客户端 → PKCE 与 state →
    `states().put(state, McpOAuthPending, ttl_seconds=600)` → 返回授权地址（带 `resource`、`code_challenge`、`state`，scope 按 SDK 的 `get_client_metadata_scopes`）。
    PRM 找不到直接报错，不走 2025-03-26 的旧路径（规范要求 server 必须提供 PRM）；授权服务器取 PRM 列出的第一个。
  - `complete(callback, *, workspace_id, user_id, config_for) -> McpOAuthGrant`：`states().take(state)`（GETDEL）→ 不存在或过期 400 →
    `pending.require_owner(...)`，发起人不是当前用户 403（state 已被取出，作废）→ `validate_authorization_response_iss(iss, 记下的 AS 元数据)` →
    `config_for(server_id)`，`config_rev` 与发起时不同 409 → 带 `code_verifier`、`redirect_uri`、`resource` 换 token。
  - `refresh(config, user_id, stale) -> McpOAuthToken`：先取客户端注册与发现结果（按 `(server_id, config_rev)` 缓存 5 分钟），再进 `store.refresh_token_leased`，
    租约期间只有一次 token 请求的往返，不在任何事务里。授权服务器回 4xx 视为明确拒绝（回调返回 None，按租约条件标记失效），5xx 或网络错误抛异常、不写库、放手租约；
    issuer 与 token 记录的不同（授权服务器已更换）不把旧 refresh_token 发给新服务器，同样视为拒绝。失败一律抛 `McpAuthRequired`。
  - `invalidate(config, user_id, token)`、`forget_user` / `forget_server`（本进程缓存作废）、`check_metadata(config)`（探测用）、
    `record_snapshot(config, tools)`（本进程对同一份清单只写一次）。
- **客户端注册**：`ensure_client(...)` 已有注册且属于同一授权服务器（SDK 的 `credentials_match_issuer`）、回跳地址也没变就复用；否则
  CIMD（`client_id` = `{AGENTOS_PUBLIC_BASE_URL}/api/mcp/oauth/client-metadata.json`，要求该地址是 https 且授权服务器声明支持）优先，其次 DCR
  （`application_type="web"`、`token_endpoint_auth_method="none"`；授权服务器另行签发 secret 时按它返回的方法认证）。注册信息写入 `mcp_oauth_clients`。
  CIMD 文档由后端 `GET /api/mcp/oauth/client-metadata.json` 发布（不鉴权，只有公开的客户端元数据），经前端同域的 `/api` 代理对外。
- **`McpTokenAuth(httpx2.Auth)`**：按 token 来源构造；`TokenCell` 是本进程里一个 `(server, config_rev, 用户)` 的 token 缓存，同一身份的连接共用，
  内部 `asyncio.Lock` 让本进程内的刷新只做一次。授权完成后拉快照用 `GrantedToken`：只用刚换到的 token，不读库、不刷新
  （那时请求事务持有本人旧 token 行的锁，刷新路径不能在它里面走）。认证插件**不抛异常**（spike 实测，见上），没有 token 时不带 `Authorization` 照常发出，
  401 与 403 `insufficient_scope` 的结论写进 contextvar `AuthOutcome`（`track_auth()` 上下文），调用方据此映射。
- **回合解析**（`McpToolProvider._list_oauth_server`）：`McpServerEntry.oauth_token` 为 None（从未授权、已撤销或已失效）就丢掉本进程缓存、不发请求，
  记 `auth_required` fault；否则用它预置 `TokenCell`，离过期不到 `refresh_skew_seconds + jitter()` 就先刷新，`jitter` 是
  `OAuthClientSettings` 的字段，默认 `secrets.randbelow(30_001) / 1000`（0～30 秒，适配层读随机数）。列表失败且 `AuthOutcome.auth_required`
  记 `auth_required`；授权类故障不沿用旧清单（与连接故障不同）。成功后 `summarize_tools` → `record_snapshot` 回写快照。
  `McpRuntime` 没有注入 OAuth（测试装配）时该 server 记 `invalid`，不回落成无认证连接。
- **state 存储的落位**：端口 `OAuthStateStore` 在 `harness/app/mcp_port.py`；实现 `RedisOAuthStateStore(clients: RedisClients, *, key_prefix)`、
  `LocalOAuthStateStore(*, clock)` 在 `harness/adapters/mcp/oauth_state.py`。Redis key 为 `agentos:mcp:oauth:state:{sha256(state)}`
  （不放 state 原文），`SET EX 600` 写入、`GETDEL` 取出。组装根的 `mcp_oauth_state_store()`（`@cache`，首次用到时才连 Redis）：
  `disable_redis_events=true` 时用进程内实现；否则用 `build_redis_clients(...)` 建 Redis 客户端，未配置 `AGENTOS_REDIS_URL` 抛中文异常；
  `close_mcp_runtime()` 一并关闭它。
- **凭证不外泄**：token、code、code_verifier、client_secret 不进日志与错误；授权服务器的错误只记 HTTP 状态和 RFC 6749 的 `error` 码（只放行小写字母与下划线），
  不回显响应体；`McpOAuthToken`、`OAuthCallback`、`McpOAuthPending`、`McpOAuthClient` 的凭证字段都不进 repr。

### 8.3 缺少授权时的体验

- 回合开始解析工具时，如果某个 OAuth server 没有当前用户的有效 token，或者刷新失败，这个 server 本回合不提供工具，
  同时记一条 `auth_required` fault（带 `server_id`），通过 `tool_sources` 事件推给前端，前端据此引导用户去授权。
  回合本身照常进行。
- 本期不做「缺少授权就挂起回合、等用户授权完再恢复」这种 ask 形态（ADK 的 `_toolset_auth.py` 是这么做的），原因有两个：
  - 模型还没决定要不要用这个 server，就先把回合挂起，打断得太早；
  - 现有的 ask 挂起以单次工具调用为单位，不以工具来源为单位。

  2026-11-11 拍板：只提示用户去授权，不挂起回合。
- 调用过程中收到 401 并且刷新失败：返回 `ToolOutput.error("需要重新授权…")`，同时把这个用户在这个 server 上的
  token 标记为失效。
- M3 落地：fault 文本为「需要授权：请到 MCP 管理页为该 server 授权后再试」，scope 不足时为「授权范围不足：请到 MCP 管理页为该 server 重新授权」，
  都不带授权地址。调用时的文本为「需要重新授权 MCP server {key}」（5.4 节 M3 落地）。

### 8.4 健康状态区分身份

- 「server 挂了」和「这个用户没有凭证」是两回事，401 / 403 不能当作网络不可达。mcp-context-forge #4495
  就因为用管理员身份探测按用户授权的 server，把这类 server 全部误标成了离线。
- 管理员探测 OAuth server 时，只验证 PRM 和 AS 元数据能否发现，不需要 token；`last_probe_error` 只记录与身份无关的错误。
- M3 落地：`McpConnector.probe` 对 OAuth server 走 `McpOAuth.check_metadata`（同 `begin` 的发现与校验，但不注册、不换 token），
  成功返回 `McpProbeResult.metadata_only()`（`ok=True`、`tools_listed=False`），失败返回中文错误；探测结果不覆盖已有快照。
  新建 OAuth server 时快照为空，权限规则按 `mcp__{server_key}__` 前缀校验（9.1 节，M1b 已实现，M3 未改动）。

## 9. 审核与审批

### 9.1 接入现有审核链

经过 M0 之后，MCP 工具不需要任何专门的审核规则，`PolicyReviewer` 现有的规则链原样适用：

| 规则 | 对 MCP 工具的作用 |
|---|---|
| BudgetRule | 和内置工具一样计入工具调用预算 |
| PlanModeToolsRule | Plan 模式下，不在白名单里的工具一律拒绝 |
| ArgumentsRule | 调用 MCP 工具的 `normalize_arguments`：按 inputSchema 做 JSON Schema 校验（jsonschema，方言 2020-12），不通过就拒绝 |
| CapabilityRule | 从 `policies` 查到 `mcp_tool_policy`（3.2 节），全部档位都放行 |
| PermissionRule | 优先级依次为：会话规则、工作区 global 规则（`permission_rules.tool_name` 写模型名）、内置 Agent 的默认规则、按工具推导的默认值 |

- 按工具推导的默认值，就是 3.2 节由 `approval_mode` 和注解推导出的 `requires_approval`：需要审批就是 ask，否则是 allow。
- 需要审批的调用沿用现有的 `tool_approval` 交互。MCP 工具的载荷有三处不同：
  - `tool.source = "mcp:{server_key}"`，前端据此标注「来自外部 MCP server」；
  - `can_update_input` 为 False（6.3 节）；
  - `reason` 按 `policies` 判定，不再使用 `dangerous_tools()`（6.1 节）。

  内置工具的载荷保持不变。
- **「始终允许」的作用范围**：现在用户在审批时可以选 `always_scope=global`（`interaction/schemas.py:98-111`），
  运行时就会写入一条工作区级的 allow 规则（`runtime/interaction_flow.py:584-590` → `permission/service.py:100-116`），
  而这条路径只校验会话写权限。通过权限规则接口写全局规则则要求管理员身份（`permission/api.py`）。
  如果 MCP 工具沿用这个行为，任何成员审批一次，就能把管理员设的 `always` 变成全工作区放行。
  所以对 MCP 工具：
  - `always_scope=global` 只允许工作区 owner 或 admin 使用，其他成员返回 403；
  - 默认作用域 `session` 不受影响；
  - 检查同样放在 `InteractionFlow._normalize_response`：它读出 `request_payload` 后就能拿到工具名和 `tool.source`。
    当 `source` 以 `mcp:` 开头、`decision=always_allow` 且 `always_scope=global` 时，调用
    `WorkspaceService.require_workspace_role(workspace_id, user_id, {"owner", "admin"})`，这个方法自带 403。
  - 检查不放在 `interaction/api.py`：路由层只有会话写权限校验，拿不到工具名。
    另外，agent_service 黄金用例 `resolve/tool_approval_always_allow_updated_input` 带了 `always_scope=global`，
    它的驱动只替换了 SessionService 和运行时类，路由里如果多查一次库就会报错。

  内置工具的这个现状保持不动（2026-11-11 拍板）。
  M1c 落地：`InteractionFlow._normalize_response` 读已落库载荷的 `tool.source`，`mcp:` 开头且 `decision=always_allow`、`always_scope=global` 时
  调 `WorkspaceService(db).require_workspace_role(workspace_id, user_id, {"owner", "admin"})`，非管理员得到它自带的 403「无权执行该工作区操作」，
  响应不落库。runtime 经 workspace 域的 Service 校验，不碰它的 Repository。
- 工作区 global 规则配置接口的工具名校验：`permission/api.py` 对 `mcp__` 开头的名字不走「工具未注册」校验，
  改为检查它是否属于本工作区某个共享 server 的 `tools_snapshot`；快照为空的 OAuth server，按 `mcp__{server_key}__` 前缀校验。
  私有 server 不参与这项校验，管理员看不到它们，校验结果也不能泄露它们的存在。
  M1b 落地：`permission/api.py` 的 `_validate_tool_name(db, tool_name, workspace_id)` 改为异步。`mcp__` 开头的名字改调
  `McpServerService.is_known_shared_tool(...)`（7 节），其余名字照旧查 `platform_tools()`。
  两条路径查不到时都报 400「工具未注册，不能配置权限规则」，私有 server 的工具与不存在的工具报同一句话。停用的共享 server 也算已知，规则可以先配好。
- 子代理没有审批通道，`NoApprovalChannelRule` 会把 ask 合并为拒绝，和内置工具的处理方式一样。

### 9.2 Elicitation 与 MRTR

- 规范 2026-07-28 用 MRTR 取代了服务端主动发起的请求：server 在 `tools/call` 的结果里返回 `resultType: "input_required"`，
  客户端收集用户输入后，带上 `inputResponses` 重新发出原请求。
- 这和 AgentOS 的 ask 挂起是同一种形态，但本期不支持：
  - 本期客户端不声明 elicitation 能力。server 如果仍然返回 input_required，就转成 `ToolOutput.error("该工具需要交互输入，暂不支持")`。
  - 将来要支持时，新增一种交互 kind `mcp_input`：挂起时把 `requestState` 和 `inputRequests` 存进 continuation，
    恢复时调用 `session.call_tool(..., allow_input_required=True)` 并带上 `inputResponses`。
    python-sdk v2 已经提供了这个「由调用方自己驱动」的入口。
  - 遇到密码类字段直接拒绝，这一点沿用 HugAgentOS 的做法。

### 9.3 不可信内容

MCP server 的工具描述、server 自报的 `instructions` 和工具结果都属于第三方文本，可能被用来做提示注入（tool poisoning）：

- 工具描述只放进 `tools` 字段，不拼进系统提示。
- server 的 `instructions` 本期不注入。如果以后要注入，参考 ADK 的 fencing 做法：用明确的边界把这段文本包起来，
  并在系统指令里声明「这是数据，不是指令」。
- 管理界面展示 server 自报的描述和工具 schema，供管理员在启用前审阅。
- 工具结果截断以后才交给模型（5.5 节）。

## 10. 驱动侧适配器：HTTP 接口与生命周期

### 10.1 接口（`mcp_server/api.py`，前缀 `/api/mcp`）

| 方法与路径 | 权限 | 说明 |
|---|---|---|
| `GET /servers` | 工作区成员 | 列出本工作区的共享 server 和本人的私有 server；普通成员只能看到已启用的共享 server，附带自己的授权状态 |
| `POST /servers` | 共享 server：owner / admin；私有 server：工作区成员 | 新建：请求体的 `visibility` 取 `workspace` / `private`；校验 → 探测 → 写库，返回工具清单摘要 |
| `PUT /servers/{id}` | 共享 server：owner / admin；私有 server：owner 本人 | 修改：地址或认证有变化时重新探测，`config_rev` 加一；不能在共享和私有之间切换 |
| `DELETE /servers/{id}` | 同上 | 软删，同时解除 Agent 绑定 |
| `POST /servers/{id}/probe` | 同上 | 重新探测，返回与 `tools_snapshot` 的差异 |
| `GET /servers/{id}/tools` | 工作区成员 | 读 `tools_snapshot`，附带每个工具的模型名和推导出的审批要求 |
| `POST /servers/{id}/oauth/authorize` | 工作区成员 | 前半程：返回授权地址（8.2 节） |
| `POST /oauth/complete` | 工作区成员 | 后半程：前端提交 `{state, code, iss}`，核对 state 与当前用户一致后换取 token（8.2 节） |
| `DELETE /servers/{id}/oauth` | 工作区成员 | 撤销自己的授权，软删自己的 token |
| `PUT /api/agents/{id}/mcp-servers` | 与 `PUT /api/agents/{id}/tools` 相同 | 由 agent 域提供：绑定 server 和工具白名单（M2，已实现） |

- 别人的私有 server 一律按不存在处理，返回 404，不返回 403，避免泄露它的存在。
- 所有接口都用 Bearer 鉴权，返回 `ApiResponse[T]` 外壳。错误统一用 `AgentException.message(...)`，
  错误信息里不能带地址的查询参数、请求头或 token。
- 路由只做鉴权和 Schema 转换，然后调用 `McpAdminService`（经组装根的 `mcp_admin_service(db, ...)` 取得），
  不在路由里直接 new 适配器。

M1b 落地（`mcp_server/api.py`、`mcp_server/schemas.py`）：
- 实现了上表中除 OAuth 三个接口、Agent 绑定接口以外的五个，另加一个 `GET /servers/{id}`（详情）。路由在 `api/router.py` 以 `/mcp` 前缀注册。
  所有路由经 `api/deps.py` 新增的 `get_mcp_admin_service` 取得 `McpAdminService`；这个依赖内部调用 `default_harness().mcp_admin_service(...)`，
  `AGENTOS_MCP_ENABLED=false` 时返回 403「MCP 功能未启用（AGENTOS_MCP_ENABLED=false）」。
- 请求与响应 Schema 摘要（响应都包在 `ApiResponse[T]` 里）：

| 接口 | 请求 | 响应 `data` |
|---|---|---|
| `GET /servers` | — | `list[McpServerResponse]` |
| `POST /servers` | `McpServerCreateRequest`：`visibility`（`workspace` / `private`）、`server_key`、`name`、`description?`、`url`、`auth_type`（`none` / `static_headers`）、`headers`、`approval_mode`、`tool_allowlist`、`tool_denylist`、`call_timeout_seconds?`、`is_enabled`；`extra="forbid"` | `McpServerCreateResponse`：`server`（`McpServerResponse`）、`tools`（`list[McpToolSummaryResponse]`） |
| `GET /servers/{id}` | — | `McpServerResponse` |
| `PUT /servers/{id}` | `McpServerUpdateRequest`：字段同上，都可省略。`visibility`、`server_key` 只用于核对，与原值不同报 400；`description`、`call_timeout_seconds` 可以传 null 清空，其余字段传 null 报 422；`headers` 一旦提交就整体替换，值为 `********` 沿用原值 | `McpServerResponse` |
| `DELETE /servers/{id}` | — | `{"deleted": true}` |
| `POST /servers/{id}/probe` | — | `McpProbeResponse`：`ok`、`error?`、`server`、`diff`（`added`、`removed`、`schema_changed[{name, before_sha256, after_sha256}]`） |
| `GET /servers/{id}/tools` | — | `list[McpToolResponse]`：`name`、`description`、`input_schema_sha256`、`read_only?`、`destructive?`、`model_name?`、`filtered_out`、`requires_approval` |

- `McpServerResponse`：`id`、`server_key`、`visibility`、`name`、`description`、`url`、`auth_type`、`approval_mode`、`tool_allowlist`、`tool_denylist`、
  `call_timeout_seconds`、`config_rev`、`is_enabled`、`writable`、`headers`、`tool_count`、`last_probe_at`、`last_probe_error`、`created_by`、
  `created_at`、`updated_at`。其中：
  - `headers` 只在写操作（新建、修改）的响应里给出，形如 `{名称: "********"}`；列表与详情不读凭证表，`headers` 为 null；
  - 没有写权限的成员看到的 `url` 里，查询参数整段换成 `********`（查询参数可能带着凭证）。
- 「附带自己的授权状态」属于 OAuth，留到 M3（已实现，见下）。

M3 落地（`mcp_server/api.py`、`mcp_server/schemas.py`）：

| 接口 | 请求 | 响应 `data` |
|---|---|---|
| `POST /servers/{id}/oauth/authorize` | — | `McpOAuthAuthorizeResponse`：`authorization_url` |
| `POST /oauth/complete` | `McpOAuthCompleteRequest`：`state`、`code`、`iss?`；`extra="forbid"` | `McpServerResponse`（带授权状态） |
| `DELETE /servers/{id}/oauth` | — | `McpOAuthRevokeResponse`：`revoked` |
| `GET /oauth/client-metadata.json` | 不鉴权 | CIMD 文档（不是 `ApiResponse` 外壳，授权服务器按 RFC 要求直接解析 JSON）；未配置 `AGENTOS_PUBLIC_BASE_URL` 时 404 |

- `McpServerResponse` 新增 `oauth: {status: authorized / unauthorized / expired, scope, expires_at} | null`，只有 OAuth server 才有；列表、详情、写接口都带。
  `expired` 表示已过期且没有 refresh_token；有 refresh_token 的过期 token 仍算 `authorized`（下一回合会自动刷新）。
- `McpAdminService` 新增 `begin_oauth(server_id) -> str`、`complete_oauth(callback) -> McpServerView`、`revoke_oauth(server_id) -> bool`。编排：
  - 发起：`registry.require_oauth_server` → `connector.begin_oauth`；
  - 完成：`connector.complete_oauth(config_for=registry.require_oauth_server)` → `registry.save_oauth_token`（请求事务）→ `connector.forget_user` →
    `connector.refresh_oauth_snapshot`（独立短事务）；
  - 撤销：`registry.revoke_oauth_token` → `connector.forget_user`。
- `save_oauth_token` 不给 server 行加锁：随后的快照回写在独立短事务里要 `FOR UPDATE SKIP LOCKED` 这一行，请求事务持锁会让它一直跳过。
  授权期间 server 被改的竞态由 `config_rev` 核对兜底。
- 别人的私有 server：三个接口都经 `require_oauth_server` / `revoke_oauth_token` 的可见性规则，一律 404「MCP server 不存在」；
  完成接口的 state 若属于别人，先在 `require_owner` 处 403，state 同时作废。

M2 落地（`agent/api.py`、`agent/schemas.py`）：
- `PUT /api/agents/{id}/mcp-servers`，请求体 `AgentMcpBindingsRequest`：`servers: list[AgentMcpBindingItem]`，每项 `server_id`（正整数）、
  `tool_names: list[str] | None`（null 表示全部工具；元素非空串），两层都 `extra="forbid"`；`servers: []` 表示解除全部绑定。
  响应与 `PUT /api/agents/{id}/tools` 相同，`data` 是 `AgentResponse`。
- `AgentResponse` 新增 `mcp_servers: list[AgentMcpBindingResponse]`（`server_id`、`tool_names`，按 server_id 排序），列表、详情和各写接口都带。
  默认空列表，原有字段不变。

### 10.2 组装根

```python
@cache
def mcp_runtime() -> McpRuntime:
    """进程级 MCP 运行时：连接池与共享响应缓存。首次取用时惰性创建，不建任何连接。"""

@dataclass(frozen=True)
class Harness:
    ...
    scoped_tools: tuple[ScopedToolProvider, ...] = ()       # 新增；builtin_harness() 在 MCP 开启时为 (McpToolProvider(...),)
    mcp_connector: Callable[[], McpServerConnector] | None = None   # 新增；只有管理入口用到
```

- 只有 `agent_runtime(...)` 和 `workflow_runtime(...)` 会构造 `TurnToolResolver(self.tools, self.scoped_tools, ...)` 并注入运行时；
  `subagent_runner(...)` 不构造，子执行直接用父执行传下来的 `ScopedGrant`（6.3 节）。
  M0b 只有 `agent_runtime(...)` 构造：`TurnToolResolver(self.tools, self.scoped_tools,
  total_timeout=settings.mcp_resolve_timeout_seconds)`，作为 `AgentRuntime` 的必填构造参数 `tool_resolver`；
  `workflow_runtime(...)` 推迟到 M2。`Harness.scoped_tools` 排在 `Harness` 字段的最后，带默认值 `()`。
  **M2 已改**：新增方法 `Harness.tool_resolver() -> TurnToolResolver`（即上面的构造），`agent_runtime(...)` 与 `workflow_runtime(...)`
  都用它注入；`WorkflowRuntime` 的构造参数 `tool_resolver` 必填，没有 None 回落。
  `AGENTOS_MCP_RESOLVE_TIMEOUT_SECONDS`（第 11 节）已在 M0b 加入 Settings，其余 MCP 配置留到 M1。
- `tests/fixtures/harness_factory.py` 现在直接调用 `default_harness()`（`:25,38`），自己不带默认值，
  所以要改成 `replace(default_harness(), scoped_tools=())`，显式关掉作用域来源。测试需要 MCP 时再注入内存版假来源，
  完全不碰网络和数据库。M0b 已改：不传 `harness` 时三个工厂都用 `replace(default_harness(), scoped_tools=())`；
  内存版假来源与 `source="mcp:fake"` 的假工具在 `tests/fixtures/scoped_tools.py`。
- `IsolatedSubAgentLauncher.run` 把 `scoped` 参数原样转交给 `SubAgentRunner.run`（6.3 节）。
- 新增 `mcp_admin_service(db, *, user_id, workspace_id) -> McpAdminService`。`mcp_connector` 为 None 时，
  调用它会抛中文 AgentException。
- `main.py` lifespan：
  - 启动时不连接任何 MCP server，server 不可用不影响启动；
  - 退出时，在 `shutdown_executions()` 之后、`close_run_event_store()` 之前调用 `await mcp_runtime().aclose()`；
  - 只有运行时已经创建过才去关闭，免得为了关闭反而先把它创建出来。
- Memory Worker 不用 MCP，不导入这部分。

M1b 落地（`harness/bootstrap.py`、`main.py`）：
- `mcp_runtime()`（`@cache`）：用 Settings 组装 `McpHttpFactory(allow_insecure_http, allowed_private_hosts=parse_allowed_hosts(...),
  connect_timeout, read_timeout=mcp_call_timeout_seconds, resolver=system_resolver)` 和 `McpRuntimeLimits`。
  `read_timeout` 取单次调用的上限：每次调用的读超时另由 SDK 的 `read_timeout_seconds` 控制，httpx 的读超时只作兜底，不能比它短。
- `close_mcp_runtime()`：`mcp_runtime.cache_info().currsize` 为 0 时什么也不做。`main.py` 的 lifespan 在 `shutdown_executions()` 之后、
  `close_run_event_store()` 之前调用它。
- `mcp_connector() -> McpServerConnector`：`McpConnector(runtime=mcp_runtime(), probe_timeout=..., max_schema_bytes=...)`。
  `builtin_harness()` 的 `mcp_connector` 字段就是这个函数；`Harness.mcp_connector` 默认值为 None，排在 `scoped_tools` 之后。
- `Harness.mcp_admin_service(db, *, user_id, workspace_id) -> McpAdminService`：`registry=McpServerService(db)`、`connector=self.mcp_connector()`；
  `mcp_connector` 为 None 时抛「当前装配未提供 MCP 连接器，无法管理 MCP server」。
- **`mcp_tool_provider(session_factory: SessionFactory) -> McpToolProvider`**：`McpToolProvider(runtime=mcp_runtime(),
  servers=McpServerCatalog(session_factory), limits=McpProviderLimits(list_timeout, call_timeout, max_output_chars, max_schema_bytes))`。
  **本阶段不接进 `scoped_tools`**，`builtin_harness()` 显式写着 `scoped_tools=()`。M1c 在 `mcp_enabled` 打开时改为
  `scoped_tools=(mcp_tool_provider(AsyncSessionLocal),)`。
  **M1c 已接**：`builtin_harness()` 用 `_scoped_tool_sources()`，`settings.mcp_enabled` 为真时返回上述元组，否则 `()`。
  `default_harness()` 有 `@cache`，开关在进程启动时读一次，与「配置重启生效」一致。
- 导入组装根会连带导入 `harness.adapters.mcp`，也就会加载 mcp SDK，实测增加约 0.26 秒；但不会创建运行时，也不建连接。
  Memory Worker 不导入组装根，不受影响。

M3 落地（`harness/bootstrap.py`）：
- `mcp_runtime()` 额外装配 `oauth=McpOAuth(http=同一个 McpHttpFactory, store=McpOAuthCatalog(...), states=mcp_oauth_state_store,
  settings=OAuthClientSettings(public_base_url, refresh_skew_seconds))`。store 经 short-transaction-design §18 第 4 步改为
  `McpOAuthCatalog(detached_unit_of_work(AsyncSessionLocal), refresh_timeout=mcp_oauth_refresh_timeout_seconds, lease_owner=new_lease_owner)`。`states` 传的是工厂函数：只有发起或完成授权时才连 Redis。
- `mcp_oauth_state_store()`（`@cache`）与 `close_mcp_runtime()` 见 8.2 节 M3 落地。`main.py` 的 lifespan 不用改。

### 10.3 落库与事件

- 调用入参原样写入 `tool_calls`，不做脱敏（2026-11-11 拍板）。
- `tool_calls` 表新增 `source` 列：`String(64)`，可空，NULL 表示内置工具；MCP 工具的值为 `mcp:{server_key}`。
  - MCP 工具的 `tool_id` 为 NULL，`tool_name` 记模型名。
  - `source` 随工具效果账本的意图一起写入（`tools/service.py` 的 `_ledger_values`，按本回合策略全集查来源），
    内置工具为 NULL。（最初经 `ToolRepository.start` 建记录后再赋值；账本上线后该方法不再使用，已删除。）
  - 按 `source` 加 `status` 就能统计每个 server 的调用量和失败率（`is_error` 的落库方式见 5.4 节）。
- SSE 的 `ToolInfo` 新增可选字段 `source`。内置工具的 `source` 为 None，按「只输出非 None 字段」的规则（`core/events.py:170-177`）
  不会被序列化，所以现有事件逐字节不变，react_loop 黄金测试不受影响。
- 新增 `RuntimeEvent.tool_sources(session_id, faults)`，只在有 fault 时发出。

M1c 落地（迁移 `alembic/versions/0032_tool_calls_source.py`，revision `0032_tool_calls_source`）：
- `tool_calls.source`：`String(64)`、可空、带索引 `ix_tool_calls_source`、中文 comment；ORM `ToolCallRecord.source`。不回填。
  迁移在开发库上执行过 `upgrade head` → `downgrade -1` → `upgrade head`，autogenerate 比较 `tool_calls` 无差异。
- 写入点是 `ToolService.start_call`：`tool_repo.start(...)` 建出记录后，`self.policy_source.source_of(tool_name)` 非空才赋值并 flush，
  所以执行、挂起（`gateway.start_call`）两条路径都会写。`ToolService` 的第三个参数 `policy_source` 类型从 `ToolPolicyLookup` 收窄为 `ToolSet`
  （要用 `source_of`；所有调用方本来传的就是 `ToolSet`）。
- `is_error=True` 时 `tool_repo.fail(record, output.text)`（`status=failed`，`error_message` 是工具已截断过的文本），「工具执行完成」日志的
  `status` 为 `error`，PostToolUse 的 `HookContext.is_error` 取 `output.is_error`。
- `ToolInfo.source`：tool_use 由 `TurnEventAssembler(..., source_of=configuration.policies.source_of)` 填，tool_result 由
  `LeadToolExecutor.execute_one` / `record_response` 填。子代理路径本期收不到作用域工具（M2），不填。
  **M2 已补**：子代理与队友的 `TurnEventAssembler` 传 `source_of=policies.source_of`（本次执行的策略全集），
  `_emit_tool_result` 新增关键字参数 `source`，`_execute_tool_calls` 按 `policies.source_of(name)` 填，被拒、预算耗尽的结果同样带。
  `tool_calls.source` 不用改：子代理网关的 `ToolService` 本来就用策略全集 `policies` 作 `policy_source`，`start_call` 照常写入。
  **落库水位修正后**：lead 与队友的 tool_result 改由结果行的写脚本给出（`runtime/scripts/calls.py` 的 `result_events`），来源取
  记录里的 `LedgerCall.source`（同样按策略全集查），执行者不再另发；子代理没有结果行，照旧由 `emit_tool_result` 发出
  （docs/short-transaction-design.md §13.2）。

## 11. 配置项

新增到 `core/config.py` 的 Settings，同步更新 `.env` 和 `.env.example`（`.env.example` 只放占位值）：

| 环境变量 | 类型与默认值 | 说明 |
|---|---|---|
| `AGENTOS_PUBLIC_BASE_URL` | str \| None = None，用到时必填 | 前端的对外访问地址，用来拼 OAuth 回跳地址 |
| `AGENTOS_MCP_ENABLED` | bool = true | 总开关；关闭时 `scoped_tools=()`，管理接口返回中文错误 |
| `AGENTOS_MCP_CONNECT_TIMEOUT_SECONDS` | float = 10 | 建立连接的超时 |
| `AGENTOS_MCP_LIST_TIMEOUT_SECONDS` | float = 15 | 每回合解析单个 server 工具的超时（包括建连和翻页），必须大于建连超时 |
| `AGENTOS_MCP_RESOLVE_TIMEOUT_SECONDS` | float = 20 | 每回合解析全部作用域工具的总超时 |
| `AGENTOS_MCP_PROBE_TIMEOUT_SECONDS` | float = 30 | 管理员探测（建连加翻页拉取完整清单）的总超时 |
| `AGENTOS_MCP_CALL_TIMEOUT_SECONDS` | float = 120 | 单次工具调用超时的上限 |
| `AGENTOS_MCP_IDLE_SECONDS` | int = 300 | 连接空闲多久后回收 |
| `AGENTOS_MCP_POOL_MAX_CONNECTIONS` | int = 64 | 进程内连接总数上限 |
| `AGENTOS_MCP_TOOLS_CACHE_SECONDS` | int = 300 | 工具清单缓存的 TTL：server 没给 `ttlMs` 时用它，给了也不超过它 |
| `AGENTOS_MCP_MAX_OUTPUT_CHARS` | int = 20000 | 单次结果交给模型的字符上限 |
| `AGENTOS_MCP_MAX_SCHEMA_BYTES` | int = 16384 | 单个工具 schema 的大小上限 |
| `AGENTOS_MCP_OAUTH_REFRESH_SKEW_SECONDS` | int = 300 | 提前刷新的时间窗 |
| `AGENTOS_MCP_ALLOW_INSECURE_HTTP` | bool = false | 只用于开发，允许 http 地址 |
| `AGENTOS_MCP_ALLOWED_PRIVATE_HOSTS` | str = "" | 逗号分隔的内网主机名白名单，只对共享 server 生效 |
| `AGENTOS_MCP_MAX_PRIVATE_SERVERS_PER_USER` | int = 10 | 每人在一个工作区里的私有 server 数量上限 |

- `AGENTOS_PUBLIC_BASE_URL` 缺失时，Settings 仍然能加载，但第一次用到 OAuth 就会抛具体的中文错误，并指出缺的是哪个配置项。
  这样既不影响不用 MCP 的部署启动，也不会静默回落。
- 超时之间必须满足 `CONNECT < LIST < RESOLVE`，Settings 校验时检查，不满足就启动失败。
- M1a 已加入 `ENABLED`、`CONNECT`、`LIST`、`PROBE`、`CALL`、`IDLE`、`POOL_MAX_CONNECTIONS`、`TOOLS_CACHE`、`MAX_OUTPUT_CHARS`、
  `MAX_SCHEMA_BYTES`、`ALLOW_INSECURE_HTTP`、`ALLOWED_PRIVATE_HOSTS`（`RESOLVE` 在 M0b 已加入），类型与默认值同上表，
  超时校验是 `Settings._check_mcp_timeouts`（`model_validator`）。`PUBLIC_BASE_URL`、`OAUTH_REFRESH_SKEW_SECONDS` 留到 M3（已加，见本节末尾），
  `MAX_PRIVATE_SERVERS_PER_USER` 已在 M1b 加入（`mcp_max_private_servers_per_user: int = Field(default=10, ge=0)`，0 表示不允许建私有 server，
  `.env` 与 `.env.example` 同步）。适配器不读 Settings，由组装根读好后经 `McpRuntimeLimits`、`McpProviderLimits`、
  `McpHttpFactory` 和 `McpConnector` 的构造参数传入；`ALLOWED_PRIVATE_HOSTS` 经 `http.parse_allowed_hosts` 解析成小写集合。
- M3 已加入 `PUBLIC_BASE_URL`（`public_base_url: str | None = None`，留空归一成 None；非空时去掉末尾斜杠，只接受不带查询参数和片段的 http(s) 绝对地址，
  否则启动失败）和 `MCP_OAUTH_REFRESH_SKEW_SECONDS`（`mcp_oauth_refresh_skew_seconds: int = Field(default=300, ge=0)`），`.env` 与 `.env.example` 同步。
  `.env` 里没有可参考的前端地址（前端工程 console 的 Vite 开发服务器没有固定对外地址），所以 `.env` 的 `AGENTOS_PUBLIC_BASE_URL` 留空：
  发起授权时抛 500「未配置 AGENTOS_PUBLIC_BASE_URL（前端对外地址），无法发起 MCP OAuth 授权」，CIMD 文档接口 404。

## 12. 测试策略

### 12.1 新增的静态检查（`tests/test_import_isolation.py`）

| 规则 | 范围 |
|---|---|
| `mcp` 只能在 `harness/adapters/mcp` 中导入 | 任何位置都算，包括函数体和 TYPE_CHECKING 块 |
| `mcp_server` 包不得导入 `harness.adapters`，也不得导入 `mcp` | 业务域不能直接接触适配器 |
| `runtime/` 不得导入 `mcp_server` | 运行时只能经 `ScopedToolProvider` 端口拿到 MCP 工具 |
| `harness/app`、`harness/domain` 不得导入 `mcp_server` | 应用层经 `McpServerRegistry` 端口访问，领域层完全不认识它 |
| `runtime/`、`tools/gateway.py`、`tools/service.py` 中的 `ToolService` 整个类（包括 `__init__`）、`harness/adapters/reviewers/` 不得调用 `platform_tools()` | M0 之后，按名查策略只能查本回合的 `policies` |
| 全仓不得出现 `dangerous_tools` | M0 已删除这个函数，防止有人加回来 |

每条规则都要配一个自测：故意写一段违规代码，确认检查确实会报错。

最后两条已在 M0a 落地，其余四条与 `mcp`、`mcp_server` 包相关，留到 M1：
- `platform_tools()` 检查按语法树找对 `platform_tools` 的引用，调用、按模块属性取用和 `as` 别名都算，单纯 import 不算；
  `tools/service.py` 只查 `ToolService` 这一个类，同模块的 `ToolCatalogService` 属于管理场景。
- `dangerous_tools` 检查扫描一方包、`tests/` 和 `alembic/`，只认标识符（名称、属性、导入名与别名、定义名），
  注释、文档字符串和本文这类 Markdown 不算；检查器所在的 `test_import_isolation.py` 本身不扫。
- M1a 落地其余四条，各配合成源码的违规自测：
  - `mcp` 检查同时管 `mcp` 和 `mcp_types` 两个顶层包（`mcp_types` 是 v2 拆出的类型包，同样只能在适配层用），
    `harness.domain.mcp`、`mcp_server` 这类项目内同名模块和相似包名不误报；另加一条互斥检查：MCP 适配器不导入模型 SDK，
    模型适配器不导入 MCP SDK，两条 SDK 规则不冲突。
  - `mcp_server` 包不存在时没有模块可查，三条相关检查直接通过；包存在时先断言它被模块枚举覆盖，防止空转。
    自测用固定的合成模块集合，期望值在建包前后不变。已在临时工作树里放入违规文件实测三条检查都会报错。
  - 测试夹具（`tests/`）不在一方模块扫描范围内，`tests/fixtures/mcp_fake.py` 可以直接导入 SDK 写假 server。

### 12.2 替身与集成

- **领域层**：
  - 命名算法做性质测试：结果与输入顺序无关、总长不超过 64、只含合法字符、不同 server 之间不撞名、已知输入得到固定的期望名字；
  - `requires_approval` 测完整真值表；
  - `select_scoped` 测各种绑定组合。
- **适配层**：
  - 用 python-sdk v2 的 `mcp.Client(server)` 在进程内连接一个用 `MCPServer` 写的假 server，不占端口；
  - 覆盖分页、`isError`、结构化结果、图片、超时和取消、连接断开、schema 超限、缓存按 partition 隔离；
  - HTTP 和 OAuth 相关测试用 `httpx2.ASGITransport` 挂载假 server 和假授权服务器（参考 pydantic-ai `tests/test_mcp.py`）。
- **SSRF**：固定一组 DNS 解析结果，覆盖：
  - 100.64/10、169.254/16、组播地址；
  - IPv4 映射、IPv4 兼容、NAT64 地址；
  - 多条 A 记录里混有私网地址；
  - 跨源重定向；
  - rebinding（校验时和连接时解析结果不同）；
  - 私有 server 的地址命中 `mcp_allowed_private_hosts` 时仍然拒绝。
- **M1a 落地的测试文件**：
  - `tests/test_mcp_domain.py`：命名性质（顺序无关、≤64、字符合法、跨 server 不撞名、固定期望名、有损清洗加后缀、64 字符边界、碰撞剔除），
    `requires_approval` 三档 × 注解 3×3 的完整真值表，`validate_server_key`，授权分区，配置过滤与超时，请求头校验。
  - `tests/test_mcp_http.py`：5.6 节列出的全部地址（含 Teredo、本地 NAT64 /48、6to4），URL 校验，多 A 记录混私网、rebinding、
    另一主机首次连接时解析到内网、跨源 3xx 不跟随、只发配置的请求头、私有 server 命中白名单仍拒绝。
  - `tests/test_mcp_pool.py`：脱离 SDK 测连接池，复用与分区隔离、LRU、全忙排队及其上限、空闲回收、建连失败与超时、后台断开、失效、关闭被取消仍收尾。
  - `tests/test_mcp_adapter.py`：走真实的 Streamable HTTP、`PinnedTransport` 和 SDK `Client`，内层用 `httpx2.ASGITransport` 挂
    `tests/fixtures/mcp_fake.py` 的低层 `Server`（可编程的工具清单、分页、`ttlMs`、调用处理与故障闸门）。
    覆盖分页、过滤、schema 预处理、命名碰撞、重复 cursor、`isError`、结构化结果、图片占位、入参校验、超时（server 端随之取消）、
    调用方取消、连接断开、HTTP 错误、建连重试 1 次、回合身份重算分区、`input_required`、缓存按 partition 隔离、TTL 截断与 `config_rev` 换键、
    刷新失败沿用旧清单、单个慢 server 只让自己超时、静态请求头、DNS 指向内网、池容量与空闲回收、outputSchema 不符、探测、失效与结果转换表。
  - 上文说的 `Client(MCPServer)` 进程内直连走的是 SDK 的 `DirectDispatcher`，绕过了 HTTP 和 SSRF 层，所以 M1a 的适配层测试统一改用
    `ASGITransport`，一条链路同时测到 transport 固定 IP 与 SDK 行为。
- **运行时**：`tests/fixtures/` 新增一个内存版 `ScopedToolProvider`，测试时经 `harness_factory` 注入，验证：
  - 模型请求里 tools 的顺序；
  - fault 事件；
  - 审批挂起、恢复和快照核对（server 删除、`config_rev` 变化、schema 变化三种情况）；
  - 带 `updated_input` 的 MCP 审批返回 422；
  - 子代理、队友、委派、Workflow 成员按 6.2 节拿到的 MCP 工具；
  - Explore 子代理调用父回合有、自己不可见的 MCP 工具时，审核结论与内置工具的同类情况一致；
  - 非管理员用 `always_scope=global` 审批 MCP 工具时返回 403；
  - 私有 server 只出现在 owner 本人的回合里，自建 Agent 绑定私有 server 时报错。
- **PostgreSQL 集成**：
  - 部分唯一索引，包括撤销授权后重新授权、`server_key` 并发创建时返回 409；
  - 两个连接同时刷新同一个 token，确认只发出一次刷新请求；
  - 软删 server 时级联解除绑定；
  - 私有 server 的可见性：管理接口对别人返回 404，列表里看不到；`server_key` 与别人的私有 server 冲突时返回 409，信息里不带 owner。
- **M1b 落地的测试文件**：
  - `tests/test_mcp_config.py`：地址规范化与拒绝、查询参数掩码、请求头掩码合并、新建输入校验、更新计划的 `config_rev` 规则
    （展示与审批不加、过滤、超时、启用加一但不探测，地址、认证、请求头加一并探测，规范化后相同不算变化）、不可变字段、工具差异、工具展示、`server_key_of`。
  - `tests/test_mcp_admin.py`：内存 registry 加假 connector，测编排顺序：
    - 校验 → 探测 → 写库；校验失败不探测；探测失败不写库；地址不合法时不写库；
    - 改地址才重新探测并让 `config_rev` 加一、失效；只改过滤不探测；改名既不探测也不失效；
    - 删除后失效；重新探测返回差异，失败时保留快照；工具列表不连 server。
  - `tests/test_mcp_server_service.py`：内存仓储替身加 monkeypatch 的成员服务，测业务规则：
    - 角色、私有 server 上限及写库时的复核、撞别人私有 server 的 key 时 409 不带 owner、`IntegrityError` 转 409；
    - 别人的私有 server 在各方法上都是 404、成员对共享 server 403、列表与详情不读凭证表；
    - 过期计划 409、软删后 key 可重建、探测记录、`list_usable`、`is_known_shared_tool`（快照精确匹配、OAuth 空快照按前缀、私有不参与）。
  - `tests/test_mcp_server_api.py`：ASGI 契约测试，覆盖响应外壳、请求头掩码、校验错误不回显凭证、更新只传显式字段、成员视图的地址掩码、
    `mcp_enabled=False` 时 403、组装根缺连接器的中文错误、`scoped_tools` 保持为空、工厂共用惰性运行时、
    lifespan 只关闭已创建的运行时、permission 对 `mcp__` 名字的分流。
  - `tests/test_mcp_server_pg.py`：真实 PostgreSQL，库可达时实际执行，覆盖：
    - 部分唯一索引（共享与私有共用命名空间，软删后可以重建）、凭证行的软删替换与 JSONB 往返；
    - 两个连接并发创建同一 key，一个成功一个 409（用 `pg_stat_activity` 确认后到者在等锁）；
    - 私有 server 对别人 404 且不在别人的列表里、撞别人私有 server 的 key 时 409 不带 owner、每人上限（软删后释放名额）、成员不能写共享 server；
    - `McpServerCatalog` 只返回已启用的共享 server 加本人的私有 server；
    - 经 HTTP 调 `/api/permissions` 校验 `mcp__` 名字（快照名、有损清洗名、停用的共享 server、OAuth 空快照前缀都接受，私有 server 与未知名字报同一句话）。

- **M1c 落地的测试文件**：
  - `tests/test_mcp_runtime.py`：复用 `tests/test_scoped_tools.py` 的内存现场，作用域来源用按回合逐次给工具的假来源、工具用真实 `McpTool`
    （调用回调换成内存实现）。覆盖：模型请求里 tools 的顺序（内置在前、MCP 按模型名排序）；`tool_sources` 紧跟 `turn_start`、无 fault 不发；
    SSE 的 `ToolInfo.source`、`tool_calls.source`、`is_error` 记 failed 与 PostToolUse 的 `is_error`；MCP 审批载荷与 `mcp_refs`、内置工具载荷与
    continuation 形状不变；恢复时路由未变照常执行，server 删除、`config_rev` 变化、schema 变化三种情况下被批准的调用与同批已变的调用都被拒、
    其余调用（内置 Read）照常执行、回合完成；带 `updated_input` 的 MCP 审批 422；`always_scope=global` 成员 403、admin / owner 放行，
    会话级与 `allow_once` 不查角色，内置工具照旧。另用真实 `McpToolProvider` + `tests/fixtures/mcp_fake.py` 的假 server（`ASGITransport`）
    与内存版 `McpServerSource`：私有 server 只出现在 owner 的回合里；端到端从解析到模型调用 MCP 工具、结果回给模型；
    手动刷新（真实 `McpConnector` + `McpAdminService`）后下一回合看到新清单；`drop_cached_tools` 清全部分区且不影响别的 server。
  - `tests/test_mcp_runtime_pg.py`：真实 PostgreSQL（库可达且已升到 0032 时执行），`tool_calls.source` 与 failed / `error_message` 落库、
    按来源加状态的统计；`always_scope=global` 经真实 `WorkspaceService` 校验角色（member 403、admin 放行、会话级与内置工具不查）。
- **M2 落地的测试文件**：
  - `tests/test_agent_mcp_bindings.py`：不连数据库。`bound_model_names` 与 server 侧命名一致；`ScopedGrant.narrowed` / `bound`；
    四种内置规格的 `inherit_scoped`；空白名单与重复 server 400 且不查 server、写入前先 `require_usable`、它的错误原样上抛；
    运行配置只留可用 server 并换成来源与模型名、默认无绑定时 `tool_binding()` 等于 `none()`；市场快照不带 MCP 字段；
    `require_usable` 对本人私有（400）、停用（409）、别人私有 / 跨工作区 / 已删除 / 不存在（404，同一句话）；
    Agent 工具：general-purpose 继承、Explore 为空、委派取绑定与父回合的交集、Plan 模式本轮名单下交集为空、父回合无作用域工具时传 None。
  - `tests/test_mcp_server_service.py` 新增一条：删除 server 时经 `AgentDefinitionService.unbind_mcp_server` 解除绑定。
  - `tests/test_mcp_bindings_runtime.py`：内存假来源经 `harness_factory` 注入，复用 `tests/test_scoped_tools.py` 的内存现场。
    user_agent 主回合只看到绑定的 server 与白名单内的工具；主回合经 Agent 工具启动真实 `SubAgentRunner`，general-purpose 拿到全部、Explore 一个没有；
    委派取交集，Plan 模式下委派被审核链拒绝、启动器没被调用；子代理路径的 tool_use / tool_result 事件与 `tool_calls.source` 带来源、内置工具不带；
    Explore 调用父回合有、自己不可见的 MCP 工具时，审核结论、文本与同等策略的内置工具一致（需审批与不需审批两种）；
    队友按成员规格继承；Workflow 三个成员各按绑定拿到工具、执行体开头只解析一次；组装根给 Workflow 注入解析器；
    编排器不传 `resolved` 时成员收不到作用域工具；Workflow 有 fault 时紧随 `turn_start` 发 `tool_sources`。
  - `tests/test_agent_mcp_bindings_pg.py`：真实 PostgreSQL（库可达且已升到 0033 时执行）。部分唯一索引与 CHECK、软删后重新绑定插新行、
    NULL 存成 SQL NULL；运行配置的名字换算与停用 server 暂时不可见；删除 server 时同一事务里软删绑定、预加载关系与下一回合都看不到；
    绑定本人私有 / 别人私有 / 停用 / 跨工作区 server 报错且不写库；接口 `PUT /api/agents/{id}/mcp-servers` 的 200 与详情回显、空白名单 400、
    成员 403、Agent 不存在与跨工作区 404、server 不存在 404。

- **M3 落地的测试文件**：
  - `tests/fixtures/mcp_oauth_fake.py`：假授权服务器（元数据、DCR、token 端点；校验 PKCE S256、resource、redirect_uri、client_id，
    回跳带 iss，刷新轮换 refresh_token、旧的一经使用即作废，可选签发 client_secret 并要求 Basic 认证）、`ProtectedMcp`（PRM 与 Bearer 校验，
    401 带 `resource_metadata`，可切 403 `insufficient_scope`）、按 Host 分派的 ASGI 路由（MCP server 与授权服务器在不同主机上，各自经
    `PinnedTransport` 解析、校验、固定）、内存版 `McpOAuthStore`、`oauth_harness(...)` 装配。
  - `tests/test_mcp_oauth.py`（不联网、不监听端口）：授权码 + PKCE + resource + iss；CIMD 优先、DCR 与注册复用；state 只能用一次、
    10 分钟过期、别的用户或工作区来完成被拒且 state 作废；iss 不符、缺 iss（声明支持时）被拒，未声明时放行；不支持 PKCE、issuer 不符、
    既无 CIMD 也无 DCR、没有 PRM、缺 `AGENTOS_PUBLIC_BASE_URL`、授权期间 `config_rev` 变化、授权服务器解析到内网；回合解析时无 token 缺席并记
    `auth_required`（不带授权地址、不发请求）、有 token 列出工具并回写快照、别的用户缺席、离过期不到 skew + 抖动时提前刷新（窗口外不刷新）、
    刷新被拒映射 `auth_required` 并在锁内标记失效、无 refresh_token 过期；调用中 401 先读库换用别处刷新的 token（自己不刷新）、
    否则刷新一次后重发、刷新失败返回「需要重新授权 MCP server fake」并标记失效、下一回合缺席；403 `insufficient_scope` 不标记失效；
    同进程并发只刷新一次；撤销后重新授权；探测 OAuth server 不需要 token；授权后回写快照；装配没有 OAuth 时记 invalid；
    token、refresh_token、code、code_verifier、client_secret 不出现在日志（含 `extra`）、错误与 repr 里；DCR 签发的 secret 走 Basic 认证。
  - `tests/test_mcp_oauth_state.py`：真实 Redis（`redis_test_clients`，不可达时跳过；本次实际执行）的 GETDEL 一次性、TTL、key 不含 state 原文、
    经 Redis 跑完整授权且同一 state 第二次被拒；进程内实现同样的语义；组装根按 `disable_redis_events` 选后端、缺 `AGENTOS_REDIS_URL` 报中文错误。
  - `tests/test_mcp_oauth_admin.py`：内存 registry 加假连接器，新建 OAuth server 只探测元数据、快照为空；发起先查 registry 再连网、看不到 404 不连网；
    完成的顺序为「换 token → 写库 → 缓存作废 → 回写快照」；授权期间配置变化 409 且不写库；撤销后缓存作废。
  - `tests/test_mcp_oauth_pg.py`：真实 PostgreSQL（库可达且已升到 0034 时执行；本次实际执行）。两个连接同时刷新只发出一次请求
    （用 `pg_stat_activity` 按 backend pid 确认后到者在等锁，`finally` 里放行先到者，失败时不会卡住夹具清理）；`lock_timeout` 生效（1 秒内放弃、
    回调不被调用）且只在事务内有效；刷新被拒在锁内软删；标记失效只动被拒的那份；部分唯一索引与撤销后重新授权、客户端注册替换；
    `config_rev` 变化拒写、改地址作废全部 token；快照只在变化且版本未变时写；经真实 HTTP 接口：私有 server 的三个 OAuth 接口对别人（含管理员）404、
    完成与撤销后列表与详情的授权状态、响应里没有 token；CIMD 文档接口不鉴权、未配置对外地址 404。

### 12.3 黄金测试

**期望字面量不变**：M0 不改变对外行为，七份黄金测试的期望字面量（`tests/fixtures/*_golden.py`，包括 SHA-256）**一个字都不改**。

**一次性破例：修改「不许改」段里的替身**。下面三处替身位于黄金测试声明「不许改」的段落里，
而 M0 改了它们所替身的接口，签名不跟着改，测试会直接失败（不是比对不一致，而是类型错误）。
这三处替身只改签名和返回类型，记录下来的观测内容一项不动。修改前，按 CLAUDE.md harness 约定第 12 条在提交说明里写明理由：

| 替身 | 所在段 | 改法 | 为什么非改不可 |
|---|---|---|---|
| `tests/test_tool_review_golden.py:595-619` `_install_permissions._evaluate` | 观测（`:380` 起，不许改） | 增加关键字参数 `policy`，不记录 | `evaluate` 新增了必填参数 `policy`，不改就是 TypeError |
| `tests/test_react_loop_golden.py:884-899` `_Fakes.evaluate` | 替身与记录（`:433` 起，不许改） | 同上 | 同上 |
| `tests/test_tool_review_golden.py:460-484` `_FakeGateway.run` | 观测（不许改） | 返回值从 `f"执行结果:{tool_name}"` 改成 `ToolOutput.ok(同一文本)`，`executions` 的记录内容不变 | 网关改为返回 `ToolOutput`，运行时要读 `.is_error` |

这次破例到此为止，以后不再援引。

**不用改的地方**：下列改动在设计上就避开了黄金测试，「不许改」段和驱动段都不需要动：
- 网关的 `run` 和 `start_call` 不加参数，`policies` 和 `scoped` 都是网关的构造字段（6.1 节第 1 步）。
  `_FakeGateway.run` 会把收到的关键字参数原样写进 `executions` 字面量，所以加参数就会改变字面量。
- 新增字段一律带默认值，包括 `AgentRuntimeConfig.mcp_bindings`、`ReviewRequest.policies`、`TurnConfiguration.scoped`、
  `BaseOrchestrator` 的 `resolved`、`ToolContext.scoped` 和各个 `scoped` 参数。
  `TurnConfiguration.policies` 是例外，必填（理由见 4.2 节）；它只在 `_assemble` 里构造，黄金测试只用 `replace`，不受影响。
- 可见集仍然叫 `TurnConfiguration.tools`，`test_model_request_golden.py:698` 的 `replace(..., tools=...)` 照常可用。
- continuation 只在有 MCP 调用时才多出 `mcp_refs` 这个键。
- `ToolInfo.source` 为 None 时不会被序列化。
- `tool_calls.source` 不通过 `repo.start` 的参数写入。
- react_loop 黄金测试里，`tool.succeed` 记录的是 `ToolService` 解包后的文本，记录内容不变。
- `harness_factory` 改为 `replace(default_harness(), scoped_tools=())`，显式关掉作用域来源（10.2 节）。
  不这样做的话，从 M1 起 `AGENTOS_MCP_ENABLED` 默认为 true，驱动 `_produce` 的黄金测试会走到真实的 McpToolProvider，去连真实数据库。

**非黄金测试中需要跟着改的地方**（只改签名和返回类型，断言的语义不变）：
- `Tool.execute` 改为返回 `ToolOutput`：
  - `tests/test_tool_set.py:76,152,178`
  - `tests/test_tool_identity.py` 中 `FakeTool` 的三处（`:135,237,294`）
  - `tests/test_agent_delegation_tool.py:137,236`
  - `tests/test_delegate_policy_and_team_spawn.py:103`
- 网关替身改为返回 `ToolOutput`：
  - `tests/test_agent_delegation_runtime.py:231`
  - `tests/test_agent_delegation_runner.py:261`
  - `tests/test_policy_reviewer.py:346`
  - `tests/test_session_store_in_memory.py:113`
- 构造签名变化：
  - `tests/test_tool_identity.py` 中构造 `ToolService(...)` 的四处
  - `tests/test_turn_cancel_pg.py:563,607`
  - `tests/test_tool_gateway.py` 中的全部 `create(...)` 调用
  - `tests/test_agent_delegation_tool.py:74-81` 的 `_fake_dispatch`
  - `tests/test_policy_reviewer.py:45` 构造的 `ReviewRequest`，以及构造审核员时 `policy_source` 改为必填
  - `tests/test_permission_service.py:49,74` 补上 `policy` 参数

以上清单是复审时查出来的。M0 的第一个提交还要跑一遍完整测试，再核对一次，遗漏的补进提交说明。

**M0a 实际改动的核对结果**：
- 三处替身按上表改完，另外只在两份黄金测试的 import 行补上 `ToolOutput`、`ToolPolicy`，期望字面量和 SHA-256 未动。
- 清单之外还改了：
  - `tests/test_permission_service.py` 里 `default_behavior` 的调用（`default_behavior` 也要传 `policy`）；
  - `tests/test_tool_context.py` 的一处 `ToolGateway.create(...)`；
  - `tests/test_tool_identity.py`、`tests/test_tool_set.py`、`tests/test_agent_delegation_tool.py`、
    `tests/test_delegate_policy_and_team_spawn.py` 里读取 `execute` / `run` 结果的断言改取 `.text`，语义不变；
  - `tests/test_agent_delegation_runner.py:255` 的 `_evaluate` 替身补上 `policy` 参数；
  - `tests/test_turn_cancel_pg.py` 的 `ToolService` 构造补上第三个参数。
- 清单里不用改的：`tests/test_agent_delegation_tool.py:74-81` 的 `_fake_dispatch`。`AgentTool._dispatch` 仍返回 `str`，
  只有 `execute` 的返回值变了。

**M0b 实际改动的核对结果**：
- 七份黄金测试的文件和 `tests/fixtures/*_golden.py` 都没有改动，期望字面量和 SHA-256 不变。新参数一律带默认值
  （`configure_turn` / `for_lead` / `for_agent` 的 `resolved`、`_configure_agent` 的 `resolved`、网关与 `ToolContext` 的 `scoped`、
  `_execute_tool_calls` 的 `policies`）；`AgentRuntime.tool_resolver` 是必填构造参数，但黄金测试都经组装根工厂构造运行时，不受影响。
- 非黄金测试只改构造方式：`tests/test_runtime_cancel_branch.py`、`tests/test_turn_failure_error_event.py` 用 `__new__` 绕过
  `__init__` 驱动 `_produce`，运行时没有身份和解析器，与已有的 `_configure_agent` 打桩并列补一行 `_resolve_scope` 打桩，断言不变。
- `tests/fixtures/harness_factory.py` 按 10.2 节改为默认 `scoped_tools=()`；新增 `tests/fixtures/scoped_tools.py`（替身）和
  `tests/test_scoped_tools.py`（绑定选择、解析合并与故障、回合配置、主回合端到端含审批恢复、子代理继承、组装根）。

**MCP 落地之后**：
- 没有 MCP 来源（`scoped_tools=()`）时，七份黄金测试的输出保持不变。
- M1 新增第八份黄金测试 `tests/test_mcp_tool_golden.py`，固化三样东西，字面量取自 M1 实现的实际产出：
  - 一组假 server 工具经过命名和 schema 处理后，发给两家模型的 tools 字面量；
  - 审批推导矩阵；
  - 结果转换的输出。
- 同时把 CLAUDE.md、AGENTS.md、README 里的「七份」改成「八份」（第 15 节）。

**M1c 实际改动的核对结果**：
- 七份旧黄金测试的文件和 `tests/fixtures/*_golden.py` 零改动。新字段一律带默认值或只在有 MCP 时出现：`ToolInfo.source`（None 不输出）、
  `mcp_refs`（无 MCP 调用不出现）、`tool_sources` 事件（无 fault 不发）、审批载荷的 `tool.source`（内置工具不出现）、
  `tool_calls.source`（不经 `repo.start` 参数）、`TurnEventAssembler` 的 `source_of`、`execute` / `run_tool_calls` 的 `expected_routes`（关键字参数带默认值）。
- 第八份 `tests/test_mcp_tool_golden.py` + `tests/fixtures/mcp_tool_golden.py`（`EXPECTED_TOOLS` / `EXPECTED_FAULTS` / `EXPECTED_APPROVAL` /
  `EXPECTED_RESULTS`，三项带 SHA-256），字面量由脚本跑实现的实际产出生成：
  - tools：9 个假 server 工具（含缺 properties、有损清洗、超长截短、描述超 2000 字符、schema 超限、模型名碰撞），经真实的 Streamable HTTP
    与 `McpToolProvider` 处理后排在内置 echo 之后，再经 `AnthropicClient._encode_tools` / `OpenAIClient._encode_tools` 编码；被剔除的 3 个记 fault；
  - 审批：三档模式 × `read_only` × `destructive`（各取 None / True / False）共 27 行，含 `mcp_tool_policy` 与 `PermissionService.default_behavior`；
  - 结果：文本、`isError`、图片与音频占位、资源链接与内嵌资源、只有结构化内容、结构化加文本、空、截断共 8 种。
- 非黄金测试只改构造方式与替身签名：
  - `tests/test_scoped_tools.py::test_harness_defaults_to_no_scoped_sources`、`tests/test_mcp_server_api.py::test_default_harness_keeps_scoped_tools_empty_but_wires_connector`
    断言「默认装配没有作用域来源」，M1c 起这只在 MCP 关闭时成立，改为 `monkeypatch` 关掉 `mcp_enabled` 后用 `builtin_harness()` 构造；
  - `tests/test_mcp_admin.py` 的 `FakeConnector` 补 `drop_cached_tools`（端口新增的抽象方法），两个刷新用例各加一条断言；
  - 例外一处：`tests/test_scoped_tools.py::test_scoped_tool_error_result_reaches_model_as_is` 原断言 `is_error` 的调用记录为 `succeeded`，
    注释写明这是 M1c 之前的过渡行为；5.4 节要求 M1c 改为 `failed`，断言随之改为 `failed` 并核对 `error_message`。
- 直接用 `default_harness()` 构造运行时的测试（`test_bootstrap.py`、`test_memory_provider.py`、`test_session_store_in_memory.py`、
  `test_agent_delegation_runner.py`）逐个核对过：都不走真实 `_produce` 的解析（要么经 `harness_factory` 关掉作用域来源，要么把 `_produce`
  打桩、只构造不执行），接上 MCP 来源后也不会连数据库或 MCP，不用改。
- 新增测试：`tests/test_mcp_runtime.py`（内存现场与真实 `McpToolProvider` + 假 server），`tests/test_mcp_runtime_pg.py`（真实 PostgreSQL）。

**M2 实际改动的核对结果**：
- 八份黄金测试的文件和 `tests/fixtures/*_golden.py` 零改动。新增的一律带默认值或只在有 MCP 时生效：`AgentRuntimeConfig.mcp_bindings`（默认 `()`）、
  `BaseOrchestrator(resolved=None)`、`_emit_tool_result(source=None)`（None 不序列化）、子代理装配器的 `source_of`（内置工具查出 None）。
  `WorkflowRuntime.tool_resolver` 是必填构造参数，但黄金测试都经组装根构造或直接构造编排器，不受影响。
- 非黄金测试只改替身签名与构造，断言语义不变：
  - `_build_orchestrator` 多了第四个参数：`tests/test_workflow_orchestration.py`、`tests/test_runtime_cancel_branch.py` 的打桩补上 `resolved`；
  - `AgentTool._dispatch` 多了关键字参数 `scoped`：`tests/test_agent_delegation_tool.py`、`tests/test_agent_delegation_pg.py` 的 `_fake_dispatch` 补上；
  - `_wake_team_members` 读 `configuration.gateway.scoped`：`tests/test_logging_chain.py` 的配置替身补 `gateway=SimpleNamespace(scoped=None)`；
  - `delete_server` 跨域调用 agent 域：`tests/test_mcp_server_service.py` 的夹具（`db=None` 加内存仓储）补一行 `monkeypatch` 记录解除绑定。

**M3 实际改动的核对结果**：
- 八份黄金测试的文件和 `tests/fixtures/*_golden.py` 零改动。新增的一律带默认值或只在 OAuth server 上生效：`McpServerEntry.oauth_token`、
  `McpProbeResult.tools_listed`、`McpServerView.oauth`、`McpRuntime(oauth=None)`、`McpHttpFactory.create(..., auth=None)`；
  `McpRuntime.connection(..., auth=None)` 没有 auth 时按原来的形状调用 `open_client`。
- 非黄金测试只改替身与构造，断言语义不变：
  - `tests/test_mcp_admin.py` 的 `FakeConnector` 补端口新增的四个抽象方法（被调用即报错）；
  - `tests/test_mcp_server_service.py` 的 `FakeRepository` 补 `list_oauth_tokens`、`soft_delete_oauth_tokens`、`soft_delete_oauth_clients`（没有 OAuth 行）。
- 例外两处，随 M3「放开 OAuth」而改：`tests/test_mcp_config.py` 删掉「OAuth 认证尚未开放」两条参数（新建一条改为「OAuth 不能带请求头」，
  更新一条直接删除）；`tests/test_mcp_server_api.py::test_create_validation_errors_do_not_echo_secrets` 原断言 `auth_type=oauth` 422，
  改为 OAuth 带请求头 400 且错误里不回显凭证。

## 13. 阶段

| 阶段 | 内容 | 完成判据 |
|---|---|---|
| M0 | 前置重构，即 6.1 节的第 1～5 步：按名查策略改为查本回合的 `policies`；`ToolOutput` 贯穿执行层；作用域工具的传递通道；`ToolScope`、`ToolBinding`、`ScopedGrant`、`ScopedToolProvider`、`ResolvedScope`、`TurnToolResolver`；删除审核员的 None 回落和 `dangerous_tools()`；12.3 节列出的一次性替身破例；修改第 15 节列出的上位文档 | 七份黄金测试字面量不变；用内存假来源跑通「解析 → 审核 → 执行 → 挂起 → 恢复」，以及子代理继承；完整测试通过 |
| M1 | SDK 升级到 v2；`harness/domain/mcp.py`；`harness/adapters/mcp/`（连接池、McpTool、结果转换、SSRF 防护）；`mcp_server` 域的 `mcp_servers`、`mcp_server_secrets` 两张表、迁移和静态请求头认证；共享与私有 server（7.2 节）；管理接口与 `permission/api.py` 对 `mcp__` 名字的校验；组装根与 lifespan；`tool_sources` 事件；`tool_calls.source`、`ToolInfo.source` 和审批载荷里的 `tool.source`；挂起快照核对；MCP 审批 `can_update_input=False` 与 422；`always_scope=global` 的管理员限制；第八份黄金测试 `test_mcp_tool_golden.py`。本阶段只有 `lead` 加载 MCP 工具，其余档位一律 `ToolBinding.none()` | 进程内假 server 端到端、SSRF、新增静态检查、第八份黄金测试全部通过 |
| M2（已实现） | 自建 Agent 绑定 server（`agent_mcp_servers`、agent 域接口）；委派、Workflow 成员、子代理、队友按 6.2 节加载 | 绑定、裁剪、各档位继承的运行时测试通过 |
| M3（已实现） | OAuth：先做 spike（8.2 节），确认复用 SDK 的哪些工具函数；再建 `mcp_oauth_clients`、`mcp_oauth_tokens` 两张表和迁移；实现 `McpTokenAuth`、行锁刷新、授权的两个半程、`auth_required` fault，以及 OAuth server 的快照回填 | 用 ASGI 假授权服务器跑通授权码 + PKCE、刷新、并发刷新，以及撤销后重新授权 |
| M4（后续） | MRTR / elicitation 接入 ask 挂起；订阅 list_changed；图片进模型；resources / prompts；审批时允许修改 MCP 工具的参数 | 单独立项 |

每个阶段单独提交。实现中细化出的签名回写到本文。

M0 分两步提交：
- M0a（已实现）：6.1 节第 1～3 步中与作用域无关的部分，即按名查策略改查 `policies`、`ToolOutput`、删除 `dangerous_tools()` 和审核员的 None 回落、12.1 节最后两条静态检查、12.3 节的三处替身；
- M0b（已实现）：其余部分，即 `Tool.source`、`ToolScope`、`ToolBinding`、`ScopedGrant`、作用域工具的传递通道、`TurnToolResolver`、`Harness.scoped_tools`、`AGENTOS_MCP_RESOLVE_TIMEOUT_SECONDS`、第 15 节的文档修订。

M1 分步实现：
- M1a（已实现，dd145ef）：SDK 升级、`harness/domain/mcp.py`、`harness/app/mcp_port.py`（`McpServerConnector` 的 `probe` / `invalidate`
  与 `McpServerSource`）、`harness/adapters/mcp/`（`http.py`、`pool.py`、`runtime.py`、`provider.py`、`tool.py`、`results.py`、
  `connector.py`）、第 11 节中 M1 用得到的配置项、12.1 节其余四条静态检查与测试。不建表、不接组装根和 lifespan，
  适配器只经端口和值类型对外，用进程内假 server 测通。
- M1b（已实现）：`mcp_server` 域（两张表、迁移 `0031_mcp_servers`、`McpServerService` 结构化满足 `McpServerRegistry`、
  `McpServerCatalog` 实现 `McpServerSource`）、`harness/domain/mcp_config.py`、`harness/app/mcp_admin.py` 的 `McpAdminService`、管理接口、
  `permission/api.py` 对 `mcp__` 名字的校验、组装根（`mcp_runtime()`、`Harness.mcp_connector`、`mcp_admin_service`、`mcp_tool_provider`）与 lifespan 关闭、
  `AGENTOS_MCP_MAX_PRIVATE_SERVERS_PER_USER`、第 15 节标 M1 的文档行（八份黄金测试除外）。主回合不加载 MCP 工具，`scoped_tools` 仍为 `()`。
- M1c（已实现，2026-11-13）：运行时接线，即 `scoped_tools` 接上 `mcp_tool_provider(...)`、`tool_sources` 事件、`tool_calls.source`（迁移 `0032_tool_calls_source`）、
  `ToolInfo.source` 和审批载荷里的 `tool.source`、挂起快照核对、MCP 审批 `can_update_input=False` 与 422、`always_scope=global` 的管理员限制、
  手动刷新清缓存入口、第八份黄金测试。签名回写在 4.3、5.3、6.3、10.2、10.3、12.3 节。

**M1 全部完成**（M1a dd145ef、M1b 8abea39、M1c 74815b9）。M1 只有 `lead` 加载 MCP 工具；子代理、队友、委派、Workflow 成员的加载与 Agent 绑定在 M2，
OAuth 在 M3（均已实现）。

**M2 已实现**（2026-11-13）：`agent_mcp_servers` 表与迁移 `0033_agent_mcp_servers`、`McpServerService.require_usable` / `enabled_shared_keys`、
`AgentDefinitionService.replace_mcp_bindings` / `unbind_mcp_server`、`PUT /api/agents/{id}/mcp-servers` 与详情里的 `mcp_servers`、
`delete_server` 级联解除绑定、`AgentRuntimeConfig.mcp_bindings` 与 user_agent 档位按绑定加载、Agent 工具（子代理按规格、委派取交集）、
队友按成员规格继承、WorkflowRuntime 解析并按成员绑定分发、子代理路径事件带 `source`。签名回写在 4.2、4.3、6.1、6.2、6.3、第 7 节、10.1～10.3、12.2、12.3。
市场快照与官方预置不导出 MCP 绑定：`build_snapshot` 只读工具与 Skill 绑定，预置格式里没有 MCP 字段，均无需改动。
留给 M3 及以后：OAuth 全部内容；OAuth server 绑定到 Agent 后，成员用这个 Agent 时各自授权的体验（`auth_required` fault 已有通道）；
Agent 绑定接口按 `tools_snapshot` 校验白名单原名（本期不校验，不存在的原名只是匹配不到）；Agent 导出导入一并设计 MCP 绑定（14 节已搁置）。

**M3 已实现**（2026-11-13）：spike 结论回写在 8.2 节；`mcp_oauth_clients`、`mcp_oauth_tokens` 两张表与迁移 `0034_mcp_oauth`；
`McpServerService` 的 OAuth 方法与 `McpOAuthCatalog`（`McpOAuthStore` 的实现，自开短事务）；`harness/domain/mcp_oauth.py`；
`harness/adapters/mcp/oauth.py`（两个半程、`McpTokenAuth`、`TokenCell`、刷新回调；持锁刷新已由 short-transaction-design §18 第 4 步改为刷新租约）与 `oauth_state.py`（Redis / 进程内 state 存储）；
回合解析的 `auth_required` fault、提前刷新与快照回写；调用中 401 映射「需要重新授权」并标记失效；OAuth server 的探测只查元数据；
三个 OAuth 接口、CIMD 文档接口与列表里的授权状态；`AGENTOS_PUBLIC_BASE_URL`、`AGENTOS_MCP_OAUTH_REFRESH_SKEW_SECONDS`。
签名回写在 4.1、5.4、第 7 节、8.2～8.4、10.1、10.2、第 11 节、12.2、12.3。与设计不一致之处见第 14 节待定事项 2～5。

**M0b 对 Workflow 的调整**（M2 已按此接入）：`BaseOrchestrator` 的 `resolved` 参数和 WorkflowRuntime 的解析（6.1 节第 4、5 步，6.3 节，10.2 节）
推迟到 M2。Workflow 成员要按自身绑定选作用域工具（6.2 节），绑定表 M2 才有，M0b 接进来也只能传 `none()`，
平白给 Workflow 执行体加一次解析。所以 M0b 的 WorkflowRuntime 不持有解析器，成员执行一律只用平台工具（等同 `platform_only`），
`workflow_runtime(...)` 也不构造 `TurnToolResolver`。M2 再一起接入：WorkflowRuntime 在执行体开头解析一次，
按成员绑定构造 `ScopedGrant`，经 `SubAgentRunner.run(scoped=...)` 交给成员。

## 14. 决策记录与待定事项

**已拍板**：

| 日期 | 事项 | 结论 | 落在哪里 |
|---|---|---|---|
| 2026-11-11 | 缺少 OAuth 授权时 | 只提示用户去授权，不挂起回合 | 8.3 节 |
| 2026-11-11 | 模型服务的 `api_key` | 保持明文存储 | 7.1 节 |
| 2026-11-11 | 成员自己的 server | 允许配置只有本人可见的私有 server | 7.2 节 |
| 2026-11-11 | 调用记录中的入参 | 原样写入 `tool_calls`，不做脱敏 | 10.3 节 |
| 2026-11-11 | 内置工具的 `always_scope=global` | 保持现状，只对 MCP 工具加管理员限制 | 9.1 节 |
| 2026-11-12 | MCP 凭证 | 不加密，明文存储，单独成表，接口掩码，不进日志 | 7.1 节 |
| 2026-11-12 | 渐进式工具发现 | 本期不做，工具数量靠 server 绑定和工具过滤控制 | 第 1 节非目标 |

**待定**：

1. **server_key 长度上限 24**：`server_key` 是给 server 起的短标识（如 `github`），会成为工具名的中段
   `mcp__github__create_issue`。工具名总长不能超过 64 个字符（OpenAI 的上限），前缀 `mcp__{key}__` 占得越多，
   留给原始工具名的就越少。24 个字符时前缀最多 31 个字符，原始工具名还能用 33 个字符，超出的部分截短再加哈希后缀。
   放宽到 32，原始工具名只剩 25 个字符，截短会更常见。没有另行决定就按 24 实现。
2. **OAuth server 绑定到自建 Agent 时成员各自授权的体验**（M2 遗留，M3 未改）：Agent 绑定只校验 server 可用，不看谁授权过；
   成员用这个 Agent 时，没授权的成员照常收到 `auth_required` fault。是否要在绑定界面或 Agent 详情里提示「需要各自授权」，待前端设计时定。
3. **CIMD 文档经前端代理对外**（M3 实现选择）：`client_id` 取 `{AGENTOS_PUBLIC_BASE_URL}/api/mcp/oauth/client-metadata.json`，
   要求部署时前端域名把 `/api` 反向代理到后端（开发环境 console 的 Vite 已这样配置）。另一种做法是新增后端对外地址配置项，本期没有加。
   `AGENTOS_PUBLIC_BASE_URL` 不是 https 时（本地开发）CIMD 不可用，自动改走 DCR。
4. **刷新失败的判定**（M3 实现选择）：授权服务器对刷新请求回 4xx 一律视为「明确拒绝」并在锁内把 token 标记失效；5xx 和网络错误不写库，
   本回合记 `auth_required`、下一回合再试。若以后遇到用 4xx 表示暂时故障的授权服务器，需要细分 `error` 码。
5. **SDK 未覆盖、自己写的部分**（M3 实现选择，见 8.2 节 spike 结论）：token 请求的客户端认证三分支（照抄 `OAuthContext.prepare_token_auth`）、
   `expires_at` 用注入的时钟计算、S256 支持校验、授权端点只做格式校验。SDK 升级时要复核这几处是否已有可直接调用的公开函数。

## 15. 与上位文档的偏离

以下几处现有文档和注释对 MCP 做了预设，本文的设计推翻了这些预设。M0 的第一个提交要同步修改这些地方，
修改完成之前以本文为准。M0 的行已在 M0b 改完；标 M1 的部分中，`McpServerConnector`、`McpServerRegistry`、`mcp_connector`、导入禁令已在 M1b 改完，八份黄金测试已在 M1c 改完。全部行均已修改：

| 位置 | 原来的预设 | 本文的设计 | 何时改 |
|---|---|---|---|
| CLAUDE.md、AGENTS.md「Agent 核心（harness）约定」第 3 条（已有端口，`:58-61`） | 端口清单里没有作用域来源 | 补上 `ScopedToolProvider`（ports.py）；M1 再补 `McpServerConnector`、`McpServerRegistry`（mcp_port.py） | 已改（M0b / M1b） |
| 同上第 4 条（扩展点） | 接 MCP 时实现 `ToolProvider`，并在 `platform_tool_set()` 里追加 | 实现 `ScopedToolProvider`，经 `Harness.scoped_tools` 注入；`platform_tool_set()` 只放内置工具 | 已改（M0b） |
| 同上第 9 条（导入禁令，`:73-76`） | 只禁 anthropic / openai | 补上：`mcp` 只能在 `harness/adapters/mcp` 导入；runtime、app、domain 不得导入 `mcp_server` | 已改（M1b，另补 `mcp_server` 不得导入 adapters 与 SDK） |
| 同上第 10 条（`:77-79`） | 只有工具名的 feature 域经 `platform_tools()` 查策略 | 收窄为只用于管理场景；运行时与审核链一律查本回合的 `policies` | 已改（M0b） |
| 同上第 11 条（`:80`）、README.md:122 | 七份黄金测试 | 八份（新增 `test_mcp_tool_golden.py`） | 已改（M1c，另补 `docs/agent-architecture.md` 黄金测试清单） |
| `docs/agent-architecture.md:23`（组装根一段） | `Harness` 字段清单里没有作用域来源；「以后 MCP 连接管理器需要关闭钩子时再接入 lifespan」 | 补上 `scoped_tools`、`mcp_connector`；`mcp_runtime()` 惰性创建，由 lifespan 关闭 | 已改（M0b / M1b） |
| `docs/agent-architecture.md:68`（ToolProvider 一行） | 接 MCP 时扩展为 `async list_tools(scope)` | ToolProvider 保持同步，另设 `ScopedToolProvider`（4.1 节） | 已改（M0b） |
| `docs/agent-architecture.md:72`（SubAgentLauncher 一行） | 签名里没有作用域工具 | 增加 `scoped: ScopedGrant \| None` | 已改（M0b） |
| `docs/agent-architecture.md:77`（ToolSet 一段） | 接 MCP 时只需在 `platform_tool_set()` 里追加 | 同上；运行时按名查策略改为查 `policies` | 已改（M0b） |
| `docs/agent-architecture.md:96-102`（第 5 节 MCP） | 未标注的工具一律需要审批；连接管理器在 lifespan 里创建；ToolResult 和 tools 表待定 | 改为指向本文：server 级三档审批（3.2 节）；惰性创建、lifespan 关闭（10.2 节）；结果转成文本、不进 tools 表（5.5、6.2 节） | 已改（M0b） |
| `harness/app/ports.py:294-296`（ToolProvider 的 docstring） | 接 MCP 时签名改为 `async list_tools(scope)` | 改为指向 `ScopedToolProvider` | 已改（M0b） |
| `harness/app/tool_set.py:6-8`（模块说明） | 平台工具集即完整工具集 | 说明平台工具集只含进程级工具，回合的策略全集见 `ResolvedScope.policies` | 已改（M0b） |
| `harness/bootstrap.py:48`（`platform_tool_set` 的 docstring） | 接 MCP 时在这里追加工具来源 | 改为「只放进程级工具；作用域来源见 `Harness.scoped_tools`」 | 已改（M0b） |
| README.md:133-142（「扩展」一节） | 同 CLAUDE.md 第 4 条；设计链接指向 agent-architecture.md 第 5 节 | 同上；链接改为指向本文 | 已改（M0b） |

## 附录 A：调研出处

调研报告不进版本库，以下是关键出处（仓库 + 文件），实现时可以回查：

| 设计点 | 出处 |
|---|---|
| 渐进式工具发现（本期不做） | MCP 开发指南 `docs/docs/2026-07-28/develop/clients/client-best-practices.mdx`；Anthropic「Tool search tool」；OpenAI「Tool search」（只支持 Responses API）；pydantic-ai `toolsets/_tool_search.py`；codex `mcp_tool_exposure.rs:158-162` |
| 规范 2026-07-28：无会话、MRTR、ttlMs、注解默认值、工具名约束 | `modelcontextprotocol/modelcontextprotocol` `docs/specification/2026-07-28/`（changelog、server/tools、basic/authorization） |
| SDK v2 API：`Client`、`streamable_http_client`、`TokenStorage`、`OAuthClientProvider`、`allow_input_required` | `modelcontextprotocol/python-sdk` `src/mcp/client/client.py`、`streamable_http.py:713`、`auth/oauth2.py:130-148, 292-309` |
| 确定性命名 + 哈希后缀 | `openai/codex` `codex-rs/codex-mcp/src/tools.rs:122, 274-325`；`openai/openai-agents-python` `src/agents/mcp/util.py:63, 436-443` |
| 注解 → 默认审批 | `openai/codex` `codex-rs/core/src/mcp_tool_call.rs:2746-2763` |
| 专属 task 托管连接、调用与连接赛跑 | `PrefectHQ/fastmcp` `client/client.py:1259-1333`；`google/adk-python` `tools/mcp_tool/session_context.py`；HugAgentOS `core/llm/mcp/session.py:112-151` |
| 按身份分池、空闲回收 | `google/adk-python` `mcp_session_manager.py:975-1000, 1135-1192` |
| 目录刷新失败保留旧目录 | `openai/codex` `codex-rs/rmcp-client/src/tool_list_changes.rs` |
| 写操作超时不重放、人工等待不计时、run 内冻结 schema | HugAgentOS `core/llm/mcp/deadline.py`、`client.py:121-133` |
| AsyncExitStack 全部成功才提交 | `pydantic/pydantic-ai` `pydantic_ai_slim/pydantic_ai/mcp.py:1384-1461` |
| SSRF：全地址校验、固定 IP、不跟随重定向 | `IBM/mcp-context-forge` `gateway_service.py` `_validate_url` |
| OAuth 回调绑定会话、校验 resource、请求头占位符窃取 token | LibreChat GHSA-vf7j、GHSA-gvpj、GHSA-pmw7 |
| 多副本并发刷新导致授权被吊销、重连风暴 | LibreChat issue #15977、#12802 |
| 按用户授权的 server 被误判离线 | mcp-context-forge issue #4495 |
| 硬删工具导致自定义信息丢失 | mcp-context-forge `_reconcile_gateway_catalog` |
| stdio 在多租户下的结构性风险 | Flowise 的十余条 GHSA（`packages/components/nodes/tools/MCP/core.ts`） |

## 附录 B：与各参考项目的取舍

| 主题 | 采用 | 不采用 |
|---|---|---|
| 工具名 | codex 的清洗 + 哈希 + 按原名排序；openai-agents 的 64 字符上限 | HugAgentOS 原名透传；单下划线拼接（langchain、ADK） |
| 连接 | 按 (server, 配置版本, 授权分区) 分池，专属 task 托管 | langchain 每次调用新建；跨用户共享连接 |
| 发现 | 按回合解析 + SDK 按授权分区的响应缓存 + 刷新失败保留旧清单 | 落库快照作为运行时依据（Dify 的工具变化不实时）；每轮都 list 且不缓存（Open WebUI） |
| 工具数量 | server 绑定 + `tool_allowlist` / `tool_denylist` | 渐进式发现（MCP 开发指南的 `search_tools`、Anthropic tool search），本期不做 |
| 审批 | 默认全部审批；管理员显式选择后才信任注解；工作区权限规则可以覆盖 | 无条件信任注解；MCP 写工具一律放行（HugAgentOS） |
| 凭证 | 单独成表；接口掩码；不进日志 | 加密存储（Dify 每租户 RSA、mcp-context-forge AES-GCM），本期不做 |
| 传输 | 只支持 Streamable HTTP | 对用户开放 stdio（Flowise）；旧的 HTTP+SSE |
| OAuth | 协议细节复用 SDK 的工具函数；token 生命周期由 AgentOS 掌握；前端带 Bearer 完成后半程；持租约跨实例串行刷新（HTTP 不在事务里）；提前刷新加抖动 | 把调用路径整个交给 SDK provider（读库 token 不刷新、不跨实例）；进程内轮询等回调（HugAgentOS）；无分布式刷新锁（Dify、Open WebUI） |
| 管理 | 先探测成功再写库 | 先写库再异步探测 |

