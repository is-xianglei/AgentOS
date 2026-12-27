from __future__ import annotations

"""工具领域类型：与来源无关的工具、工具能力策略与工具执行上下文。

工具有两个来源：
    1. 我们在 Python 里写的内置工具。
    2. MCP 服务器提供的外部工具。

两者最后都长成同一个样子：有名字、有说明、有参数格式（JSON Schema），还带一份权限规则（``ToolPolicy``）
规定哪些运行身份能绑定或调用它。

``ToolSet`` 把工具收在一起，按权限规则给每个身份筛出它能用的工具。

内置工具不用手写 JSON Schema，参数格式由 Pydantic 模型自动生成。

内置工具统一继承 ``PydanticTool``：异步运行并通过 ``ToolContext`` 使用当前执行的数据库会话。

MCP 这类工具会随工作区和用户变化，它的身份、可见范围和传递方式见文件末尾。

类的继承关系：

```
Tool (ABC)                    与来源无关：JSON Schema 参数 + policy
└── PydanticTool              async run，使用本次执行提供的数据库会话
```

Tool: 工具的统一模板，规定名字、说明、参数格式和谁能用。本地工具和 MCP 工具都用它。

PydanticTool: 内置工具，如跑命令、读写文件、建任务、发消息。
"""

from abc import ABC, abstractmethod
from collections.abc import Awaitable, Callable, Iterable, Mapping
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path
from typing import TYPE_CHECKING, Any, Protocol
from uuid import UUID

from pydantic import BaseModel, ValidationError

from core.errors import AgentException
from harness.domain.context import ToolSpec
from harness.domain.roles.subagent import AgentType, SubAgentSpec
from harness.domain.tool_identity import ShellAccess, ToolCallKey, ToolProfile

if TYPE_CHECKING:
    # 仅作类型标注：领域层加载期不依赖 SQLAlchemy、事件总线实现与应用层端口。
    from sqlalchemy.ext.asyncio import AsyncSession

    from core.event_bus import RunBus
    from core.wake import WakeHint
    from harness.app.sandbox_port import DiskSandbox, SessionSandbox
    from harness.domain.collaboration import Collaboration, TeamPlan

# 主 Agent 使用工作区级 Skill 目录；其余运行身份必须携带由父运行时裁剪后的
# Skill 白名单。这样即使某个子运行器忘记传入 allowed_skill_names，也不会默认
# 获得整个工作区的 Skill 资产。
_SKILL_ALLOWLIST_PROFILES: frozenset[ToolProfile] = frozenset(
    {"user_agent", "workflow_node", "subagent", "teammate", "orchestrator", "delegate"}
)


def requires_skill_allowlist(profile: ToolProfile) -> bool:
    """判断当前运行身份是否必须显式携带 Skill 白名单。"""
    return profile in _SKILL_ALLOWLIST_PROFILES


class ReplayPolicy(StrEnum):
    """工具效果的重放策略：执行中崩溃、结果未知时怎么处理。

    值随意图快照进 tool_calls.replay，保持稳定。不声明即 NEVER，失败即关闭。
    """

    # 重复执行没有额外副作用：重新执行。
    SAFE = "safe"
    # 能查询外部状态判断是否已生效：先对账，工具须实现 Reconcilable。
    RECONCILE = "reconcile"
    # 不重放：账本记 unknown，运行转需要人工处理。
    NEVER = "never"


@dataclass(frozen=True)
class ToolPolicy:
    """单个工具的能力边界。"""

    name: str
    category: str
    bindable_profiles: frozenset[ToolProfile]
    callable_profiles: frozenset[ToolProfile]
    requires_approval: bool = False
    # Skill 工具还需要调用方提供已绑定的 skill 名称集合；仅靠 profile
    # 放行不足以阻止用户 Agent 通过旧配置或直接调用访问未绑定资产。
    requires_bound_skill: bool = False
    # 重放策略是工具效果契约的一部分，与工具定义放在一起；声明 RECONCILE 的工具由 ToolSet 校验其实现。
    replay: ReplayPolicy = ReplayPolicy.NEVER

    def can_bind(self, profile: ToolProfile) -> bool:
        return profile in self.bindable_profiles

    def can_call(self, profile: ToolProfile) -> bool:
        return profile in self.callable_profiles


# 工具策略的默认档位集合。注意这里故意不含 delegate：新增工具沿用默认值时，
# 不会自动对被委派的自建 Agent 开放，必须在工具自己的 policy 里显式加上。
ALL_PROFILES: frozenset[ToolProfile] = frozenset(
    {
        "lead",
        "user_agent",
        "workflow_node",
        "subagent",
        "teammate",
        "orchestrator",
    }
)
# 默认档位再加上 delegate。delegate 的初始可调范围逐个工具对齐 workflow_node：
# workflow_node 能调用的工具，都改用这个集合声明 callable_profiles。
ALL_PROFILES_AND_DELEGATE: frozenset[ToolProfile] = frozenset({*ALL_PROFILES, "delegate"})
LEAD_ONLY: frozenset[ToolProfile] = frozenset({"lead", "orchestrator"})
CONTEXT_LEADS: frozenset[ToolProfile] = frozenset({"lead", "user_agent"})
LEAD_AND_TEAM: frozenset[ToolProfile] = frozenset({"lead", "orchestrator", "teammate"})


def tool_policy(
    name: str,
    category: str,
    *,
    bindable_profiles: frozenset[ToolProfile] = ALL_PROFILES,
    callable_profiles: frozenset[ToolProfile] = ALL_PROFILES,
    requires_approval: bool = False,
    requires_bound_skill: bool = False,
    replay: ReplayPolicy = ReplayPolicy.NEVER,
) -> ToolPolicy:
    """按默认档位构造工具策略；默认档位不含 delegate，见 ALL_PROFILES；不声明重放策略即 NEVER。"""
    return ToolPolicy(
        name=name,
        category=category,
        bindable_profiles=bindable_profiles,
        callable_profiles=callable_profiles,
        requires_approval=requires_approval,
        requires_bound_skill=requires_bound_skill,
        replay=replay,
    )


def unknown_tool_policy(name: str) -> ToolPolicy:
    """按名查不到的工具使用的策略：任何档位都不可绑定、不可调用。"""
    return ToolPolicy(
        name=name,
        category="unknown",
        bindable_profiles=frozenset(),
        callable_profiles=frozenset(),
    )


# 子代理、Workflow 成员在账本里的发起方前缀：subagent:{子运行ID}。
_SUBAGENT_PREFIX = "subagent:"


@dataclass(frozen=True)
class ToolCaller:
    """账本里的发起方：根运行 ID 加发起方标识，只经工厂方法构造。

    键里要有发起方：子代理与 Workflow 并行成员共用根运行，不同模型会话的 tool_use id 只在各自会话里唯一。
    """

    run_id: UUID
    caller_key: str

    @classmethod
    def lead(cls, turn_id: UUID) -> ToolCaller:
        """lead 回合本身发起的调用。"""
        return cls(turn_id, "lead")

    @classmethod
    def subagent(cls, root_run_id: UUID, subagent_run_id: UUID) -> ToolCaller:
        """一次性子代理或 Workflow 成员，root_run_id 是根运行（父回合）。"""
        return cls(root_run_id, f"{_SUBAGENT_PREFIX}{subagent_run_id}")

    @staticmethod
    def subagent_run_of(caller_key: str | None) -> UUID | None:
        """发起方是子代理或 Workflow 成员时取它的子运行 ID（subagent_runs.id），其余发起方为 None。"""
        if caller_key is None or not caller_key.startswith(_SUBAGENT_PREFIX):
            return None
        return UUID(caller_key.removeprefix(_SUBAGENT_PREFIX))

    @classmethod
    def teammate(cls, activation_id: UUID, member_name: str) -> ToolCaller:
        """队友的一次激活。"""
        return cls(activation_id, f"teammate:{member_name}")

    @classmethod
    def workflow(cls, turn_id: UUID) -> ToolCaller:
        """Workflow 回合的编排：成员步骤是它发起的父调用（subagent_runs 据此指回，§13.1）。"""
        return cls(turn_id, "workflow")

    def key(self, tool_use_id: str) -> ToolCallKey:
        return ToolCallKey(self.run_id, self.caller_key, tool_use_id)


@dataclass(frozen=True)
class ToolOutput:
    """工具执行结果。is_error 表示执行失败，失败文本仍交给模型自行纠正。"""

    text: str
    is_error: bool = False

    @classmethod
    def ok(cls, text: str) -> ToolOutput:
        """执行成功的结果。"""
        return cls(text=text)

    @classmethod
    def error(cls, text: str) -> ToolOutput:
        """执行失败的结果，文本照样回给模型。"""
        return cls(text=text, is_error=True)


class WakeSink(Protocol):
    """唤醒提示的出口：写入提交之后把提示交给本进程调度器；只置位，不做 I/O。"""

    def __call__(self, wakes: Iterable[WakeHint], /) -> None: ...


@dataclass
class ToolContext:
    """一次工具调用的上下文，由工具执行器按调用方的可信身份构造。

    工具通过 ``db`` 与服务共用本次请求或后台执行的异步数据库会话。
    """

    session_id: UUID
    # 本次工具执行所在的数据库会话，由执行器传入；缺失时报错而不回落。
    db: AsyncSession | None = None
    # 本执行的事件出口；子代理沿用它（事件发到父执行的事件流，根运行失租时经它停止写入）。
    bus: RunBus | None = None
    turn_id: UUID | None = None
    user_id: UUID | None = None
    workspace_id: UUID | None = None
    # 工具调用方的可信身份,由 ToolExecutor 根据 actor 注入,不接受模型入参覆盖。
    principal_name: str | None = None
    # 能力档位由运行时显式注入,不从模型输入或显示名称推断。
    profile: ToolProfile | None = None
    allowed_tool_names: frozenset[str] | None = None
    # 主线按同一次读取的规划状态注入模式和生效名单，工具不得通过可见名称推测规划状态。
    round_tool_names: frozenset[str] | None = None
    plan_mode: bool = False
    allowed_skill_names: frozenset[str] | None = None
    # shell 访问级别与可写临时目录:由 SubAgent 规格下发,Bash 工具据此自校验。
    # 主代理路径不设置,等价于 FULL。
    shell_access: ShellAccess = ShellAccess.FULL
    shell_tmp_root: Path | None = None
    # 子代理启动器，由运行时经工具网关注入；只有 Agent 工具读取，缺失时 Agent 工具报错而不回落。
    subagents: SubAgentLauncher | None = None
    # 本执行的作用域工具，由运行时经工具网关注入，留给 Agent 工具交给子执行；None 表示没有。
    scoped: ScopedGrant | None = None
    # 唤醒出口，由运行时经工具网关注入；写入提交之后启动本进程内的运行。
    wake: WakeSink | None = None
    # 这次调用在账本里的键（根运行、发起方、tool_use id）；Agent 工具据此让子运行指回父调用，对账时据此找回子运行。
    call: ToolCallKey | None = None
    # 会话沙箱门面，由运行时经工具网关按调用注入；Bash、文件工具与 SkillRun 经它执行，缺失时报错而不回落到本机。
    sandbox: SessionSandbox | None = None
    # 仅正式分工工具得到当前负责人的执行入口。模型不能自行传入目标会话、轮次或成员 ID。
    team_delegate: Callable[[TeamPlan], Awaitable[str]] | None = None
    # 仅等待工具得到收件入口，等待范围绑定在当前负责人的轮次。
    team_wait: Callable[[], Awaitable[str]] | None = None
    # 分工前可能尚未创建临时邮箱，名单查询只使用负责人本轮快照。
    team_snapshot: Callable[[], Collaboration] | None = None
    # 应用开发工具只替换本次调用的工程磁盘，不继承会话命令管理和技能脚本能力。
    disk: DiskSandbox | None = None

    @property
    def is_context_lead(self) -> bool:
        """仅允许本轮主线使用上下文专用工具，子运行不得继承。"""
        return (
            self.profile in CONTEXT_LEADS
            and self.call is not None
            and self.call.run_id == self.turn_id
            and self.call.caller_key == "lead"
        )

    def require_db(self) -> AsyncSession:
        if self.db is None:
            raise AgentException.message("当前执行没有数据库会话，不能调用该工具")
        return self.db

    def require_wake(self) -> WakeSink:
        if self.wake is None:
            raise AgentException.message("当前执行没有唤醒出口，不能唤醒运行")
        return self.wake

    def require_sandbox(self) -> SessionSandbox:
        if self.sandbox is None:
            raise AgentException.message("当前执行没有会话沙箱入口，不能调用该工具")
        return self.sandbox

    def require_disk(self) -> DiskSandbox:
        if self.disk is not None:
            return self.disk
        return self.require_sandbox()


def require_verification_call(ctx: ToolContext, turn_id: UUID) -> ToolCallKey:
    """验收副本与技能授权共用调用方检查，禁止其他子运行或轮次借用。"""
    if (
        ctx.profile != "subagent"
        or ctx.principal_name != AgentType.VERIFICATION.value
        or ctx.shell_access != ShellAccess.TMP_WRITABLE
        or ctx.turn_id != turn_id
        or ctx.call is None
        or ctx.call.run_id != turn_id
        or ToolCaller.subagent_run_of(ctx.call.caller_key) is None
    ):
        raise AgentException.message("仅本轮独立验收可使用此工具", status_code=403)
    return ctx.call


class ReconcileVerdict(StrEnum):
    """对账结论。"""

    # 外部状态已是这次调用的结果：补写结果，不再执行。
    APPLIED = "applied"
    # 确定没有生效：可以重新执行。
    NOT_APPLIED = "not_applied"
    # 判断不了：不执行，运行转需要人工处理。
    UNKNOWN = "unknown"


@dataclass(frozen=True)
class Reconciliation:
    """一次对账的结果；只经 applied()、not_applied()、unknown() 构造，applied 必带补写的结果。"""

    verdict: ReconcileVerdict
    output: ToolOutput | None = None

    def __post_init__(self) -> None:
        if (self.verdict is ReconcileVerdict.APPLIED) != (self.output is not None):
            raise ValueError("只有已生效的对账结果带补写的工具结果")

    @classmethod
    def applied(cls, output: ToolOutput) -> Reconciliation:
        return cls(ReconcileVerdict.APPLIED, output)

    @classmethod
    def not_applied(cls) -> Reconciliation:
        return cls(ReconcileVerdict.NOT_APPLIED)

    @classmethod
    def unknown(cls) -> Reconciliation:
        return cls(ReconcileVerdict.UNKNOWN)


class Reconcilable(ABC):
    """声明 replay=RECONCILE 的工具必须实现：查询外部状态，判断一次结果未知的调用是否已生效（§7.2）。

    ToolSet 构造时校验声明与实现一致；对账由恢复流程在事务外调用，只读外部状态，不产生副作用。
    """

    @abstractmethod
    async def reconcile(self, arguments: dict[str, Any], ctx: ToolContext) -> Reconciliation:
        """arguments 是记意图时落库的入参。"""


class Tool(ABC):
    """工具的通用模板：规定工具叫什么、怎么说明、要传哪些参数、谁能用。

    不管工具是本地写的，还是从 MCP 服务器拿来的，模型看到的都是同一种样子。
    参数格式直接用 JSON Schema（``parameters``），发给模型的就是这一份。
    ``policy`` 决定哪些运行身份能绑定、调用它。
    """

    name: str
    description: str
    policy: ToolPolicy
    # 工具来源：None 表示内置工具；作用域工具（如 MCP）为 "mcp:{server_key}"。
    source: str | None = None

    @property
    @abstractmethod
    def parameters(self) -> dict[str, Any]:
        """返回发给模型的参数 JSON Schema。"""

    def to_spec(self) -> ToolSpec:
        """产出中立工具描述；编码成各家 SDK 形状由对应客户端内部完成。"""
        return ToolSpec(
            name=self.name,
            description=self.description,
            input_schema=self.parameters,
            source=self.source,
        )

    def route_snapshot(self) -> dict[str, Any] | None:
        """审批挂起时冻结的路由快照（JSON 可序列化），恢复时与重新解析出的同名工具比对。

        不一致说明审批之后工具已变（删除、配置版本或 schema 变化），该调用不能执行。
        内置工具是进程级的，挂起期间不会变化，返回 None 表示无需核对；MCP 工具返回路由键。
        """
        return None

    @abstractmethod
    def normalize_arguments(self, arguments: dict[str, Any]) -> dict[str, Any]:
        """按参数 schema 校验并规范化入参，供执行和人工恢复共用；不合法时抛中文异常。"""

    @abstractmethod
    async def execute(self, arguments: dict[str, Any], ctx: ToolContext) -> ToolOutput:
        """执行工具；参数不合法时把错误文本作为结果返回，让模型修正参数后重试。"""


class PydanticTool[InputT: BaseModel](Tool, ABC):
    """会和外部世界打交道的内置工具，比如跑命令、读写文件、调服务。

    执行时不占数据库事务，等待外部操作时不会占着数据库连接。
    子类只需要实现 ``run`` 方法，参数已经校验好了再传进来。
    """

    input_model: type[InputT]

    @property
    def parameters(self) -> dict[str, Any]:
        return self.input_model.model_json_schema()

    def normalize_arguments(self, arguments: dict[str, Any]) -> dict[str, Any]:
        try:
            value = self.input_model.model_validate(arguments)
        except ValidationError as exc:
            raise AgentException.message(
                "工具参数校验失败",
                {"tool_name": self.name, "errors": exc.errors(include_url=False)},
            ) from exc
        return value.model_dump(mode="json", by_alias=True, exclude_none=True)

    def parse_arguments(self, arguments: dict[str, Any]) -> InputT | str:
        """校验入参；不合法时返回回给模型的错误文本，让它修正参数后重试，不抛异常。"""
        try:
            return self.input_model.model_validate(arguments)
        except ValidationError as err:
            return f"错误: {err}. 提示: 请修复参数并重试"

    async def execute(self, arguments: dict[str, Any], ctx: ToolContext) -> ToolOutput:
        # 参数校验失败是执行失败：标成 error，与审核链拒绝入参同一语义（账本记 failed，模型仍能看到错误文本）。
        args = self.parse_arguments(arguments)
        if isinstance(args, str):
            return ToolOutput.error(args)
        return ToolOutput.ok(await self.run(args, ctx))

    @abstractmethod
    async def run(self, args: InputT, ctx: ToolContext) -> str:
        pass


# ---------- 作用域工具：随工作区和用户变化的工具（如 MCP），每回合解析一次 ----------


@dataclass(frozen=True)
class ToolScope:
    """解析作用域工具所需的身份，由运行时从可信的回合身份构造。"""

    workspace_id: UUID
    user_id: UUID


@dataclass(frozen=True)
class ToolBinding:
    """本回合可见哪些作用域工具，只经 all()、servers() 两个工厂方法构造。

    grants 为 None 表示全部可见；否则每项是（工具来源 ``Tool.source``，可见工具名），
    工具名为 None 表示该来源的全部工具。工具名是模型可见名：MCP 原名由构造方用
    server_key 换算（server_key 创建后不可改，换算结果稳定），这里只做集合匹配。
    """

    grants: tuple[tuple[str, frozenset[str] | None], ...] | None

    @classmethod
    def all(cls) -> ToolBinding:
        """全部作用域工具可见（默认 Agent）。"""
        return cls(grants=None)

    @classmethod
    def servers(cls, grants: Mapping[str, Iterable[str] | None]) -> ToolBinding:
        """只有列出的来源可见；值为 None 表示该来源全部工具，否则只留列出的工具名。"""
        items: list[tuple[str, frozenset[str] | None]] = []
        for source, names in sorted(grants.items(), key=lambda item: item[0]):
            if names is None:
                items.append((source, None))
            else:
                items.append((source, frozenset(names)))
        return cls(grants=tuple(items))


@dataclass(frozen=True)
class ScopedGrant:
    """父执行交给子执行的作用域工具。

    tools 是本身份的全部作用域工具，子执行据此查策略；visible 是子执行可见的工具名。
    """

    tools: tuple[Tool, ...]
    visible: frozenset[str]

    def visible_tools(self) -> tuple[Tool, ...]:
        """可见的作用域工具，保持 tools 的顺序。"""
        return tuple(tool for tool in self.tools if tool.name in self.visible)

    def narrowed(self, names: Iterable[str]) -> ScopedGrant:
        """可见名单收窄为与 names 的交集；tools 原样保留，子执行仍按全部作用域工具查策略。"""
        return ScopedGrant(tools=self.tools, visible=self.visible & frozenset(names))

    def bound(self, binding: ToolBinding) -> ScopedGrant:
        """可见名单再按绑定收窄，只留绑定选中的工具（委派自建 Agent 时用它的 server 绑定）。"""
        return self.narrowed(tool.name for tool in select_scoped(self.tools, binding))


def select_scoped(tools: Iterable[Tool], binding: ToolBinding) -> tuple[Tool, ...]:
    """按绑定从作用域工具里选出本回合可见的，保持输入顺序；来源不在绑定里的一律不选。"""
    if binding.grants is None:
        return tuple(tools)
    grants = dict(binding.grants)
    selected: list[Tool] = []
    for tool in tools:
        if tool.source is None or tool.source not in grants:
            continue
        names = grants[tool.source]
        if names is None or tool.name in names:
            selected.append(tool)
    return tuple(selected)


class SubAgentLauncher(Protocol):
    """子代理启动器：Agent 工具经它启动一次性子代理，拿回子代理的最终报告。

    工具只认这个端口，不认运行时；实现由组装根提供（经组装根构造子代理运行器，不开数据库会话），
    事件经调用方传入的 bus 发到父回合的事件流。
    """

    async def run(
        self,
        db: AsyncSession,
        session_id: UUID,
        prompt: str,
        spec: SubAgentSpec,
        *,
        bus: RunBus,
        parent: ToolCallKey,
        user_id: UUID | None,
        workspace_id: UUID | None,
        parent_allowed_tool_names: frozenset[str] | None,
        allowed_skill_names: frozenset[str] | None,
        scoped: ScopedGrant | None = None,
    ) -> str:
        """按 spec 运行一次子代理并返回报告；parent 是发起它的父调用（在根运行账本里的键，子运行记录据此指回）；
        scoped 是交给子代理的作用域工具，None 表示不给。子代理运行失败时原样上抛。"""
        ...
