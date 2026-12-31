"""会话上下文的类型注册表与读取入口（docs/ontology-exploration-design.html「数据模型」）。

kind 不是自由字符串：每个领域在导入时登记一个 ContextKind，声明该上下文启用的工具包、系统提示片段，
以及目标校验 / 写权限的实现。运行时只读注册表，不认识具体领域；领域服务在创建、激活与每次工具执行前
经登记的实现重新校验目标。

同一会话同一时间只有一个 active 上下文，由 session_contexts 的部分唯一索引保证；并行工作开新会话。
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, field, replace
from typing import Any
from uuid import UUID

from pydantic import BaseModel
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from core.errors import AgentException
from harness.domain.tool import Tool
from session.models import SessionContextRecord


@dataclass(frozen=True)
class SessionContextView:
    """会话上下文的不可变视图，供上下文领域服务协作。"""

    id: UUID
    session_id: UUID
    kind: str
    target_kind: str
    target_id: UUID
    state: dict[str, Any]
    state_version: int
    status: str

    @classmethod
    def of(cls, context: SessionContextRecord) -> SessionContextView:
        if context.target_id is None:
            raise AgentException.message("会话上下文缺少关联目标", status_code=409)
        return cls(
            id=context.id,
            session_id=context.session_id,
            kind=context.kind,
            target_kind=context.target_kind,
            target_id=context.target_id,
            state=dict(context.state or {}),
            state_version=context.state_version,
            status=context.status,
        )


@dataclass(frozen=True)
class CollaborationSource:
    """本轮经业务域授权的只读材料，限本次模型调用使用，不写入成员任务摘要。"""

    scene: str
    details: dict[str, Any] = field(repr=False)
    files: Mapping[str, bytes] | None = field(default=None, repr=False)
    edit_sequence: int | None = None
    build_id: UUID | None = None
    build_status: str | None = None


@dataclass(frozen=True)
class ContextKind:
    """一类上下文的能力声明。

    - state_model：state 的结构模型，拒绝未知字段；state_version 用于结构迁移；
    - tool_pack：该上下文启用的领域工具名；AskUserQuestion、Task、Skill 等全局工具始终可用；
    - hidden_tools：当前领域内不能使用的平台工具，回合装配时从模型和执行网关同时移除；
    - builtin_skills：仅本上下文可读取的平台技能，不写入工作区或 Agent 绑定；
    - prompt_fragment：把 state 渲染成系统提示片段；切换上下文是换世界观，不是换 Agent；
    - resolve_target / can_write：创建、激活与工具执行前重新校验目标与权限，返回领域对象或布尔结论。
    - prompt_material：按本次绑定和权限读取临时业务材料，仅随本次模型请求发送。
    - prompt_limits：计划或收尾时保留的业务边界，不含工具操作指令。
    - collaboration_source：按领域规则重新核验版本和权限，供本轮 Team 和 Workflow 共用。
    - verify_build：有构建的上下文在验收落库前锁定目标，核对最新编辑序号和构建。
    """

    key: str
    target_kind: str
    state_model: type[BaseModel]
    tool_pack: tuple[str, ...]
    prompt_fragment: Callable[[Mapping[str, Any]], str]
    resolve_target: Callable[[AsyncSession, SessionContextRecord, UUID, UUID], Awaitable[Any]]
    can_write: Callable[[AsyncSession, SessionContextRecord, UUID, UUID], Awaitable[bool]]
    collaboration_source: Callable[
        [AsyncSession, SessionContextView, UUID, UUID, UUID], Awaitable[CollaborationSource]
    ]
    # tools 可覆盖同名平台工具；tool_pack 只列无上下文时应剔除的专属名称。
    tools: tuple[Tool, ...] = ()
    # 只替换原本可用的工具，不能给未绑定它的 Agent 增加权限。
    tool_overrides: tuple[Tool, ...] = ()
    hidden_tools: tuple[str, ...] = ()
    builtin_skills: tuple[str, ...] = ()
    prompt_limits: str | None = None
    prompt_material: Callable[
        [AsyncSession, SessionContextView, UUID, UUID], Awaitable[str]
    ] | None = None
    verify_build: Callable[
        [AsyncSession, SessionContextView, UUID, UUID, int, UUID], Awaitable[bool]
    ] | None = None
    # 仅由明确要求工具操作的上下文开启。普通聊天可自由讨论协议示例。
    guard_tool_markup: bool = False

    def tools_for(self, available: frozenset[str]) -> tuple[Tool, ...]:
        """补齐场景能力，脚本等受限工具只替换已有实例。"""
        overrides = tuple(tool for tool in self.tool_overrides if tool.name in available)
        return self.tools + overrides


_REGISTRY: dict[str, ContextKind] = {}


def register_context_kind(kind: ContextKind) -> None:
    """登记一类上下文；重复登记以最后一次为准（测试与热重载友好）。"""
    _REGISTRY[kind.key] = kind


def register_context_tools(
    key: str, tools: tuple[Tool, ...], *, overrides: tuple[Tool, ...] = (),
) -> None:
    """给已登记的上下文补上工具实例；领域先登记 kind，再登记工具，session 层不导入领域。"""
    kind = _REGISTRY.get(key)
    if kind is None:
        return
    _REGISTRY[key] = replace(kind, tools=tuple(tools), tool_overrides=overrides)


def get_context_kind(key: str) -> ContextKind | None:
    return _REGISTRY.get(key)


def require_context_kind(key: str) -> ContextKind:
    kind = get_context_kind(key)
    if kind is None:
        from core.errors import AgentException

        raise AgentException.message(f"未知的会话上下文类型: {key}", status_code=400)
    return kind


def context_only_tool_names() -> frozenset[str]:
    """所有上下文专用工具名：没有 active 上下文时从模型可见工具里剔除。"""
    return frozenset(name for kind in _REGISTRY.values() for name in kind.tool_pack)


def builtin_skill_contexts() -> tuple[ContextKind, ...]:
    """供组装根为已声明平台技能的场景统一接入工具。"""
    return tuple(kind for kind in _REGISTRY.values() if kind.builtin_skills)


async def active_context(db: AsyncSession, session_id: UUID) -> SessionContextRecord | None:
    """读取会话当前的 active 上下文；没有时返回 None。

    非 SQLAlchemy 会话（测试里的内存替身）没有查询接口，也没有上下文，直接返回 None。
    """
    if not isinstance(db, AsyncSession):
        return None
    stmt = (
        select(SessionContextRecord)
        .where(
            SessionContextRecord.session_id == session_id,
            SessionContextRecord.status == "active",
            SessionContextRecord.is_deleted.is_(False),
        )
    )
    return (await db.scalars(stmt)).first()


def render_context_prompt(kind_key: str, state: Mapping[str, Any]) -> str | None:
    """按上下文类型渲染系统提示片段；未登记的 kind 不注入。"""
    kind = get_context_kind(kind_key)
    if kind is None:
        return None
    return kind.prompt_fragment(state)
