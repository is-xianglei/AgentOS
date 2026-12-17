"""会话上下文的类型注册表与读取入口（docs/ontology-exploration-design.html「数据模型」）。

kind 不是自由字符串：每个领域在导入时登记一个 ContextKind，声明该上下文启用的工具包、系统提示片段，
以及目标校验 / 写权限的实现。运行时只读注册表，不认识具体领域；领域服务在创建、激活与每次工具执行前
经登记的实现重新校验目标。

同一会话同一时间只有一个 active 上下文，由 session_contexts 的部分唯一索引保证；并行工作开新会话。
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, replace
from typing import Any
from uuid import UUID

from pydantic import BaseModel
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from harness.domain.tool import Tool
from session.models import SessionContextRecord


@dataclass(frozen=True)
class ContextKind:
    """一类上下文的能力声明。

    - state_model：state 的结构模型，拒绝未知字段；state_version 用于结构迁移；
    - tool_pack：该上下文启用的领域工具名；AskUserQuestion、Task、Skill 等全局工具始终可用；
    - hidden_tools：当前领域内不能使用的平台工具，回合装配时从模型和执行网关同时移除；
    - prompt_fragment：把 state 渲染成系统提示片段；切换上下文是换世界观，不是换 Agent；
    - resolve_target / can_write：创建、激活与工具执行前重新校验目标与权限，返回领域对象或布尔结论。
    """

    key: str
    target_kind: str
    state_model: type[BaseModel]
    tool_pack: tuple[str, ...]
    prompt_fragment: Callable[[Mapping[str, Any]], str]
    resolve_target: Callable[[AsyncSession, SessionContextRecord, UUID, UUID], Awaitable[Any]]
    can_write: Callable[[AsyncSession, SessionContextRecord, UUID, UUID], Awaitable[bool]]
    # 上下文激活时真正注入回合的工具实例；tool_pack 是它们的名字，供无上下文时从可见集剔除。
    tools: tuple[Tool, ...] = ()
    hidden_tools: tuple[str, ...] = ()


_REGISTRY: dict[str, ContextKind] = {}


def register_context_kind(kind: ContextKind) -> None:
    """登记一类上下文；重复登记以最后一次为准（测试与热重载友好）。"""
    _REGISTRY[kind.key] = kind


def register_context_tools(key: str, tools: tuple[Tool, ...]) -> None:
    """给已登记的上下文补上工具实例；领域先登记 kind，再登记工具，session 层不导入领域。"""
    kind = _REGISTRY.get(key)
    if kind is None:
        return
    _REGISTRY[key] = replace(kind, tools=tuple(tools))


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
