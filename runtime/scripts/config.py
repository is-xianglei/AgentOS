"""回合配置的读脚本（docs/short-transaction-design.md §5.3、§6.2 preparing）：Agent 绑定、可委派目录与 Team 名单。

运行时（runtime/turn_config.py 的 configure_turn）在准备阶段与准入校验时经工作单元网关的读入口执行它，一个快照里读完，
事务随即结束；模型解析经组装根注入的模型解析器（另一次读），作用域工具的解析在两者之外。
"""

from dataclasses import dataclass, field
from typing import Any

from sqlalchemy.orm import Session

from agent.service import AgentDefinitionService, AgentRuntimeConfig, DelegateCatalogEntry
from session.contexts import active_context
from team.service import TeamService


@dataclass(frozen=True)
class TurnConfigSource:
    """按会话绑定读到的回合配置来源（值对象）。

    agent 是会话绑定的自建 Agent 的运行配置（默认 Agent 时为 None，不可运行时读脚本抛中文业务异常）；
    delegate_catalog 是工作区里已启用的 Agent（只有默认 Agent 才读，可委派）；roster 是 Team 会话的名单成员
    （成员名, 角色），非 Team 会话为 None。

    context_* 是会话当前的 active 上下文：运行时据此追加该领域的工具包与系统提示片段；没有上下文时为空，
    上下文专用工具从模型可见工具里剔除。
    """

    agent: AgentRuntimeConfig | None
    delegate_catalog: tuple[DelegateCatalogEntry, ...]
    roster: tuple[tuple[str, str], ...] | None
    context_kind: str | None = None
    context_id: int | None = None
    context_state: dict[str, Any] = field(default_factory=dict)


def read_turn_config(
    db: Session,
    session_id: int,
    workspace_id: int | None,
    agent_id: int | None,
    team_definition_id: int | None,
) -> TurnConfigSource:
    """读脚本：会话绑定的 Agent 运行配置，或（默认 Agent）可委派目录与 Team 名单，以及当前 active 上下文。

    没有可信工作区时默认 Agent 不读目录；绑定了 Agent 却没有可信工作区属装配错误，由调用方先拦下。
    """
    context = active_context(db, session_id) if session_id else None
    context_fields = {
        "context_kind": context.kind if context is not None else None,
        "context_id": context.id if context is not None else None,
        "context_state": dict(context.state or {}) if context is not None else {},
    }
    if agent_id is not None:
        assert workspace_id is not None
        agent = AgentDefinitionService(db).get_runtime_config(workspace_id, agent_id)
        return TurnConfigSource(
            agent=agent, delegate_catalog=(), roster=None, **context_fields
        )
    catalog: tuple[DelegateCatalogEntry, ...] = ()
    if workspace_id is not None:
        catalog = AgentDefinitionService(db).list_delegate_catalog(workspace_id)
    roster = None
    if team_definition_id is not None:
        members = TeamService(db).list_roster(session_id)
        roster = tuple((member.name, member.role) for member in members)
    return TurnConfigSource(
        agent=None, delegate_catalog=catalog, roster=roster, **context_fields
    )


def read_context_kind(db: Session, session_id: int) -> str | None:
    """读取会话当前激活的上下文类型，供请求路径校验上下文工具入参。"""
    context = active_context(db, session_id) if session_id else None
    return context.kind if context is not None else None
