"""发言准入所需的异步会话、团队与工作流服务组合。"""

from dataclasses import dataclass
from typing import Any
from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession

from artifact.service import ArtifactView
from core.wake import WakeHint
from session.service import ClientInputReplay, MessagePreview, SessionService
from team.service import TeamService
from team_definition.service import TeamDefinitionService


@dataclass(frozen=True)
class NewSession:
    """新会话的首条发言：标题取自发言，agent_id、team_definition_id 是新会话锁定的 Agent 或 Team（互斥）。"""

    content: str
    user_id: UUID
    workspace_id: UUID
    agent_id: UUID | None
    team_definition_id: UUID | None


async def open_session(db: AsyncSession, request: NewSession) -> UUID:
    """建会话并返回会话 ID：先取 Team 名单（不可用时报错、不建会话），再按准入同样的规则校验目标并建会话，
    Team 会话同一事务把名单快照进运行时团队（idle 成员），之后改定义不影响本会话。"""
    roster = None
    if request.team_definition_id is not None:
        roster = await TeamDefinitionService(db).require_launch_roster(
            request.team_definition_id, request.workspace_id
        )
    session = await SessionService(db).open_for_message(
        request.content,
        request.user_id,
        request.workspace_id,
        agent_id=request.agent_id,
        team_definition_id=request.team_definition_id,
    )
    if roster is not None:
        await TeamService(db).seed_roster(
            session.id,
            team_name=roster.name,
            members=roster.members,
            creator_id=str(request.user_id),
        )
    return session.id


@dataclass(frozen=True)
class MessageTarget:
    """一条发言的目标：session_id 为空表示准入时才建的新会话（只有 Workflow 会话如此，Agent 与 Team 的新会话由
    open_session 先建好，new_session 为 True）；agent_id、workflow_id、team_definition_id 是请求带的绑定（互斥），
    model_options 只含客户端显式提交的模型选项；client_input_id 是客户端发言ID（幂等键，§8.5）。"""

    session_id: UUID | None
    user_id: UUID
    workspace_id: UUID
    agent_id: UUID | None = None
    workflow_id: UUID | None = None
    team_definition_id: UUID | None = None
    model_options: dict[str, Any] | None = None
    client_input_id: str | None = None
    artifact_ids: list[UUID] | None = None
    artifact_references: tuple[ArtifactView, ...] | None = None
    new_session: bool = False
    application_context: dict[str, Any] | None = None

    @property
    def requested_session_id(self) -> UUID | None:
        """请求里的会话：本次请求先建的新会话不算（重复提交按它核对是不是同一条发言）。"""
        return None if self.new_session else self.session_id


@dataclass(frozen=True)
class Admitted:
    """一次准入的结果（值对象）：负责这条发言的回合、会话，input_id 非空表示注入了活跃回合；
    client_input_id 是请求带的客户端发言ID（回显）；wake 是提交后交给调度器的唤醒提示。"""

    session_id: UUID
    turn_id: UUID
    input_id: UUID | None
    client_input_id: str | None = None
    wake: tuple[WakeHint, ...] = ()


async def preview_message(db: AsyncSession, target: MessageTarget) -> MessagePreview:
    """读取操作：按准入的规则校验目标会话与模型选项，交回本次发言生效的模型选项（不写库）。"""
    return await SessionService(db).preview_message(
        target.session_id,
        target.user_id,
        target.workspace_id,
        target.agent_id,
        target.workflow_id,
        target.team_definition_id,
        target.model_options,
    )


async def replay_client_input(
    db: AsyncSession, target: MessageTarget, content: str
) -> ClientInputReplay | None:
    """读取操作：这个客户端发言ID已经入队时交回负责它的回合（重复提交不执行 hook、不再入队）；会话或正文与那条不一致
    409；还没有时为 None。"""
    assert target.client_input_id is not None
    return await SessionService(db).client_input_replay(
        target.user_id,
        target.workspace_id,
        target.client_input_id,
        target.requested_session_id,
        content,
        target.artifact_ids,
        application_context=target.application_context,
    )


async def admit_message(
    db: AsyncSession, target: MessageTarget, content: str, additional_context: str | None
) -> Admitted | ClientInputReplay:
    """写入操作：复检目标、用户发言入队（注入活跃回合或建 queued 回合，§8.3）并写入模型选项；新建回合的唤醒提示随
    返回值交回，提交之后交给调度器。additional_context 是事务之外执行 UserPromptSubmit 得到的附加上下文。
    并发的重复提交（同一客户端发言ID）在插入时撞上唯一索引：不再入队，交回已入队的那条（ClientInputReplay）。"""
    admission = await SessionService(db).admit_message(
        target.session_id,
        content,
        target.user_id,
        target.workspace_id,
        target.agent_id,
        target.workflow_id,
        target.model_options,
        target.team_definition_id,
        additional_context,
        client_input_id=target.client_input_id,
        artifact_ids=target.artifact_ids,
        artifact_references=target.artifact_references,
        new_session=target.new_session,
        application_context=target.application_context,
    )
    if isinstance(admission, ClientInputReplay):
        return admission
    return Admitted(
        session_id=admission.session.id,
        turn_id=admission.turn_id,
        input_id=admission.input_id,
        client_input_id=target.client_input_id,
        wake=admission.wake,
    )
