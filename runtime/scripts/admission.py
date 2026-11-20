"""发消息准入的事务脚本（docs/short-transaction-design.md §5.6、§8.1、§8.3）。

准入经请求网关（RequestUnitOfWork），每一步一个工作单元，请求不持有会话：
1. 新会话（Agent、Team）先由写脚本 open_session 建会话（Team 会话同一事务预建运行时团队与名单成员）；
2. 读脚本 preview_message 按准入的规则校验目标与模型选项，交回本次发言生效的模型选项与会话视图（Workflow 新会话
   在第 4 步才建）；
3. 动作层在事务之外校验模型配置（模型解析器的读）、执行 UserPromptSubmit；
4. 写脚本 admit_message 复检、入队（注入活跃回合或建 queued 回合）并写入模型选项，唤醒提示随 Outcome 交回，
   网关提交之后交给调度器。
hook 因此总带着真实的归属会话；hook 失败时会话已建、没有输入，与「会话已建、首回合失败」同类，可见、可在该会话里重发。
请求带客户端发言ID（幂等键，§8.5）时第 1 步之前先由读脚本 replay_client_input 看它是否已经入队：已入队就不建会话、
不执行 hook、不再入队，按已入队的那条返回；并发的重复提交在第 4 步撞唯一索引，同样按先入队的那条返回。
"""

from dataclasses import dataclass
from typing import Any
from uuid import UUID

from sqlalchemy.orm import Session

from harness.app.uow_port import Outcome
from session.service import ClientInputReplay, MessagePreview, SessionService
from team.service import TeamService
from team_definition.service import TeamDefinitionService


@dataclass(frozen=True)
class NewSession:
    """新会话的首条发言：标题取自发言，agent_id、team_definition_id 是新会话锁定的 Agent 或 Team（互斥）。"""

    content: str
    user_id: int
    workspace_id: int
    agent_id: int | None
    team_definition_id: int | None


def open_session(db: Session, request: NewSession) -> Outcome[int]:
    """建会话并返回会话 ID：先取 Team 名单（不可用时报错、不建会话），再按准入同样的规则校验目标并建会话，
    Team 会话同一事务把名单快照进运行时团队（idle 成员），之后改定义不影响本会话。"""
    roster = None
    if request.team_definition_id is not None:
        roster = TeamDefinitionService(db).require_launch_roster(
            request.team_definition_id, request.workspace_id
        )
    session = SessionService(db).open_for_message(
        request.content,
        request.user_id,
        request.workspace_id,
        agent_id=request.agent_id,
        team_definition_id=request.team_definition_id,
    )
    if roster is not None:
        TeamService(db).seed_roster(
            session.id,
            team_name=roster.name,
            members=roster.members,
            creator_id=str(request.user_id),
        )
    return Outcome(session.id)


@dataclass(frozen=True)
class MessageTarget:
    """一条发言的目标：session_id 为空表示准入时才建的新会话（只有 Workflow 会话如此，Agent 与 Team 的新会话由
    open_session 先建好，new_session 为 True）；agent_id、workflow_id、team_definition_id 是请求带的绑定（互斥），
    model_options 只含客户端显式提交的模型选项；client_input_id 是客户端发言ID（幂等键，§8.5）。"""

    session_id: int | None
    user_id: int
    workspace_id: int
    agent_id: int | None = None
    workflow_id: int | None = None
    team_definition_id: int | None = None
    model_options: dict[str, Any] | None = None
    client_input_id: str | None = None
    new_session: bool = False

    @property
    def requested_session_id(self) -> int | None:
        """请求里的会话：本次请求先建的新会话不算（重复提交按它核对是不是同一条发言）。"""
        return None if self.new_session else self.session_id


@dataclass(frozen=True)
class Admitted:
    """一次准入的结果（值对象）：负责这条发言的回合、会话、回合已分配到的 offset，input_id 非空表示注入了活跃回合；
    client_input_id 是请求带的客户端发言ID（回显）。"""

    session_id: int
    turn_id: UUID
    start_offset: int
    input_id: int | None
    client_input_id: str | None = None


def preview_message(db: Session, target: MessageTarget) -> MessagePreview:
    """读脚本：按准入的规则校验目标会话与模型选项，交回本次发言生效的模型选项（不写库）。"""
    return SessionService(db).preview_message(
        target.session_id,
        target.user_id,
        target.workspace_id,
        target.agent_id,
        target.workflow_id,
        target.team_definition_id,
        target.model_options,
    )


def replay_client_input(
    db: Session, target: MessageTarget, content: str
) -> ClientInputReplay | None:
    """读脚本：这个客户端发言ID已经入队时交回负责它的回合（重复提交不执行 hook、不再入队）；会话或正文与那条不一致
    409；还没有时为 None。"""
    assert target.client_input_id is not None
    return SessionService(db).client_input_replay(
        target.user_id,
        target.workspace_id,
        target.client_input_id,
        target.requested_session_id,
        content,
    )


def admit_message(
    db: Session, target: MessageTarget, content: str, additional_context: str | None
) -> Outcome[Admitted | ClientInputReplay]:
    """写脚本：复检目标、用户发言入队（注入活跃回合或建 queued 回合，§8.3）并写入模型选项；新建回合的唤醒提示随
    Outcome 交回，网关提交之后交给调度器。additional_context 是事务之外执行 UserPromptSubmit 得到的附加上下文。
    并发的重复提交（同一客户端发言ID）在插入时撞上唯一索引：不再入队，交回已入队的那条（ClientInputReplay）。"""
    admission = SessionService(db).admit_message(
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
        new_session=target.new_session,
    )
    if isinstance(admission, ClientInputReplay):
        return Outcome(admission)
    admitted = Admitted(
        session_id=admission.session.id,
        turn_id=admission.turn_id,
        start_offset=admission.start_offset,
        input_id=admission.input_id,
        client_input_id=target.client_input_id,
    )
    return Outcome(admitted, wake=admission.wake)
