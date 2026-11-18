"""发消息准入的事务脚本（docs/short-transaction-design.md §5.6、§8.1）。

新会话的首条发言先由 open_session 建会话（Team 会话同一事务预建运行时团队与名单成员）并提交，拿到会话 ID 之后
动作层才在事务之外执行 UserPromptSubmit，再入队（SessionService.admit_message）。hook 因此总带着真实的归属会话；
hook 失败时会话已建、没有输入，与「会话已建、首回合失败」同类，可见、可在该会话里重发。
"""

from dataclasses import dataclass

from sqlalchemy.orm import Session

from harness.app.uow_port import Outcome
from session.service import SessionService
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
