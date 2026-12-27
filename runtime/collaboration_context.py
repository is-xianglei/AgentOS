"""同一轮的团队和工作流只读材料，分派前重新核验业务权限与版本。"""

from collections.abc import Mapping
from dataclasses import dataclass, field
from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession

from core.errors import AgentException
from harness.domain.messages import UserMessage
from harness.domain.prompts.collaboration import (
    render_member_message,
    render_reference,
    render_sources,
)
from harness.domain.team_evidence import TeamEvidence
from session.contexts import CollaborationSource, require_context_kind
from session.models import APPLICATION_DEVELOPMENT_KIND, TURN_ACTIVE_STATUSES
from session.service import SessionService, SessionView


@dataclass(frozen=True)
class CollaborationContext:
    """负责人的只读快照。成员只接收自己的摘录，授权范围外的路径无法取回内容。"""

    question: UserMessage = field(repr=False)
    materials: str = field(default="", repr=False)
    paths: tuple[str, ...] = ()
    available_paths: tuple[str, ...] = ()
    edit_sequence: int | None = None
    build_id: UUID | None = None
    build_status: str | None = None
    team_evidence: TeamEvidence | None = field(default=None, repr=False)
    _reference: str = field(default="", repr=False)
    _files: Mapping[str, bytes] | None = field(default=None, repr=False)

    def for_member(self, task: str = "", *, paths: tuple[str, ...] = ()) -> UserMessage:
        """指定文件时从同一版草稿重新分配材料预算，绝不重新解析或扩大权限。"""
        materials = self.materials
        if paths and self._files is not None:
            materials, _ = render_sources(self._reference, self._files, paths)
        return render_member_message(self.question, task, materials)


async def verify_collaboration_build(
    db: AsyncSession,
    session: SessionView,
    turn_id: UUID,
    edit_sequence: int,
    build_id: UUID,
) -> bool:
    """先校验轮次归属，再按领域既有锁顺序核对当前构建，不重新下载源码。"""
    kind = require_context_kind(APPLICATION_DEVELOPMENT_KIND)
    if kind.verify_build is None:
        raise AgentException.message("当前上下文无法核验应用构建")
    context = await SessionService(db).require_turn_context(
        session.id, turn_id, session.user_id, session.workspace_id, kind.key, lock=False
    )
    return await kind.verify_build(
        db, context, session.user_id, session.workspace_id, edit_sequence, build_id
    )


async def load_collaboration_context(
    db: AsyncSession,
    *,
    session: SessionView,
    turn_id: UUID,
    context_kind: str | None,
    question: UserMessage | None = None,
    paths: tuple[str, ...] = (),
) -> CollaborationContext:
    """主线只读材料和用户输入分开，避免将源码作为公开任务或系统指令。"""
    sessions = SessionService(db)
    if context_kind is None:
        turn = await sessions.get_turn_required(turn_id)
        if (
            turn.session_id != session.id
            or turn.user_id != session.user_id
            or turn.workspace_id != session.workspace_id
            or turn.status not in TURN_ACTIVE_STATUSES
            or turn.context_id is not None
        ):
            raise AgentException.message("本轮协作上下文已变化", status_code=409)
        source = CollaborationSource("", {})
    else:
        kind = require_context_kind(context_kind)
        context = await sessions.require_turn_context(
            session.id, turn_id, session.user_id, session.workspace_id, context_kind, lock=False
        )
        source = await kind.collaboration_source(
            db, context, turn_id, session.user_id, session.workspace_id
        )
    if question is None:
        question = await sessions.started_message(turn_id)
    transcript = await sessions.turn_context(turn_id, rendered_memories=None)
    reference = render_reference(
        transcript.history, transcript.current, source.scene, source.details
    )
    materials = reference
    excerpts: tuple[str, ...] = ()
    files = source.files
    if files is not None:
        if paths:
            files = {path: files[path] for path in paths if path in files}
        materials, excerpts = render_sources(reference, files, paths)
    # 负责人可能在同批工具中先保存再委派。只读取本轮工具原件，不能把草稿上一次构建当成本轮保存。
    evidence = None
    if session.team_definition_id and context_kind == APPLICATION_DEVELOPMENT_KIND:
        evidence = TeamEvidence.from_rows(transcript.current)
    return CollaborationContext(
        question=question,
        materials=materials,
        paths=excerpts,
        available_paths=tuple(files or ()),
        edit_sequence=source.edit_sequence,
        build_id=source.build_id,
        build_status=source.build_status,
        team_evidence=evidence,
        _reference=reference,
        _files=files,
    )
