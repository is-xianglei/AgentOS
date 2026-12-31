"""业务澄清 / 在线配置工作台接口（docs/ontology-exploration-design.html「接口与工具」）。

REST 只读画布与账本；画布的所有修改走 Agent 工具。创建会话复用现有 sessions，消息继续走
``/api/sessions/messages`` 与 SSE，不在这里重复一套聊天接口。
"""

from typing import Annotated, Any
from uuid import UUID

from fastapi import APIRouter, Depends, Query, Request

from api.deps import CurrentUser, CurrentWorkspaceId, DatabaseSession, get_model_resolver
from core.responses import ApiResponse, ok
from harness.app.ports import ModelResolver
from ontology.exploration import service as exploration_scripts
from ontology.exploration.schemas import (
    CanvasResponse,
    DiagramKind,
    DiagramResponse,
    ExplorationDocumentCreateRequest,
    ExplorationDocumentItem,
    ExplorationDocumentSummary,
    ExplorationDraftApplyRequest,
    ExplorationDraftCreateRequest,
    ExplorationDraftItem,
    ExplorationDraftSummary,
    ExplorationSessionCreateRequest,
    ExplorationSessionDetail,
    ExplorationSessionItem,
    GateSummary,
    QuestionItem,
    ResolveQuestionRequest,
)

router = APIRouter()


@router.post(
    "/{ontology_id}/exploration/sessions",
    summary="新建业务澄清会话（绑定编辑中草稿）",
    response_model=ApiResponse[ExplorationSessionDetail],
)
async def create_exploration_session(
    ontology_id: UUID,
    payload: ExplorationSessionCreateRequest,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    data = await exploration_scripts.create_session(
        db,
        workspace_id,
        current_user.id,
        ontology_id,
        payload.draft_version_id,
        payload.title,
    )
    return ok(data, request)


@router.get(
    "/{ontology_id}/exploration/sessions",
    summary="查询本体的业务澄清会话",
    response_model=ApiResponse[list[ExplorationSessionItem]],
)
async def list_exploration_sessions(
    ontology_id: UUID,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    draft_version_id: UUID | None = None,
    *, db: DatabaseSession,
):
    data = await exploration_scripts.list_sessions(
        db,
        workspace_id,
        current_user.id,
        ontology_id,
        draft_version_id,
    )
    return ok(data, request)


@router.get(
    "/{ontology_id}/exploration/sessions/{session_id}",
    summary="业务澄清会话详情：画布、问题与绑定目标",
    response_model=ApiResponse[ExplorationSessionDetail],
)
async def get_exploration_session(
    ontology_id: UUID,
    session_id: UUID,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    data = await exploration_scripts.session_detail(
        db,
        workspace_id,
        current_user.id,
        ontology_id,
        session_id,
    )
    return ok(data, request)


@router.get(
    "/{ontology_id}/exploration/sessions/{session_id}/canvas",
    summary="读取业务画布与 revision",
    response_model=ApiResponse[CanvasResponse],
)
async def get_exploration_canvas(
    ontology_id: UUID,
    session_id: UUID,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    data = await exploration_scripts.canvas_response(
        db,
        workspace_id,
        current_user.id,
        ontology_id,
        session_id,
    )
    return ok(data, request)


@router.get(
    "/{ontology_id}/exploration/sessions/{session_id}/diagram",
    summary="读取业务画布的对象关系图、流程图、状态图或时序图",
    response_model=ApiResponse[DiagramResponse],
)
async def get_exploration_diagram(
    ontology_id: UUID,
    session_id: UUID,
    kind: DiagramKind,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    name: Annotated[str | None, Query(max_length=200, description="流程、场景或对象名")] = None,
    *,
    db: DatabaseSession,
) -> dict[str, Any]:
    data = await exploration_scripts.diagram_response(
        db, workspace_id, current_user.id, ontology_id, session_id, kind, name,
    )
    return ok(data, request)


@router.get(
    "/{ontology_id}/exploration/sessions/{session_id}/questions",
    summary="查询澄清账本",
    response_model=ApiResponse[list[QuestionItem]],
)
async def list_exploration_questions(
    ontology_id: UUID,
    session_id: UUID,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    detail = await exploration_scripts.session_detail(
        db,
        workspace_id,
        current_user.id,
        ontology_id,
        session_id,
    )
    return ok(detail.questions, request)


@router.get(
    "/{ontology_id}/exploration/sessions/{session_id}/readiness",
    summary="十道质量门的当前结果",
    response_model=ApiResponse[GateSummary],
)
async def get_exploration_readiness(
    ontology_id: UUID,
    session_id: UUID,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    detail = await exploration_scripts.session_detail(
        db,
        workspace_id,
        current_user.id,
        ontology_id,
        session_id,
    )
    return ok(detail.readiness, request)


@router.post(
    "/{ontology_id}/exploration/sessions/{session_id}/documents",
    summary="生成需求文档（门禁未过时可 force）",
    response_model=ApiResponse[ExplorationDocumentItem],
)
async def create_exploration_document(
    ontology_id: UUID,
    session_id: UUID,
    payload: ExplorationDocumentCreateRequest,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    data = await exploration_scripts.generate_session_document(
        db,
        workspace_id,
        current_user.id,
        ontology_id,
        session_id,
        payload.title,
        payload.force,
    )
    return ok(data, request)


@router.get(
    "/{ontology_id}/exploration/sessions/{session_id}/documents",
    summary="需求文档版本列表",
    response_model=ApiResponse[list[ExplorationDocumentSummary]],
)
async def list_exploration_documents(
    ontology_id: UUID,
    session_id: UUID,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    data = await exploration_scripts.session_documents(
        db,
        workspace_id,
        current_user.id,
        ontology_id,
        session_id,
    )
    return ok(data, request)


@router.get(
    "/{ontology_id}/exploration/sessions/{session_id}/documents/{document_id}",
    summary="需求文档详情",
    response_model=ApiResponse[ExplorationDocumentItem],
)
async def get_exploration_document(
    ontology_id: UUID,
    session_id: UUID,
    document_id: UUID,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    data = await exploration_scripts.session_document(
        db,
        workspace_id,
        current_user.id,
        ontology_id,
        session_id,
        document_id,
    )
    return ok(data, request)


@router.post(
    "/{ontology_id}/exploration/sessions/{session_id}/drafts",
    summary="生成草稿留档（门禁全过 + 文档不过期）",
    response_model=ApiResponse[ExplorationDraftItem],
)
async def create_exploration_draft(
    ontology_id: UUID,
    session_id: UUID,
    payload: ExplorationDraftCreateRequest,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    models: Annotated[ModelResolver, Depends(get_model_resolver)],
    *, db: DatabaseSession,
):
    # 保留“未选择”和“明确切回默认”的区别，不能让 Schema 默认值覆盖会话档位。
    model_options = payload.model_dump(
        include={"model_provider_id", "thinking_effort"}, exclude_unset=True,
    )
    data = await exploration_scripts.generate_session_draft(
        db,
        workspace_id,
        current_user.id,
        ontology_id,
        session_id,
        payload.document_id,
        models=models,
        model_options=model_options or None,
        before_inference=db.commit,
    )
    return ok(data, request)


@router.get(
    "/{ontology_id}/exploration/sessions/{session_id}/drafts",
    summary="草稿留档版本列表",
    response_model=ApiResponse[list[ExplorationDraftSummary]],
)
async def list_exploration_drafts(
    ontology_id: UUID,
    session_id: UUID,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    data = await exploration_scripts.session_drafts(
        db,
        workspace_id,
        current_user.id,
        ontology_id,
        session_id,
    )
    return ok(data, request)


@router.get(
    "/{ontology_id}/exploration/sessions/{session_id}/drafts/{draft_id}",
    summary="草稿留档详情（逐条解释）",
    response_model=ApiResponse[ExplorationDraftItem],
)
async def get_exploration_draft(
    ontology_id: UUID,
    session_id: UUID,
    draft_id: UUID,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    data = await exploration_scripts.session_draft(
        db,
        workspace_id,
        current_user.id,
        ontology_id,
        session_id,
        draft_id,
    )
    return ok(data, request)


@router.post(
    "/{ontology_id}/exploration/sessions/{session_id}/drafts/{draft_id}/apply",
    summary="应用草稿到绑定的编辑中草稿版本",
    response_model=ApiResponse[ExplorationDraftItem],
)
async def apply_exploration_draft(
    ontology_id: UUID,
    session_id: UUID,
    draft_id: UUID,
    payload: ExplorationDraftApplyRequest,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    if not payload.confirm:
        from ontology.errors import ontology_error as _err
        raise _err("validation_failed", "confirm 必须为 true 才能应用草稿")
    data = await exploration_scripts.apply_session_draft(
        db,
        workspace_id,
        current_user.id,
        ontology_id,
        session_id,
        draft_id,
        payload.selected_ids or None,
    )
    return ok(data, request)


@router.post(
    "/{ontology_id}/exploration/sessions/{session_id}/contexts/{context_id}/activate",
    summary="切换会话的 active 上下文",
    response_model=ApiResponse[ExplorationSessionDetail],
)
async def activate_exploration_context(
    ontology_id: UUID,
    session_id: UUID,
    context_id: UUID,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    data = await exploration_scripts.activate_context(
        db,
        workspace_id,
        current_user.id,
        ontology_id,
        session_id,
        context_id,
    )
    return ok(data, request)


@router.post(
    "/{ontology_id}/exploration/sessions/{session_id}/questions/{question_id}/resolve",
    summary="回答并销账一条澄清问题",
    response_model=ApiResponse[QuestionItem],
)
async def resolve_exploration_question(
    ontology_id: UUID,
    session_id: UUID,
    question_id: UUID,
    payload: ResolveQuestionRequest,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    data = await exploration_scripts.resolve_question(
        db,
        workspace_id,
        current_user.id,
        ontology_id,
        session_id,
        question_id,
        payload.answer,
    )
    return ok(data, request)
