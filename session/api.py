import logging
from typing import Annotated, Any
from uuid import UUID

from fastapi import APIRouter, Depends, Request

from api.deps import (
    CurrentUser,
    CurrentWorkspaceId,
    DatabaseSession,
    get_agent_service,
    get_context_window_estimator,
    get_model_resolver,
)
from core.errors import AgentException
from core.responses import ApiResponse, ok
from core.sse import sse_response
from harness.app.agent_service import AgentService
from harness.app.ports import ModelResolver
from runtime.lead_context import ContextWindowEstimator
from runtime.turn_follow import follow_execution, subscribe_turn
from session import actions as session_actions
from session import service as session_scripts
from session.schemas import (
    ActiveTurnResponse,
    PendingInputResponse,
    SessionBatchDeleteRequest,
    SessionCompactResponse,
    SessionDeleteResult,
    SessionMessageResponse,
    SessionRenameRequest,
    SessionResponse,
    SessionSendMessageRequest,
    SessionShareRequest,
    SessionShareResponse,
    TurnCancelResponse,
    TurnSummaryResponse,
)

logger = logging.getLogger(__name__)

router = APIRouter()
AgentServiceDep = Annotated[AgentService, Depends(get_agent_service)]


@router.get("", summary="查询会话列表", response_model=ApiResponse[list[SessionResponse]])
async def list_sessions(
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    sessions = await session_scripts.list_sessions(db, current_user.id, workspace_id)
    return ok(sessions, request)


@router.post("/messages", summary="发送消息")
async def send_message(
    payload: SessionSendMessageRequest,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    agent_service: AgentServiceDep,
    *, db: DatabaseSession,
):
    # 链路起点日志：只记提问字符数，正文可能含敏感内容，严禁入日志。
    logger.info(
        "收到用户提问",
        extra={
            "session_id": payload.session_id,
            "agent_id": payload.agent_id,
            "workflow_id": payload.workflow_id,
            "prompt_chars": len(payload.content),
        },
    )
    if payload.agent_id is not None and payload.workflow_id is not None:
        raise AgentException.message("同一次请求不能同时指定Agent和Workflow", status_code=400)
    if payload.team_definition_id is not None and (
        payload.agent_id is not None or payload.workflow_id is not None
    ):
        raise AgentException.message("同一次请求不能同时指定Team和Agent或Workflow", status_code=400)
    # 已有会话的写权限与「不能切换 Agent / Workflow / Team」、新会话 Workflow 的前置校验是一个读取操作；
    # 分发判据是「请求体的 workflow_id 或会话已锁定的 workflow_id」：会话锁定后前端不再带 workflow_id，
    # 只看请求体会让第二轮静默退回普通 Agent 路径且不报错。
    effective_workflow_id = await session_scripts.check_message_target(
        db,
        session_scripts.MessageRequest(
            session_id=payload.session_id,
            user_id=current_user.id,
            workspace_id=workspace_id,
            agent_id=payload.agent_id,
            workflow_id=payload.workflow_id,
            team_definition_id=payload.team_definition_id,
        ),
    )

    # 只透传客户端显式提交的模型选项，未提交的项由 Service 沿用会话已保存的值；
    # 一个都没提交时不传 model_options。
    model_option_fields = {"model_provider_id", "thinking_effort"}
    submitted_option_fields = payload.model_fields_set & model_option_fields
    model_options: dict[str, Any] | None = None
    if submitted_option_fields:
        model_options = payload.model_dump(include=submitted_option_fields)

    application_context = None
    if payload.application_context is not None:
        if effective_workflow_id is not None:
            raise AgentException.message("工作流会话不能接收应用页面快照")
        application_context = payload.application_context.model_dump(mode="json")

    # 发言准入在返回 SSE 前完成；后台执行由本进程启动，与本次连接解耦，客户端断开只停止跟随，不取消执行。
    # Agent / Workflow 由 AgentService 分发;新建 Team 会话的定义校验与名单预建也在准入里。
    handle = await agent_service.chat(
        db,
        payload.session_id,
        payload.content,
        artifact_ids=payload.artifact_ids,
        agent_id=payload.agent_id,
        workflow_id=effective_workflow_id,
        team_definition_id=payload.team_definition_id,
        model_options=model_options,
        client_input_id=payload.client_input_id,
        application_context=application_context,
    )
    return sse_response(follow_execution(handle))


@router.post(
    "/{session_id}/compact",
    summary="手动压缩会话历史",
    response_model=ApiResponse[SessionCompactResponse],
)
async def compact_session(
    session_id: UUID,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    models: Annotated[ModelResolver, Depends(get_model_resolver)],
    estimate_context: Annotated[ContextWindowEstimator, Depends(get_context_window_estimator)],
    *,
    db: DatabaseSession,
) -> ApiResponse[SessionCompactResponse]:
    data = await session_actions.compact_session(
        db,
        session_id,
        current_user.id,
        workspace_id,
        models,
        estimate_context,
    )
    return ok(data, request)


@router.get(
    "/{session_id}/active-turn",
    summary="查询会话最新轮次及其执行状态",
    response_model=ApiResponse[ActiveTurnResponse | None],
)
async def get_active_turn(
    session_id: UUID,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    state = await session_scripts.read_active_turn(
        db, session_id, current_user.id, workspace_id
    )
    # 会话还没有任何轮次时返回 data=null。
    if state is None:
        return ok(None, request)

    data = ActiveTurnResponse(
        turn_id=state.turn_id,
        status=state.status,
        executing=state.executing,
        last_event_offset=state.last_event_offset,
    )
    return ok(data, request)


@router.get("/{session_id}/turns/{turn_id}/subscription", summary="订阅轮次事件流(快照续播)")
async def subscribe_turn_events(
    session_id: UUID,
    turn_id: UUID,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    # 鉴权是一个读取操作，读完事务即结束；SSE 期间请求不持有会话，跟随时的探测各是一次读。
    await session_scripts.check_turn_subscription(
        db,
        session_id,
        turn_id,
        current_user.id,
        workspace_id,
    )
    return sse_response(subscribe_turn(turn_id))


@router.post(
    "/{session_id}/turns/{turn_id}/cancel",
    summary="停止未终结的轮次（停止按钮）",
    response_model=ApiResponse[TurnCancelResponse],
)
async def cancel_turn_execution(
    session_id: UUID,
    turn_id: UUID,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    agent_service: AgentServiceDep,
    *, db: DatabaseSession,
):
    await session_scripts.check_write_access(db, session_id, current_user.id, workspace_id)
    termination = await agent_service.cancel_turn(db, session_id, turn_id)
    return ok(
        TurnCancelResponse(
            turn_id=termination.turn_id,
            status=termination.status,
            session_status=termination.session_status,
            successor_turn_id=termination.successor_turn_id,
        ),
        request,
    )


@router.post(
    "/batch-delete",
    summary="批量删除会话",
    response_model=ApiResponse[SessionDeleteResult],
)
async def batch_delete_sessions(
    payload: SessionBatchDeleteRequest,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    deleted = await session_scripts.delete_sessions(
        db, payload.ids, current_user.id, workspace_id
    )
    return ok(SessionDeleteResult(deleted=deleted), request)


@router.get(
    "/{session_id}/messages",
    summary="查询会话消息",
    response_model=ApiResponse[list[SessionMessageResponse]],
)
async def list_messages(
    session_id: UUID,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    messages = await session_scripts.list_session_messages(
        db, session_id, current_user.id, workspace_id
    )
    return ok(messages, request)


@router.get(
    "/{session_id}/turns",
    summary="查询会话的回合及结果未知的工具调用",
    response_model=ApiResponse[list[TurnSummaryResponse]],
)
async def list_session_turns(
    session_id: UUID,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    turns = await session_scripts.list_session_turns(
        db, session_id, current_user.id, workspace_id
    )
    return ok(turns, request)


@router.get(
    "/{session_id}/pending-inputs",
    summary="查询会话排队中（还没被认领）的发言",
    response_model=ApiResponse[list[PendingInputResponse]],
)
async def list_pending_inputs(
    session_id: UUID,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    inputs = await session_scripts.list_pending_inputs(
        db, session_id, current_user.id, workspace_id
    )
    return ok(inputs, request)


@router.post(
    "/{session_id}/archive", summary="归档会话", response_model=ApiResponse[SessionResponse]
)
async def archive_session(
    session_id: UUID,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    session = await session_scripts.archive_session(
        db, session_id, current_user.id, workspace_id
    )
    return ok(session, request)


@router.patch("/{session_id}", summary="重命名会话", response_model=ApiResponse[SessionResponse])
async def rename_session(
    session_id: UUID,
    payload: SessionRenameRequest,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    session = await session_scripts.update_session(
        db,
        session_id,
        current_user.id,
        workspace_id,
        payload.model_dump(exclude_unset=True),
    )
    return ok(session, request)


@router.delete("/{session_id}", summary="删除会话", response_model=ApiResponse[SessionDeleteResult])
async def delete_session(
    session_id: UUID,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    await session_scripts.delete_session(db, session_id, current_user.id, workspace_id)
    return ok(SessionDeleteResult(deleted=1), request)


@router.post(
    "/{session_id}/share",
    summary="覆盖会话共享范围",
    response_model=ApiResponse[SessionShareResponse],
)
async def share_session(
    session_id: UUID,
    payload: SessionShareRequest,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    shared = await session_scripts.share_session(
        db, session_id, current_user.id, workspace_id, payload
    )
    return ok(shared, request)
