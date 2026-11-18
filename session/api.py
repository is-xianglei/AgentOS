import logging
from typing import Annotated, Any
from uuid import UUID

from fastapi import APIRouter, Depends, Request
from sqlalchemy.ext.asyncio import AsyncSession

from api.deps import get_agent_service, get_current_active_user, get_current_workspace_id, get_db
from core.errors import AgentException
from core.responses import ApiResponse, ok
from core.sse import sse_response
from harness.app.agent_service import AgentService
from runtime.turn_follow import follow_execution, subscribe_turn
from session.schemas import (
    ActiveTurnResponse,
    SessionBatchDeleteRequest,
    SessionDeleteResult,
    SessionMessageResponse,
    SessionRenameRequest,
    SessionResponse,
    SessionSendMessageRequest,
    SessionShareRequest,
    SessionShareResponse,
    TurnCancelResponse,
)
from session.service import SessionService
from user.models import UserRecord
from workflow.service import WorkflowService

logger = logging.getLogger(__name__)

router = APIRouter()
DatabaseSession = Annotated[AsyncSession, Depends(get_db)]
CurrentUser = Annotated[UserRecord, Depends(get_current_active_user)]
CurrentWorkspaceId = Annotated[int, Depends(get_current_workspace_id)]
AgentServiceDep = Annotated[AgentService, Depends(get_agent_service)]


@router.get("", summary="查询会话列表", response_model=ApiResponse[list[SessionResponse]])
async def list_sessions(
    request: Request,
    db: DatabaseSession,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
):
    sessions = await db.run_sync(
        lambda sync_db: SessionService(sync_db).list_accessible(current_user.id, workspace_id)
    )
    return ok([SessionResponse.model_validate(item) for item in sessions], request)


@router.post("/messages", summary="发送消息")
async def send_message(
    payload: SessionSendMessageRequest,
    db: DatabaseSession,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    agent_service: AgentServiceDep,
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
        raise AgentException.message("同一次请求不能同时指定Agent和Workflow")
    if payload.team_definition_id is not None and (
        payload.agent_id is not None or payload.workflow_id is not None
    ):
        raise AgentException.message("同一次请求不能同时指定Team和Agent或Workflow", status_code=400)
    # 已有会话：只有创建者能继续发消息，且不能借本次请求切换已绑定的 Agent / Workflow / Team。
    session = None
    if payload.session_id:
        session = await db.run_sync(
            lambda sync_db: SessionService(sync_db).require_write_access(
                payload.session_id,
                current_user.id,
                workspace_id,
            )
        )
        if payload.agent_id is not None and payload.agent_id != session.agent_id:
            raise AgentException.message("已有会话不能切换Agent", status_code=409)
        # 与 Agent 的规则同构；会话已锁定 Agent 时再带 workflow_id 同样视为切换。
        if payload.workflow_id is not None and payload.workflow_id != session.workflow_id:
            raise AgentException.message("已有会话不能切换Workflow", status_code=409)
        # 只在请求带了 Team 时才读会话上的 Team：会话建立后不能再绑定或切换 Team。
        if (
            payload.team_definition_id is not None
            and payload.team_definition_id != session.team_definition_id
        ):
            raise AgentException.message("已有会话不能切换Team", status_code=409)
    elif payload.workflow_id is not None:
        # 新建会话时前置校验 Workflow 可运行：让 404/409 走普通 JSON 错误响应，而不是进入
        # 流式生产者后只留日志、返回一条空 SSE 流。Service 内的复检会再读一次，属有意重复。
        await db.run_sync(
            lambda sync_db: WorkflowService(sync_db).require_runnable(
                payload.workflow_id,
                workspace_id,
            )
        )

    # 分发判据是「请求体的 workflow_id 或会话已锁定的 workflow_id」：会话锁定后前端不再带
    # workflow_id，只看请求体会让第二轮静默退回普通 Agent 路径且不报错。
    effective_workflow_id = SessionService.resolve_effective_workflow_id(
        payload.workflow_id,
        session,
    )

    # 只透传客户端显式提交的模型选项，未提交的项由 Service 沿用会话已保存的值；
    # 一个都没提交时不传 model_options。
    model_option_fields = {"model_provider_id", "mode_slug", "thinking_effort"}
    submitted_option_fields = payload.model_fields_set & model_option_fields
    model_options: dict[str, Any] | None = None
    if submitted_option_fields:
        model_options = payload.model_dump(include=submitted_option_fields)

    # 准入(发言入队:建 queued 轮次或注入执行中的轮次,提交并提示调度器)在返回 SSE 前完成:配置错误走普通
    # JSON 错误响应;执行由调度器认领后在后台进行,与本次连接解耦,客户端断开只停止跟随,不取消执行。
    # Agent / Workflow 由 AgentService 分发;新建 Team 会话的定义校验与名单预建也在准入里。
    handle = await agent_service.chat(
        payload.session_id,
        payload.content,
        agent_id=payload.agent_id,
        workflow_id=effective_workflow_id,
        team_definition_id=payload.team_definition_id,
        model_options=model_options,
    )
    return sse_response(follow_execution(handle))


@router.get(
    "/{session_id}/active-turn",
    summary="查询会话最新轮次及其执行状态",
    response_model=ApiResponse[ActiveTurnResponse | None],
)
async def get_active_turn(
    session_id: int,
    request: Request,
    db: DatabaseSession,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
):
    await db.run_sync(
        lambda sync_db: SessionService(sync_db).require_read_access(
            session_id,
            current_user.id,
            workspace_id,
        )
    )
    state = await db.run_sync(lambda sync_db: SessionService(sync_db).get_active_turn(session_id))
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
    session_id: int,
    turn_id: UUID,
    db: DatabaseSession,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
):
    await db.run_sync(
        lambda sync_db: SessionService(sync_db).require_read_access(
            session_id,
            current_user.id,
            workspace_id,
        )
    )
    await db.run_sync(
        lambda sync_db: SessionService(sync_db).get_session_turn_execution(session_id, turn_id)
    )
    # 显式提交:鉴权只读事务到此结束,请求作用域的连接不随长时间 SSE 挂着事务。
    await db.commit()
    return sse_response(subscribe_turn(turn_id))


@router.post(
    "/{session_id}/turns/{turn_id}/cancel",
    summary="取消执行中的轮次",
    response_model=ApiResponse[TurnCancelResponse],
)
async def cancel_turn_execution(
    session_id: int,
    turn_id: UUID,
    request: Request,
    db: DatabaseSession,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    agent_service: AgentServiceDep,
):
    await db.run_sync(
        lambda sync_db: SessionService(sync_db).require_write_access(
            session_id,
            current_user.id,
            workspace_id,
        )
    )
    termination = await agent_service.cancel_turn(session_id, turn_id)
    return ok(
        TurnCancelResponse(
            turn_id=termination.turn_id,
            status=termination.status,
            session_status=termination.session_status,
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
    db: DatabaseSession,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
):
    deleted = await db.run_sync(
        lambda sync_db: SessionService(sync_db).delete_many(
            payload.ids,
            current_user.id,
            workspace_id,
        )
    )
    return ok(SessionDeleteResult(deleted=deleted), request)


@router.get(
    "/{session_id}/messages",
    summary="查询会话消息",
    response_model=ApiResponse[list[SessionMessageResponse]],
)
async def list_messages(
    session_id: int,
    request: Request,
    db: DatabaseSession,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
):
    await db.run_sync(
        lambda sync_db: SessionService(sync_db).require_read_access(
            session_id,
            current_user.id,
            workspace_id,
        )
    )
    rows = await db.run_sync(
        lambda sync_db: SessionService(sync_db).list_messages_in_flight(session_id)
    )
    return ok(
        [
            SessionMessageResponse.model_validate(message).model_copy(
                update={"in_flight": in_flight}
            )
            for message, in_flight in rows
        ],
        request,
    )


@router.post(
    "/{session_id}/archive", summary="归档会话", response_model=ApiResponse[SessionResponse]
)
async def archive_session(
    session_id: int,
    request: Request,
    db: DatabaseSession,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
):
    session = await db.run_sync(
        lambda sync_db: SessionService(sync_db).archive(session_id, current_user.id, workspace_id)
    )
    return ok(SessionResponse.model_validate(session), request)


@router.patch("/{session_id}", summary="重命名会话", response_model=ApiResponse[SessionResponse])
async def rename_session(
    session_id: int,
    payload: SessionRenameRequest,
    request: Request,
    db: DatabaseSession,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
):
    session = await db.run_sync(
        lambda sync_db: SessionService(sync_db).update_options(
            session_id,
            current_user.id,
            workspace_id,
            payload.model_dump(exclude_unset=True),
        )
    )
    return ok(SessionResponse.model_validate(session), request)


@router.delete("/{session_id}", summary="删除会话", response_model=ApiResponse[SessionDeleteResult])
async def delete_session(
    session_id: int,
    request: Request,
    db: DatabaseSession,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
):
    await db.run_sync(
        lambda sync_db: SessionService(sync_db).delete(session_id, current_user.id, workspace_id)
    )
    return ok(SessionDeleteResult(deleted=1), request)


@router.post(
    "/{session_id}/share",
    summary="覆盖会话共享范围",
    response_model=ApiResponse[SessionShareResponse],
)
async def share_session(
    session_id: int,
    payload: SessionShareRequest,
    request: Request,
    db: DatabaseSession,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
):
    session = await db.run_sync(
        lambda sync_db: SessionService(sync_db).share(
            session_id,
            current_user.id,
            workspace_id,
            visibility=payload.visibility,
            user_ids=payload.share_with.users,
            department_ids=payload.share_with.departments,
            group_ids=payload.share_with.groups,
        )
    )
    return ok(
        SessionShareResponse(
            session_id=session.id,
            visibility=session.visibility,
            users=session.shared_with,
            departments=session.shared_with_departments,
            groups=session.shared_with_groups,
        ),
        request,
    )
