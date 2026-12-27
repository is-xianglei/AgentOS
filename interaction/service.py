"""人工交互域的数据层；模块末尾是 HTTP 接口经 AsyncSession 的 read 执行的读取操作。"""

import json
from typing import Any, cast
from uuid import UUID

from pydantic import ValidationError
from sqlalchemy.ext.asyncio import AsyncSession

from core.errors import AgentException
from interaction.models import (
    InteractionRequestRecord,
    RuntimeSuspensionRecord,
)
from interaction.repository import InteractionRepository
from interaction.schemas import (
    RESPONSE_PAYLOAD_MODELS,
    AskUserQuestionRequestPayload,
    InteractionKind,
    InteractionRequestCreate,
    PendingInteractionResponse,
)
from session.access_service import SessionAccessService

# 决定到达时请求已被收掉（停止按钮、交互取消或回合终结先提交）：各状态给用户的 409 文案。
_CLOSED_REQUEST_MESSAGES = {
    "cancelled": "人工交互已经取消，不能再提交决定",
    "expired": "人工交互已经失效，不能再提交决定",
}


class InteractionService:
    def __init__(self, db: AsyncSession):
        self.db = db
        self.repo = InteractionRepository(db)

    async def create_suspension_with_requests(
        self,
        session_id: UUID,
        turn_id: UUID,
        continuation_payload: dict[str, Any],
        resolution_policy: dict[str, Any],
        requests: list[InteractionRequestCreate],
    ) -> tuple[RuntimeSuspensionRecord, list[InteractionRequestRecord]]:
        """兼容复数接口；顺序运行暂停点当前只允许一个请求。"""
        if len(requests) != 1:
            raise AgentException.message("顺序运行暂停点每次必须且只能创建一个交互请求")

        suspension, request = await self.create_suspension_with_request(
            session_id,
            turn_id,
            continuation_payload,
            resolution_policy,
            requests[0],
        )
        return suspension, [request]

    async def create_suspension_with_request(
        self,
        session_id: UUID,
        turn_id: UUID,
        continuation_payload: dict[str, Any],
        resolution_policy: dict[str, Any],
        request: InteractionRequestCreate,
    ) -> tuple[RuntimeSuspensionRecord, InteractionRequestRecord]:
        """原子创建暂停点及单个交互请求，提交由调用方事务边界负责。"""
        session = await SessionAccessService(self.db).get_required(session_id)
        turn = await SessionAccessService(self.db).get_turn_required(turn_id)
        if turn.session_id != session.id:
            raise AgentException.message("交互轮次不属于指定会话")

        existing = await self.repo.get_active_suspension_for_update(session_id)
        if existing is not None:
            raise AgentException.message(
                "会话已有未完成的人工交互",
                {"suspension_id": str(existing.id), "status": existing.status},
            )

        suspension = await self.repo.create_suspension(
            session_id,
            turn_id,
            dict(continuation_payload),
            dict(resolution_policy),
        )
        request_record = await self.repo.create_request(
            suspension,
            kind=request.kind,
            request_payload=dict(request.request_payload),
            tool_call_id=request.tool_call_id,
            tool_use_id=request.tool_use_id,
            schema_version=request.schema_version,
            sequence=1,
        )
        return suspension, request_record

    async def get_pending(
        self, session_id: UUID
    ) -> tuple[RuntimeSuspensionRecord, list[InteractionRequestRecord]] | None:
        """查询会话当前可响应的暂停点和待处理请求。"""
        await SessionAccessService(self.db).get_required(session_id)
        suspension = await self.repo.get_pending_by_session(session_id)
        if suspension is None:
            return None
        # pending 时只返回还没回答的请求；resuming 时返回全部请求，便于客户端展示已提交的回答。
        if suspension.status == "pending":
            requests = [request for request in suspension.requests if request.status == "pending"]
        else:
            requests = list(suspension.requests)
        return suspension, requests

    async def get_pending_response(self, session_id: UUID) -> PendingInteractionResponse | None:
        """get_pending 的响应 Schema 版本，没有进行中的暂停点时返回 None。"""
        pending = await self.get_pending(session_id)
        if pending is None:
            return None
        suspension, requests = pending
        data = {"suspension": suspension, "requests": requests}
        return PendingInteractionResponse.model_validate(data)

    async def get_request_required(
        self,
        request_id: UUID,
        *,
        session_id: UUID | None = None,
    ) -> InteractionRequestRecord:
        """查询交互请求；指定 session_id 时，不属于该会话的请求按不存在处理。"""
        request = await self.repo.get_request(request_id)
        if request is None or (session_id is not None and request.session_id != session_id):
            raise AgentException.message("人工交互请求不存在")
        return request

    async def get_suspension_required(
        self,
        suspension_id: UUID,
        *,
        session_id: UUID | None = None,
    ) -> RuntimeSuspensionRecord:
        """查询暂停点；指定 session_id 时，不属于该会话的暂停点按不存在处理。"""
        suspension = await self.repo.get_suspension(suspension_id)
        if suspension is None or (
            session_id is not None and suspension.session_id != session_id
        ):
            raise AgentException.message("运行暂停点不存在")
        return suspension

    async def lock_suspension_required(
        self,
        suspension_id: UUID,
        *,
        session_id: UUID | None = None,
    ) -> RuntimeSuspensionRecord:
        """锁定并刷新暂停点，保证同一 continuation 只有一个恢复者应用。"""
        suspension = await self.repo.get_suspension_for_update(suspension_id)
        if suspension is None or (
            session_id is not None and suspension.session_id != session_id
        ):
            raise AgentException.message("运行暂停点不存在")
        return suspension

    async def continue_suspension_with_request(
        self,
        suspension_id: UUID,
        continuation_payload: dict[str, Any],
        request: InteractionRequestCreate,
    ) -> tuple[RuntimeSuspensionRecord, InteractionRequestRecord]:
        """在同一 continuation 中追加下一项顺序交互，暂停点从 resuming 回到 pending。"""
        suspension = await self.repo.get_suspension_for_update(suspension_id)
        if suspension is None:
            raise AgentException.message("运行暂停点不存在")
        if suspension.status != "resuming":
            raise AgentException.message(
                "只有恢复中的暂停点可以追加交互请求",
                {"status": suspension.status},
            )
        if await self.repo.count_pending_requests(suspension.id) != 0:
            raise AgentException.message("运行暂停点仍有未处理的交互请求")

        # 序号按已有请求数递增；暂停点行锁保证不会并发分配出相同序号。
        existing_requests = await self.repo.list_requests(
            suspension.id,
            for_update=True,
        )
        next_sequence = len(existing_requests) + 1
        await self.repo.update_continuation(suspension, dict(continuation_payload))
        record = await self.repo.create_request(
            suspension,
            kind=request.kind,
            request_payload=dict(request.request_payload),
            tool_call_id=request.tool_call_id,
            tool_use_id=request.tool_use_id,
            schema_version=request.schema_version,
            sequence=next_sequence,
        )
        await self.repo.update_suspension_status(suspension, "pending")
        return suspension, record

    async def decide(
        self,
        request: InteractionRequestRecord,
        suspension: RuntimeSuspensionRecord,
        response_payload: dict[str, Any],
        responded_by: UUID | None,
    ) -> bool:
        """记录用户的决定，首个有效决定生效。

        response_payload 须已经 normalize_response 规范化；调用方已按「轮次行 → 暂停点行」加锁。
        返回 True 表示本次决定生效（暂停点下的请求都已回答时进入 resuming）；同一请求已用相同响应决定过时返回
        False（幂等重放，什么都不改）；用不同响应决定过时 409；请求已取消或失效时 409（什么都不改）。
        """
        if await self.repo.resolve_pending_request(request.id, response_payload, responded_by):
            if suspension.status != "pending":
                raise AgentException.message(
                    "人工交互请求已处理或已失效", {"suspension_status": suspension.status}
                )
            if await self.repo.count_pending_requests(suspension.id) == 0:
                await self.repo.update_suspension_status(suspension, "resuming")
            return True
        current = await self.repo.refresh_request(request.id)
        if current is None:
            raise AgentException.message("人工交互请求已处理或已失效", {"request_status": None})
        if current.status in _CLOSED_REQUEST_MESSAGES:
            # 取消或失效先提交（停止按钮、交互取消、回合终结），决定后到：客户端看到的状态已过时，409，什么都不改。
            raise AgentException.message(
                _CLOSED_REQUEST_MESSAGES[current.status],
                {"request_status": current.status},
                status_code=409,
            )
        # 幂等重放：用相同响应重复提交直接返回现状，客户端可安全重试；响应不同则 409。
        if current.response_payload != response_payload:
            raise AgentException.message("人工交互请求已使用不同响应处理", status_code=409)
        return False

    async def update_continuation(
        self, suspension: RuntimeSuspensionRecord, continuation_payload: dict[str, Any]
    ) -> RuntimeSuspensionRecord:
        """改写暂停点冻结的续跑状态（批准时改了参数，执行体按审批后的入参执行）。调用方已锁住暂停点行。"""
        return await self.repo.update_continuation(suspension, dict(continuation_payload))

    async def resuming_suspension(self, turn_id: UUID) -> RuntimeSuspensionRecord | None:
        """轮次已决定、待接着执行本批工具的暂停点（resuming）；没有时返回 None。"""
        return await self.repo.get_turn_suspension(turn_id, ("resuming",))

    async def waiting_suspension(self, turn_id: UUID) -> RuntimeSuspensionRecord:
        """等人的轮次正在等的暂停点（pending）。挂起操作在同一事务里写暂停点与轮次状态，等人的轮次一定有它，
        查不到即数据不一致。"""
        suspension = await self.repo.get_turn_suspension(turn_id, ("pending",))
        if suspension is None:
            raise AgentException.message(
                "等待人工交互的轮次缺少运行暂停点", {"turn_id": str(turn_id)}
            )
        return suspension

    async def end_turn_suspensions(self, turn_id: UUID) -> None:
        """轮次走到终态时，它还没完结的暂停点（等人或已决定还没执行完）改为 failed，未回答的请求失效：
        续跑状态再也不会被执行，会话之后的挂起不被它挡住。"""
        await self.repo.end_open_suspensions(turn_id, "failed")

    async def cancel_suspension(
        self,
        suspension_id: UUID,
        responded_by: UUID | None = None,
        *,
        session_id: UUID | None = None,
    ) -> tuple[RuntimeSuspensionRecord, list[InteractionRequestRecord]]:
        """取消暂停点，并把其中尚未回答的请求一并取消。"""
        suspension = await self.repo.get_suspension_for_update(suspension_id)
        if suspension is None:
            raise AgentException.message("运行暂停点不存在")
        if session_id is not None and suspension.session_id != session_id:
            raise AgentException.message("运行暂停点不属于指定会话")
        if suspension.status not in {"pending", "resuming"}:
            raise AgentException.message("运行暂停点已进入终态")

        requests = await self.repo.list_requests(
            suspension.id,
            for_update=True,
        )
        for request in requests:
            if request.status == "pending":
                await self.repo.cancel_request(request, responded_by)
        suspension = await self.repo.update_suspension_status(
            suspension,
            "cancelled",
            terminal=True,
        )
        return suspension, requests

    async def mark_suspension_resolved(
        self, suspension_id: UUID
    ) -> RuntimeSuspensionRecord:
        """运行时成功恢复并持久化 continuation 后，将暂停点置为 resolved。"""
        suspension = await self.repo.get_suspension_for_update(suspension_id)
        if suspension is None:
            raise AgentException.message("运行暂停点不存在")
        if suspension.status != "resuming":
            raise AgentException.message(
                "只有恢复中的暂停点可以标记为已解决",
                {"status": suspension.status},
            )
        return await self.repo.update_suspension_status(
            suspension,
            "resolved",
            terminal=True,
        )

    def normalize_response(
        self,
        request: InteractionRequestRecord,
        response_payload: dict[str, Any],
    ) -> dict[str, Any]:
        """按请求类型校验响应并返回规范化后的 JSON，用于落库和幂等比对。"""
        model_type = RESPONSE_PAYLOAD_MODELS.get(cast(InteractionKind, request.kind))
        if model_type is None:
            raise AgentException.message("不支持的人工交互类型")
        try:
            response = model_type.model_validate(response_payload)
        except ValidationError as exc:
            # exc.errors() 可能含不可 JSON 序列化的对象，先转成字符串再放进错误详情。
            errors = json.loads(json.dumps(exc.errors(), default=str))
            raise AgentException.message("人工交互响应格式无效", {"errors": errors}) from exc

        normalized = response.model_dump(mode="json", by_alias=True)
        if request.kind != "user_question":
            return normalized

        # 用户提问还要核对答案与当初提出的问题一一对应。
        try:
            question_request = AskUserQuestionRequestPayload.model_validate(
                request.request_payload
            )
        except ValidationError as exc:
            errors = json.loads(json.dumps(exc.errors(), default=str))
            raise AgentException.message(
                "已保存的问题请求格式无效",
                {"errors": errors},
            ) from exc
        expected = {question.question for question in question_request.questions}
        actual = set(normalized["answers"])
        decision = normalized["decision"]
        # submit 必须答全；其他决策可以只答一部分，但不能出现本次之外的问题。
        if decision == "submit" and actual != expected:
            raise AgentException.message(
                "用户答案必须完整对应本次全部问题",
                {
                    "missing": sorted(expected - actual),
                    "unexpected": sorted(actual - expected),
                },
            )
        if decision != "submit" and not actual.issubset(expected):
            raise AgentException.message(
                "用户答案包含不属于本次交互的问题",
                {"unexpected": sorted(actual - expected)},
            )
        return normalized


# ---------- 数据库操作：HTTP 接口经 AsyncSession 直接执行，交回值对象 ----------


async def check_session_access(
    db: AsyncSession,
    session_id: UUID,
    user_id: UUID,
    workspace_id: UUID,
    *,
    write: bool = False,
) -> None:
    """校验当前用户对会话的读或写权限，无权限时 403；人工交互接口的文案与会话接口不同，在这里单写。"""
    sessions = SessionAccessService(db)
    session = await sessions.get_required(session_id)
    if write:
        allowed = await sessions.check_write_access(session, user_id, workspace_id)
        message = "无权限修改该会话"
    else:
        allowed = await sessions.check_access(session, user_id, workspace_id)
        message = "无权限访问该会话"
    if not allowed:
        raise AgentException.message(message, status_code=403)


async def read_pending_interaction(
    db: AsyncSession,
    session_id: UUID,
    user_id: UUID,
    workspace_id: UUID,
) -> PendingInteractionResponse | None:
    """可读会话里进行中的暂停点与请求；没有时为 None。"""
    await check_session_access(db, session_id, user_id, workspace_id)
    return await InteractionService(db).get_pending_response(session_id)
