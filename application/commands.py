"""主 Agent 的页面命令。按发言串行投递，通过 Redis Stream 跨节点等待回执。"""

from __future__ import annotations

import logging
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any, cast
from uuid import UUID, uuid4

from fastapi import APIRouter, Request
from jsonschema import Draft202012Validator
from pydantic import BaseModel, ConfigDict, Field
from redis.exceptions import RedisError, WatchError
from redis.typing import EncodableT, FieldT

from api.deps import CurrentUser, CurrentWorkspaceId, DatabaseSession
from core.errors import AgentException
from core.event_bus import RunBus
from core.events import RuntimeEvent
from core.redis_client import RedisClients, StreamEntries, build_redis_clients, stream_groups
from core.responses import ApiResponse, ok
from core.storage_names import APPLICATION_UI_COMMAND, APPLICATION_UI_STATE, redis_prefix
from session.service import ApplicationInputView, SessionService

if TYPE_CHECKING:
    from application.runtime_service import RuntimeAccess

router = APIRouter()
logger = logging.getLogger(__name__)
COMMAND_TIMEOUT_MS = 15_000
COMMAND_TTL = 300
_clients: RedisClients | None = None


class CommandResult(BaseModel):
    model_config = ConfigDict(extra="forbid")

    page_instance_id: UUID
    state_version: int = Field(ge=0, le=2**53 - 1, strict=True)
    handled: bool = Field(strict=True)
    error: str | None = Field(default=None, max_length=512)


def _clients_for_commands() -> RedisClients:
    global _clients
    if _clients is None:
        _clients = build_redis_clients(block_ms=COMMAND_TIMEOUT_MS)
    return _clients


async def close_application_commands() -> None:
    global _clients
    if _clients is not None:
        clients = _clients
        _clients = None
        await clients.aclose()


def _command_key(session_id: UUID, command_id: UUID) -> str:
    suffix = APPLICATION_UI_COMMAND.pattern.format(session_id=session_id, command_id=command_id)
    return f"{redis_prefix()}:{suffix}"


def _state_key(session_id: UUID, input_id: UUID) -> str:
    suffix = APPLICATION_UI_STATE.pattern.format(session_id=session_id, input_id=input_id)
    return f"{redis_prefix()}:{suffix}"


async def send_ui_command(
    bus: RunBus,
    access: RuntimeAccess,
    source: ApplicationInputView,
    command: str,
    payload: dict[str, Any],
) -> CommandResult:
    """先登记，再发事件。XREAD 从固定位置开始，页面极快返回时也不会漏读。"""
    page = source.page
    if page is None:
        raise AgentException.message("发言没有关联页面，无法发送页面命令")
    schema = next((c for c in access.capabilities.ui_commands if c.name == command), None)
    if schema is None:
        raise AgentException.message("当前应用未声明该页面命令", status_code=403)
    if not Draft202012Validator(schema.input_schema).is_valid(payload):
        raise AgentException.message("页面命令参数与应用声明的输入结构不符", status_code=422)
    command_id = uuid4()
    session_id = access.session_id
    key = _command_key(session_id, command_id)
    state_key = _state_key(session_id, source.input_id)
    clients = _clients_for_commands()
    try:
        async with clients.command.pipeline() as pipe:
            await pipe.watch(state_key)
            state = await pipe.hgetall(state_key)
            now = datetime.now(UTC)
            if float(state.get("pending_until", 0)) > now.timestamp():
                raise AgentException.message("请等待上一条页面命令返回", status_code=409)
            expires_at = now + timedelta(milliseconds=COMMAND_TIMEOUT_MS)
            expected = int(state.get("state_version", page.state_version))
            ticket: dict[FieldT, EncodableT] = {
                "workspace_id": str(access.workspace_id),
                "user_id": str(access.user_id),
                "application_id": str(access.application_id),
                "application_version_id": str(access.application_version_id),
                "page_instance_id": str(page.page_instance_id),
                "input_id": str(source.input_id),
                "expected": expected,
                "expires_at": expires_at.timestamp(),
            }
            pipe.multi()
            pipe.hset(state_key, "pending_until", expires_at.timestamp())
            pipe.expire(state_key, COMMAND_TTL)
            pipe.xadd(key, ticket, id="1-0")
            pipe.expire(key, COMMAND_TTL)
            await pipe.execute()
        data = {
            "session_id": session_id,
            "application_id": access.application_id,
            "application_version_id": access.application_version_id,
            "build_id": page.build_id,
            "source_input_id": source.source_input_id,
            "page_instance_id": page.page_instance_id,
            "command_id": command_id,
            "expected_state_version": expected,
            "command": command,
            "payload": payload,
            "expires_at": expires_at,
        }
        await bus.emit(RuntimeEvent(type="application_ui_command", data=data))
        await bus.flush()
        remaining = int((expires_at - datetime.now(UTC)).total_seconds() * 1000)
        rows = await clients.blocking.xread({key: "1-0"}, count=1, block=max(1, remaining))
    except WatchError as exc:
        raise AgentException.message("页面命令正在执行，请等待回执", status_code=409) from exc
    except RedisError as exc:
        logger.exception("投递应用页面命令失败，命令 ID=%s", command_id)
        raise AgentException.message("页面命令服务暂不可用", status_code=503) from exc
    if not rows:
        raise AgentException.message(
            "页面命令等待回执超时，请确认页面仍打开并核实执行结果",
            error_code="application_command_timeout",
            status_code=504,
        )
    _, entries = stream_groups(rows)[0]
    return CommandResult.model_validate_json(entries[0][1]["result"])


async def _record_result(
    session_id: UUID,
    command_id: UUID,
    identity: dict[str, str],
    payload: CommandResult,
) -> CommandResult:
    """同一键的首次合法回执推进状态版本，重试返回首份结果。"""
    key = _command_key(session_id, command_id)
    clients = _clients_for_commands()
    async with clients.command.pipeline() as pipe:
        while True:
            try:
                await pipe.watch(key)
                rows = cast(StreamEntries, await pipe.xrange(key, count=2))
                if not rows:
                    raise AgentException.message("页面命令不存在或已过期", status_code=404)
                ticket = rows[0][1]
                if any(ticket[k] != value for k, value in identity.items()):
                    raise AgentException.message("命令与当前页面或用户不匹配", status_code=403)
                if len(rows) == 2:
                    return CommandResult.model_validate_json(rows[1][1]["result"])
                state_key = _state_key(session_id, UUID(ticket["input_id"]))
                await pipe.watch(state_key)
                if float(ticket["expires_at"]) <= datetime.now(UTC).timestamp():
                    raise AgentException.message("页面命令已过期", status_code=409)
                if payload.handled and payload.state_version < int(ticket["expected"]):
                    raise AgentException.message("页面回执状态序号已过期", status_code=409)
                pipe.multi()
                pipe.xadd(key, {"result": payload.model_dump_json()}, id="2-0")
                pipe.hdel(state_key, "pending_until")
                if payload.handled:
                    pipe.hset(state_key, "state_version", payload.state_version)
                    pipe.expire(state_key, COMMAND_TTL)
                await pipe.execute()
                return payload
            except WatchError:
                # 另一个节点刚刚写入回执，重读并复用其结果。
                continue


@router.post(
    "/{application_id}/runtime/{session_id}/commands/{command_id}/result",
    summary="提交主 Agent 页面命令回执",
    response_model=ApiResponse[CommandResult],
)
async def submit_command_result(
    request: Request,
    workspace_id: CurrentWorkspaceId,
    current_user: CurrentUser,
    db: DatabaseSession,
    application_id: UUID,
    session_id: UUID,
    command_id: UUID,
    payload: CommandResult,
) -> dict[str, object]:
    context = await SessionService(db).require_active_context(
        session_id, current_user.id, workspace_id
    )
    if context.kind not in {"application_runtime", "application_development"}:
        raise AgentException.message("该会话没有应用页面", status_code=409)
    identity = {
        "workspace_id": str(workspace_id),
        "user_id": str(current_user.id),
        "application_id": str(application_id),
        "application_version_id": str(context.target_id),
        "page_instance_id": str(payload.page_instance_id),
    }
    try:
        result = await _record_result(session_id, command_id, identity, payload)
    except RedisError as exc:
        logger.exception("记录应用页面命令回执失败，命令 ID=%s", command_id)
        raise AgentException.message("页面命令服务暂不可用", status_code=503) from exc
    return ok(result, request)
