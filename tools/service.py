"""工具目录与工具调用记录的数据层：同步，只 add / flush，随调用方事务生效。

工具的执行编排（能力检查、Hook、调用工具）在 tools/actions.py，经本模块的 ToolService 落库。
"""

import json
import math
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, Literal
from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession

from core.errors import AgentException
from harness.app.tool_set import ToolSet, platform_tools
from harness.domain.messages import ToolResult
from harness.domain.tool import ReplayPolicy, ToolCaller, ToolCallKey, ToolOutput, ToolProfile
from tools.models import ToolCallRecord, ToolRecord
from tools.repository import ToolCatalogRepository, ToolRepository
from tools.schemas import ToolDetailResponse, ToolListResponse, ToolResponse


@dataclass(frozen=True)
class ToolCatalogPage:
    items: tuple[ToolRecord, ...]
    total: int
    limit: int
    offset: int


# 按 tool_key 解析时工具不可用的原因：not_found 目录里没有或代码里已没有实现，
# disabled 已停用，not_bindable 当前档位不允许绑定。
ToolUnavailableReason = Literal["not_found", "disabled", "not_bindable"]


@dataclass(frozen=True)
class ToolKeyResolution:
    """tool_key 的解析结果，两个字典的键都是 tool_key。"""

    # 可以绑定的工具：tool_key -> 工具 ID
    tool_ids: dict[str, UUID]
    # 不可用的工具：tool_key -> 原因
    unavailable: dict[str, ToolUnavailableReason]


class ToolCatalogService:
    """提供内置工具目录同步、查询与绑定校验。"""

    def __init__(self, db: AsyncSession):
        self.db = db
        self.repo = ToolCatalogRepository(db)

    async def sync_builtins(self, tool_set: ToolSet | None = None) -> None:
        active_tool_set = tool_set or platform_tools()
        for tool in active_tool_set.tools:
            await self.repo.sync_builtin(
                tool_key=tool.name,
                name=tool.name,
                description=tool.description,
                runtime_name=tool.name,
                input_schema=tool.parameters,
            )
        removed = await self.repo.mark_missing_deleted(set(active_tool_set.names))
        if removed:
            # Agent 域也依赖工具目录。下架时在同一事务解绑，避免旧绑定阻断 Agent 加载。
            from agent.service import AgentDefinitionService
            from permission.service import PermissionService

            await AgentDefinitionService(self.db).remove_tool_bindings(tuple(removed))
            await PermissionService(self.db).remove_tool_rules(tuple(removed.values()))
        await self.db.flush()

    async def list_tools(
        self,
        *,
        keyword: str | None,
        is_enabled: bool | None,
        limit: int,
        offset: int,
    ) -> ToolCatalogPage:
        records, total = await self.repo.list_page(
            keyword=keyword,
            is_enabled=is_enabled,
            limit=limit,
            offset=offset,
        )
        return ToolCatalogPage(tuple(records), total, limit, offset)

    async def get_required(self, tool_id: UUID) -> ToolRecord:
        record = await self.repo.get_by_id(tool_id)
        if record is None:
            raise AgentException.message("工具不存在", status_code=404)
        return record

    async def require_bindable_tool_ids(
        self,
        tool_ids: list[UUID],
        *,
        profile: ToolProfile | None = None,
    ) -> list[UUID]:
        """校验工具存在、可运行，并按执行档位过滤可绑定工具。

        profile 为空时保留旧行为，供系统内部目录同步与兼容调用使用；用户 Agent
        创建和更新必须显式传入 ``user_agent``，避免把控制平面工具绑定到普通 Agent。
        """
        normalized = list(dict.fromkeys(tool_ids))
        records = await self.repo.list_by_ids(normalized)
        records_by_id = {record.id: record for record in records}
        missing = [tool_id for tool_id in normalized if tool_id not in records_by_id]
        if missing:
            raise AgentException.message(
                "绑定的工具不存在",
                {"tool_ids": missing},
                status_code=404,
            )
        unavailable = [record.id for record in records if not record.is_enabled]
        if unavailable:
            raise AgentException.message(
                "绑定的工具已停用",
                {"tool_ids": unavailable},
                status_code=409,
            )
        tool_set = platform_tools()
        missing_runtime = [
            record.id for record in records if record.runtime_name not in tool_set.names
        ]
        if missing_runtime:
            raise AgentException.message(
                "绑定的工具实现不存在",
                {"tool_ids": missing_runtime},
                status_code=409,
            )
        # 未指定 profile 时不做档位过滤。
        if profile is None:
            return normalized

        forbidden = [
            record
            for record in records
            if not tool_set.policy_for(record.runtime_name).can_bind(profile)
        ]
        if forbidden:
            raise AgentException.message(
                "当前Agent类型不允许绑定这些工具",
                {
                    "profile": profile,
                    "tool_ids": [record.id for record in forbidden],
                    "tool_names": [record.runtime_name for record in forbidden],
                },
                status_code=403,
            )
        return normalized

    async def get_runtime_names(
        self,
        tool_ids: list[UUID],
        *,
        profile: ToolProfile | None = None,
    ) -> tuple[str, ...]:
        normalized = await self.require_bindable_tool_ids(tool_ids, profile=profile)
        records = await self.repo.list_by_ids(normalized)
        names_by_id = {record.id: record.runtime_name for record in records}
        return tuple(names_by_id[tool_id] for tool_id in normalized)

    async def get_enabled_runtime_names_by_ids(self, tool_ids: list[UUID]) -> dict[UUID, str]:
        """按工具 ID 取运行时名称,只含仍启用的工具;不做绑定校验也不抛错,仅供只读展示。"""
        records = await self.repo.list_by_ids(list(dict.fromkeys(tool_ids)))
        names_by_id: dict[UUID, str] = {}
        for record in records:
            if record.is_enabled:
                names_by_id[record.id] = record.runtime_name
        return names_by_id

    async def resolve_tool_keys(
        self,
        tool_keys: list[str],
        *,
        profile: ToolProfile,
    ) -> ToolKeyResolution:
        """把 tool_key 解析为可绑定的工具 ID；不可用的不抛错，而是连同原因一起返回。

        判定口径与 require_bindable_tool_ids 一致，并按同样的先后顺序检查：
        目录里没有（含已软删除）、已停用、代码注册表里没有实现、档位不允许绑定。
        “没有实现”对使用方来说和“目录里没有”一样，都归为 not_found。
        """
        normalized = list(dict.fromkeys(tool_keys))
        records = await self.repo.list_by_tool_keys(normalized)
        records_by_key = {record.tool_key: record for record in records}
        tool_set = platform_tools()

        tool_ids: dict[str, UUID] = {}
        unavailable: dict[str, ToolUnavailableReason] = {}
        for tool_key in normalized:
            record = records_by_key.get(tool_key)
            if record is None:
                unavailable[tool_key] = "not_found"
            elif not record.is_enabled:
                unavailable[tool_key] = "disabled"
            elif record.runtime_name not in tool_set.names:
                unavailable[tool_key] = "not_found"
            elif not tool_set.policy_for(record.runtime_name).can_bind(profile):
                unavailable[tool_key] = "not_bindable"
            else:
                tool_ids[tool_key] = record.id
        return ToolKeyResolution(tool_ids=tool_ids, unavailable=unavailable)

    async def get_tool_keys_by_ids(self, tool_ids: list[UUID]) -> dict[UUID, str]:
        """按工具 ID 取 tool_key，已停用的也返回；目录里已删除的工具不出现在结果中。"""
        records = await self.repo.list_by_ids(list(dict.fromkeys(tool_ids)))
        tool_keys: dict[UUID, str] = {}
        for record in records:
            tool_keys[record.id] = record.tool_key
        return tool_keys

    async def require_runtime_names(self, runtime_names: list[str]) -> tuple[str, ...]:
        normalized = list(dict.fromkeys(runtime_names))
        records = await self.repo.list_by_runtime_names(normalized)
        records_by_name = {record.runtime_name: record for record in records}
        registry_names = platform_tools().names
        # 目录中不存在、已停用、或代码里没有实现，任一情况都视为不可用。
        unavailable: list[str] = []
        for name in normalized:
            record = records_by_name.get(name)
            if record is None or not record.is_enabled or name not in registry_names:
                unavailable.append(name)
        if unavailable:
            raise AgentException.message(
                "Agent绑定的Skill基础工具不可用",
                {"runtime_names": unavailable},
                status_code=409,
            )
        return tuple(normalized)


@dataclass(frozen=True)
class LedgerCall:
    """一次工具调用在账本里的身份。

    key 是幂等键（根运行、发起方、tool_use id），None 表示调用方没有根运行、记录不带账本键（只在测试里出现）；
    replay 是记意图时的重放策略快照；source、agent_id、message_id 是归属（工具来源、发起的 Agent、
    发起它的 assistant 消息，队友与子代理没有会话消息为 None）。
    """

    session_id: UUID
    tool_name: str
    key: ToolCallKey | None
    replay: ReplayPolicy
    source: str | None = None
    agent_id: UUID | None = None
    message_id: UUID | None = None


@dataclass(frozen=True)
class LedgerTicket:
    """意图已记：调用记录 ID 与本次执行次数，结果写据此 CAS（§7.3）。"""

    record_id: UUID
    attempt: int


@dataclass(frozen=True)
class LedgerEntry:
    """账本里已有的一条记录：续跑、恢复时按它决定执行、补结果还是转需要人工处理。"""

    record_id: UUID
    tool_use_id: str
    status: str
    attempt: int
    replay: str | None
    output: str | None
    is_error: bool

    def to_output(self) -> ToolOutput:
        """记录里的结果（迟到结果补配对用）。"""
        return ToolOutput(text=self.output or "", is_error=self.is_error)


def _fits_jsonb(value: Any) -> bool:
    """Python 能解出非有限数、空字符和孤立代理码位，PostgreSQL JSONB 无法存储它们。"""
    if isinstance(value, str):
        return re.search(r"[\x00\ud800-\udfff]", value) is None
    if isinstance(value, float):
        return math.isfinite(value)
    if isinstance(value, list):
        return all(_fits_jsonb(item) for item in value)
    if isinstance(value, dict):
        return all(_fits_jsonb(key) and _fits_jsonb(item) for key, item in value.items())
    return True


def _ledger_output_data(text: str) -> dict[str, Any] | list[Any] | str:
    """只展开完整的 JSON 对象或数组，标量、截断输出和无法写入 JSONB 的内容保留原文。"""
    if not text.lstrip().startswith(("{", "[")):
        return text
    try:
        value = json.loads(text)
        return value if _fits_jsonb(value) else text
    except (ValueError, RecursionError):
        return text


# 参数摘要的字符上限（P2 提示卡）：紧凑 JSON 超过它时截断并以省略号结尾，完整入参看消息里的 tool_use 块。
INPUT_SUMMARY_MAX_CHARS = 200


def summarize_input(input_args: Any) -> str:
    """工具入参的摘要：紧凑 JSON（不转义中文、保持键序），超过 INPUT_SUMMARY_MAX_CHARS 个字符截断，末尾加「…」。"""
    text = json.dumps(input_args, ensure_ascii=False, separators=(",", ":"), default=str)
    if len(text) <= INPUT_SUMMARY_MAX_CHARS:
        return text
    return f"{text[:INPUT_SUMMARY_MAX_CHARS]}…"


@dataclass(frozen=True)
class UnknownCall:
    """账本里结果未知（unknown）的一次调用：所属运行与发起方、工具、入参、开始时间（结果未知的那次执行开始时）。"""

    run_id: UUID
    caller_key: str | None
    tool_use_id: str | None
    tool_name: str
    source: str | None
    input_args: dict[str, Any]
    started_at: datetime


class ToolService:
    """工具调用记录与工具效果账本的状态流转，执行编排见 tools/actions.py 的 ToolExecutor。

    账本写一律带键（§7.4）：新调用的意图 INSERT 撞键说明同一 tool_use 已有记录，不再执行；
    已有记录的续执行（审批后、safe 重放）与结果写按状态与执行次数 CAS。
    """

    def __init__(self, db: AsyncSession):
        self.db = db
        self.tool_repo = ToolRepository(db)
        self.catalog_repo = ToolCatalogRepository(db)

    async def _ledger_values(
        self,
        call: LedgerCall,
        input_args: dict[str, Any],
        *,
        status: str,
        attempt: int,
    ) -> dict[str, Any]:
        """作用域工具（如 MCP）不在工具目录里，tool_id 为 NULL。"""
        tool_record = await self.catalog_repo.get_by_runtime_name(call.tool_name)
        return {
            "session_id": call.session_id,
            "message_id": call.message_id,
            "tool_id": tool_record.id if tool_record else None,
            "agent_id": call.agent_id,
            "tool_name": call.tool_name,
            "source": call.source,
            "input_args": input_args,
            "status": status,
            "run_id": call.key.run_id if call.key else None,
            "caller_key": call.key.caller_key if call.key else None,
            "tool_use_id": call.key.tool_use_id if call.key else None,
            "replay": call.replay.value,
            "attempt": attempt,
        }

    async def _insert(
        self,
        call: LedgerCall,
        input_args: dict[str, Any],
        *,
        status: str,
        attempt: int,
        extra: dict[str, Any] | None = None,
    ) -> UUID:
        values = await self._ledger_values(call, input_args, status=status, attempt=attempt)
        if extra:
            values.update(extra)
        record_id = await self.tool_repo.insert_ledger(values)
        if record_id is None:
            tool_use_id = call.key.tool_use_id if call.key else None
            raise AgentException.message(
                "同一工具调用已有记录，不再执行",
                {"tool_name": call.tool_name, "tool_use_id": tool_use_id},
            )
        return record_id

    async def record_intent(self, call: LedgerCall, input_args: dict[str, Any]) -> LedgerTicket:
        """新调用记意图（running，第 1 次执行）；同一 tool_use 已有记录时抛中文异常，不执行。"""
        return LedgerTicket(await self._insert(call, input_args, status="running", attempt=1), 1)

    async def resume_intent(self, entry: LedgerEntry, input_args: dict[str, Any]) -> LedgerTicket:
        """已有记录再执行一次：审批后执行（awaiting_interaction）或 safe 重放（running），执行次数加一。

        CAS 落空说明已被执行或已决定（另一个执行者先到、交互已取消），抛中文异常，不执行。
        """
        attempt = await self.tool_repo.claim_ledger(
            entry.record_id,
            from_status=entry.status,
            attempt=entry.attempt,
            input_args=input_args,
        )
        if attempt is None:
            raise AgentException.message(
                "工具调用已被执行或已决定，不再执行",
                {"tool_call_id": entry.record_id, "status": entry.status},
            )
        return LedgerTicket(entry.record_id, attempt)

    async def finish_intent(self, ticket: LedgerTicket, output: ToolOutput) -> None:
        """按结果收尾：is_error 的结果（如 MCP 的 isError、调用超时）记失败，文本原样写入。"""
        if not await self.late_result(ticket, output):
            raise AgentException.message(
                "工具调用记录已不在执行中，结果没有写入", {"tool_call_id": ticket.record_id}
            )

    async def fail_intent(self, ticket: LedgerTicket, message: str) -> None:
        await self.finish_intent(ticket, ToolOutput.error(message))

    async def late_result(self, ticket: LedgerTicket, output: ToolOutput) -> bool:
        """只按账本 CAS 记结果，不写结果消息；执行期间失租时记迟到结果用（§7.3），返回是否命中。"""
        if output.is_error:
            return await self.tool_repo.settle_ledger(
                ticket.record_id,
                ticket.attempt,
                status="failed",
                output_data=None,
                error_message=output.text,
            )
        return await self.tool_repo.settle_ledger(
            ticket.record_id,
            ticket.attempt,
            status="succeeded",
            output_data=_ledger_output_data(output.text),
            error_message=None,
        )

    async def record_rejected(
        self,
        call: LedgerCall,
        input_args: dict[str, Any],
        message: str,
    ) -> UUID:
        """没有执行就失败的调用（能力拒绝、PreToolUse 拦截、执行抛错回滚）：一条失败记录。"""
        return await self._insert(
            call,
            input_args,
            status="failed",
            attempt=0,
            extra={"error_message": message, "finished_at": datetime.now(UTC)},
        )

    async def record_awaiting(self, call: LedgerCall, input_args: dict[str, Any]) -> UUID:
        """挂起等人：需审批的调用记为 awaiting_interaction（唯一键已占，§11.1），返回记录 ID。"""
        return await self._insert(call, input_args, status="awaiting_interaction", attempt=0)

    async def ledger_entries(
        self,
        run_id: UUID,
        caller_key: str,
        tool_use_ids: Sequence[str],
    ) -> dict[str, LedgerEntry]:
        """按 tool_use id 取本发起方在本运行里已有的记录。"""
        if not tool_use_ids:
            return {}
        entries: dict[str, LedgerEntry] = {}
        for record in await self.tool_repo.list_ledger(run_id, caller_key, tool_use_ids):
            assert record.tool_use_id is not None
            output = record.error_message if record.status == "failed" else record.output_data
            if isinstance(output, (dict, list)):
                output = json.dumps(output, ensure_ascii=False)
            entries[record.tool_use_id] = LedgerEntry(
                record_id=record.id,
                tool_use_id=record.tool_use_id,
                status=record.status,
                attempt=record.attempt,
                replay=record.replay,
                output=output,
                is_error=record.status == "failed",
            )
        return entries

    async def builtin_results(
        self, session_id: UUID, caller: ToolCaller, tool_name: str,
    ) -> tuple[ToolResult, ...]:
        """按账本取实际执行的入参和结果。未执行或未成功的记录不能作成功回执。"""
        records = await self.tool_repo.list_builtin_calls(
            session_id, caller.run_id, caller.caller_key, tool_name,
        )
        results = []
        for record in records:
            assert record.tool_use_id is not None
            output = record.output_data
            if isinstance(output, (dict, list)):
                output = json.dumps(output, ensure_ascii=False)
            result = ToolResult(
                tool_call_id=record.tool_use_id,
                tool_name=record.tool_name,
                arguments=dict(record.input_args or {}),
                content=output if isinstance(output, str) else "",
                is_error=record.status != "succeeded" or record.attempt < 1,
            )
            results.append(result)
        return tuple(results)

    async def close_run(self, run_id: UUID, message: str) -> None:
        """运行走到终态：它名下（含子代理）仍在执行中的记录改 unknown（结果未知、未自动重试），
        等待审批的改 rejected；终态操作先补齐历史里的配对结果再调它（§6.3、I8）。"""
        await self.tool_repo.close_ledger(
            run_id, from_status="running", status="unknown", message=message
        )
        await self.tool_repo.close_ledger(
            run_id, from_status="awaiting_interaction", status="rejected", message=message
        )

    async def close_caller(self, run_id: UUID, caller_key: str, message: str) -> None:
        """一个发起方被打断（子运行被重新执行取代）：它在本运行里仍在执行中的记录改 unknown。"""
        await self.tool_repo.close_ledger(
            run_id, from_status="running", status="unknown", message=message, caller_key=caller_key
        )

    async def unknown_calls(
        self, run_ids: Sequence[UUID], *, activation_turns: Mapping[UUID, UUID] | None = None,
    ) -> dict[UUID, list[UnknownCall]]:
        """按开始时间合并轮次与关联激活的未知调用，保留各自真实的账本 ID。"""
        parents = activation_turns or {}
        found: dict[UUID, list[UnknownCall]] = {}
        for record in await self.tool_repo.list_by_status([*run_ids, *parents], "unknown"):
            assert record.run_id is not None
            group_id = parents.get(record.run_id, record.run_id)
            found.setdefault(group_id, []).append(
                UnknownCall(
                    run_id=record.run_id,
                    caller_key=record.caller_key,
                    tool_use_id=record.tool_use_id,
                    tool_name=record.tool_name,
                    source=record.source,
                    input_args=dict(record.input_args or {}),
                    started_at=record.started_at,
                )
            )
        return found

    async def callers_with_unsafe_effects(self, run_id: UUID, caller_keys: Sequence[str]) -> set[str]:
        """这些发起方里，账本有 safe 以外、已开始执行的调用的那些（子运行对账，§7.2 Agent 行）。"""
        return await self.tool_repo.callers_with_unsafe_effects(run_id, caller_keys)

    # ---- 人工交互的决定与取消 ----

    async def get_call(self, tool_call_id: UUID) -> ToolCallRecord | None:
        """按 ID 读取工具调用记录，不存在时返回 None，不校验会话归属。"""
        return await self.tool_repo.get(tool_call_id)

    async def settle_awaiting(self, record_id: UUID, output: ToolOutput) -> None:
        """等待人工交互的调用不经执行就有了结果（拒绝、回答、Plan Mode 进出、取消、路由已变）：按 CAS 收尾，
        出错的结果记 rejected，否则 succeeded。记录已不在等待（已执行或已决定）时抛中文异常，不改任何东西。"""
        if output.is_error:
            settled = await self.tool_repo.settle_awaiting_ledger(
                record_id, status="rejected", output_data=None, error_message=output.text
            )
        else:
            settled = await self.tool_repo.settle_awaiting_ledger(
                record_id,
                status="succeeded",
                output_data=_ledger_output_data(output.text),
                error_message=None,
            )
        if not settled:
            raise AgentException.message(
                "人工交互关联的工具调用已不在等待中", {"tool_call_id": record_id}
            )


# ---------- HTTP 接口调用的异步数据库操作 ----------


async def list_catalog(
    db: AsyncSession,
    keyword: str | None,
    is_enabled: bool | None,
    limit: int,
    offset: int,
) -> ToolListResponse:
    page = await ToolCatalogService(db).list_tools(
        keyword=keyword, is_enabled=is_enabled, limit=limit, offset=offset
    )
    return ToolListResponse(
        items=[ToolResponse.model_validate(record) for record in page.items],
        total=page.total,
        limit=page.limit,
        offset=page.offset,
    )


async def read_catalog_tool(db: AsyncSession, tool_id: UUID) -> ToolDetailResponse:
    return ToolDetailResponse.model_validate(await ToolCatalogService(db).get_required(tool_id))


async def sync_builtin_tools(db: AsyncSession, tool_set: ToolSet) -> None:
    """启动时把进程级工具集同步进工具目录（写入操作）：失败即回滚并中止启动。"""
    await ToolCatalogService(db).sync_builtins(tool_set)
