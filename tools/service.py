"""工具目录与工具调用记录的数据层：同步，只 add / flush，随调用方事务生效。

工具的执行编排（能力检查、Hook、调用工具）在 tools/actions.py，经本模块的 ToolService 落库。
"""

from dataclasses import dataclass
from typing import Any, Literal

from pydantic import BaseModel
from sqlalchemy.orm import Session

from core.errors import AgentException
from harness.app.tool_set import ToolSet, platform_tools
from harness.app.uow_port import Outcome
from harness.domain.tool import ToolContext, ToolOutput, ToolProfile, TransactionalTool
from tools.models import ToolCallRecord, ToolRecord
from tools.repository import ToolCatalogRepository, ToolRepository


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
    tool_ids: dict[str, int]
    # 不可用的工具：tool_key -> 原因
    unavailable: dict[str, ToolUnavailableReason]


class ToolCatalogService:
    """提供内置工具目录同步、查询与绑定校验。"""

    def __init__(self, db: Session):
        self.db = db
        self.repo = ToolCatalogRepository(db)

    def sync_builtins(self, tool_set: ToolSet | None = None) -> None:
        active_tool_set = tool_set or platform_tools()
        for tool in active_tool_set.tools:
            self.repo.sync_builtin(
                tool_key=tool.name,
                name=tool.name,
                description=tool.description,
                runtime_name=tool.name,
                input_schema=tool.parameters,
            )
        self.repo.mark_missing_deleted(set(active_tool_set.names))
        self.db.flush()

    def list_tools(
        self,
        *,
        keyword: str | None,
        is_enabled: bool | None,
        limit: int,
        offset: int,
    ) -> ToolCatalogPage:
        records, total = self.repo.list_page(
            keyword=keyword,
            is_enabled=is_enabled,
            limit=limit,
            offset=offset,
        )
        return ToolCatalogPage(tuple(records), total, limit, offset)

    def get_required(self, tool_id: int) -> ToolRecord:
        record = self.repo.get_by_id(tool_id)
        if record is None:
            raise AgentException.message("工具不存在", status_code=404)
        return record

    def require_bindable_tool_ids(
        self,
        tool_ids: list[int],
        *,
        profile: ToolProfile | None = None,
    ) -> list[int]:
        """校验工具存在、可运行，并按执行档位过滤可绑定工具。

        profile 为空时保留旧行为，供系统内部目录同步与兼容调用使用；用户 Agent
        创建和更新必须显式传入 ``user_agent``，避免把控制平面工具绑定到普通 Agent。
        """
        normalized = list(dict.fromkeys(tool_ids))
        records = self.repo.list_by_ids(normalized)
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

    def get_runtime_names(
        self,
        tool_ids: list[int],
        *,
        profile: ToolProfile | None = None,
    ) -> tuple[str, ...]:
        normalized = self.require_bindable_tool_ids(tool_ids, profile=profile)
        records = self.repo.list_by_ids(normalized)
        names_by_id = {record.id: record.runtime_name for record in records}
        return tuple(names_by_id[tool_id] for tool_id in normalized)

    def get_enabled_runtime_names_by_ids(self, tool_ids: list[int]) -> dict[int, str]:
        """按工具 ID 取运行时名称,只含仍启用的工具;不做绑定校验也不抛错,仅供只读展示。"""
        records = self.repo.list_by_ids(list(dict.fromkeys(tool_ids)))
        names_by_id: dict[int, str] = {}
        for record in records:
            if record.is_enabled:
                names_by_id[record.id] = record.runtime_name
        return names_by_id

    def resolve_tool_keys(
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
        records = self.repo.list_by_tool_keys(normalized)
        records_by_key = {record.tool_key: record for record in records}
        tool_set = platform_tools()

        tool_ids: dict[str, int] = {}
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

    def get_tool_keys_by_ids(self, tool_ids: list[int]) -> dict[int, str]:
        """按工具 ID 取 tool_key，已停用的也返回；目录里已删除的工具不出现在结果中。"""
        records = self.repo.list_by_ids(list(dict.fromkeys(tool_ids)))
        tool_keys: dict[int, str] = {}
        for record in records:
            tool_keys[record.id] = record.tool_key
        return tool_keys

    def require_runtime_names(self, runtime_names: list[str]) -> tuple[str, ...]:
        normalized = list(dict.fromkeys(runtime_names))
        records = self.repo.list_by_runtime_names(normalized)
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


class ToolService:
    """工具调用记录的状态流转，执行编排见 tools/actions.py 的 ToolExecutor。"""

    def __init__(self, db: Session):
        self.db = db
        self.tool_repo = ToolRepository(db)
        self.catalog_repo = ToolCatalogRepository(db)

    def start_call(
        self,
        session_id: int,
        tool_name: str,
        input_args: dict[str, Any],
        *,
        source: str | None = None,
        message_id: int | None = None,
        agent_id: int | None = None,
    ) -> ToolCallRecord:
        """创建工具调用记录，并尽可能关联数据库工具目录。

        作用域工具（如 MCP）不在工具目录里，tool_id 为 NULL；source 是调用方按本回合策略全集查出的
        工具来源，建出记录后再写，不经仓储 start 的参数，内置工具的落库动作因此与原来逐个相同。
        """
        tool_record = self.catalog_repo.get_by_runtime_name(tool_name)
        record = self.tool_repo.start(
            session_id,
            tool_name,
            input_args,
            message_id=message_id,
            tool_id=tool_record.id if tool_record else None,
            agent_id=agent_id,
        )
        if source is not None:
            record.source = source
            self.db.flush()
        return record

    def get_interaction_call_required(
        self,
        tool_call_id: int,
        session_id: int,
    ) -> ToolCallRecord:
        """按可信会话读取人工交互关联的工具调用。"""
        record = self.tool_repo.get(tool_call_id)
        if record is None or record.session_id != session_id:
            raise AgentException.message("人工交互关联的工具调用不存在")
        return record

    def get_call(self, tool_call_id: int) -> ToolCallRecord | None:
        """按 ID 读取工具调用记录，不存在时返回 None，不校验会话归属。"""
        return self.tool_repo.get(tool_call_id)

    def open_call(
        self,
        record: ToolCallRecord | None,
        session_id: int,
        tool_name: str,
        input_args: dict[str, Any],
        *,
        source: str | None,
        message_id: int | None,
        agent_id: int | None,
    ) -> ToolCallRecord:
        """新建 running 调用记录；已有记录（如审批后恢复）则回到 running 并覆盖入参。"""
        if record is None:
            return self.start_call(
                session_id,
                tool_name,
                input_args,
                source=source,
                message_id=message_id,
                agent_id=agent_id,
            )
        record.input_args = input_args
        record.status = "running"
        self.db.flush()
        return record

    def complete_call(self, record: ToolCallRecord, output: Any) -> ToolCallRecord:
        """把调用记录标记为成功并写入输出，用于不经真实执行的合成结果。"""
        return self.tool_repo.succeed(record, output)

    def fail_call(self, record: ToolCallRecord, message: str) -> None:
        """把调用记录标记为失败并写入原因：能力拒绝、Hook 拦截与执行异常都走这里。"""
        self.tool_repo.fail(record, message)
        self.db.flush()

    def finish_call(self, record: ToolCallRecord, output: ToolOutput) -> None:
        """按工具结果收尾：is_error 的结果（如 MCP 的 isError、调用超时）记为失败，文本原样写入。"""
        if output.is_error:
            self.tool_repo.fail(record, output.text)
        else:
            self.tool_repo.succeed(record, output.text)
        self.db.flush()

    def finish_call_by_id(self, call_id: int, output: ToolOutput) -> None:
        """按记录 ID 收尾（调用方跨工作单元只持有 ID）；记录不存在时抛中文异常。"""
        record = self.tool_repo.get(call_id)
        if record is None:
            raise AgentException.message("工具调用记录不存在", {"tool_call_id": call_id})
        self.finish_call(record, output)

    def fail_call_by_id(self, call_id: int, message: str) -> None:
        record = self.tool_repo.get(call_id)
        if record is None:
            raise AgentException.message("工具调用记录不存在", {"tool_call_id": call_id})
        self.fail_call(record, message)

    def mark_call_awaiting(self, record: ToolCallRecord) -> ToolCallRecord:
        """把调用记录置为等待人工交互。"""
        return self.tool_repo.mark_awaiting_interaction(record)

    def reject_awaiting_call(self, record: ToolCallRecord, message: str) -> ToolCallRecord:
        """把等待人工交互的调用记录标记为拒绝并写入原因。"""
        return self.tool_repo.reject_awaiting(record, message)


# ---------- 写脚本：事务型工具在调用方给的工作单元里执行（docs/short-transaction-design.md §7.3） ----------


def apply_tool(
    db: Session,
    tool: TransactionalTool,
    args: BaseModel,
    ctx: ToolContext,
) -> Outcome[ToolOutput]:
    """执行事务型工具的业务写入，工具交回的事件与唤醒提示随 Outcome 在提交之后发出。"""
    return tool.apply(db, args, ctx)
