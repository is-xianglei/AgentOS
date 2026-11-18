"""主 Agent 的人工交互流程：保存响应、取消暂停点、恢复的前半段（应用已保存的响应）。

挂起由执行体经挂起脚本完成（runtime/scripts/turn.py 的 suspend_turn）：剩余工具、已完成的调用、附加上下文与
工具预算冻结进 continuation，恢复时据此还原。待执行的调用里有作用域工具（MCP）时，continuation 另带 mcp_refs
冻结它们的路由快照，恢复时与重新解析出的工具逐个核对，工具已变的调用不执行。

恢复的前半段（第 8 步改为决定脚本 + 调度器认领之前的过渡形态）：在恢复执行的数据库会话里加锁读出暂停点，
把四类交互（工具审批、提问、进入与退出 Plan Mode）的响应翻译成目标调用的结果与副作用（权限规则、计划），
提交之后才由执行体在事务之外执行已批准的工具与本批剩余的工具（ResumeBatch）。这样剩余工具看得到已提交的
计划与「始终允许」规则，工具的工作单元也不会等这个事务持有的锁。
"""

import logging
from collections.abc import Mapping
from dataclasses import dataclass, replace
from typing import Any
from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession

from core.errors import AgentException
from core.event_bus import RunBus
from core.events import ORCHESTRATOR_ACTOR, StreamEvent, ToolInfo
from core.wake import WakeHint
from harness.app.session_port import MessageWriter, StoredSession, StoredTurn, TurnStateStore
from harness.app.uow_port import SchedulerHints
from harness.domain.budget import ToolCallBudget
from harness.domain.messages import ToolCall, ToolResult
from harness.domain.prompts.plan_mode import ENTER_PLAN_MODE_RESULT
from interaction.actions import InteractionRecords
from interaction.models import InteractionRequestRecord, RuntimeSuspensionRecord
from permission.service import PermissionService
from plan.actions import PlanRecords
from runtime.execution import write_detached_run_end
from runtime.scripts.turn import SuspendedInteraction
from runtime.tool_execution import ROUTE_CHANGED_MESSAGE, default_tool_budget, route_changed
from runtime.turn_config import TurnConfiguration
from tools.actions import ToolCallRecords
from tools.models import ToolCallRecord
from workspace.service import WorkspaceService

logger = logging.getLogger(__name__)

# 已经终结的暂停点：相同响应再次恢复时只重放结束事件。
_FINISHED_STATUSES = frozenset({"resolved", "cancelled", "failed"})
# continuation 里冻结路由快照的键：{tool_use_id: 路由快照}，只在待执行调用里有作用域工具时出现。
# 目前只有 MCP 工具冻结快照，值是 McpToolRef 的字典形状。
ROUTES_KEY = "mcp_refs"
# 可以把「始终允许」写成工作区全局规则的角色：MCP 工具的 always_scope=global 只对它们开放。
_GLOBAL_RULE_ROLES = {"owner", "admin"}


@dataclass(frozen=True)
class ResumeBatch:
    """恢复的前半段提交之后，执行体接着处理的同一批工具。

    tool_calls 按原顺序，目标调用的入参可能已按审批修改；done_ids 是已有结果的调用（含刚应用了响应的目标）；
    approved 是已批准、待执行的目标调用（账本记录仍是 awaiting_interaction，执行时 CAS 成 running）。
    """

    suspension_id: UUID
    assistant_message_id: int
    tool_calls: list[ToolCall]
    done_ids: list[str]
    approved: ToolCall | None
    additional_context: str | None
    budget: ToolCallBudget
    expected_routes: Mapping[str, Any]


class InteractionFlow:
    """一次运行的人工交互流程，工具边界取自回合配置，持有恢复执行（或请求）的数据库会话。

    保存响应与取消暂停点是请求阶段的完整用例，在流程内显式提交：两者都要在返回 HTTP 响应前
    让结果可见。恢复的前半段只写不提交，由运行时在隔离租约后统一提交。
    """

    def __init__(
        self,
        *,
        db: AsyncSession,
        configuration: TurnConfiguration,
        sessions: TurnStateStore,
        messages: MessageWriter,
        interaction_records: InteractionRecords,
        plan_records: PlanRecords,
        tool_calls: ToolCallRecords,
        bus: RunBus,
        hints: SchedulerHints,
        user_id: int | None,
        workspace_id: int | None,
    ) -> None:
        self._db = db
        self._hints = hints
        self._configuration = configuration
        self._sessions = sessions
        self._messages = messages
        self._interaction_records = interaction_records
        self._plan_records = plan_records
        self._tool_calls = tool_calls
        self._bus = bus
        self._user_id = user_id
        self._workspace_id = workspace_id

    async def save_response(
        self,
        session_id: int,
        session: StoredSession,
        request_id: UUID,
        kind: str,
        response_payload: dict[str, Any],
    ) -> UUID:
        """校验并提交用户响应，使格式错误和冲突能在 SSE 建立前返回 HTTP 错误。

        session 是调用方已加锁读出的会话。返回暂停点所属轮次 ID,恢复执行沿用同一个轮次。
        """
        current = await self._interaction_records.get_request_required(
            request_id,
            session_id=session_id,
        )
        is_replay = current.status == "resolved"
        if not is_replay and session.status != "awaiting_interaction":
            raise AgentException.message("会话当前没有待处理的人工交互")

        normalized = await self._normalize_response(current, kind, response_payload)
        request, suspension = await self._interaction_records.resolve_request(
            request_id,
            normalized,
            self._user_id,
            session_id=session_id,
            expected_kind=kind,
        )
        turn = await self._sessions.get_turn_required(suspension.turn_id)
        if turn.session_id != session_id:
            raise AgentException.message("人工交互对应的轮次不属于指定会话")
        if turn.user_id != self._user_id or turn.workspace_id != self._workspace_id:
            raise AgentException.message("无权限恢复该交互轮次", status_code=403)
        if not is_replay and turn.status != "awaiting_interaction":
            raise AgentException.message("人工交互对应的轮次不可恢复")
        if request.response_payload != normalized:
            raise AgentException.message("人工交互响应持久化结果不一致")

        # 流建立或客户端连接随后失败时，响应仍可从 resuming 暂停点重放。
        await self._db.commit()
        return turn.id

    async def _normalize_response(
        self,
        request: InteractionRequestRecord,
        kind: str,
        response_payload: dict[str, Any],
    ) -> dict[str, Any]:
        """在响应落库前完成依赖工具集与审批身份的校验；request 是调用方刚按会话读出的请求。

        判断依据是已落库的请求载荷，不是工具名前缀：载荷声明不能改参数（MCP 工具）却带了
        updated_input 时报 422；来源是 MCP 的工具要写工作区全局的「始终允许」规则时，
        只有工作区 owner / admin 可以，其余成员 403。内置工具的行为不变。
        """
        if kind != "tool_approval":
            return response_payload
        has_updated_input = response_payload.get("updated_input") is not None
        global_rule = (
            response_payload.get("decision") == "always_allow"
            and response_payload.get("always_scope") == "global"
        )
        if not has_updated_input and not global_rule:
            return response_payload
        tool = request.request_payload.get("tool") or {}
        tool_name = tool.get("name")
        if not isinstance(tool_name, str):
            raise AgentException.message("工具审批请求缺少有效工具名")
        source = tool.get("source")
        if global_rule and isinstance(source, str) and source.startswith("mcp:"):
            await self._require_global_rule_role()
        if not has_updated_input:
            return response_payload
        if request.request_payload.get("can_update_input") is False:
            raise AgentException.message(
                "该工具不支持在审批时修改参数",
                {"tool_name": tool_name},
                status_code=422,
            )
        normalized = dict(response_payload)
        normalized["updated_input"] = self._configuration.tools.validate_input(
            tool_name,
            response_payload["updated_input"],
        )
        return normalized

    async def _require_global_rule_role(self) -> None:
        """MCP 工具的「始终允许」写成工作区全局规则前，核对当前用户是工作区 owner / admin（否则 403）。

        否则任何成员审批一次，就能把管理员给 server 设的「每次审批」变成全工作区放行。
        """
        if self._user_id is None or self._workspace_id is None:
            raise AgentException.message("缺少可信用户或工作区上下文")
        await self._db.run_sync(
            lambda sync_db: WorkspaceService(sync_db).require_workspace_role(
                self._workspace_id, self._user_id, _GLOBAL_RULE_ROLES
            )
        )

    async def cancel(self, session_id: int, suspension_id: UUID) -> RuntimeSuspensionRecord:
        """取消当前暂停点，原子收尾关联的 Turn 与工具调用，提交后补写 run_end。

        补写的 run_end(interrupted, cancelled=true)让快照离开 awaiting_interaction、
        不再显示待处理交互;取消之后才订阅的客户端同样拿到该终态。等待期间排队的发言由同一事务建的
        后继回合认领,提交后把它的唤醒提示交给调度器。
        """
        session = await self._sessions.ensure_interaction_resumable(session_id)
        suspension = await self._interaction_records.get_suspension_required(
            suspension_id,
            session_id=session_id,
        )
        turn = await self._sessions.get_turn_required(suspension.turn_id)
        if turn.session_id != session_id:
            raise AgentException.message("运行暂停点与交互轮次不匹配")
        if turn.user_id != self._user_id or turn.workspace_id != self._workspace_id:
            raise AgentException.message("无权限取消该交互轮次", status_code=403)

        suspension, requests = await self._interaction_records.cancel_suspension(
            suspension_id,
            self._user_id,
            session_id=session_id,
        )
        wake = await self._finish_cancelled(session, turn, requests, "用户取消了运行暂停点。")
        termination = await self._sessions.release_turn_for_detached_end(session, turn)
        # 显式提交:数据库是事实来源,补写 run_end 必须在终态提交之后;
        # 与轮次取消接口一致,写事件流失败只记日志,不影响已提交的取消。
        await self._db.commit()
        self.hint(wake)
        await write_detached_run_end(termination.turn_id, termination, cancelled=True)
        logger.info(
            "人工交互已取消",
            extra={
                "session_id": session_id,
                "turn_id": str(turn.id),
                "kind": ",".join(req.kind for req in requests),
                "suspension_id": str(suspension_id),
            },
        )
        return suspension

    async def load_resume_point(self, session_id: int, request_id: UUID) -> ResumePoint:
        """读取恢复所需的请求、暂停点（加锁）与轮次，不做校验。

        调用方先锁会话再调用：所有恢复者都按 Session -> Suspension 的顺序加锁，竞争者会在首个
        恢复事务提交后读取最新状态，不会重复应用工具或 Plan Mode 副作用。
        """
        request = await self._interaction_records.get_request_required(
            request_id,
            session_id=session_id,
        )
        suspension = await self._interaction_records.lock_suspension_required(
            request.suspension_id,
            session_id=session_id,
        )
        turn = await self._sessions.get_turn_required(suspension.turn_id)
        return ResumePoint(request=request, suspension=suspension, turn=turn)

    def resume_step(self, session_id: int, session: StoredSession, point: ResumePoint) -> str:
        """校验恢复现场并决定下一步，返回 RESUME_* 之一；现场不一致时抛中文异常。"""
        request, suspension, turn = point.request, point.suspension, point.turn
        if request.suspension_id != suspension.id or turn.session_id != session_id:
            raise AgentException.message("人工交互与运行暂停点不匹配")
        if turn.user_id != self._user_id or turn.workspace_id != self._workspace_id:
            raise AgentException.message("无权限恢复该交互轮次", status_code=403)

        # 上一次恢复已经推进到同一 suspension 的下一项交互时，相同响应只需
        # 重放当前待处理请求，不能再次执行已经完成的工具副作用。
        if suspension.status == "pending":
            if session.status != "awaiting_interaction":
                raise AgentException.message("人工交互暂停点与会话状态不一致")
            return RESUME_REPLAY_PENDING
        if suspension.status in _FINISHED_STATUSES:
            return RESUME_REPLAY_FINISHED
        if suspension.status != "resuming":
            raise AgentException.message(
                "运行暂停点当前不可恢复",
                {"status": suspension.status},
            )
        if session.status != "awaiting_interaction" or turn.status != "awaiting_interaction":
            raise AgentException.message("人工交互对应的会话或轮次不可恢复")

        persisted_response = request.response_payload
        if persisted_response is None:
            raise AgentException.message("人工交互缺少已持久化的响应")
        if request.kind == "user_question" and persisted_response["decision"] == "cancel":
            return RESUME_CANCEL_QUESTION
        return RESUME_APPLY

    async def cancel_question(
        self,
        session_id: int,
        session: StoredSession,
        point: ResumePoint,
    ) -> tuple[WakeHint, ...]:
        """用户取消提问：取消暂停点并把本轮中断，不再续跑；返回后继回合的唤醒提示，调用方提交后交出。"""
        _, requests = await self._interaction_records.cancel_suspension(
            point.suspension.id,
            self._user_id,
            session_id=session_id,
        )
        return await self._finish_cancelled(session, point.turn, requests, "用户取消了问题交互。")

    def hint(self, wake: tuple[WakeHint, ...]) -> None:
        """提交之后把后继回合的唤醒提示交给本进程调度器。"""
        for item in wake:
            self._hints.hint(item)

    @staticmethod
    def restored_budget(suspension: RuntimeSuspensionRecord) -> ToolCallBudget:
        """取回挂起时冻结的工具预算，旧 continuation 没有预算时按配置新建。"""
        return ToolCallBudget.from_dict(
            suspension.continuation_payload.get("tool_budget"),
            default=default_tool_budget(),
        )

    async def pending_interaction(self, session_id: int) -> SuspendedInteraction:
        """读取已提交的唯一待处理请求，用于幂等重放 SSE 通知。"""
        pending = await self._interaction_records.get_pending(session_id)
        if pending is None:
            raise AgentException.message("会话没有可重放的人工交互")
        suspension, requests = pending
        if suspension.status != "pending" or len(requests) != 1:
            raise AgentException.message(
                "运行暂停点的待处理请求数量无效",
                {"status": suspension.status, "request_count": len(requests)},
            )
        request = requests[0]
        return SuspendedInteraction(
            session_id=session_id,
            suspension_id=suspension.id,
            request_id=request.id,
            kind=request.kind,
            request_payload=dict(request.request_payload),
            schema_version=request.schema_version,
        )

    async def emit(self, interaction: SuspendedInteraction) -> None:
        """挂起事务提交之后向客户端发布交互请求事件（重放仍待处理的请求时）。"""
        await self._bus.emit(interaction.event())

    async def apply_decision(
        self,
        session_id: int,
        turn: StoredTurn,
        request: InteractionRequestRecord,
        suspension: RuntimeSuspensionRecord,
    ) -> ResumeBatch:
        """恢复的前半段：把已保存的响应应用到目标调用，交回执行体接着处理的同一批工具，不执行任何工具。

        拒绝、提问的回答、Plan Mode 的进出在这里写目标调用的结果（与计划、权限规则的副作用同一事务）；
        批准只做路由快照核对、入参修改与「始终允许」规则，工具由执行体在本事务提交之后经账本执行。
        目标调用已不在等待审批（上一次恢复已应用过、执行中中断后用户重放同一响应）时不再应用。
        """
        pending = suspension.continuation_payload
        pending_items = pending.get("pending", [])
        if not pending_items:
            raise AgentException.message("运行暂停点缺少待处理工具")
        assistant_message_id = pending.get("assistant_message_id")
        if not isinstance(assistant_message_id, int):
            raise AgentException.message("运行暂停点缺少关联的助手消息")
        done_ids = list(pending.get("done_tool_use_ids", []))
        tool_calls = [
            ToolCall(
                id=it["tool_use_id"], tool_name=it["tool_name"], arguments=it.get("input") or {}
            )
            for it in pending_items
        ]
        target_item = pending_items[0]
        target = tool_calls[0]
        record: ToolCallRecord | None = None
        tool_call_id = target_item.get("tool_call_id")
        if tool_call_id is not None:
            record = await self._tool_calls.get_call(tool_call_id)
        if record is None or request.tool_call_id != record.id or request.tool_use_id != target.id:
            raise AgentException.message("人工交互与工具调用记录不匹配")
        response = request.response_payload
        if response is None:
            raise AgentException.message("人工交互缺少已持久化的响应")

        # 挂起时冻结的路由快照：批准的与执行的必须是同一个工具、同一个地址、同一份 schema。
        expected_routes: Mapping[str, Any] = pending.get(ROUTES_KEY) or {}
        approved: ToolCall | None = None
        applied = record.status == "awaiting_interaction"
        if not applied:
            # 上一次恢复已应用过（执行中中断、用户重放同一响应）：结果与是否执行过以账本为准，由执行体接着处理。
            logger.info(
                "目标调用已不在等待审批，跳过应用响应，由执行体按账本接着处理",
                extra={"session_id": session_id, "turn_id": str(turn.id), "status": record.status},
            )
        elif request.kind == "tool_approval":
            approved = await self._apply_tool_approval(
                session_id, turn, target, tool_calls, record, response, expected_routes
            )
        elif request.kind == "user_question":
            await self._apply_user_question(turn, target, record, request, response)
        elif request.kind == "enter_plan_mode":
            await self._apply_enter_plan_mode(turn, target, record, response)
        elif request.kind == "exit_plan_mode":
            await self._apply_exit_plan_mode(turn, target, record, request, response)
        else:
            raise AgentException.message("不支持的人工交互类型")
        if applied and approved is None:
            # 拒绝、回答、Plan Mode 进出与路由已变：目标调用已在本事务里写了结果。
            done_ids.append(target.id)
        return ResumeBatch(
            suspension_id=suspension.id,
            assistant_message_id=assistant_message_id,
            tool_calls=tool_calls,
            done_ids=done_ids,
            approved=approved,
            additional_context=pending.get("additional_context"),
            budget=self.restored_budget(suspension),
            expected_routes=expected_routes,
        )

    async def _apply_tool_approval(
        self,
        session_id: int,
        turn: StoredTurn,
        target: ToolCall,
        tool_calls: list[ToolCall],
        record: ToolCallRecord,
        response: dict[str, Any],
        expected_routes: Mapping[str, Any],
    ) -> ToolCall | None:
        """返回已批准、待执行的目标调用；拒绝与路由已变时写结果，返回 None。"""
        decision = response["decision"]
        if decision == "deny":
            message = response.get("message") or "用户拒绝执行该工具调用。"
            await self._respond(turn, target, message, is_error=True, record=record)
            return None
        # 审批通过后不再重新审核，靠路由快照保证执行的就是批准的那个工具；
        # 已变更的记为拒绝、不写「始终允许」规则，剩下的调用照常续跑。
        if route_changed(self._configuration, target, expected_routes):
            logger.warning(
                "MCP 工具在审批期间已变更，已批准的调用未执行",
                extra={
                    "session_id": session_id,
                    "turn_id": str(turn.id),
                    "tool_name": target.tool_name,
                },
            )
            await self._respond(turn, target, ROUTE_CHANGED_MESSAGE, is_error=True, record=record)
            return None

        updated_input = response.get("updated_input")
        if updated_input is not None:
            normalized = self._configuration.tools.validate_input(target.tool_name, updated_input)
            target = replace(target, arguments=normalized)
            tool_calls[0] = target
        if decision == "always_allow":
            await self._db.run_sync(
                lambda sync_db: PermissionService(sync_db).add_always_allow(
                    session_id,
                    target.tool_name,
                    response.get("always_scope", "session"),
                    workspace_id=self._workspace_id,
                )
            )
        return target

    async def _apply_user_question(
        self,
        turn: StoredTurn,
        target: ToolCall,
        record: ToolCallRecord,
        request: InteractionRequestRecord,
        response: dict[str, Any],
    ) -> None:
        decision = response["decision"]
        answers = response.get("answers") or {}
        if decision == "submit":
            output = _format_question_answers(
                request.request_payload,
                answers,
                response.get("annotations") or {},
            )
            is_error = False
        elif decision == "cancel":
            raise AgentException.message("取消问题交互必须由运行时中止路径处理")
        elif decision == "discuss":
            output = _format_question_discussion(
                request.request_payload,
                answers,
                response.get("message"),
            )
            is_error = True
        else:
            active_plan = await self._plan_records.get_active(turn.session_id)
            if active_plan is None:
                output = "只有Plan Mode中的规划访谈可以使用finish_plan_interview。"
            else:
                output = _format_finish_plan_interview(
                    request.request_payload,
                    answers,
                    response.get("message"),
                )
            is_error = True
        await self._respond(turn, target, output, is_error=is_error, record=record)

    async def _apply_enter_plan_mode(
        self,
        turn: StoredTurn,
        target: ToolCall,
        record: ToolCallRecord,
        response: dict[str, Any],
    ) -> None:
        if response["decision"] == "approve":
            await self._plan_records.enter(turn.session_id, turn.id)
            output = ENTER_PLAN_MODE_RESULT
            is_error = False
        else:
            feedback = response.get("feedback")
            output = "用户拒绝进入Plan Mode。"
            if feedback:
                output = f"{output}\n\n用户反馈：{feedback}"
            is_error = True
        await self._respond(turn, target, output, is_error=is_error, record=record)

    async def _apply_exit_plan_mode(
        self,
        turn: StoredTurn,
        target: ToolCall,
        record: ToolCallRecord,
        request: InteractionRequestRecord,
        response: dict[str, Any],
    ) -> None:
        if self._user_id is None:
            raise AgentException.message("退出Plan Mode缺少可信用户")
        edited_plan = response.get("edited_plan")
        feedback = response.get("feedback")
        if response["decision"] == "approve":
            allowed_prompts = request.request_payload.get("allowedPrompts") or []
            plan = await self._plan_records.approve_exit(
                turn.session_id,
                turn.id,
                self._user_id,
                allowed_prompts,
                feedback,
                edited_plan,
            )
            output = f"用户已批准以下计划并退出Plan Mode：\n\n{plan.content}"
            if feedback:
                output = f"{output}\n\n用户反馈：{feedback}"
            if allowed_prompts:
                output = (
                    f"{output}\n\nallowedPrompts仅作为计划声明保存，"
                    "不会绕过现有工具权限规则。"
                )
            is_error = False
        else:
            plan = await self._plan_records.reject_exit(
                turn.session_id,
                feedback,
                edited_plan,
            )
            output = "用户暂未批准计划，Plan Mode保持启用。"
            if feedback:
                output = f"{output}\n\n用户反馈：{feedback}"
            output = f"{output}\n\n当前计划：\n{plan.content}"
            is_error = True
        await self._respond(turn, target, output, is_error=is_error, record=record)

    async def _finish_cancelled(
        self,
        session: StoredSession,
        turn: StoredTurn,
        requests: list[InteractionRequestRecord],
        message: str,
    ) -> tuple[WakeHint, ...]:
        """将取消投影到工具调用、Turn 与 Session，避免留下半挂起状态；排队的发言由后继回合认领。"""
        for request in requests:
            if request.tool_call_id is not None:
                record = await self._tool_calls.get_interaction_call_required(
                    request.tool_call_id,
                    session.id,
                )
                if record.status == "awaiting_interaction":
                    if request.tool_use_id is None:
                        raise AgentException.message("人工交互请求缺少工具调用ID")
                    await self._respond(
                        turn,
                        ToolCall(
                            id=request.tool_use_id,
                            tool_name=record.tool_name,
                            arguments=dict(record.input_args),
                        ),
                        message,
                        is_error=True,
                        record=record,
                    )
                elif record.status not in {"succeeded", "failed", "rejected"}:
                    raise AgentException.message(
                        "人工交互关联的工具调用状态无效",
                        {"tool_call_id": record.id, "status": record.status},
                    )
        return await self._sessions.cancel_interaction_turn(turn.id)

    async def _respond(
        self,
        turn: StoredTurn,
        tool_call: ToolCall,
        output: str,
        *,
        is_error: bool,
        record: ToolCallRecord,
    ) -> None:
        """在本事务里写不经真实执行的合成结果：等待审批的记录收尾、结果行，emit tool_result。"""
        if is_error:
            await self._tool_calls.reject_awaiting_call(record, output)
        else:
            await self._tool_calls.complete_call(record, output)
        await self._bus.emit(
            StreamEvent.tool_result(
                ORCHESTRATOR_ACTOR,
                turn.session_id,
                ToolInfo(
                    id=tool_call.id,
                    name=tool_call.tool_name,
                    output=output,
                    is_error=is_error,
                    source=self._configuration.policies.source_of(tool_call.tool_name),
                ),
            )
        )
        await self._messages.add_message(
            turn.session_id,
            "tool",
            ToolResult(
                tool_call_id=tool_call.id,
                tool_name=tool_call.tool_name,
                arguments=tool_call.arguments,
                content=output,
                is_error=is_error,
            ).to_content(),
            turn_id=turn.id,
            stream_offset=self._bus.folded_offset,
        )


# 恢复执行的下一步：重放仍待处理的请求、重放已终结的暂停点、取消提问、应用响应后续跑。
# 运行时只需区分前三种，其余一律按应用响应续跑。
RESUME_REPLAY_PENDING = "replay_pending"
RESUME_REPLAY_FINISHED = "replay_finished"
RESUME_CANCEL_QUESTION = "cancel_question"
RESUME_APPLY = "apply"


@dataclass(frozen=True)
class ResumePoint:
    """一次恢复要用到的现场：用户已响应的请求、加锁读出的暂停点与它所属的轮次。"""

    request: InteractionRequestRecord
    suspension: RuntimeSuspensionRecord
    turn: StoredTurn


def _format_question_answers(
    request_payload: dict[str, Any],
    answers: dict[str, str],
    annotations: dict[str, dict[str, str]],
) -> str:
    parts: list[str] = []
    for question in request_payload.get("questions", []):
        question_text = question["question"]
        answer = answers[question_text]
        answer_parts = [f'"{question_text}"="{answer}"']
        annotation = annotations.get(question_text) or {}
        if annotation.get("preview"):
            answer_parts.append(f"selected preview:\n{annotation['preview']}")
        if annotation.get("notes"):
            answer_parts.append(f"user notes: {annotation['notes']}")
        parts.append(" ".join(answer_parts))
    joined = ", ".join(parts)
    return (
        "User has answered your questions: "
        f"{joined}. You can now continue with the user's answers in mind."
    )


def _format_question_discussion(
    request_payload: dict[str, Any],
    answers: dict[str, str],
    message: str | None,
) -> str:
    lines = ["用户希望先讨论这些问题。请先询问用户想澄清什么，再按需重写问题。"]
    for question in request_payload.get("questions", []):
        text = question["question"]
        lines.append(f'- "{text}": {answers.get(text, "（未回答）")}')
    if message:
        lines.append(f"用户补充：{message}")
    return "\n".join(lines)


def _format_finish_plan_interview(
    request_payload: dict[str, Any],
    answers: dict[str, str],
    message: str | None,
) -> str:
    lines = ["用户表示规划访谈信息已经足够。停止继续澄清并完成计划。"]
    for question in request_payload.get("questions", []):
        text = question["question"]
        lines.append(f'- "{text}": {answers.get(text, "（未回答）")}')
    if message:
        lines.append(f"用户补充：{message}")
    return "\n".join(lines)
