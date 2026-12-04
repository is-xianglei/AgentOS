"""lead 回合事务脚本的内存解释器：工作单元网关（含请求网关）的测试替身，现场数据在
tests/fixtures/in_memory_session_store.py。

lead 执行体经工作单元执行 runtime/scripts 的事务脚本（docs/short-transaction-design.md §6.2、§7.3）。不连数据库的
单测把这些脚本按名字解释到内存现场上：会话与消息落在 InMemorySessionStore，工具效果账本落在 records（按记录 ID），
交互暂停点交给测试给的交互替身（人工交互的决定只解释工具审批）；Workflow 回合的计划与子代理运行记录也落在内存里。
没有登记的脚本（权限判定、Skill 目录、Agent 运行配置、事务型工具等）在 sync
（同步会话替身，测试按类打桩各域仓储或 Service）上原样执行，与真实网关一样提交之后才发出事件。
"""

from copy import deepcopy
from dataclasses import replace
from types import SimpleNamespace
from typing import Any
from uuid import UUID

from core.errors import AgentException
from core.events import MAIN, BusEvent, RuntimeEvent, StreamEvent, ToolInfo
from core.wake import WakeHint
from harness.app.uow_port import Outcome
from harness.domain.messages import ToolCall, ToolResult, dangling_tool_calls
from harness.domain.prompts.runs import INTERRUPTED_TOOL_RESULT, UNEXECUTED_TOOL_RESULT
from harness.domain.prompts.team import render_lead_inbox
from harness.domain.messages import UserMessage
from interaction.schemas import InteractionRequestCreate
from runtime.scripts import activation as activation_scripts
from runtime.scripts import interaction as interaction_scripts
from runtime.scripts import turn as turn_scripts
from runtime.scripts.activation import TeammateSource
from runtime.scripts.admission import Admitted, MessageTarget
from runtime.scripts.calls import RunCall, TurnResults, result_events
from harness.domain.tool import ToolCaller, ToolOutput
from runtime.scripts.subagent import SubAgentRunStart
from runtime.scripts.turn import SuspendedInteraction, SuspendRequest
from runtime.scripts.workflow import WorkflowTurnStart
from session.service import (
    AssistantReply,
    MessagePreview,
    ModelOptionsView,
    RoundInputs,
    SessionView,
    TurnContext,
    TurnMessage,
    TurnStart,
    TurnView,
)
from team.service import ParentCallState
from tests.fixtures.in_memory_session_store import InMemorySessionStore
from tools.service import LedgerEntry, LedgerTicket
from workflow.service import WorkflowPlan


class _NullScalars:
    """空会话没有行：供新增的上下文读取等查询返回空结果。"""

    def first(self) -> None:
        return None

    def all(self) -> list[Any]:
        return []

    def __iter__(self):
        return iter(())


class _NullSync:
    """没有给同步会话替身时的占位：数据层 flush 是空操作，查询返回空结果。"""

    def flush(self) -> None:
        return None

    def scalars(self, statement: Any) -> _NullScalars:
        return _NullScalars()


class InMemoryUnitOfWork:
    """UnitOfWork 的内存替身：按脚本名解释 lead 回合与工具账本的事务脚本。

    store 是会话存储内存实现；records 是工具调用记录（账本）；interactions 是交互替身（create / continue
    挂起、mark_suspension_resolved）；bus 在写脚本之后发出它交回的事件；plan 是进行中的计划正文；
    lead_mails 是每个轮次边界依次认领到的队友收件（渲染后的文本）；writes 记下写脚本的名字与围栏。
    """

    def __init__(
        self,
        store: InMemorySessionStore,
        *,
        records: dict[int, Any] | None = None,
        interactions: Any = None,
        bus: Any = None,
        sync: Any = None,
        plan: str | None = None,
        lead_mails: list[list[str]] | None = None,
        workflows: dict[int, WorkflowPlan] | None = None,
    ) -> None:
        self.store = store
        self.records = records if records is not None else {}
        self.interactions = interactions
        self.bus = bus
        self.sync = sync if sync is not None else _NullSync()
        self.plan = plan
        self.lead_mails = lead_mails or []
        self.writes: list[tuple[str, Any]] = []
        # 执行体核对路由快照之后写下的「始终允许」规则：(工具名, 范围)。
        self.granted: list[tuple[str, str]] = []
        # Workflow 定义（按 ID，冻结计划时取它）与各回合冻结的计划。
        self.workflows = workflows or {}
        self.workflow_plans: dict[UUID, WorkflowPlan] = {}
        # 子代理运行记录：ID → 记录（父调用键、状态、报告）。
        self.subagent_runs: dict[int, SimpleNamespace] = {}

    # ---- 网关 ----

    async def write(self, fence: Any, script: Any, /, *args: Any, **kwargs: Any) -> Any:
        name = script.__name__
        self.writes.append((name, fence))
        handler = getattr(self, f"_w_{name}", None)
        if handler is not None:
            outcome = await handler(*args, **kwargs)
        else:
            outcome = script(self.sync, *args, **kwargs)
        assert isinstance(outcome, Outcome), f"写脚本 {name} 必须返回 Outcome"
        if self.bus is not None:
            for event in outcome.events:
                await self.bus.emit(event)
        return outcome.value

    async def read(self, script: Any, /, *args: Any, **kwargs: Any) -> Any:
        handler = getattr(self, f"_r_{script.__name__}", None)
        if handler is not None:
            return await handler(*args, **kwargs)
        return script(self.sync, *args, **kwargs)

    # ---- 请求路径：发言准入与队友激活的准备（runtime/scripts/admission.py、activation.py） ----

    async def _session_view(self, session_id: int) -> SessionView:
        session = await self.store.get_required(session_id)
        return SessionView(
            id=session.id,
            title=session.title,
            status=await self.store.status_of(session_id),
            user_id=session.user_id or 0,
            workspace_id=session.workspace_id or 0,
            agent_id=session.agent_id,
            team_definition_id=session.team_definition_id,
            workflow_id=session.workflow_id,
            model_name=session.model_name,
            model_provider_id=session.model_provider_id,
            thinking_effort=session.thinking_effort,
            extra=dict(session.extra),
            system_prompt=session.system_prompt,
        )

    async def _r_preview_message(self, target: MessageTarget) -> MessagePreview:
        """准入前的读：只支持已有会话，模型选项取会话已保存的值（与内存准入同样不校验 Agent）。"""
        assert target.session_id is not None, "内存现场不支持准入时建会话"
        view = await self._session_view(target.session_id)
        options = ModelOptionsView(
            workspace_id=view.workspace_id,
            user_id=view.user_id,
            thinking_effort=view.thinking_effort,
            model_provider_id=view.model_provider_id,
            extra=dict(view.extra or {}),
        )
        return MessagePreview(session=view, options=options)

    async def _w_admit_message(
        self, target: MessageTarget, content: str, additional_context: str | None
    ) -> Outcome[Admitted]:
        admission = await self.store.admit_message(
            target.session_id,
            content,
            target.user_id,
            target.workspace_id,
            team_definition_id=target.team_definition_id,
            additional_context=additional_context,
        )
        admitted = Admitted(
            session_id=admission.session.id,
            turn_id=admission.turn_id,
            start_offset=admission.start_offset,
            input_id=admission.input_id,
        )
        return Outcome(admitted, wake=admission.wake)

    async def _r_read_teammate_source(
        self, session_id: int, workspace_id: int, agent_id: int | None
    ) -> TeammateSource:
        """队友激活的运行边界来源：会话与最新回合取内存现场，自建 Agent 的配置经 agent 域（测试按类打桩）。"""
        agent = None
        if agent_id is not None:
            agent = activation_scripts.AgentDefinitionService(self.sync).get_runtime_config(
                workspace_id, agent_id
            )
        return TeammateSource(
            session=await self._session_view(session_id),
            latest_turn_id=await self.store.latest_turn_id(session_id),
            agent=agent,
        )

    # ---- lead 回合的读脚本 ----

    async def _r_load_turn_start(self, session_id: int, turn_id: UUID) -> TurnStart:
        turn = await self.store.get_turn_required(turn_id)
        messages = tuple(
            TurnMessage(message.id, message.role, deepcopy(message.content))
            for message in self.store.messages
            if message.turn_id == turn_id
        )
        return TurnStart(
            session=await self._session_view(session_id),
            turn=TurnView(
                id=turn.id,
                session_id=turn.session_id,
                user_id=turn.user_id,
                workspace_id=turn.workspace_id,
                status=turn.status,
                origin=turn.origin,
                started_message_id=turn.started_message_id,
            ),
            phase=None,
            attempt=1,
            messages=messages,
            watermark=0,
        )

    async def _r_load_turn_context(
        self,
        turn_id: UUID,
        rendered_memories: str | None,
    ) -> TurnContext:
        turn = await self.store.get_turn_required(turn_id)
        history, current, through = await self.store.load_context_for_turn(
            turn, rendered_memories
        )
        return TurnContext(history, current, through, self._snapshot_id(turn.session_id))

    async def _r_read_task_snapshot(self, session_id: int, reason: str) -> RuntimeEvent:
        return RuntimeEvent.task_snapshot(session_id, [], reason)

    async def _r_read_active_plan(self, session_id: int) -> str | None:
        return self.plan

    async def _r_read_ledger(
        self,
        run_id: UUID,
        caller_key: str,
        tool_use_ids: tuple[str, ...],
    ) -> dict[str, LedgerEntry]:
        entries: dict[str, LedgerEntry] = {}
        for record in self.records.values():
            if (
                record.run_id == run_id
                and record.caller_key == caller_key
                and record.tool_use_id in tool_use_ids
            ):
                output = record.error_message if record.status == "failed" else record.output_data
                entries[record.tool_use_id] = LedgerEntry(
                    record_id=record.id,
                    tool_use_id=record.tool_use_id,
                    status=record.status,
                    attempt=record.attempt,
                    replay=record.replay,
                    output=output if isinstance(output, str) else None,
                    is_error=record.status == "failed",
                )
        return entries

    # ---- lead 回合的写脚本 ----

    async def _w_begin_turn_round(
        self,
        session_id: int,
        turn_id: UUID,
        offset: int | None,
    ) -> Outcome[RoundInputs]:
        """排队的用户发言原文在前，lead 收件合成一个 <team-inbox> 块在后，合成一条 user 消息入史。"""
        inputs = [item for item in self.store.pending_inputs if item[1] == session_id]
        self.store.pending_inputs = [
            item for item in self.store.pending_inputs if item[1] != session_id
        ]
        mails: list[str] = []
        if self.lead_mails:
            mails = self.lead_mails.pop(0)
        segments = [content for _, _, content in inputs]
        if mails:
            segments.append(render_lead_inbox(mails))
        if not segments:
            return Outcome(RoundInputs(user_inputs=0, team_mails=0))
        message = await self.store.add_message(
            session_id,
            "user",
            UserMessage(text="\n\n".join(segments)).to_content(),
            turn_id=turn_id,
            stream_offset=offset,
        )
        contexts = [
            self.store.pending_contexts.pop(input_id)
            for input_id, _, _ in inputs
            if input_id in self.store.pending_contexts
        ]
        if contexts:
            self.store.message_contexts[message.id] = contexts
        input_ids = tuple(input_id for input_id, _, _ in inputs)
        claimed = RoundInputs(
            user_inputs=len(inputs),
            team_mails=len(mails),
            message_id=message.id,
            input_ids=input_ids,
            client_input_ids=(None,) * len(input_ids),
        )
        if not input_ids:
            return Outcome(claimed)
        # 与真实脚本一致：认领到用户发言时交回 input_claimed。
        # 内存队列不记客户端发言ID，与真实脚本的「没有提供」一致。
        event = RuntimeEvent.input_claimed(
            session_id, str(turn_id), message.id, input_ids, [None] * len(input_ids)
        )
        event.sequence = offset
        return Outcome(claimed, events=(event,))

    async def _w_append_turn_message(
        self,
        session_id: int,
        turn_id: UUID,
        role: str,
        content: Any,
        phase: str | None,
        provider: str | None,
        model: str | None,
        offset: int | None,
    ) -> Outcome[int]:
        message = await self.store.add_message(
            session_id, role, content, turn_id=turn_id, provider=provider, model=model
        )
        return Outcome(message.id)

    async def _w_save_turn_snapshot(
        self,
        session_id: int,
        base_snapshot_id: int | None,
        messages: list[dict[str, Any]],
        summary: str,
        through_message_id: int,
    ) -> Outcome[bool]:
        if self._snapshot_id(session_id) != base_snapshot_id:
            return Outcome(False)
        await self.store.save_compact_snapshot(session_id, messages, summary, through_message_id)
        return Outcome(True)

    async def _w_suspend_turn(self, request: SuspendRequest) -> Outcome[SuspendedInteraction]:
        target = request.call.tool_call
        record = self._record(request.call, target.arguments, "awaiting_interaction", 0)
        continuation = deepcopy(request.continuation)
        for item in continuation["pending"]:
            item["tool_call_id"] = record.id if item["tool_use_id"] == target.id else None
        create = InteractionRequestCreate(
            kind=request.kind,
            request_payload=turn_scripts._request_payload(self.sync, request),
            tool_call_id=record.id,
            tool_use_id=target.id,
        )
        if request.existing_suspension_id is None:
            suspension, created = await self.interactions.create_suspension_with_request(
                request.session_id, request.turn_id, continuation, {"mode": "sequential"}, create
            )
        else:
            suspension, created = await self.interactions.continue_suspension_with_request(
                request.existing_suspension_id, continuation, create
            )
        await self._end_turn(request.turn_id, "awaiting_interaction", None)
        interaction = SuspendedInteraction(
            session_id=request.session_id,
            suspension_id=suspension.id,
            request_id=created.id,
            kind=created.kind,
            request_payload=dict(created.request_payload),
            schema_version=created.schema_version,
        )
        return Outcome(interaction, events=(interaction.event(),))

    async def _w_publish_decided_result(
        self,
        session_id: int,
        turn_id: UUID,
        tool_use_id: str,
        source: str | None,
        offset: int | None,
    ) -> Outcome[None]:
        """决定写下的结果在事件流里补发一次（真实脚本还把 offset 记作结果行的落库水位，内存现场不记水位）。"""
        for message in reversed(self.store.messages):
            if message.turn_id != turn_id or message.role != "tool":
                continue
            result = ToolResult.from_content(message.content)
            if result.tool_call_id != tool_use_id:
                continue
            event = StreamEvent.tool_result(
                MAIN,
                session_id,
                ToolInfo(
                    id=result.tool_call_id,
                    name=result.tool_name,
                    output=result.content,
                    is_error=result.is_error,
                    source=source,
                ),
            )
            event.sequence = offset
            return Outcome(None, events=(event,))
        raise AgentException.message("本回合缺少该工具调用的结果", {"tool_use_id": tool_use_id})

    async def _w_resume_turn_running(
        self,
        session_id: int,
        turn_id: UUID,
        suspension_id: UUID,
    ) -> Outcome[None]:
        await self.interactions.mark_suspension_resolved(suspension_id)
        return Outcome(None)

    # ---- 人工交互的决定与恢复（runtime/scripts/interaction.py） ----

    async def _r_interaction_turn(self, session_id: int, request_id: UUID) -> UUID:
        return self._request(request_id).turn_id

    async def _w_decide_interaction(
        self, decision: interaction_scripts.DecisionInput
    ) -> Outcome[interaction_scripts.Decided]:
        """只解释工具审批：校验与规范化走真实写法（normalize_decision 在同步会话替身上执行），批准记下审批后的
        入参，拒绝写结果；决定之后轮次回到待认领。重放同一响应什么都不改。"""
        request = self._request(decision.request_id)
        assert request.kind == "tool_approval", "内存工作单元只解释工具审批的决定"
        normalized = interaction_scripts.normalize_decision(self.sync, request, decision)
        turn = await self.store.get_turn_required(request.turn_id)
        decided = interaction_scripts.Decided(turn.id, decision.session_id, 0)
        if request.status == "resolved":
            assert request.response_payload == normalized, "内存工作单元不解释不同响应的重放"
            replay = interaction_scripts.Decided(turn.id, decision.session_id, 0, replay=True)
            return Outcome(replay)
        request.status, request.response_payload = "resolved", normalized
        suspension = self.interactions.suspension
        suspension.status = "resuming"
        item = suspension.continuation_payload["pending"][0]
        record = self.records[item["tool_call_id"]]
        if normalized["decision"] == "deny":
            message = normalized.get("message") or "用户拒绝执行该工具调用。"
            record.status, record.error_message = "rejected", message
            result = ToolResult(
                tool_call_id=item["tool_use_id"],
                tool_name=item["tool_name"],
                arguments=item["input"],
                content=message,
                is_error=True,
            )
            await self.store.add_message(
                turn.session_id, "tool", result.to_content(), turn_id=turn.id
            )
        elif normalized.get("updated_input") is not None:
            item["input"] = normalized["updated_input"]
        turn.status = "queued"
        return Outcome(decided, wake=(WakeHint("turn", turn.id),))

    async def _r_load_interaction_batch(
        self, turn_id: UUID
    ) -> interaction_scripts.InteractionBatch | None:
        suspension = self.interactions.suspension
        if suspension is None or suspension.turn_id != turn_id or suspension.status != "resuming":
            return None
        continuation = suspension.continuation_payload
        calls = tuple(
            ToolCall(
                id=item["tool_use_id"], tool_name=item["tool_name"], arguments=item["input"]
            )
            for item in continuation["pending"]
        )
        approved = None
        record = self.records.get(continuation["pending"][0]["tool_call_id"])
        if record is not None and record.status == "awaiting_interaction":
            payload = self.interactions.request.response_payload or {}
            scope = None
            if payload.get("decision") == "always_allow":
                scope = payload.get("always_scope", "session")
            approved = interaction_scripts.ApprovedCall(calls[0], scope)
        return interaction_scripts.InteractionBatch(
            suspension_id=suspension.id,
            assistant_message_id=continuation["assistant_message_id"],
            tool_calls=calls,
            done_ids=tuple(continuation.get("done_tool_use_ids", [])),
            approved=approved,
            budget_state=continuation.get("tool_budget"),
            expected_routes=dict(continuation.get(interaction_scripts.ROUTES_KEY) or {}),
        )

    async def _w_grant_always_allow(
        self, session_id: int, workspace_id: int, tool_name: str, scope: str
    ) -> Outcome[None]:
        self.granted.append((tool_name, scope))
        return Outcome(None)

    def _request(self, request_id: UUID) -> Any:
        request = self.interactions.request
        if request is None or request.id != request_id:
            raise AgentException.message("人工交互请求不存在")
        return request

    async def _w_complete_turn(
        self,
        session_id: int,
        turn_id: UUID,
        completed_message_id: int,
        memory: Any,
        memory_turn: Any,
    ) -> Outcome[Any]:
        turn = await self.store.get_turn_required(turn_id)
        turn.status, turn.completed_message_id = "completed", completed_message_id
        turn.end_reason = "completed"
        ticket = None
        if memory is not None:
            ticket = memory.on_turn_completed(self.sync, memory_turn)
        return Outcome(ticket)

    async def _w_fail_turn(self, session_id: int, turn_id: UUID) -> Outcome[None]:
        await self._pair_dangling(session_id, turn_id, None)
        await self._end_turn(turn_id, "failed", "failed")
        return Outcome(None)

    async def _w_abandon_turn(
        self,
        session_id: int,
        turn_id: UUID,
        uncertain_tool_use_id: str,
    ) -> Outcome[None]:
        await self._pair_dangling(session_id, turn_id, uncertain_tool_use_id)
        await self._end_turn(turn_id, "needs_attention", "needs_attention")
        return Outcome(None)

    # ---- 工具调用的账本与结果行 ----

    async def _w_record_call_result(
        self, call: RunCall, output: Any, offset: int | None
    ) -> Outcome[None]:
        return Outcome(None, events=await self._append_result(call, output, offset))

    async def _w_reject_call(
        self,
        call: RunCall,
        input_args: dict[str, Any],
        message: str,
        offset: int | None,
    ) -> Outcome[None]:
        record = self._record(call, input_args, "failed", 0)
        record.error_message = message
        output = ToolOutput.ok(message)
        return Outcome(None, events=await self._append_result(call, output, offset))

    async def _w_start_call(
        self,
        call: RunCall,
        input_args: dict[str, Any],
        existing: LedgerEntry | None,
    ) -> Outcome[LedgerTicket]:
        if existing is None:
            record = self._record(call, input_args, "running", 1)
        else:
            record = self.records[existing.record_id]
            record.status = "running"
            record.attempt += 1
            record.input_args = input_args
        return Outcome(LedgerTicket(record.id, record.attempt))

    async def _w_finish_call(
        self,
        call: RunCall,
        ticket: LedgerTicket,
        output: Any,
        offset: int | None,
    ) -> Outcome[None]:
        self._settle(self.records[ticket.record_id], output)
        return Outcome(None, events=await self._append_result(call, output, offset))

    async def _w_fail_call(
        self,
        call: RunCall,
        input_args: dict[str, Any],
        message: str,
        ticket: LedgerTicket | None,
        existing: LedgerEntry | None,
        offset: int | None,
    ) -> Outcome[None]:
        error = ToolOutput.error(message)
        if ticket is not None:
            record = self.records[ticket.record_id]
        elif existing is not None:
            record = self.records[existing.record_id]
        else:
            record = self._record(call, input_args, "running", 0)
        self._settle(record, error)
        return Outcome(None, events=await self._append_result(call, error, offset))

    async def _w_settle_call(
        self,
        call: RunCall,
        input_args: dict[str, Any],
        output: Any,
        offset: int | None,
    ) -> Outcome[None]:
        self._settle(self._record(call, input_args, "running", 0), output)
        return Outcome(None, events=await self._append_result(call, output, offset))

    async def _w_settle_awaiting_call(
        self, call: RunCall, record_id: int, output: Any, offset: int | None
    ) -> Outcome[None]:
        record = self.records[record_id]
        assert record.status == "awaiting_interaction"
        record.status = "rejected" if output.is_error else "succeeded"
        return Outcome(None, events=await self._append_result(call, output, offset))

    async def _w_settle_recorded_call(
        self, call: RunCall, entry: LedgerEntry, offset: int | None
    ) -> Outcome[None]:
        return Outcome(None, events=await self._append_result(call, entry.to_output(), offset))

    async def _w_apply_call(
        self,
        call: RunCall,
        input_args: dict[str, Any],
        existing: LedgerEntry | None,
        tool: Any,
        args: Any,
        ctx: Any,
        offset: int | None,
    ) -> Outcome[Any]:
        applied = tool.apply(self.sync, args, ctx)
        if existing is None:
            record = self._record(call, input_args, "running", 1)
        else:
            record = self.records[existing.record_id]
        self._settle(record, applied.value)
        result = await self._append_result(call, applied.value, offset)
        return Outcome(applied.value, events=(*result, *applied.events), wake=applied.wake)

    # ---- 内部 ----

    def _record(self, call: RunCall, input_args: dict[str, Any], status: str, attempt: int) -> Any:
        key = call.ledger.key
        record = SimpleNamespace(
            id=len(self.records) + 1,
            session_id=call.ledger.session_id,
            tool_name=call.ledger.tool_name,
            input_args=input_args,
            status=status,
            output_data=None,
            error_message=None,
            run_id=key.run_id if key else None,
            caller_key=key.caller_key if key else None,
            tool_use_id=key.tool_use_id if key else None,
            replay=call.ledger.replay.value,
            attempt=attempt,
            message_id=call.ledger.message_id,
            agent_id=call.ledger.agent_id,
            source=call.ledger.source,
        )
        self.records[record.id] = record
        return record

    @staticmethod
    def _settle(record: Any, output: Any) -> None:
        if output.is_error:
            record.status = "failed"
            record.error_message = output.text
        else:
            record.status = "succeeded"
            record.output_data = output.text

    async def _append_result(
        self, call: RunCall, output: ToolOutput, offset: int | None
    ) -> tuple[BusEvent, ...]:
        """结果行写进内存会话（只有 lead 的），交回与真实脚本同一个 tool_result 事件。"""
        target = call.target
        if isinstance(target, TurnResults):
            await self.store.add_message(
                target.session_id,
                "tool",
                call.result_content(output),
                turn_id=target.turn_id,
                stream_offset=offset,
            )
        return result_events(call, output, offset)

    async def _pair_dangling(
        self, session_id: int, turn_id: UUID, uncertain_tool_use_id: str | None
    ) -> None:
        rows = [
            {"role": message.role, "content": message.content}
            for message in self.store.messages
            if message.turn_id == turn_id
        ]
        _, dangling = dangling_tool_calls(rows)
        for call in dangling:
            text = UNEXECUTED_TOOL_RESULT
            if call.id == uncertain_tool_use_id:
                text = INTERRUPTED_TOOL_RESULT
            result = ToolResult(
                tool_call_id=call.id,
                tool_name=call.tool_name,
                arguments=call.arguments,
                content=text,
                is_error=True,
            )
            await self.store.add_message(session_id, "tool", result.to_content(), turn_id=turn_id)

    async def _end_turn(self, turn_id: UUID, status: str, end_reason: str | None) -> None:
        """轮次进入挂起或终态（会话的运行态随之派生）；挂起没有终态原因。"""
        turn = await self.store.get_turn_required(turn_id)
        turn.status, turn.end_reason = status, end_reason

    def _snapshot_id(self, session_id: int) -> int | None:
        latest = None
        for index, snapshot in enumerate(self.store.snapshots, start=1):
            if snapshot.session_id == session_id:
                latest = index
        return latest

    # ---- 子代理运行记录（runtime/scripts/subagent.py） ----

    async def _w_open_subagent_run(self, start: SubAgentRunStart) -> Outcome[int]:
        for run in self.subagent_runs.values():
            if run.parent == start.parent and run.status == "running":
                run.status = "interrupted"
        run_id = len(self.subagent_runs) + 1
        self.subagent_runs[run_id] = SimpleNamespace(
            id=run_id,
            parent=start.parent,
            member_name=start.member_name,
            agent_id=start.agent_id,
            status="running",
            report=None,
            error=None,
            stream_offset=None,
        )
        return Outcome(run_id)

    async def _w_finish_subagent_run(
        self, run_id: int, report: str | None, error: str | None, stream_offset: int | None
    ) -> Outcome[bool]:
        run = self.subagent_runs[run_id]
        if run.status != "running":
            return Outcome(False)
        run.status = "succeeded" if report is not None else "failed"
        run.report, run.error, run.stream_offset = report, error, stream_offset
        return Outcome(True)

    def _parent_states(self, run_id: UUID, caller_key: str) -> dict[str, ParentCallState]:
        """按父调用取最近一次运行的现状；内存现场不记子运行的账本，没有已执行的效果。"""
        states: dict[str, ParentCallState] = {}
        for run in self.subagent_runs.values():
            if run.parent.run_id != run_id or run.parent.caller_key != caller_key:
                continue
            states[run.parent.tool_use_id] = ParentCallState(
                status=run.status,
                report=run.report if run.status == "succeeded" else None,
                member_name=run.member_name,
                unsafe_effects=False,
                stream_offset=run.stream_offset,
            )
        return states

    # ---- Workflow 回合（runtime/scripts/workflow.py） ----

    async def _r_load_workflow_turn(self, session_id: int, turn_id: UUID) -> WorkflowTurnStart:
        start = await self._r_load_turn_start(session_id, turn_id)
        turn = await self.store.get_turn_required(turn_id)
        question = next(m.content for m in self.store.messages if m.id == turn.started_message_id)
        caller = ToolCaller.workflow(turn_id)
        return WorkflowTurnStart(
            session=start.session,
            question=question,
            plan=self.workflow_plans.get(turn_id),
            members=self._parent_states(caller.run_id, caller.caller_key),
            watermark=0,
        )

    async def _w_freeze_workflow_plan(
        self, session_id: int, turn_id: UUID, workflow_id: int, workspace_id: int
    ) -> Outcome[WorkflowPlan]:
        plan = self.workflow_plans.get(turn_id)
        if plan is None:
            plan = self.workflow_plans[turn_id] = self.workflows[workflow_id]
        return Outcome(plan)

    async def _w_record_workflow_route(
        self, turn_id: UUID, agent_id: int, stream_offset: int | None
    ) -> Outcome[None]:
        plan = self.workflow_plans[turn_id]
        if plan.routed_agent_id is None:
            self.workflow_plans[turn_id] = replace(plan, routed_agent_id=agent_id)
        return Outcome(None)

    async def _w_record_workflow_merge(
        self, turn_id: UUID, agent_ids: tuple[int, ...], stream_offset: int | None
    ) -> Outcome[None]:
        plan = self.workflow_plans[turn_id]
        if plan.merge_agent_ids is None:
            self.workflow_plans[turn_id] = replace(plan, merge_agent_ids=tuple(agent_ids))
        return Outcome(None)

    async def _w_complete_workflow_turn(
        self, session_id: int, turn_id: UUID, final: AssistantReply
    ) -> Outcome[None]:
        message = await self.store.add_message(
            session_id,
            "assistant",
            final.content,
            turn_id=turn_id,
            provider=final.provider,
            model=final.model,
        )
        turn = await self.store.get_turn_required(turn_id)
        turn.status, turn.completed_message_id = "completed", message.id
        turn.end_reason = "completed"
        return Outcome(None)

    async def _w_end_workflow_turn(
        self, session_id: int, turn_id: UUID, end_reason: str
    ) -> Outcome[None]:
        for run in self.subagent_runs.values():
            if run.parent.run_id == turn_id and run.status == "running":
                run.status = "interrupted"
        status = "needs_attention" if end_reason == "needs_attention" else "failed"
        await self._end_turn(turn_id, status, end_reason)
        return Outcome(None)

