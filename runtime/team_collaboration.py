"""一次用户 Team 回合的分工、交付、构建后复核与验收。"""

import asyncio
import logging
from collections.abc import Sequence
from dataclasses import replace
from typing import Any

from sqlalchemy.ext.asyncio import AsyncSession

from core.errors import AgentException
from core.event_bus import RunBus
from harness.domain.collaboration import (
    Assignment,
    Collaboration,
    TeamAcceptance,
    TeamPlan,
    report_excerpt,
)
from harness.domain.context import Context
from harness.domain.messages import UserMessage
from harness.domain.prompts.runs import render_execution_report
from harness.domain.prompts.team import (
    TEAM_ACCEPTANCE,
    TEAM_LEAD,
    TEAM_POLICY,
    render_acceptance_request,
    render_assignment_task,
    render_mail,
    render_plan_roster,
    render_team_reports,
    render_team_review,
    render_unread_supplements,
)
from harness.domain.team_evidence import TeamEvidence, has_code_patch
from runtime.collaboration_context import (
    CollaborationContext,
    load_collaboration_context,
    verify_collaboration_build,
)
from runtime.consultation import CONSULTATION_READ_TOOLS
from runtime.execution import commit_tool_batch, release_execution_slot
from runtime.operations.turn import read_active_plan
from runtime.team import TeamRuntime
from runtime.team_delegation import MemberJob, TeamNeedsAttention, post_team_jobs, start_mailbox
from runtime.turn_config import TurnConfiguration
from session.models import APPLICATION_DEVELOPMENT_KIND
from session.service import SessionService, TurnStart
from team.service import TeamService
from team_definition.service import TeamLaunchRoster

logger = logging.getLogger(__name__)

# 只用于澄清未确认时的工具边界和独答标记，不对用户输入做分类。
_READ_TOOLS = CONSULTATION_READ_TOOLS | {
    "TeamList", "ListMessages", "TeamWait", "Read", "Grep", "Glob", "AskUserQuestion",
    "application_catalog", "application_ontology_releases", "application_describe_draft",
    "application_wait_for_build",
    "application_runtime_get_page_context", "application_runtime_read", "get_canvas_elements",
    "get_canvas_diagnostics", "get_exploration_questions", "get_draft_detail",
    "search_mapping_sources", "get_mapping_context",
}
_DEVELOPMENT_WRITES = frozenset({"Write", "Edit", "Bash", "application_save_draft"})


class TeamTurn:
    """负责人串行保存主线进度。成员独立收发，交付只认本轮分工的邮箱回执。"""

    def __init__(
        self,
        db: AsyncSession,
        *,
        start: TurnStart,
        roster: TeamLaunchRoster,
        configuration: TurnConfiguration,
        runtime: TeamRuntime,
        bus: RunBus,
    ) -> None:
        self.db = db
        self.session = start.session
        self.turn_id = start.turn.id
        self.roster = roster
        self.configuration = configuration
        self.runtime = runtime
        self.team = TeamService(db)
        self.bus = bus
        self.sessions = SessionService(db)
        self.development = configuration.context_kind == APPLICATION_DEVELOPMENT_KIND
        self._reports: dict[str, str | None] = {}
        # 恢复时先处理已决定的工具，再请求主模型。此前的用户澄清也必须对审批生效。
        self._evidence = TeamEvidence.from_rows(start.rows())
        self._jobs: dict[str, MemberJob] = {}
        self._read_only: set[str] = set()
        self.state = start.turn.collaboration or Collaboration(
            team_name=roster.name,
            phase="lead_only",
            note="负责人独立处理本轮请求",
            members=tuple(
                Assignment(agent_id=item.agent_id, name=item.name, role=item.role)
                for item in roster.members
            ),
        )

    def tool_allowed(self, name: str) -> bool:
        """仅检查当前阶段和交付证据。原有工具权限、审批与版本校验仍按正常流程执行。"""
        if self.state.phase in ("blocked", "completed"):
            return False
        if self._evidence.clarification_pending and name not in _READ_TOOLS:
            return name in ("WritePlan", "ExitPlanMode")
        if name == "SendMessage":
            return self.state.phase != "lead_only"
        # Bash 也能改动文件。委派之后，修改工作副本和保存草稿须满足同一交付条件。
        if self.development and name in _DEVELOPMENT_WRITES and self.state.phase != "lead_only":
            return self.state.requires_changes and self._has_patch()
        return True

    async def lead_configuration(self) -> TurnConfiguration:
        """名单与工具整轮可用。派发后仍可独立工作、追问或给空闲席位追加任务。"""
        config = self.configuration
        tools = config.tools.without("TeamCreate", "TeamSpawn", "Agent")
        for name in ("TeamDelegate", "TeamWait"):
            if name in config.policies.names:
                tools = tools.with_tools(config.policies.get(name))
        if self.state.phase != "lead_only":
            await self._restore_reports()
        sections = (config.context_prompt, TEAM_POLICY, TEAM_LEAD, render_plan_roster(self.state))
        instruction = "\n\n".join(item for item in sections if item)
        gateway = replace(
            config.gateway,
            registry=tools,
            team_delegate=self.delegate,
            team_wait=self.wait,
            team_snapshot=lambda: self.state,
            team_tool_allowed=self.tool_allowed,
        )
        return replace(config, tools=tools, gateway=gateway, context_prompt=instruction)

    async def _materials(self) -> CollaborationContext:
        source = await load_collaboration_context(
            self.db,
            session=self.session,
            turn_id=self.turn_id,
            context_kind=self.configuration.context_kind,
        )
        await commit_tool_batch(self.db)
        if self.development and not source.paths:
            note = "未取得当前草稿的可读源码，已停止分派，请检查草稿文件"
            await self._publish(self.state.interrupted(note))
            raise AgentException.message(note)
        return source

    async def _restore_reports(self) -> None:
        """审批恢复只读原始交付。卡片摘要不能作为补丁或验收依据。"""
        missing = [
            item for item in (*self.state.members, *self.state.history)
            if item.status == "succeeded" and not self._reports.get(item.assignment_id)
        ]
        if not missing:
            return
        results = await self.team.assignment_receipts(self.turn_id)
        await commit_tool_batch(self.db)
        for item in missing:
            result = results.get(item.assignment_id)
            if result and result.status == "succeeded":
                self._reports[item.assignment_id] = result.report

    def _has_patch(self, state: Collaboration | None = None) -> bool:
        """只认当前分工实际交付的代码，旧澄清和审查意见均不能授权写入。"""
        state = state or self.state
        for item in (*state.members, *state.history):
            if item.stage != "work" or item.status != "succeeded":
                continue
            if has_code_patch(self._reports.get(item.assignment_id)):
                return True
        return False

    async def delegate(self, plan: TeamPlan) -> str:
        """仅在 Leader 调用时投递新增的分工，启动后立即交回主循环。"""
        if not self.tool_allowed("TeamDelegate"):
            raise AgentException.message("当前轮次不能派发任务", status_code=409)
        if self.state.phase != "lead_only":
            # 先处理已到的交付，本次追加工作也应计入尚未启动的审查范围。
            await self._collect()
        source = await self._materials()
        if source.team_evidence is not None:
            self._evidence = source.team_evidence
        state = plan.assign(
            self.state,
            development=self.development,
            available_paths=source.available_paths,
            edit_sequence=source.edit_sequence,
        )
        state = state.model_copy(update={"clarification_id": self._evidence.clarification_id})
        receipt = self._evidence.saved
        if self.development and receipt and (
            self.state.phase == "lead_only" or state.requires_changes
        ):
            # 负责人自行保存后也可以只邀请审查。原始保存和后续分析不授予新的写入权。
            changes = {
                "build_id": receipt.build_id,
                "build_status": self._evidence.build_status,
                "edit_sequence": receipt.expected_edit_sequence,
            }
            state = state.model_copy(update=changes)
        work = []
        for task in plan.tasks:
            item = state.members[task.seat - 1]
            if item.stage == "work":
                work.append(item)
        if work:
            read_only = bool(
                self.configuration.context_kind
                or state.clarification_id
                or not plan.requires_changes
                or await read_active_plan(self.db, self.session.id) is not None
            )
            await self._post(
                state, work, source, read_only=read_only,
                patch=self.development and plan.requires_changes,
            )
        elif not await self._start_reviews(state, source):
            # 只在还需等候工作或构建时预留分工。立即审查与分工信在同一事务提交。
            await self._publish(state)
        return self._status()

    def _status(self) -> str:
        lines = []
        for seat, member in enumerate(self.state.members, 1):
            if member.task:
                lines.append(f"{seat}. {member.name}（{member.stage}）：{member.status}")
        if not lines:
            return "当前没有已派发的任务。"
        return "本轮分工状态，交付以实际邮箱回执为准。\n" + "\n".join(lines)

    async def _post(
        self,
        state: Collaboration,
        members: list[Assignment],
        source: CollaborationContext,
        *,
        read_only: bool,
        patch: bool = False,
        review: str | None = None,
    ) -> None:
        jobs = []
        for member in members:
            task = render_assignment_task(member, patch=patch)
            paths = member.paths
            if review is not None:
                task += "\n" + review
                if self._evidence.saved:
                    paths = tuple(dict.fromkeys((*self._evidence.saved.changed_paths, *paths)))
            jobs.append(MemberJob(member, source.for_member(task, paths=paths)))
        await self._publish(state, jobs=tuple(jobs), read_only=read_only)

    async def _publish(
        self,
        state: Collaboration,
        *,
        jobs: tuple[MemberJob, ...] = (),
        read_only: bool = True,
        retry: bool = False,
    ) -> None:
        """冻结分工、邮件和激活同事务提交。任何失败均不覆盖旧交付，也不广播候选快照。"""
        try:
            event = await self.sessions.save_collaboration(self.turn_id, state)
            archived = state.history[len(self.state.history):]
            if archived:
                # 与 SendMessage 共用轮次锁，防止追问激活和重新分配同一席位并发提交。
                active = await self.team.active_mailbox_runs(self.turn_id)
                occupied = {run.assignment_id for run in active}
                if any(item.assignment_id in occupied for item in archived):
                    raise AgentException.message("该成员正在处理补充邮件，请等候回信后再派发")
            if jobs:
                await post_team_jobs(
                    self.db,
                    session=self.session,
                    turn_id=self.turn_id,
                    roster=self.roster,
                    jobs=jobs,
                    read_only=read_only,
                    retry_failed=retry,
                )
            await commit_tool_batch(self.db)
        except (asyncio.CancelledError, Exception):
            await self.db.rollback()
            raise
        self.state = state
        for job in jobs:
            key = job.assignment.assignment_id
            self._jobs[key] = job
            if read_only:
                self._read_only.add(key)
        await self.bus.emit(event)
        if jobs:
            await start_mailbox(self.db, self.turn_id, self.runtime)

    async def _collect(self) -> bool:
        """按分工 ID 只收取新交付。审批恢复及下一步反复检查都不会把旧交付注入第二次。"""
        state = self.state
        reports = []
        retries = []
        if any(item.status in ("pending", "running") for item in state.members):
            receipts = await self.team.assignment_receipts(self.turn_id)
            for seat, item in enumerate(state.members):
                if item.status not in ("pending", "running"):
                    continue
                key = item.assignment_id
                receipt = receipts.get(key)
                if receipt is None:
                    if item.stage == "review" and not item.attempts and key not in self._jobs:
                        continue
                    raise AgentException.message("无法核实团队分工的邮箱回执", status_code=409)
                if receipt.unsafe_effects:
                    raise TeamNeedsAttention(self.roster.members[seat], key)
                status = receipt.status
                if status in ("running", "queued"):
                    status = "running"
                elif status == "failed" and receipt.attempts < 2 and key in self._jobs:
                    retries.append(self._jobs[key])
                else:
                    self._reports[key] = receipt.report
                    reports.append((item.name, item.task, receipt.report))
                    self._jobs.pop(key, None)
                    self._read_only.discard(key)
                changes = {
                    "status": status,
                    "attempts": receipt.attempts,
                    "report": report_excerpt(receipt.report, review=item.stage == "review"),
                }
                state = state.with_member(item.model_copy(update=changes))

        mailbox = await self.team.mailbox_progress(self.turn_id)
        sections = []
        if reports:
            sections.append(render_team_reports(self.roster.name, reports))
        if any(mail.recipient == "lead" and not mail.read for mail in mailbox):
            missed = render_unread_supplements(mailbox)
            if missed:
                sections.append(missed)
            for sender, content in await self.team.claim_turn_replies(self.turn_id):
                sections.append(render_mail(sender, "message", content, None))
            mailbox = await self.team.mailbox_progress(self.turn_id)
        if sections:
            report = render_execution_report("\n\n".join(sections))
            await self.sessions.attach_execution_report(self.turn_id, report)
        if retries:
            for job in retries:
                key = job.assignment.assignment_id
                current = next(item for item in state.members if item.assignment_id == key)
                state = state.with_member(current.model_copy(update={"status": "pending"}))
                stage = "reviewing" if current.stage == "review" else "working"
                state = state.model_copy(update={"phase": stage, "mailbox": mailbox})
                await self._publish(
                    state, jobs=(job,), read_only=key in self._read_only, retry=True,
                )
            return bool(sections)

        state = state.model_copy(update={"mailbox": mailbox})
        active = [m for m in state.members if m.status in ("pending", "running")]
        work = [m for m in (*state.members, *state.history) if m.task and m.stage == "work"]
        if not any(m.stage == "work" for m in active):
            if work and not any(m.status == "succeeded" for m in work):
                note = "团队成员均未交付有效结果，已停止本轮执行"
                await self._publish(state.interrupted(note))
                raise AgentException.message(note)
            if state.requires_changes and not self._has_patch(state):
                note = "成员未提供带文件路径与实际变更的代码补丁，未写入草稿"
                await self._publish(state.interrupted(note))
                raise AgentException.message(note)
            if all(not m.attempts and m.assignment_id not in self._jobs for m in active):
                changes = {"phase": "integrating", "note": "负责人正在核对成员交付并整合结果"}
                state = state.model_copy(update=changes)
        if state != self.state:
            await self._publish(state)
        else:
            await commit_tool_batch(self.db)
        return bool(sections)

    async def _start_reviews(
        self, state: Collaboration, source: CollaborationContext | None = None,
    ) -> bool:
        """只派发负责人明确选择、且尚未投递的审查。新构建不会自动创建复审。"""
        pending = []
        for item in state.members:
            if item.status not in ("pending", "running"):
                continue
            if item.stage == "work":
                return False
            if not item.attempts and item.assignment_id not in self._jobs:
                pending.append(item)
        if not pending or self._evidence.clarification_pending:
            return False
        receipt = self._evidence.saved
        if (state.requires_changes or state.build_id is not None) and (
            not receipt or self._evidence.build_status != "succeeded"
            or state.build_id != receipt.build_id
        ):
            return False
        if source is None:
            source = await self._materials()
        if receipt and (
            source.edit_sequence != receipt.expected_edit_sequence
            or source.build_id != receipt.build_id
            or source.build_status != "succeeded"
        ):
            note = "草稿版本或构建已变更，未沿用旧构建进行审查"
            await self._publish(self.state.interrupted(note))
            raise AgentException.message(note, status_code=409)
        work = []
        for item in (*state.history, *state.members):
            if item.stage == "work" and item.status == "succeeded":
                work.append((item.name, item.task, self._reports.get(item.assignment_id)))
        review = render_team_review(
            render_team_reports(self.roster.name, work) if work else "",
            build_id=str(receipt.build_id) if receipt else None,
            edit_sequence=source.edit_sequence,
            changed=receipt.changed_paths if receipt else (),
            deleted=receipt.deleted_paths if receipt else (),
        )
        changes = {
            "phase": "reviewing",
            "note": "审查员正在核对最新构建与源码" if receipt else "审查员正在独立复核",
            "review_round": state.review_round + 1,
        }
        state = state.model_copy(update=changes)
        if receipt:
            pending = [
                item.model_copy(update={"review_build_id": receipt.build_id}) for item in pending
            ]
            for item in pending:
                state = state.with_member(item)
        await self._post(state, pending, source, read_only=True, review=review)
        return True

    async def _advance(self, *, wait: bool = False, first: bool = False) -> bool:
        """普通步骤只处理已到达的邮件。显式等信或收尾时才让出执行槽等待。"""
        if self.state.phase in ("lead_only", "completed", "blocked"):
            return False
        received = False
        while True:
            tasks = await start_mailbox(self.db, self.turn_id, self.runtime)
            received = await self._collect() or received
            started = await self._start_reviews(self.state)
            if not wait or (first and received):
                break
            if started or any(
                m.status == "pending" and m.assignment_id in self._jobs
                for m in self.state.members
            ):
                # 本次收信触发的重试或审查尚不在刚读出的等待集合中。
                continue
            if not tasks:
                # 收取期间可能发生周期交接、失败重试或队友互寄，最后核实一次。
                active = await self.team.active_mailbox_runs(self.turn_id)
                await commit_tool_batch(self.db)
                if not active:
                    break
                continue
            async with release_execution_slot():
                await asyncio.wait(tasks, timeout=1, return_when=asyncio.FIRST_COMPLETED)
        return received

    async def wait(self) -> str:
        """负责人主动等候下一次交付或来信，不阻止其余成员继续执行。"""
        await self._advance(wait=True, first=True)
        return self._status()

    async def settle(self) -> bool:
        """收尾和挂起前收齐在途回执。仅预留而未满足条件的审查无需等待。"""
        return await self._advance(wait=True)

    async def before_request(self, rows: Sequence[dict[str, Any]]) -> bool:
        """更新澄清和真实构建证据，非阻塞地将新交付交给下一次模型请求。"""
        evidence = TeamEvidence.from_rows(rows)
        self._evidence = evidence
        if self.state.phase in ("lead_only", "completed", "blocked"):
            return False
        if evidence.clarification_id and evidence.clarification_id != self.state.clarification_id:
            changes = {
                "note": "已收到用户补充，由负责人核实后续操作",
                "clarification_id": evidence.clarification_id,
                "build_id": None,
                "build_status": None,
            }
            await self._publish(self.state.model_copy(update=changes))
        receipt = evidence.saved
        if self.development and receipt:
            if not self.state.requires_changes and self.state.build_id != receipt.build_id:
                note = "保存回执与本轮分析分工不一致，无法确认修改"
                await self._publish(self.state.interrupted(note))
                raise AgentException.message(note, status_code=409)
            if (
                self.state.build_id != receipt.build_id
                or self.state.build_status != evidence.build_status
            ):
                build_changes = {
                    "build_id": receipt.build_id,
                    "build_status": evidence.build_status,
                    "edit_sequence": receipt.expected_edit_sequence,
                    "note": "已记录本轮草稿版本与构建状态",
                }
                await self._publish(self.state.model_copy(update=build_changes))
        return await self._advance()

    async def finish(self, answer: str) -> None:
        """独答不触发验收。协作只验收实际交付，独立复核以负责人明确安排的任务为准。"""
        state = self.state
        if state.phase == "lead_only":
            if self._evidence.successful_tools.issubset(_READ_TOOLS):
                await self.sessions.record_lead_reply(self.turn_id, self.roster.name)
            return
        # 验收进度提交后、最终消息写入前可能中断。恢复生成的新答复必须单独核实。
        if state.phase == "blocked":
            return
        if not answer.strip():
            await self._publish(state.interrupted("负责人未提供可核实的最终答复"))
            return
        receipt = self._evidence.saved
        verify_build = state.requires_changes or state.build_id is not None
        if verify_build and (
            receipt is None
            or receipt.build_id != state.build_id
            or receipt.expected_edit_sequence != state.edit_sequence
            or self._evidence.build_status != "succeeded"
            or state.build_status != "succeeded"
        ):
            note = "未取得对应版本的成功构建，不能标记为验证通过"
            if receipt is None:
                note = "未取得草稿保存回执，尚未验证修改"
            await self._publish(state.interrupted(note))
            return
        assignments = (*state.members, *state.history)
        delivered = [item for item in assignments if item.status == "succeeded"]
        if not delivered or any(not self._reports.get(item.assignment_id) for item in delivered):
            await self._publish(state.interrupted("缺少可核实的邮箱交付原件，无法完成验收"))
            return
        if any(item.status in ("pending", "running") for item in assignments):
            await self._publish(state.interrupted("尚有未完成的分工或审查，无法完成验收"))
            return

        prompt = render_acceptance_request(
            state, self._reports, answer, "\n".join(self._evidence.operations)
        )
        request = Context(
            instruction=TEAM_ACCEPTANCE,
            messages=(UserMessage(text=prompt),),
            output_type=TeamAcceptance,
        )
        model = self.configuration.require_model()
        review_settings = self.configuration.round_settings(self.session).for_usage(
            "team_review",
            session_id=self.session.id,
            turn_id=self.turn_id,
            agent_id=self.session.agent_id,
        )
        try:
            decisions = await model.client.complete_structured(request, review_settings)
            state = decisions.apply(state)
        except Exception:
            logger.exception("未能核实团队采纳结果", extra={"turn_id": self.turn_id})
            await self._publish(state.interrupted("未能确认逐项采纳情况，已保留原始交付"))
            return
        if not decisions.reviews_passed(state, self._reports):
            await self._publish(state.interrupted("审查未通过或尚未取得明确结论"))
            return
        if verify_build and receipt is not None:
            current = await verify_collaboration_build(
                self.db, self.session, self.turn_id,
                receipt.expected_edit_sequence, receipt.build_id,
            )
            if not current:
                note = "草稿版本或构建已变更，原审查结论已失效，需按最新草稿和对应构建重新复核"
                await self._publish(state.interrupted(note))
                return
        if not decisions.answer_supported:
            note = "现有交付和执行回执不足以支持答复中的结论，需重新核实完成范围"
            await self._publish(state.interrupted(note))
            return
        note = "负责人已逐项核对成员交付"
        if any(item.status in ("failed", "interrupted") for item in assignments):
            note += "，部分任务未能交付"
        await self._publish(state.model_copy(update={"phase": "completed", "note": note}))
