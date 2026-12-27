"""用专用 PostgreSQL 邮箱验证批量分派、异步交付、重试和中断恢复。"""

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager, suppress
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import pytest
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from core.errors import AgentException, DatabaseTimeoutError
from harness.domain.execution import ExecutionTarget
from harness.domain.messages import ArtifactReference, AssistantMessage, UserMessage
from harness.domain.tool import ToolCaller
from runtime import team_delegation
from runtime.team import TeamRuntime
from runtime.team_delegation import (
    MemberJob,
    TeamNeedsAttention,
    post_team_jobs,
    start_mailbox,
    stop_pending,
)
from session.models import SessionRecord
from session.service import SessionService, SessionView, list_session_turns, session_view
from team.service import ActivationLaunch, AssignmentReceipt, CycleOutcome, TeamService
from team_definition.service import TeamLaunchRoster
from tests.test_mailbox_scope import _TABLES, _create_turn
from tests.test_team_roster_switch import _database
from tools.models import ToolCallRecord


class _Delegation:
    """只替换模型和进程内调度。成员用独立事务收信、写入历史并寄回正式回执。"""

    def __init__(
        self,
        db: AsyncSession,
        sessions: async_sessionmaker[AsyncSession],
        session: SessionView,
        turn_id: UUID,
        roster: TeamLaunchRoster,
        jobs: tuple[MemberJob, ...],
    ) -> None:
        self.db = db
        self.sessions = sessions
        self.session = session
        self.turn_id = turn_id
        self.roster = roster
        self.jobs = jobs
        self.read = AsyncMock()
        self.runtime = AsyncMock(spec=TeamRuntime)
        self.runtime.launch_activation.side_effect = self.launch
        self.tasks: dict[UUID, asyncio.Task[None]] = {}
        self.inboxes: dict[str, list[UserMessage]] = {}
        self.answers: dict[str, str | BaseException] = {}
        self.received = asyncio.Event()
        self.release = asyncio.Event()
        self.release.set()

    async def launch(self, launch: ActivationLaunch) -> None:
        result = self.answers.get(launch.member_name, f"{launch.member_name}交付")
        if isinstance(result, BaseException):
            raise result
        self.tasks[launch.activation_id] = asyncio.create_task(self._receive(launch, result))

    async def _receive(self, launch: ActivationLaunch, report: str) -> None:
        member_id, activation_id = launch.member_id, launch.activation_id
        async with self.sessions.begin() as db:
            team = TeamService(db)
            inbox = await team.begin_round(member_id, activation_id, identity=launch.member_name)
        self.inboxes[launch.member_name] = [
            UserMessage.from_content(body) for _, body in inbox.rows
        ]
        if all(job.assignment.name in self.inboxes for job in self.jobs):
            self.received.set()
        await self.release.wait()
        async with self.sessions.begin() as db:
            team = TeamService(db)
            body = AssistantMessage.from_turn(report, []).to_content()
            await team.append_history(member_id, activation_id, [("assistant", body)])
            await team.end_cycle(member_id, activation_id, report=report, last_cycle=False)

    async def post(
        self, *, retry_failed: bool = False, read_only: bool = False,
    ) -> None:
        await post_team_jobs(
            self.db,
            session=self.session,
            turn_id=self.turn_id,
            roster=self.roster,
            jobs=self.jobs,
            retry_failed=retry_failed,
            read_only=read_only,
        )
        await self.db.commit()

    async def collect(self) -> dict[str, AssignmentReceipt]:
        """只推进一次现有激活，完成后从独立事务核实邮箱回信。"""
        async with asyncio.timeout(10):
            tasks = await start_mailbox(self.db, self.turn_id, self.runtime)
            for task in tasks:
                await task
            async with self.sessions() as observer:
                return await TeamService(observer).assignment_receipts(self.turn_id)


@asynccontextmanager
async def _delegation(
    monkeypatch: pytest.MonkeyPatch, *, shared_agent: bool = True,
) -> AsyncIterator[_Delegation]:
    async with _database(*_TABLES) as sessions, sessions() as db:
        turn, progress = await _create_turn(db, temporary=True, shared_agent=shared_agent)
        target = ExecutionTarget.from_dict(turn.execution_target)
        assert target is not None
        roster = TeamLaunchRoster.read_snapshot(target.id, turn.execution_target)
        assert roster is not None
        record = await db.get(SessionRecord, turn.session_id)
        view = session_view(record, "running").with_execution(target, temporary=True)
        file = ArtifactReference(uuid4(), "图纸.png", "image/png")
        jobs = []
        for item in progress.members:
            if item.stage == "work":
                question = UserMessage(f"内部材料：{item.task}", (file,))
                jobs.append(MemberJob(item, question))
        await db.commit()
        case = _Delegation(db, sessions, view, turn.id, roster, tuple(jobs))
        monkeypatch.setattr(team_delegation, "read_runtime_config", case.read)
        monkeypatch.setattr(team_delegation, "local_execution_task", case.tasks.get)
        try:
            yield case
        finally:
            for task in case.tasks.values():
                if not task.done():
                    task.cancel()
            for task in case.tasks.values():
                with suppress(asyncio.CancelledError):
                    await task


def test_rollback_leaves_no_mail_or_activation(monkeypatch: pytest.MonkeyPatch) -> None:
    async def run() -> None:
        async with _delegation(monkeypatch) as case:
            await post_team_jobs(
                case.db,
                session=case.session,
                turn_id=case.turn_id,
                roster=case.roster,
                jobs=case.jobs,
            )
            team = TeamService(case.db)
            assert len(await team.active_mailbox_runs(case.turn_id)) == 2
            async with case.sessions() as observer:
                assert not await TeamService(observer).mailbox_progress(case.turn_id)
            await case.db.rollback()
            assert not await start_mailbox(case.db, case.turn_id, case.runtime)
            assert not await team.mailbox_progress(case.turn_id)
            case.runtime.launch_activation.assert_not_awaited()

    asyncio.run(run())


def test_same_agent_in_two_roles_receives_committed_mail_and_replays_only_receipts(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def run() -> None:
        async with _delegation(monkeypatch) as case:
            first, second = (job.assignment for job in case.jobs)
            assert first.agent_id == second.agent_id
            case.release.clear()
            await case.post(read_only=True)
            case.runtime.launch_activation.assert_not_awaited()
            team = TeamService(case.db)
            queued = await team.active_mailbox_runs(case.turn_id)
            assert len(queued) == 2 and all(run.status == "queued" for run in queued)
            async with asyncio.timeout(5):
                pending = await start_mailbox(case.db, case.turn_id, case.runtime)
                assert len(pending) == 2 and pending == set(case.tasks.values())
                await case.received.wait()
            async with case.sessions() as observer:
                observed = TeamService(observer)
                active = await observed.active_mailbox_runs(case.turn_id)
                assert len(active) == 2 and all(item.status == "running" for item in active)
                assignments = await observed.mailbox_progress(case.turn_id)
                assert [mail.recipient for mail in assignments] == [first.name, second.name]
                assert all(mail.message_type == "assignment" and mail.read for mail in assignments)
                receipts = await observed.assignment_receipts(case.turn_id)
                assert len(receipts) == 2
                assert all(
                    item.status == "running" and not item.report for item in receipts.values()
                )
            # 负责人再次推进时返回同一批等待句柄，成员尚未交付也不会重新启动。
            assert await start_mailbox(case.db, case.turn_id, case.runtime) == pending
            case.release.set()
            async with asyncio.timeout(5):
                for task in pending:
                    await task
            receipts = await team.assignment_receipts(case.turn_id)
            expected = {item.assignment_id: f"{item.name}交付" for item in (first, second)}
            assert {key: item.report for key, item in receipts.items()} == expected
            assert all(item.status == "succeeded" for item in receipts.values())
            case.read.assert_awaited_once_with(case.db, case.session.workspace_id, first.agent_id)
            launches = [entry.args[0] for entry in case.runtime.launch_activation.await_args_list]
            assert len({launch.member_id for launch in launches}) == 2
            assert all(launch.read_only and launch.turn_id == case.turn_id for launch in launches)
            for job in case.jobs:
                item = job.assignment
                _, inbox = case.inboxes[item.name]
                assert job.question.text in inbox.text and inbox.artifacts == job.question.artifacts
            before = await team.mailbox_progress(case.turn_id)
            assert [mail.message_type for mail in before] == [
                "assignment", "assignment", "idle_notification", "idle_notification",
            ]
            await team.claim_turn_replies(case.turn_id)
            await case.db.commit()
            await case.post(retry_failed=True)
            assert await case.collect() == receipts
            assert case.runtime.launch_activation.await_count == 2
            assert case.read.await_count == 1
            after = await team.mailbox_progress(case.turn_id)
            assert [mail.id for mail in after] == [mail.id for mail in before]
            assert all(mail.read for mail in after)

    asyncio.run(run())


def test_next_assignment_starts_before_the_first_reply(monkeypatch: pytest.MonkeyPatch) -> None:
    async def run() -> None:
        async with _delegation(monkeypatch) as case, asyncio.timeout(10):
            first, second = case.jobs
            case.release.clear()
            case.jobs = (first,)
            await case.post()
            first_tasks = await start_mailbox(case.db, case.turn_id, case.runtime)
            await case.received.wait()
            assert len(first_tasks) == 1
            case.received.clear()
            case.jobs = (first, second)
            await case.post()
            both = await start_mailbox(case.db, case.turn_id, case.runtime)
            await case.received.wait()
            assert len(both) == 2 and first_tasks < both
            assert case.runtime.launch_activation.await_count == 2
            messages = await TeamService(case.db).mailbox_progress(case.turn_id)
            assert [mail.recipient for mail in messages] == [
                first.assignment.name, second.assignment.name,
            ]
            case.release.set()
            for task in both:
                await task
            receipts = await TeamService(case.db).assignment_receipts(case.turn_id)
            assert len(receipts) == 2
            assert all(
                item.status == "succeeded" and item.attempts == 1 for item in receipts.values()
            )

    asyncio.run(run())


@pytest.mark.parametrize("field", ["name", "agent_id", "role", "assignment_id"])
def test_whole_batch_rejected_before_dispatch_for_bad_or_duplicate_identity(
    monkeypatch: pytest.MonkeyPatch, field: str,
) -> None:
    async def run() -> None:
        async with _delegation(monkeypatch) as case:
            first, second = case.jobs
            changes = {"name": "名单外", "role": "冒用", "agent_id": uuid4()}
            changes["assignment_id"] = first.assignment.assignment_id
            modified = second.assignment.model_copy(update={field: changes[field]})
            case.jobs = (first, replace(second, assignment=modified))
            with pytest.raises(AgentException) as error:
                await case.post()
            assert error.value.status_code == 409
            case.read.assert_not_awaited()
            case.runtime.launch_activation.assert_not_awaited()
            assert not await TeamService(case.db).mailbox_progress(case.turn_id)

    asyncio.run(run())


def test_unavailable_member_prevents_any_delivery(monkeypatch: pytest.MonkeyPatch) -> None:
    async def run() -> None:
        async with _delegation(monkeypatch, shared_agent=False) as case:
            case.read.side_effect = (None, AgentException.message("成员不可用", status_code=403))
            with pytest.raises(AgentException, match="成员不可用"):
                await case.post()
            assert case.read.await_count == 2
            case.runtime.launch_activation.assert_not_awaited()
            team = TeamService(case.db)
            assert not await team.active_mailbox_runs(case.turn_id)
            assert not await team.mailbox_progress(case.turn_id)

    asyncio.run(run())


@pytest.mark.parametrize("recover", [True, False], ids=["success", "limit"])
def test_explicit_retry_repeats_only_safe_failed_jobs_once(
    monkeypatch: pytest.MonkeyPatch, recover: bool,
) -> None:
    async def run() -> None:
        async with _delegation(monkeypatch) as case:
            failed, done = (job.assignment for job in case.jobs)
            case.answers[failed.name] = RuntimeError("成员启动内部错误")
            await case.post()
            original = await case.collect()
            assert original[failed.assignment_id].status == "failed"
            assert original[failed.assignment_id].report is None
            assert original[done.assignment_id].report == f"{done.name}交付"
            messages = await TeamService(case.db).list_messages(
                case.session.id, call=ToolCaller.lead(case.turn_id).key("读取"),
            )
            assert all("内部错误" not in message.content for message in messages)
            await case.post()
            assert await case.collect() == original
            assert case.runtime.launch_activation.await_count == 2
            case.answers[failed.name] = "重试成功" if recover else "  "
            await case.post(retry_failed=True)
            receipts = await case.collect()
            assert receipts[done.assignment_id] == original[done.assignment_id]
            retried = receipts[failed.assignment_id]
            assert retried.status == ("succeeded" if recover else "failed")
            assert retried.report == ("重试成功" if recover else None)
            await case.post(retry_failed=True)
            assert await case.collect() == receipts
            assert case.runtime.launch_activation.await_count == 3
            assert case.runtime.launch_activation.await_args.args[0].member_name == failed.name
            assert receipts[failed.assignment_id].attempts == 2
            assert receipts[done.assignment_id].attempts == 1

    asyncio.run(run())


@pytest.mark.parametrize("reply", ["已核对接口类型", " "], ids=["success", "failed"])
def test_follow_up_preserves_delivery_and_does_not_consume_an_attempt(
    monkeypatch: pytest.MonkeyPatch, reply: str,
) -> None:
    async def run() -> None:
        async with _delegation(monkeypatch) as case:
            case.jobs = case.jobs[:1]
            item = case.jobs[0].assignment
            await case.post()
            original = await case.collect()
            team = TeamService(case.db)
            assert not await team.claim_turn_replies(case.turn_id)
            await team.send(
                case.session.id, sender="lead", recipient=item.name, content="请再说明依据",
                message_type="message", call=ToolCaller.lead(case.turn_id).key("追问"),
            )
            await case.db.commit()
            case.answers[item.name] = reply
            assert await case.collect() == original
            assert "请再说明依据" in case.inboxes[item.name][-1].text
            assert case.runtime.launch_activation.await_count == 2
            assert case.runtime.launch_activation.await_args.args[0].read_only
            messages = await team.mailbox_progress(case.turn_id)
            expected_type = "idle_notification" if reply.strip() else "assignment_failed"
            assert messages[-1].message_type == expected_type and messages[-1].follow_up
            answer = reply.strip() or "本次追问未能取得有效回复"
            assert await team.claim_turn_replies(case.turn_id) == ((item.name, answer),)
            assert not await team.claim_turn_replies(case.turn_id)
            receipts = await team.assignment_receipts(case.turn_id)
            assert receipts[item.assignment_id].attempts == 1
            assert receipts[item.assignment_id].status == "succeeded"

    asyncio.run(run())


def test_recovery_starts_queued_assignment_without_reposting_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def run() -> None:
        async with _delegation(monkeypatch) as case:
            selected = case.jobs[1]
            case.jobs = (selected,)
            team = TeamService(case.db)
            work = [(selected.assignment, selected.question)]
            await team.assign_members(case.session.id, case.turn_id, work, read_only=True)
            (queued,) = await team.active_mailbox_runs(case.turn_id)
            await case.db.commit()
            member = selected.assignment
            await case.post()
            receipts = await case.collect()
            assert receipts[member.assignment_id].report == f"{member.name}交付"
            case.read.assert_not_awaited()
            case.runtime.launch_activation.assert_awaited_once()
            launch = case.runtime.launch_activation.await_args.args[0]
            assert launch.activation_id == queued.activation_id and launch.read_only
            messages = await team.mailbox_progress(case.turn_id)
            assert [mail.message_type for mail in messages] == [
                "assignment", "idle_notification",
            ]

    asyncio.run(run())


def test_retry_does_not_claim_unread_mail_from_an_unstarted_attempt(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """同一分工重试应隔离旧激活的未读指令和留言，只有周期交接才接续前驱收件。"""
    async def run() -> None:
        async with _delegation(monkeypatch) as case:
            job = case.jobs[0]
            item = job.assignment
            case.jobs = (job,)
            team = TeamService(case.db)
            original = [(item, UserMessage("首次材料"))]
            await team.assign_members(case.session.id, case.turn_id, original, read_only=False)
            (first,) = await team.active_mailbox_runs(case.turn_id)
            await team.send(
                case.session.id, sender="lead", recipient=item.name, content="首次补充",
                message_type="message", call=ToolCaller.lead(case.turn_id).key("补充"),
            )
            await team.stop_activation(first.activation_id, cancelled=False)
            await case.db.commit()
            await case.post(retry_failed=True)
            receipts = await case.collect()
            assert receipts[item.assignment_id].report == f"{item.name}交付"
            inbox = case.inboxes[item.name]
            assert all("首次" not in message.text for message in inbox)
            assert len(inbox) == 2 and job.question.text in inbox[1].text
            assert receipts[item.assignment_id].attempts == 2
            messages = await team.mailbox_progress(case.turn_id)
            assert len(messages) == 5
            assert not messages[0].read and not messages[1].read
            assert messages[3].read and messages[3].activation_id != first.activation_id

    asyncio.run(run())


@pytest.mark.parametrize("retry_failed", [False, True])
@pytest.mark.parametrize("handover", [False, True])
def test_unknown_tool_effect_prevents_dispatch_of_the_entire_batch(
    monkeypatch: pytest.MonkeyPatch, retry_failed: bool, handover: bool,
) -> None:
    async def run() -> None:
        async with _delegation(monkeypatch) as case:
            job = case.jobs[1]
            item = job.assignment
            team = TeamService(case.db)
            work = [(item, job.question)]
            await team.assign_members(case.session.id, case.turn_id, work, read_only=False)
            (pending,) = await team.active_mailbox_runs(case.turn_id)
            launch = await team.start_queued_activation(pending.activation_id)
            assert launch is not None
            actor = ToolCaller.teammate(launch.activation_id, launch.member_name)
            await team.begin_round(launch.member_id, actor.run_id, identity=item.name)
            effect = ToolCallRecord(
                session_id=case.session.id,
                run_id=actor.run_id,
                caller_key=actor.caller_key,
                tool_use_id="写入",
                tool_name="Write",
                replay="never",
                attempt=1,
            )
            case.db.add(effect)
            await case.db.flush()
            stopped = actor.run_id
            expected = ["assignment"]
            if handover:
                await team.send(
                    case.session.id, sender="lead", recipient=item.name, content="请核对",
                    message_type="message", call=ToolCaller.lead(case.turn_id).key("补充"),
                )
                end = await team.end_cycle(
                    launch.member_id, actor.run_id, report="中间进度", last_cycle=True,
                )
                assert end.outcome == CycleOutcome.HANDOVER
                (queued,) = await team.active_mailbox_runs(case.turn_id)
                stopped = queued.activation_id
                expected.append("message")
            await team.stop_activation(stopped, cancelled=True)
            await case.db.commit()
            with pytest.raises(TeamNeedsAttention) as error:
                await case.post(retry_failed=retry_failed)
            assert error.value.parent_id == item.assignment_id
            assert error.value.member == case.roster.members[1]
            case.read.assert_not_awaited()
            case.runtime.launch_activation.assert_not_awaited()
            messages = await team.mailbox_progress(case.turn_id)
            assert [mail.message_type for mail in messages] == [*expected, "assignment_failed"]
            assert messages[-1].follow_up is False
            if not handover:
                (summary,) = await SessionService(case.db).turn_summaries(case.session.id)
                (unknown,) = summary.unknown_calls
                assert unknown.run_id == actor.run_id and unknown.tool_name == "Write"

    asyncio.run(run())


def test_unknown_calls_merge_member_and_lead_ledgers_without_reading_unrelated_mail(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def run() -> None:
        async with _delegation(monkeypatch) as case:
            await case.post()
            await case.collect()
            team = TeamService(case.db)
            first, second = await team.repo.list_turn_activations(case.turn_id)
            (resident,) = await team.list_roster(case.session.id)
            unrelated = await team.repo.insert_queued_activation(resident)
            started = datetime.now(UTC)
            calls = (
                (case.turn_id, "lead", "Edit", 2),
                (first.id, "teammate:同名", "SendMessage", 1),
                (second.id, "teammate:接口", "Write", 3),
                (unrelated, "teammate:同名", "Read", 4),
            )
            for run_id, actor, tool, seconds in calls:
                record = ToolCallRecord(
                    session_id=case.session.id, run_id=run_id, caller_key=actor,
                    tool_use_id="相同调用编号", tool_name=tool, status="unknown",
                    input_args={"content": "追问正文"} if tool == "SendMessage" else {},
                    started_at=started + timedelta(seconds=seconds),
                )
                case.db.add(record)
            await case.db.commit()
            assert not await team.activation_turn_ids(uuid4(), [case.turn_id])
            monkeypatch.setattr(SessionService, "require_read_access", AsyncMock())
            (summary,) = await list_session_turns(
                case.db, case.session.id, case.session.user_id, case.session.workspace_id,
            )
            assert summary.turn_id == case.turn_id
            unknown = summary.unknown_tool_calls
            assert [call.tool_name for call in unknown] == ["SendMessage", "Edit", "Write"]
            assert [call.activation_id for call in unknown] == [first.id, None, second.id]
            assert all(call.sub_run_id is None for call in unknown)
            assert "追问正文" not in summary.model_dump_json()

    asyncio.run(run())


@pytest.mark.parametrize("started", [False, True], ids=["queued", "running"])
def test_cancellation_stops_all_activations_without_false_success(
    monkeypatch: pytest.MonkeyPatch, started: bool,
) -> None:
    async def run() -> None:
        async with _delegation(monkeypatch) as case:
            case.release.clear()
            await case.post()
            if started:
                async with asyncio.timeout(5):
                    pending = await start_mailbox(case.db, case.turn_id, case.runtime)
                    await case.received.wait()
                    assert len(pending) == 2
            await stop_pending(case.db, case.turn_id)
            if started:
                assert len(case.tasks) == 2
                assert all(task.cancelled() for task in case.tasks.values())
            else:
                case.runtime.launch_activation.assert_not_awaited()
            await stop_pending(case.db, case.turn_id)
            async with case.sessions() as observer:
                team = TeamService(observer)
                assert not await team.active_mailbox_runs(case.turn_id)
                runs = await team.repo.list_turn_activations(case.turn_id)
                assert [item.status for item in runs] == ["interrupted", "interrupted"]
                messages = await team.mailbox_progress(case.turn_id)
                assert [mail.message_type for mail in messages].count("assignment_failed") == 2
                assert not any(mail.message_type == "idle_notification" for mail in messages)

    asyncio.run(run())


@pytest.mark.parametrize("error", [DatabaseTimeoutError("超时"), SQLAlchemyError("连接失败")])
def test_database_error_aborts_batch_and_reclaims_activations(
    monkeypatch: pytest.MonkeyPatch, error: Exception,
) -> None:
    async def run() -> None:
        async with _delegation(monkeypatch) as case:
            case.release.clear()
            case.answers[case.jobs[1].assignment.name] = error
            await case.post()
            with pytest.raises(type(error)):
                await start_mailbox(case.db, case.turn_id, case.runtime)
            await stop_pending(case.db, case.turn_id)
            assert len(case.tasks) == 1 and all(task.cancelled() for task in case.tasks.values())
            async with case.sessions() as observer:
                team = TeamService(observer)
                assert not await team.active_mailbox_runs(case.turn_id)
                receipts = await team.assignment_receipts(case.turn_id)
                assert len(receipts) == 2 and all(not item.report for item in receipts.values())

    asyncio.run(run())
