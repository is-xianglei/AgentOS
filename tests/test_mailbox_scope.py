"""用专用 PostgreSQL 库验证团队工具的可信身份、单轮邮箱隔离和跨事务回执。"""

import asyncio
import json
from datetime import UTC, datetime
from uuid import UUID, uuid4

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from core.errors import AgentException
from harness.adapters.tools.builtin.team import (
    ListMessagesInput,
    ListMessagesTool,
    SendMessageInput,
    SendMessageTool,
    TeamListInput,
    TeamListTool,
)
from harness.domain.collaboration import Assignment, Collaboration
from harness.domain.messages import ArtifactReference, AssistantMessage, UserMessage
from harness.domain.tool import ToolCaller, ToolContext
from sandbox.models import SandboxCommandRecord
from session.models import SessionRecord, SessionTurnRecord
from session.service import SessionService
from task.models import TaskRecord
from team.service import CycleOutcome, TeamService
from team_definition.service import TeamLaunchRoster, TeamRosterMember
from tests.test_team_roster_switch import _background_command, _database
from tools.models import ToolCallRecord

_TABLES = (SessionRecord, SessionTurnRecord, ToolCallRecord)


async def _create_turn(
    db: AsyncSession, *, temporary: bool, shared_agent: bool = True,
) -> tuple[SessionTurnRecord, Collaboration]:
    """前两席默认共用 Agent，第三席要等负责人进入审查阶段才接收任务。"""
    agent_id = uuid4()
    seats = (
        TeamRosterMember("同名", "开发", agent_id),
        TeamRosterMember("接口", "联调", agent_id if shared_agent else uuid4()),
        TeamRosterMember("审查员", "审查", uuid4()),
    )
    roster = TeamLaunchRoster(uuid4(), "开发团队", seats)
    default = roster
    if temporary:
        default = TeamLaunchRoster(uuid4(), "默认团队", (seats[0],))
    session = SessionRecord(
        id=uuid4(), user_id=uuid4(), workspace_id=uuid4(), team_definition_id=default.definition_id,
    )
    db.add(session)
    await db.flush()
    await TeamService(db).replace_roster(session.id, default, str(session.user_id))
    members = []
    for seat in seats:
        member = Assignment(
            agent_id=seat.agent_id,
            name=seat.name,
            role=seat.role,
            stage="review" if seat.role == "审查" else "work",
            task=f"负责{seat.role}",
            status="pending",
        )
        members.append(member)
    progress = Collaboration(
        team_name=roster.name, phase="working", note="", members=tuple(members),
    )
    target = {
        **roster.to_snapshot(),
        "id": str(roster.definition_id),
        "type": "team",
        "temporary": temporary,
    }
    turn = SessionTurnRecord(
        session_id=session.id,
        user_id=session.user_id,
        workspace_id=session.workspace_id,
        started_message_id=uuid4(),
        execution_target=target,
        collaboration=progress.model_dump(mode="json"),
    )
    db.add(turn)
    await db.flush()
    return turn, progress


def test_mail_tools_bind_sender_and_route_to_the_assigned_seat() -> None:
    """真实调用身份决定发件人，同 Agent 的两个席位有独立的收件人与执行记录。"""
    async def run() -> None:
        async with _database(*_TABLES) as sessions:
            async with sessions.begin() as db:
                turn, progress = await _create_turn(db, temporary=True)
                team = TeamService(db)
                first, second, reviewer = progress.members
                work = [(first, UserMessage("开发私有输入")), (second, UserMessage("联调私有输入"))]
                await team.assign_members(turn.session_id, turn.id, work, read_only=True)
                developer, peer = await team.active_mailbox_runs(turn.id)
                assert developer.assignment_id == first.assignment_id
                assert peer.assignment_id == second.assignment_id
                assert developer.activation_id != peer.activation_id
                actor = ToolCaller.teammate(developer.activation_id, first.name)
                with pytest.raises(AgentException) as queued:
                    await team.list_messages(turn.session_id, call=actor.key("尚未启动"))
                assert queued.value.status_code == 409
                launch = await team.start_queued_activation(developer.activation_id)
                assert launch is not None

            async with sessions.begin() as db:
                team = TeamService(db)
                ctx = ToolContext(
                    session_id=turn.session_id,
                    principal_name=first.name,
                    profile="teammate",
                    call=actor.key("发信"),
                    db=db,
                )
                roster = json.loads(await TeamListTool().run(TeamListInput(), ctx))
                assert {item["scope_turn_id"] for item in roster} == {str(turn.id)}
                seats = {item["name"]: item["id"] for item in roster}
                assert seats[first.name] == str(launch.member_id)
                assert seats[first.name] != seats[second.name]
                (resident,) = await team.list_roster(turn.session_id)
                assert resident.id != launch.member_id

                send = SendMessageTool()
                direct = SendMessageInput(sender="lead", recipient=second.name, content="核对参数")
                sent = json.loads(await send.run(direct, ctx))
                assert sent["sender"] == first.name and sent["recipient"] == second.name
                assert sent["sender_member_id"] == seats[first.name]
                assert sent["recipient_member_id"] == seats[second.name]
                assert sent["activation_id"] == str(peer.activation_id)
                assert sent["assignment_id"] == second.assignment_id
                broadcast = SendMessageInput(recipient="*", content="统一字段")
                assert json.loads(await send.run(broadcast, ctx)) == {"delivered": 1}
                note = SendMessageInput(recipient="lead", content="需要确认")
                sent = json.loads(await send.run(note, ctx))
                assert sent["recipient_member_id"] is None
                assert sent["activation_id"] == str(developer.activation_id)
                assert sent["assignment_id"] == first.assignment_id

                with pytest.raises(AgentException) as early:
                    await send.run(SendMessageInput(recipient=reviewer.name, content="审查"), ctx)
                assert early.value.status_code == 409
                active = await team.active_mailbox_runs(turn.id)
                assert [item.activation_id for item in active] == [
                    developer.activation_id, peer.activation_id,
                ]
                listed = await ListMessagesTool().run(ListMessagesInput(), ctx)
                assert "私有输入" not in listed and "核对参数" not in listed
                assert "private_payload" not in listed
                routes = [(mail["message_type"], mail["recipient"]) for mail in json.loads(listed)]
                assert routes == [
                    ("assignment", first.name),
                    ("assignment", second.name),
                    ("message", second.name),
                    ("broadcast", second.name),
                    ("message", "lead"),
                ]
                assert await team.list_messages(turn.session_id) == []
                assert not await team.lock_lead_mail(turn.session_id, 10)
                assert await team.claim_turn_replies(turn.id) == ((first.name, note.content),)
                assert not await team.claim_turn_replies(turn.id)
                receipts = await team.assignment_receipts(turn.id)
                assert receipts[first.assignment_id].report is None
                delivery = await team.send(
                    turn.session_id, sender="lead", recipient=first.name,
                    content="常驻成员消息", message_type="message",
                )
                (wake,) = delivery.wake
                regular = await team.start_queued_activation(wake.run_id)
                assert regular is not None and regular.member_id == resident.id
                ctx.call = ToolCaller.teammate(wake.run_id, first.name).key("常驻查信")
                (ordinary,) = json.loads(await ListMessagesTool().run(ListMessagesInput(), ctx))
                assert ordinary["turn_id"] is None and ordinary["content"] == "常驻成员消息"
                (own,) = json.loads(await TeamListTool().run(TeamListInput(), ctx))
                assert own["id"] == str(resident.id)

            async with sessions.begin() as db:
                team = TeamService(db)
                receiver = await team.start_queued_activation(peer.activation_id)
                assert receiver is not None and receiver.agent_id == launch.agent_id
                inbox = await team.begin_round(
                    receiver.member_id, peer.activation_id, identity="接口",
                )
                identity, task, direct_mail, broadcast_mail = inbox.rows
                assert identity == ("user", "接口")
                assert "联调私有输入" in task[1] and "开发私有输入" not in task[1]
                assert "核对参数" in direct_mail[1] and "统一字段" in broadcast_mail[1]
                mails = await team.mailbox_progress(turn.id)
                assert [mail.read for mail in mails] == [False, True, True, True, True]

    asyncio.run(run())


def test_invalid_identity_or_stage_cannot_use_the_turn_mailbox() -> None:
    async def run() -> None:
        async with _database(*_TABLES) as sessions, sessions.begin() as db:
            turn, progress = await _create_turn(db, temporary=False)
            team = TeamService(db)
            first, second, reviewer = progress.members
            work = [(first, UserMessage("开发"))]
            review = [(reviewer, UserMessage("检查交付"))]
            with pytest.raises(AgentException) as early:
                await team.assign_members(turn.session_id, turn.id, review, read_only=False)
            assert early.value.status_code == 409
            assert not await team.mailbox_progress(turn.id)
            await team.assign_members(turn.session_id, turn.id, work, read_only=True)
            (current,) = await team.active_mailbox_runs(turn.id)
            await team.start_queued_activation(current.activation_id)
            call = ToolCaller.teammate(current.activation_id, first.name).key("留言")
            wrong = ToolCaller.teammate(current.activation_id, second.name).key("查信")
            with pytest.raises(AgentException) as impostor:
                await team.list_messages(turn.session_id, call=wrong)
            assert impostor.value.status_code == 403
            with pytest.raises(AgentException) as unrelated:
                await team.list_members(uuid4(), call=call)
            assert unrelated.value.status_code == 409
            with pytest.raises(AgentException) as mismatch:
                await team.send(
                    turn.session_id, sender="lead", recipient=first.name,
                    content="代发", message_type="message", call=call,
                )
            assert mismatch.value.status_code == 403
            with pytest.raises(AgentException):
                await team.send(
                    turn.session_id, sender=first.name, recipient="lead",
                    content="虚假交付", message_type="idle_notification", call=call,
                )
            with pytest.raises(AgentException):
                await team.assign_members(turn.session_id, turn.id, work, read_only=True)
            assert len(await team.mailbox_progress(turn.id)) == 1
            assert len(await team.active_mailbox_runs(turn.id)) == 1

    asyncio.run(run())


def test_busy_recipient_rolls_back_the_entire_batch_without_stopping_resident_work() -> None:
    """第二个收件人已有普通任务，调用方即使捕获错误并提交也不能留下首位成员的半批工作。"""
    async def run() -> None:
        async with _database(*_TABLES) as sessions:
            async with sessions.begin() as db:
                turn, progress = await _create_turn(db, temporary=False)
                team = TeamService(db)
                first, busy, _ = progress.members
                delivery = await team.send(
                    turn.session_id, sender="lead", recipient=busy.name,
                    content="常驻任务", message_type="message",
                )
                (wake,) = delivery.wake
                work = [(first, UserMessage("开发")), (busy, UserMessage("联调"))]
                with pytest.raises(AgentException) as conflict:
                    await team.assign_members(turn.session_id, turn.id, work, read_only=False)
                assert conflict.value.status_code == 409

            async with sessions() as db:
                team = TeamService(db)
                assert not await team.mailbox_progress(turn.id)
                assert not await team.repo.list_turn_activations(turn.id)
                (active,) = await team.repo.list_activations(turn.session_id, 10)
                assert active.id == wake.run_id and active.status == "queued"
                (ordinary,) = await team.list_messages(turn.session_id)
                assert ordinary.recipient == busy.name and ordinary.read_at is None

    asyncio.run(run())


@pytest.mark.parametrize("temporary", [False, True], ids=["resident", "temporary"])
def test_turn_inbox_preserves_resident_work_and_receipts_across_approval(
    temporary: bool,
) -> None:
    """同名成员在单轮内只处理分工。负责人审批恢复时能重读已经签收的正式交付。"""
    async def run() -> None:
        async with _database(*_TABLES) as sessions:
            async with sessions.begin() as db:
                turn, progress = await _create_turn(db, temporary=temporary)
                team = TeamService(db)
                first, _, reviewer = progress.members
                resident = (await team.list_roster(turn.session_id))[0]
                ordinary = await team.repo.add_message(
                    turn.session_id, sender="lead", recipient=resident.name,
                    content="常驻未读消息", message_type="message",
                )
                old_rows = [("user", "常驻历史")]
                await team.repo.add_member_messages(resident, None, old_rows)
                task = TaskRecord(session_id=turn.session_id, subject="常驻待领任务")
                command = _background_command(turn.session_id)
                command.state = "exited"
                command.notice_state = "pending"
                command.finished_at = datetime.now(UTC)
                command.stdout_tail = "常驻后台输出"
                db.add_all([task, command])
                await db.flush()

                file = ArtifactReference(uuid4(), "数据.csv", "text/csv")
                question = UserMessage("内部开发指令", (file,))
                work = [(first, question)]
                await team.assign_members(turn.session_id, turn.id, work, read_only=True)
                (pending,) = await team.active_mailbox_runs(turn.id)
                run_id = pending.activation_id
                launch = await team.start_queued_activation(run_id)
                assert launch is not None and launch.read_only
                assert launch.turn_id == turn.id
                assert launch.assignment_id == UUID(first.assignment_id)
                assert (launch.member_id != resident.id) is temporary
                assert launch.member_name == resident.name and launch.agent_id == resident.agent_id
                member_id = launch.member_id
                assert not (await team.load_activation(run_id, member_id)).history
                (visible,) = await team.repo.lock_unread(turn.session_id, first.name, 10)
                assert visible.id == ordinary.id

            async with sessions.begin() as db:
                team = TeamService(db)
                inbox = await team.begin_round(member_id, run_id, identity="本轮身份")
                assert not inbox.task_events and len(inbox.rows) == 2
                assert inbox.rows[0] == ("user", "本轮身份")
                payload = UserMessage.from_content(inbox.rows[1][1])
                assert question.text in payload.text and payload.artifacts == (file,)
                assert "常驻" not in str(inbox.rows)
                report = "交付说明\n```python\n内部实现\n```"
                answer = AssistantMessage.from_turn(report, []).to_content()
                await team.append_history(member_id, run_id, [("assistant", answer)])
                end = await team.end_cycle(member_id, run_id, report=report, last_cycle=False)
                assert end.outcome == CycleOutcome.IDLE and not end.wake
                assert not await team.lock_lead_mail(turn.session_id, 10)
                initial, reply = await team.mailbox_progress(turn.id)
                assert initial.read and not reply.read
                assert reply.message_type == "idle_notification"
                assert reply.activation_id == run_id and reply.assignment_id == launch.assignment_id
                assert not await team.claim_turn_replies(turn.id)
                state = await db.get(SessionTurnRecord, turn.id)
                state.status = "awaiting_interaction"
                state.phase = "awaiting_interaction"

            async with sessions.begin() as db:
                team = TeamService(db)
                assert (await team.list_roster(turn.session_id))[0].id == resident.id
                (unread,) = await team.list_messages(turn.session_id)
                assert unread.id == ordinary.id and unread.read_at is None
                assert await team.repo.list_member_message_bodies(resident.id) == old_rows
                assert (await db.get(TaskRecord, task.id)).owner == "agent"
                assert (await db.get(SandboxCommandRecord, command.id)).notice_state == "pending"
                history = (await team.load_activation(run_id, member_id)).history
                assert history == (*inbox.rows, ("assistant", answer))
                lead = ToolCaller.lead(turn.id).key("查看历史")
                with pytest.raises(AgentException) as paused:
                    await team.list_messages(turn.session_id, call=lead)
                assert paused.value.status_code == 409
                receipts = await team.assignment_receipts(turn.id)
                result = receipts[first.assignment_id]
                assert result.status == "succeeded" and result.attempts == 1
                assert result.report == report
                assert all(mail.read for mail in await team.mailbox_progress(turn.id))
                state = await db.get(SessionTurnRecord, turn.id)
                state.status = "running"
                state.phase = "model"
                await db.flush()
                assert await team.assignment_receipts(turn.id) == receipts
                listed = await team.list_messages(turn.session_id, call=lead)
                assert [mail.id for mail in listed] == [initial.id, reply.id]
                assert "内部实现" not in listed[-1].content

                reviewing = progress.model_copy(update={"phase": "reviewing"})
                await SessionService(db).save_collaboration(turn.id, reviewing)
                with pytest.raises(AgentException) as late:
                    await team.assign_members(turn.session_id, turn.id, work, read_only=False)
                assert late.value.status_code == 409
                review = [(reviewer, UserMessage("审查实际交付"))]
                await team.assign_members(turn.session_id, turn.id, review, read_only=False)
                (audit,) = await team.active_mailbox_runs(turn.id)
                review_launch = await team.start_queued_activation(audit.activation_id)
                assert review_launch is not None and review_launch.read_only
                assert review_launch.member_name == reviewer.name

    asyncio.run(run())


def test_handover_keeps_unread_mail_across_predecessors(monkeypatch: pytest.MonkeyPatch) -> None:
    """同次分工的周期交接按顺序续收，最后一次交付才算正式回执。"""
    monkeypatch.setattr("team.service.INBOX_CLAIM_LIMIT", 1)

    async def run() -> None:
        async with _database(*_TABLES) as sessions:
            async with sessions.begin() as db:
                turn, progress = await _create_turn(db, temporary=True)
                team = TeamService(db)
                item = progress.members[0]
                work = [(item, UserMessage("正式分工"))]
                await team.assign_members(turn.session_id, turn.id, work, read_only=True)
                for note in ("补充一", "补充二"):
                    await team.send(
                        turn.session_id, sender="lead", recipient=item.name, content=note,
                        message_type="message", call=ToolCaller.lead(turn.id).key(note),
                    )

            ids = []
            for index, expected in enumerate(("正式分工", "补充一", "补充二")):
                async with sessions.begin() as db:
                    team = TeamService(db)
                    (queued,) = await team.active_mailbox_runs(turn.id)
                    assert queued.status == "queued" and queued.assignment_id == item.assignment_id
                    launch = await team.start_queued_activation(queued.activation_id)
                    assert launch is not None and launch.read_only
                    ids.append(launch.activation_id)
                    inbox = await team.begin_round(
                        launch.member_id, launch.activation_id, identity=item.name,
                    )
                    assert len(inbox.rows) == (2 if index == 0 else 1)
                    assert expected in UserMessage.from_content(inbox.rows[-1][1]).text
                    report = "最终结论" if index == 2 else "中间进度"
                    end = await team.end_cycle(
                        launch.member_id, launch.activation_id, report=report, last_cycle=True,
                    )
                    outcome = CycleOutcome.IDLE if index == 2 else CycleOutcome.HANDOVER
                    assert end.outcome == outcome
                    assert not end.wake

            async with sessions.begin() as db:
                team = TeamService(db)
                assert not await team.active_mailbox_runs(turn.id)
                runs = await team.repo.list_turn_activations(turn.id)
                assert [run.predecessor_id for run in runs] == [None, *ids[:-1]]
                receipts = await team.assignment_receipts(turn.id)
                receipt = receipts[item.assignment_id]
                assert receipt.attempts == 1 and receipt.report == "最终结论"
                assert not await team.claim_turn_replies(turn.id)
                messages = await team.mailbox_progress(turn.id)
                assert [mail.message_type for mail in messages] == [
                    "assignment", "message", "message", "idle_notification",
                ]
                assert all(mail.read for mail in messages)
                assert messages[-1].activation_id == ids[-1]
                assert messages[-1].follow_up is False

    asyncio.run(run())


def test_failed_or_empty_delivery_is_not_an_accepted_receipt() -> None:
    """留言、空答复及失败都不算正式交付，工具账本决定失败能否安全重试。"""
    async def run() -> None:
        async with _database(*_TABLES) as sessions:
            async with sessions.begin() as db:
                turn, progress = await _create_turn(db, temporary=True)
                team = TeamService(db)
                first, second, _ = progress.members
                work = [(first, UserMessage("第一项")), (second, UserMessage("第二项"))]
                await team.assign_members(turn.session_id, turn.id, work, read_only=False)
                left, right = await team.active_mailbox_runs(turn.id)
                failed = await team.start_queued_activation(left.activation_id)
                empty = await team.start_queued_activation(right.activation_id)
                assert failed is not None and empty is not None
                for launch in (failed, empty):
                    await team.begin_round(
                        launch.member_id, launch.activation_id, identity=launch.member_name,
                    )
                actor = ToolCaller.teammate(failed.activation_id, failed.member_name)
                await team.send(
                    turn.session_id, sender=first.name, recipient="lead",
                    content="正在处理", message_type="message", call=actor.key("进度"),
                )
                call = ToolCallRecord(
                    session_id=turn.session_id,
                    tool_name="Write",
                    run_id=actor.run_id,
                    caller_key=actor.caller_key,
                    tool_use_id="写入",
                    replay="never",
                    attempt=1,
                    status="succeeded",
                )
                db.add(call)
                await db.flush()
                with pytest.raises(AgentException) as mismatch:
                    await team.fail_activation(empty.member_id, failed.activation_id, "无效身份")
                assert mismatch.value.status_code == 409
                wake = await team.fail_activation(failed.member_id, failed.activation_id, "内部错误")
                assert not wake
                assert not await team.stop_activation(failed.activation_id, cancelled=True)
                end = await team.end_cycle(
                    empty.member_id, empty.activation_id, report="  ", last_cycle=False,
                )
                assert end.outcome == CycleOutcome.FAILED and not end.wake

            async with sessions.begin() as db:
                team = TeamService(db)
                assert not await team.active_mailbox_runs(turn.id)
                receipts = await team.assignment_receipts(turn.id)
                assert set(receipts) == {first.assignment_id, second.assignment_id}
                for item in receipts.values():
                    assert item.status == "failed" and item.report is None and item.attempts == 1
                assert receipts[first.assignment_id].unsafe_effects
                assert not receipts[second.assignment_id].unsafe_effects
                notes = await team.claim_turn_replies(turn.id)
                assert notes == ((first.name, "正在处理"),)
                mails = await team.mailbox_progress(turn.id)
                assert [mail.message_type for mail in mails].count("assignment_failed") == 2
                assert all(mail.read for mail in mails)
                lead = ToolCaller.lead(turn.id).key("复查")
                visible = await team.list_messages(turn.session_id, call=lead)
                assert all("内部错误" not in mail.content for mail in visible)
                with pytest.raises(AgentException) as ended:
                    await team.list_messages(turn.session_id, call=actor.key("重读"))
                assert ended.value.status_code == 409

    asyncio.run(run())
