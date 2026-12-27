"""在专用 PostgreSQL 库验证团队邮箱升级、回滚及原有收件范围。"""

import asyncio
from uuid import uuid4

import pytest
from alembic.config import Config
from alembic.migration import MigrationContext
from alembic.operations import Operations
from alembic.script import ScriptDirectory
from sqlalchemy import bindparam, inspect, text
from sqlalchemy.engine import Connection, make_url
from sqlalchemy.exc import DBAPIError, IntegrityError
from sqlalchemy.ext.asyncio import create_async_engine

from core.config import settings
from database.engine import connect_args
from harness.domain.messages import ArtifactReference, UserMessage
from team.models import TeamActivationRecord, TeamMemberRecord, TeamMessageRecord
from team.repository import TeamRepository
from team.schemas import TeamActivationResponse, TeamMemberResponse, TeamMessageResponse
from tests.test_team_roster_switch import _database


def test_mailbox_migration_keeps_ordinary_mail_separate(monkeypatch: pytest.MonkeyPatch) -> None:
    if not settings.test_database_url:
        pytest.skip("AGENTOS_TEST_DATABASE_URL 未配置")
    url = make_url(settings.test_database_url)
    if url.database == make_url(settings.database_url).database:
        pytest.fail("AGENTOS_TEST_DATABASE_URL 必须使用独立测试库")

    def verify(connection: Connection) -> None:
        scripts = ScriptDirectory.from_config(Config("alembic.ini"))
        revision = scripts.get_revision("0018_team_mailbox")
        assert revision is not None and revision.down_revision == "0017_turn_collaboration"
        migration = revision.module
        monkeypatch.setattr(migration, "_SCHEMA", "pg_temp")
        monkeypatch.setattr(migration, "op", Operations(MigrationContext.configure(connection)))
        tables = {
            "team_members": "name text DEFAULT '审查'",
            "team_messages": "sequence bigint, message_type text DEFAULT 'message'",
            "team_activations": "sequence bigint, status text DEFAULT 'completed'",
            "team_member_messages": "activation_id uuid",
        }
        old_id = uuid4()
        for name, fields in tables.items():
            create = text(
                f"CREATE TEMP TABLE {name} (id uuid PRIMARY KEY, {fields}, "
                "is_deleted boolean NOT NULL DEFAULT false, "
                "updated_at timestamptz, deleted_at timestamptz)"
            )
            connection.execute(create)
            insert = text(f"INSERT INTO pg_temp.{name} (id) VALUES (:id)")
            connection.execute(insert, {"id": old_id})
        old_history = text("UPDATE pg_temp.team_member_messages SET activation_id = id")
        connection.execute(old_history)
        old_comment = text(
            "COMMENT ON COLUMN pg_temp.team_messages.message_type IS "
            "'消息类型: message / broadcast / shutdown_request / shutdown_response / "
            "plan_approval_response / idle_notification'"
        )
        connection.execute(old_comment)
        columns = text(
            "SELECT attname, col_description(attrelid, attnum) FROM pg_attribute "
            "WHERE attrelid = to_regclass(:table) AND attnum > 0 AND NOT attisdropped"
        )
        previous = {}
        for name in tables:
            params = {"table": f"pg_temp.{name}"}
            previous[name] = dict(connection.execute(columns, params).all())

        migration.upgrade()
        for model in (TeamMemberRecord, TeamMessageRecord, TeamActivationRecord):
            name = model.__tablename__
            params = {"table": f"pg_temp.{name}"}
            current = dict(connection.execute(columns, params).all())
            added = set(current).difference(previous[name])
            for column in added:
                assert current[column] == model.__table__.c[column].comment
            if model is TeamMessageRecord:
                assert current["message_type"] == model.__table__.c.message_type.comment
            fields = ", ".join(sorted(added))
            row = connection.execute(text(f"SELECT {fields} FROM pg_temp.{name}")).one()
            for column, value in zip(sorted(added), row, strict=True):
                if column == "read_only":
                    assert value is False
                else:
                    assert value is None

        turn_id = uuid4()
        new_id = uuid4()
        values = {"id": new_id, "turn": turn_id}
        member = text("INSERT INTO pg_temp.team_members (id, scope_turn_id) VALUES (:id, :turn)")
        connection.execute(member, values)
        with pytest.raises(IntegrityError) as error, connection.begin_nested():
            connection.execute(member, {"id": uuid4(), "turn": turn_id})
        assert error.value.orig.diag.constraint_name == "uq_team_members_turn_name"
        activation = text(
            "INSERT INTO pg_temp.team_activations (id, turn_id, status, read_only) "
            "VALUES (:id, :turn, 'queued', true)"
        )
        connection.execute(activation, values)
        history = text(
            "INSERT INTO pg_temp.team_member_messages (id, activation_id) VALUES (:id, :id)"
        )
        connection.execute(history, values)
        mail = text(
            "INSERT INTO pg_temp.team_messages (id, turn_id, private_payload) "
            "VALUES (:id, :turn, :payload)"
        ).bindparams(bindparam("payload", type_=TeamMessageRecord.__table__.c.private_payload.type))
        reference = ArtifactReference(uuid4(), "说明.txt", "text/plain")
        payload = {"content": UserMessage("审查", (reference,)).to_content()}
        connection.execute(mail, {**values, "payload": payload})
        read = text(
            "SELECT private_payload, jsonb_typeof(private_payload), "
            "jsonb_typeof(private_payload -> 'content') FROM pg_temp.team_messages "
            "WHERE id = :id"
        )
        assert connection.execute(read, values).one() == (payload, "object", "array")
        with pytest.raises(DBAPIError, match="存在未结束的团队协作激活"), connection.begin_nested():
            migration.downgrade()
        assert connection.execute(read, values).one() == (payload, "object", "array")
        finish = text("UPDATE pg_temp.team_activations SET status = 'completed' WHERE id = :id")
        connection.execute(finish, values)
        migration.downgrade()
        for name in tables:
            params = {"table": f"pg_temp.{name}"}
            assert dict(connection.execute(columns, params).all()) == previous[name]
            archived = text(f"SELECT id, is_deleted FROM pg_temp.{name}")
            assert dict(connection.execute(archived).all()) == {old_id: False, new_id: True}

    async def run() -> None:
        engine = create_async_engine(url, connect_args=connect_args(settings))
        try:
            async with engine.connect() as connection:
                await connection.run_sync(verify)
        finally:
            await engine.dispose()

    asyncio.run(run())


def test_namesakes_and_successor_receive_only_their_assigned_mail() -> None:
    async def run() -> None:
        session_id, turn_id, task_id = uuid4(), uuid4(), uuid4()
        async with _database() as sessions:
            async with sessions.begin() as db:
                repo = TeamRepository(db)
                team = await repo.create_team(session_id, "常驻团队", "user", None)
                roster = {
                    "name": "审查",
                    "role": "审查",
                    "agent_type": None,
                    "prompt": None,
                    "agent_id": uuid4(),
                }
                regular = await repo.create_member(session_id, team.id, **roster)
                temporary = await repo.create_member(
                    session_id,
                    None,
                    scope_turn_id=turn_id,
                    **roster,
                )
                task = {"turn_id": turn_id, "assignment_id": task_id}
                first = await repo.insert_queued_activation(temporary, read_only=True, **task)
                original = await repo.add_message(
                    session_id,
                    sender="lead",
                    recipient=regular.name,
                    content="常驻任务",
                    message_type="message",
                )
                delivery = await repo.add_message(
                    session_id,
                    sender="lead",
                    recipient=temporary.name,
                    recipient_member_id=temporary.id,
                    activation_id=first,
                    content="临时任务",
                    message_type="assignment",
                    private_payload={"content": "内部草稿"},
                    **task,
                )
                activation = await repo.get_activation(first)
                activation.status = "completed"
                await db.flush()
                successor = await repo.insert_queued_activation(
                    temporary,
                    predecessor_id=first,
                    read_only=True,
                    **task,
                )
                report = await repo.add_message(
                    session_id,
                    sender=temporary.name,
                    sender_member_id=temporary.id,
                    recipient="lead",
                    activation_id=successor,
                    content="交付摘要",
                    message_type="idle_notification",
                    private_payload={"content": "交付全文"},
                    **task,
                )

            async with sessions.begin() as db, sessions() as other:
                repo = TeamRepository(db)
                (current,) = await repo.list_members(session_id)
                assert current.id == regular.id
                scope = {"scope_turn_id": turn_id}
                (transient,) = await repo.list_members(session_id, **scope)
                assert transient.id == temporary.id
                assert await repo.get_member(session_id, "审查") is current
                assert await repo.lock_member(session_id, "审查", **scope) is transient
                assert await repo.get_member_state(session_id, "审查") == ("active", None)
                state = await repo.get_member_state(session_id, "审查", **scope)
                assert state == ("active", "queued")
                response = TeamMemberResponse.of(
                    transient,
                    status="working",
                    activation_id=successor,
                )
                assert response.scope_turn_id == turn_id and response.team_id is None
                activations = await repo.list_turn_activations(turn_id)
                assert [row.id for row in activations] == [first, successor]
                latest = TeamActivationResponse.model_validate(activations[-1])
                assert latest.turn_id == turn_id and latest.assignment_id == task_id
                assert latest.read_only
                (normal,) = await repo.list_messages(session_id)
                assert normal.id == original.id
                assert not await repo.has_unread(session_id, "lead")
                assert not await repo.lock_unread(session_id, "审查", turn_id=uuid4())
                assert not await repo.claim_unread(
                    session_id,
                    "审查",
                    recipient_member_id=regular.id,
                    **task,
                )
                assert not await repo.has_unread(
                    session_id,
                    "审查",
                    turn_id=turn_id,
                    assignment_id=uuid4(),
                )
                assert not await repo.has_unread(
                    session_id,
                    "审查",
                    activation_ids=(successor,),
                    **task,
                )
                assert await repo.has_unread(session_id, "审查", activation_ids=(first,), **task)
                (claimed,) = await repo.claim_unread(
                    session_id,
                    "审查",
                    recipient_member_id=temporary.id,
                    **task,
                )
                assert (
                    claimed.id == delivery.id and claimed.private_payload["content"] == "内部草稿"
                )
                assert await repo.has_unread(session_id, "审查")
                assert not await repo.has_unread(session_id, "审查", **task)
                (receipt,) = await repo.list_turn_mail(turn_id, recipient="lead", unread_only=True)
                assert receipt.id == report.id and receipt.private_payload["content"] == "交付全文"
                contender = TeamRepository(other)
                assert not await contender.lock_unread(session_id, "lead", **task)
                await repo.mark_read_ids([receipt.id])
                assert not await repo.list_turn_mail(turn_id, unread_only=True)
                messages = await repo.list_turn_mail(turn_id)
                assert [row.id for row in messages] == [delivery.id, report.id]
                assert all(row.read_at is not None for row in messages)
                assert await repo.lock_idle_roster(session_id)
                await repo.archive_roster(session_id)

            async with sessions() as db:
                repo = TeamRepository(db)
                assert not await repo.list_members(session_id)
                assert not await repo.list_messages(session_id)
                assert (await repo.get_member(session_id, "审查", **scope)).id == temporary.id
                visible = await repo.list_turn_mail(turn_id, include_payload=False)
                assert all("private_payload" in inspect(row).unloaded for row in visible)
                public = await repo.list_messages(session_id, include_archived=True)
                assert [row.id for row in public] == [original.id, delivery.id, report.id]
                assert [row.is_deleted for row in public] == [True, False, False]
                message = TeamMessageResponse.model_validate(public[-1])
                assert message.activation_id == successor
                assert message.sender_member_id == temporary.id
                assert message.assignment_id == task_id and message.turn_id == turn_id
                assert "private_payload" not in message.model_dump()
                assert "交付全文" not in message.model_dump_json()
                (restored,) = await repo.list_turn_mail(turn_id, recipient="lead")
                assert restored.private_payload == {"content": "交付全文"}

    asyncio.run(run())


def test_regular_member_history_stays_with_its_originating_turn() -> None:
    async def run() -> None:
        session_id, first, second = uuid4(), uuid4(), uuid4()
        async with _database() as sessions, sessions.begin() as db:
            repo = TeamRepository(db)
            team = await repo.create_team(session_id, "常驻团队", "user", None)
            member = await repo.create_member(
                session_id,
                team.id,
                name="审查",
                role="审查",
                agent_type=None,
                prompt=None,
            )
            await repo.add_member_messages(member, None, [("user", "迁移前历史")])
            for turn_id, content in ((None, "普通"), (first, "第一次"), (second, "第二次")):
                activation_id = await repo.insert_queued_activation(member, turn_id=turn_id)
                await repo.add_member_messages(member, activation_id, [("user", content)])
                activation = await repo.get_activation(activation_id)
                activation.status = "completed"
                await db.flush()
            history = await repo.list_member_message_bodies(member.id)
            assert history == [("user", "迁移前历史"), ("user", "普通")]
            assert await repo.has_member_messages(member.id, turn_id=first)
            assert not await repo.has_member_messages(member.id, turn_id=uuid4())
            for turn_id, expected in ((first, "第一次"), (second, "第二次")):
                rows = await repo.list_member_message_bodies(member.id, turn_id=turn_id)
                assert rows == [("user", expected)]

    asyncio.run(run())
