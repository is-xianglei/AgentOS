"""用 PostgreSQL 临时表验证旧记忆归属、同名隔离和无损降级。"""

import asyncio
from uuid import UUID, uuid4

import pytest
from alembic.config import Config
from alembic.migration import MigrationContext
from alembic.operations import Operations
from alembic.script import ScriptDirectory
from sqlalchemy import text
from sqlalchemy.engine import Connection
from sqlalchemy.exc import DBAPIError, IntegrityError

from memory.models import MemoryItemRecord, TurnMemoryContextRecord
from tests.memory_db import memory_db


def _create_legacy_tables(connection: Connection) -> None:
    columns = {
        "memory_items": (
            "id uuid PRIMARY KEY, space_id uuid, memory_key text, memory_type text, "
            "source_kind text DEFAULT 'extracted', version int DEFAULT 1, "
            "status text DEFAULT 'active', body text DEFAULT '保留原文'"
        ),
        "memory_spaces": "id uuid, workspace_id uuid, user_id uuid",
        "memory_revisions": (
            "id uuid, memory_id uuid, memory_type text, revision int, "
            "actor_type text, actor_id text"
        ),
        "memory_sources": (
            "memory_id uuid, revision_id uuid, source_kind text, turn_id uuid, session_id uuid, "
            "from_message_id uuid, to_message_id uuid"
        ),
        "session_turns": (
            "id uuid, session_id uuid, user_id uuid, workspace_id uuid, context_id uuid, "
            "started_message_id uuid, sequence bigint GENERATED ALWAYS AS IDENTITY, "
            "origin text DEFAULT 'user', status text DEFAULT 'completed'"
        ),
        "session_messages": "id uuid, turn_id uuid, session_id uuid, role text",
        "session_contexts": (
            "id uuid, session_id uuid, target_id uuid, kind text, "
            "target_kind text DEFAULT 'application_version', status text DEFAULT 'suspended'"
        ),
        "application_versions": "id uuid, application_id uuid, version_type text",
        "applications": (
            "id uuid, workspace_id uuid, developer_user_id uuid, "
            "visibility text DEFAULT 'private', current_version_id uuid"
        ),
        "turn_memory_contexts": "rendered_catalog text, byte_count int",
    }
    for name, fields in columns.items():
        ddl = f"CREATE TEMP TABLE {name} ({fields}, is_deleted boolean NOT NULL DEFAULT false)"
        connection.execute(text(ddl))
    old_index = text(
        "CREATE UNIQUE INDEX uq_memory_items_active_memory_key "
        "ON pg_temp.memory_items (space_id, memory_key) WHERE status = 'active' AND NOT is_deleted"
    )
    connection.execute(old_index)
    frozen = text(
        "INSERT INTO pg_temp.turn_memory_contexts (rendered_catalog, byte_count) "
        "VALUES ('旧目录', 9)"
    )
    connection.execute(frozen)


def test_memory_scope_migration(monkeypatch: pytest.MonkeyPatch) -> None:
    scripts = ScriptDirectory.from_config(Config("alembic.ini"))
    revision = scripts.get_revision("0020_memory_scope")
    assert revision is not None and revision.down_revision == "0019_memory_extraction"
    migration = revision.module
    for schema in ("_SCHEMA", "_RUNTIME", "_APPLICATION"):
        monkeypatch.setattr(migration, schema, "pg_temp")

    def verify(connection: Connection) -> None:
        monkeypatch.setattr(migration, "op", Operations(MigrationContext.configure(connection)))
        _create_legacy_tables(connection)
        tenant = {"space": uuid4(), "workspace": uuid4(), "user": uuid4()}
        space = text("INSERT INTO pg_temp.memory_spaces VALUES (:space, :workspace, :user)")
        connection.execute(space, tenant)
        app, other_app = uuid4(), uuid4()
        for app_id in (app, other_app):
            insert = text("INSERT INTO pg_temp.applications VALUES (:app, :workspace, :user)")
            connection.execute(insert, {**tenant, "app": app_id})

        def add_turn(
            session: UUID, application: UUID | None = None, *, release: bool = False,
            foreign_user: bool = False,
        ) -> tuple[UUID, UUID, UUID]:
            turn_id, start_id = uuid4(), uuid4()
            values = {
                **tenant, "turn": turn_id, "session": session, "context": None,
                "app": application, "version": uuid4(), "message": start_id,
                "kind": "application_runtime" if release else "application_development",
                "version_type": "release" if release else "draft",
            }
            if foreign_user:
                values["user"] = uuid4()
            if application:
                values["context"] = uuid4()
                version = text(
                    "INSERT INTO pg_temp.application_versions "
                    "VALUES (:version, :app, :version_type)"
                )
                connection.execute(version, values)
                context = text(
                    "INSERT INTO pg_temp.session_contexts "
                    "VALUES (:context, :session, :version, :kind)"
                )
                connection.execute(context, values)
            turn = text(
                "INSERT INTO pg_temp.session_turns "
                "VALUES (:turn, :session, :user, :workspace, :context, :message)"
            )
            connection.execute(turn, values)
            start = text(
                "INSERT INTO pg_temp.session_messages VALUES (:message, :turn, :session, 'user')"
            )
            connection.execute(start, values)
            return turn_id, session, start_id

        session_id = uuid4()
        draft = add_turn(session_id, app)
        release = add_turn(uuid4(), app, release=True)
        other = add_turn(session_id, other_app)
        plain = add_turn(session_id)
        later = add_turn(session_id)
        stranger = add_turn(uuid4(), foreign_user=True)
        missing = (uuid4(), uuid4(), uuid4())
        reply_id = uuid4()
        reply = text(
            "INSERT INTO pg_temp.session_messages VALUES (:reply, :turn, :session, 'assistant')"
        )
        connection.execute(reply, {"reply": reply_id, "turn": plain[0], "session": session_id})
        assistant = (plain[0], session_id, reply_id)
        previous = (later[0], session_id, plain[2])
        from_other_app = (other[0], session_id, draft[2])
        missing_message = (plain[0], session_id, uuid4())
        cases = {
            "language": ("user", [plain, draft], "user", None),
            "explicit": ("user", [], "user", None),
            "assistant-only": ("user", [assistant], "unassigned", None),
            "unsupported-update": ("user", [plain, assistant], "unassigned", None),
            "old-request": ("user", [previous], "unassigned", None),
            "design": ("project", [draft, release], "application", app),
            "reference": ("reference", [other], "application", other_app),
            "local": ("feedback", [plain, previous], "session", session_id),
            "prior-app-message": ("project", [from_other_app], "unassigned", None),
            "missing-message": ("project", [plain, missing_message], "unassigned", None),
            "message-range": ("project", [plain], "unassigned", None),
            "mixed-apps": ("project", [draft, other], "unassigned", None),
            "mixed-sessions": ("project", [plain, add_turn(uuid4())], "unassigned", None),
            "mixed-modes": ("project", [draft, plain], "unassigned", None),
            "wrong-owner": ("user", [plain, stranger], "unassigned", None),
            "missing-turn": ("feedback", [draft, missing], "unassigned", None),
            "missing-source": ("project", [], "unassigned", None),
            "dream": ("user", [plain], "unassigned", None),
        }
        insert_item = text(
            "INSERT INTO pg_temp.memory_items "
            "VALUES (:item, :space, :key, :type, :origin, :version)"
        )
        insert_revision = text(
            "INSERT INTO pg_temp.memory_revisions "
            "VALUES (:revision, :item, :type, :number, :actor, :owner)"
        )
        insert_source = text(
            "INSERT INTO pg_temp.memory_sources "
            "VALUES (:item, :revision, :source, :turn, :session, :start, :end)"
        )
        actors = {"extracted": "extractor", "dream": "dream", "explicit": "user"}
        for key, (memory_type, turns, _, _) in cases.items():
            item = uuid4()
            sources: list[tuple[UUID | None, UUID | None, UUID | None]] = list(turns)
            if key in {"explicit", "dream"}:
                sources.append((None, None, None))
            values = {
                **tenant, "item": item, "key": key, "type": memory_type,
                "version": max(1, len(sources)),
                "origin": "explicit" if key == "explicit" else "extracted",
            }
            connection.execute(insert_item, values)
            for number, (turn, session, message) in enumerate(sources, start=1):
                source_kind = "extracted" if turn else key
                source = {
                    **values, "turn": turn, "session": session, "revision": uuid4(),
                    "number": number, "actor": actors[source_kind], "owner": str(tenant["user"]),
                    "source": source_kind, "start": message,
                    "end": reply_id if key == "message-range" else message,
                }
                connection.execute(insert_revision, source)
                connection.execute(insert_source, source)
                if key == "language" and number == 1:
                    # 同一修订同时引用用户起始发言和助手回复，仍有充足的偏好依据。
                    extra = {**source, "start": reply_id, "end": reply_id}
                    connection.execute(insert_source, extra)

        migration.upgrade()
        query = text("SELECT memory_key, scope_kind, scope_id FROM pg_temp.memory_items")
        actual = {key: (kind, target) for key, kind, target in connection.execute(query)}
        assert actual == {key: (case[2], case[3]) for key, case in cases.items()}
        comments = text(
            "SELECT attname, col_description(attrelid, attnum) FROM pg_attribute "
            "WHERE attrelid = to_regclass(:name) AND attnum > 0 AND NOT attisdropped"
        )
        for model, names in (
            (MemoryItemRecord, ("scope_kind", "scope_id")),
            (TurnMemoryContextRecord, ("rendered_catalog", "byte_count")),
        ):
            params = {"name": f"pg_temp.{model.__tablename__}"}
            current = dict(connection.execute(comments, params).all())
            for name in names:
                assert current[name] == model.__table__.c[name].comment

        copy = text(
            "INSERT INTO pg_temp.memory_items (id, space_id, memory_key, scope_kind, scope_id) "
            "VALUES (:id, :space, :key, :kind, :target)"
        )
        params = {**tenant, "id": uuid4(), "key": "design", "kind": "application", "target": app}
        with pytest.raises(IntegrityError), connection.begin_nested():
            connection.execute(copy, params)
        with pytest.raises(IntegrityError), connection.begin_nested():
            connection.execute(copy, {**params, "key": "language", "kind": "user", "target": None})
        with pytest.raises(IntegrityError), connection.begin_nested():
            connection.execute(copy, {**params, "target": None})
        connection.execute(copy, {**params, "target": other_app})
        with pytest.raises(DBAPIError, match="跨范围同名"), connection.begin_nested():
            migration.downgrade()
        assert len(connection.execute(query).all()) == len(cases) + 1
        archive = text("UPDATE pg_temp.memory_items SET status = 'archived' WHERE id = :id")
        connection.execute(archive, params)
        migration.downgrade()
        columns = dict(connection.execute(comments, {"name": "pg_temp.memory_items"}).all())
        assert "scope_id" not in columns and "scope_kind" not in columns
        frozen_table = {"name": "pg_temp.turn_memory_contexts"}
        restored = dict(connection.execute(comments, frozen_table).all())
        assert restored["rendered_catalog"] == "发给主模型的精确Catalog文本"
        assert restored["byte_count"] == "Catalog与相关Memory的UTF-8总字节数"
        frozen = text("SELECT rendered_catalog, byte_count FROM pg_temp.turn_memory_contexts")
        assert connection.execute(frozen).one() == ("旧目录", 9)
        bodies = text("SELECT body FROM pg_temp.memory_items")
        assert connection.scalars(bodies).all() == ["保留原文"] * (len(cases) + 1)
        with pytest.raises(IntegrityError), connection.begin_nested():
            connection.execute(text("UPDATE pg_temp.memory_items SET status = 'active'"))

    async def run() -> None:
        async with memory_db() as db:
            connection = await db.connection()
            await connection.run_sync(verify)

    asyncio.run(run())
