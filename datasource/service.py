"""数据源域业务规则。"""

from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any, Self
from uuid import UUID

from cryptography.fernet import Fernet, InvalidToken
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from authorization.catalog import Permission
from authorization.service import AuthorizationService
from core.config import settings
from core.errors import AgentException
from datasource.models import DataSourceGrantRecord, DataSourceRecord
from datasource.repository import DataSourceRepository
from datasource.schemas import (
    DataSourceCreate,
    DataSourceGrantResponse,
    DataSourceResponse,
    DataSourceUpdate,
)
from workspace.models import WorkspaceMemberRecord
from workspace.service import WorkspaceService


def _cipher() -> Fernet:
    key = settings.datasource_encryption_key
    if key is None or not key.get_secret_value().strip():
        raise AgentException.message("未配置数据源凭据加密密钥", status_code=503)
    try:
        return Fernet(key.get_secret_value().encode("ascii"))
    except (ValueError, UnicodeError) as exc:
        raise AgentException.message("数据源凭据加密密钥格式无效", status_code=503) from exc


def _encrypt_password(password: str) -> str:
    return _cipher().encrypt(password.encode()).decode("ascii")


def decrypt_password(password: str) -> str:
    try:
        return _cipher().decrypt(password.encode("ascii")).decode()
    except (InvalidToken, UnicodeError) as exc:
        raise AgentException.message(
            "数据源凭据无法解密，请重新保存连接密码", status_code=503
        ) from exc


@dataclass(frozen=True)
class SourceConnection:
    source_type: str
    host: str
    port: int
    database_name: str
    username: str
    password: str = field(repr=False)
    ssl_config: dict[str, Any]
    extra_config: dict[str, Any]

    @classmethod
    def from_record(cls, record: DataSourceRecord) -> Self:
        allowed_hosts = {
            item.strip().lower()
            for item in settings.datasource_allowed_hosts.split(",")
            if item.strip()
        }
        if record.host.strip().lower() not in allowed_hosts:
            raise AgentException.message(
                "数据源主机未加入服务端允许连接的主机白名单",
                {"source_type": record.source_type},
                status_code=403,
            )
        return cls(
            source_type=record.source_type,
            host=record.host,
            port=record.port,
            database_name=record.database_name,
            username=record.username,
            password=decrypt_password(record.password),
            ssl_config=dict(record.ssl_config or {}),
            extra_config=dict(record.extra_config or {}),
        )


def _public(record: DataSourceRecord) -> DataSourceResponse:
    response = DataSourceResponse.model_validate(record)
    return response.model_copy(
        update={"custom_ca_enabled": bool((record.ssl_config or {}).get("ca_file"))}
    )


async def list_sources(
    db: AsyncSession, workspace_id: UUID, user_id: UUID
) -> list[DataSourceResponse]:
    repository = DataSourceRepository(db)
    member = await WorkspaceService(db).require_active_membership(workspace_id, user_id)
    is_manager = await AuthorizationService(db).allows_member(
        workspace_id, member.id, Permission.DATASOURCE_MANAGE
    )
    records = (
        await repository.list(workspace_id)
        if is_manager
        else await repository.list_for_member(workspace_id, member.id)
    )
    return [_public(item) for item in records]


async def create_source(
    db: AsyncSession, workspace_id: UUID, user_id: UUID, payload: DataSourceCreate
) -> DataSourceResponse:
    repository = DataSourceRepository(db)
    if await repository.name_taken(workspace_id, payload.name):
        raise AgentException.message("数据源名称已存在", status_code=409)
    record = DataSourceRecord(
        workspace_id=workspace_id,
        name=payload.name,
        source_type=payload.source_type,
        host=payload.host,
        port=payload.port,
        database_name=payload.database_name,
        username=payload.username,
        password=_encrypt_password(payload.password.get_secret_value()),
        ssl_config=payload.ssl_config,
        extra_config=payload.extra_config,
    )
    record = await repository.add(record)
    member = await WorkspaceService(db).require_active_membership(workspace_id, user_id)
    db.add(
        DataSourceGrantRecord(
            data_source_id=record.id,
            member_id=member.id,
            granted_by=user_id,
            can_query=True,
        )
    )
    await db.flush()
    return _public(record)


async def update_source(
    db: AsyncSession, workspace_id: UUID, source_id: UUID, payload: DataSourceUpdate
) -> DataSourceResponse:
    repository = DataSourceRepository(db)
    record = await repository.get(workspace_id, source_id, for_update=True)
    if record is None:
        raise AgentException.message("数据源不存在", status_code=404)
    data = payload.model_dump(exclude_unset=True, exclude_none=True)
    if "name" in data and await repository.name_taken(
        workspace_id, data["name"], exclude_id=source_id
    ):
        raise AgentException.message("数据源名称已存在", status_code=409)
    if "password" in data and data["password"] is not None:
        data["password"] = _encrypt_password(data["password"].get_secret_value())
    for key, value in data.items():
        setattr(record, key, value)
    if any(key not in {"status", "name"} for key in data):
        record.connection_version += 1
        record.status = "pending"
    await db.flush()
    await db.refresh(record)
    return _public(record)


async def delete_source(db: AsyncSession, workspace_id: UUID, source_id: UUID) -> None:
    record = await DataSourceRepository(db).get(workspace_id, source_id, for_update=True)
    if record is None:
        raise AgentException.message("数据源不存在", status_code=404)
    record.is_deleted = True
    record.status = "disabled"
    await db.flush()


async def replace_grants(
    db: AsyncSession,
    workspace_id: UUID,
    source_id: UUID,
    granted_by: UUID,
    items: list[tuple[UUID, bool]],
) -> list[DataSourceGrantResponse]:
    repository = DataSourceRepository(db)
    source = await repository.get(workspace_id, source_id, for_update=True)
    if source is None:
        raise AgentException.message("数据源不存在", status_code=404)
    member_ids = {member_id for member_id, _ in items}
    if len(member_ids) != len(items):
        raise AgentException.message("授权成员不能重复", status_code=400)
    if member_ids:
        rows = await db.scalars(
            select(WorkspaceMemberRecord.id).where(
                WorkspaceMemberRecord.workspace_id == workspace_id,
                WorkspaceMemberRecord.id.in_(member_ids),
                WorkspaceMemberRecord.is_deleted.is_(False),
            )
        )
        valid_ids = set(rows)
        if valid_ids != member_ids:
            raise AgentException.message("存在不属于当前工作区的成员", status_code=400)
    existing = {grant.member_id: grant for grant in await repository.all_grants(source_id)}
    requested = {member_id for member_id, can_query in items if can_query}
    for member_id, previous_grant in existing.items():
        if member_id not in requested:
            previous_grant.is_deleted = True
            previous_grant.deleted_at = datetime.now(UTC)
    for member_id, can_query in items:
        grant = existing.get(member_id)
        if grant is None:
            grant = DataSourceGrantRecord(
                data_source_id=source_id,
                member_id=member_id,
                granted_by=granted_by,
                can_query=can_query,
            )
            db.add(grant)
        else:
            grant.is_deleted = not can_query
            grant.deleted_at = None if can_query else datetime.now(UTC)
            grant.granted_by = granted_by
            grant.can_query = can_query
    await db.flush()
    return [
        DataSourceGrantResponse.model_validate(grant)
        for grant in await repository.grants(source_id)
    ]


async def list_grants(
    db: AsyncSession, workspace_id: UUID, source_id: UUID
) -> list[DataSourceGrantResponse]:
    repository = DataSourceRepository(db)
    if await repository.get(workspace_id, source_id) is None:
        raise AgentException.message("数据源不存在", status_code=404)
    grants = await repository.grants(source_id)
    return [DataSourceGrantResponse.model_validate(grant) for grant in grants]


async def require_use(
    db: AsyncSession,
    workspace_id: UUID,
    user_id: UUID,
    source_id: UUID,
    *,
    for_share: bool = False,
) -> DataSourceRecord:
    """检查全局使用权限及该成员对具体数据源的授权。"""
    await AuthorizationService(db).require(workspace_id, user_id, Permission.DATASOURCE_USE)
    repository = DataSourceRepository(db)
    if for_share:
        # 修改连接和授权时都先锁定数据源，收尾事务持共享锁保证复核后到提交前不被撤销。
        source = await repository.get(workspace_id, source_id, for_share=True)
    else:
        source = await repository.get(workspace_id, source_id)
    if source is None or source.status != "active":
        raise AgentException.message("数据源不存在、未验证或已停用", status_code=404)
    member = await WorkspaceService(db).require_active_membership(workspace_id, user_id)
    grants = await repository.grants(source_id)
    if not any(grant.member_id == member.id and grant.can_query for grant in grants):
        raise AgentException.message("你没有使用该数据源的授权", status_code=403)
    return source


async def _task_source_record(
    db: AsyncSession,
    workspace_id: UUID,
    owner_id: UUID | None,
    actor_id: UUID | None,
    sql: dict[str, Any],
    *,
    for_share: bool = False,
) -> DataSourceRecord:
    """任务负责人和手动触发人都必须拥有同一数据源的使用权。"""
    if owner_id is None:
        raise AgentException.message("数据库流水线缺少可校验授权的负责人", status_code=403)
    try:
        source_id = UUID(str(sql.get("data_source_id")))
    except (TypeError, ValueError) as exc:
        raise AgentException.message("数据库流水线的数据源配置无效", status_code=400) from exc
    source = await require_use(db, workspace_id, owner_id, source_id, for_share=for_share)
    if actor_id is not None and actor_id != owner_id:
        await require_use(db, workspace_id, actor_id, source_id)
    return source


async def task_source(
    db: AsyncSession,
    workspace_id: UUID,
    owner_id: UUID | None,
    actor_id: UUID | None,
    sql: dict[str, Any],
) -> tuple[SourceConnection, int]:
    """认领时核对发布版本，仅此处需要解密并取得本次取数的连接参数。"""
    source = await _task_source_record(db, workspace_id, owner_id, actor_id, sql)
    published_version = sql.get("connection_version")
    if published_version is not None:
        try:
            published_version = int(published_version)
        except (TypeError, ValueError) as exc:
            raise AgentException.message("数据库流水线的数据源配置无效", status_code=400) from exc
        if published_version != source.connection_version:
            raise AgentException.message(
                "数据库连接配置已变更，请重新试运行并发布流水线。", status_code=409
            )
    return SourceConnection.from_record(source), source.connection_version


async def recheck_task_source(
    db: AsyncSession,
    workspace_id: UUID,
    owner_id: UUID | None,
    actor_id: UUID | None,
    sql: dict[str, Any],
    *,
    expected_version: int | None,
    for_share: bool = False,
) -> None:
    """取数和提交时复核使用权及认领时读到的实际版本，避免反复解密连接凭据。"""
    source = await _task_source_record(
        db, workspace_id, owner_id, actor_id, sql, for_share=for_share
    )
    if source.connection_version != expected_version:
        raise AgentException.message(
            "取数期间数据库连接配置已变更，本次数据不会入湖。", status_code=409
        )
