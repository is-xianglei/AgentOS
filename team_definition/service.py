"""可复用 Team 定义的数据层；模块末尾是 HTTP 接口经 AsyncSession 直接执行的数据库操作。"""

from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any, TypedDict
from uuid import UUID

from pydantic import ValidationError
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from agent.service import AgentDefinitionService
from authorization.catalog import Permission
from authorization.service import AuthorizationService
from core.errors import AgentException
from team_definition.models import RESERVED_MEMBER_NAMES, TeamDefinitionRecord
from team_definition.repository import MemberRow, TeamDefinitionRepository
from team_definition.schemas import (
    TeamDefinitionCreateRequest,
    TeamDefinitionListResponse,
    TeamDefinitionMemberItem,
    TeamDefinitionMemberResponse,
    TeamDefinitionResponse,
    TeamDefinitionUpdateRequest,
)
from workspace.service import WorkspaceService


class TeamDefinitionUpdateFields(TypedDict, total=False):
    name: str
    description: str | None
    is_enabled: bool


@dataclass(frozen=True)
class TeamDefinitionMemberInput:
    """保存期的成员输入：成员名、角色、对应的自建 Agent 与顺序。"""

    agent_id: UUID
    name: str
    role: str
    sort_order: int = 0


@dataclass(frozen=True)
class TeamRosterMember:
    """会话名单或轮次快照中的一名成员，同一 Agent 可承担不同角色。"""

    name: str
    role: str
    agent_id: UUID


@dataclass(frozen=True)
class TeamLaunchRoster:
    """按用户选定时的顺序冻结 Team 的成员身份和分工。"""

    definition_id: UUID
    name: str
    members: tuple[TeamRosterMember, ...]

    def to_snapshot(self) -> dict[str, Any]:
        """只保存可重放的名单，成员的实际权限与可用状态仍在执行时检查。"""
        members = [
            {"agent_id": str(member.agent_id), "name": member.name, "role": member.role}
            for member in self.members
        ]
        return {"name": self.name, "members": members}

    @classmethod
    def read_snapshot(cls, definition_id: UUID, data: dict[str, Any]) -> TeamLaunchRoster | None:
        """损坏的快照交给后台执行体报错收尾，避免唤醒事务回滚后回合一直排队。"""
        fields = {"name": data.get("name"), "members": data.get("members")}
        try:
            roster = TeamDefinitionCreateRequest.model_validate(fields)
        except ValidationError:
            return None
        members = tuple(
            TeamRosterMember(item.name, item.role, item.agent_id) for item in roster.members
        )
        return cls(definition_id, roster.name, members)


@dataclass(frozen=True)
class TeamDefinitionPage:
    items: tuple[TeamDefinitionRecord, ...]
    total: int
    limit: int
    offset: int


class TeamDefinitionService:
    """Team 定义、成员名单与工作区权限的业务入口；读写权限、隔离与软删除语义同 Workflow。"""

    def __init__(self, db: AsyncSession):
        self.db = db
        self.repo = TeamDefinitionRepository(db)
        self.agent_definition_service = AgentDefinitionService(db)

    async def create_definition(
        self,
        *,
        workspace_id: UUID,
        actor_user_id: UUID,
        name: str,
        description: str | None,
        is_enabled: bool,
        members: Sequence[TeamDefinitionMemberInput],
    ) -> TeamDefinitionRecord:
        await self._require_write_access(workspace_id, actor_user_id)
        await self._require_name_available(workspace_id, name)
        rows = await self._require_valid_members(workspace_id, members)
        # 名称预检查无法阻止并发创建同名 Team，由部分唯一索引兜底并转成 409。
        try:
            definition = await self.repo.create(
                workspace_id=workspace_id,
                name=name,
                description=description,
                is_enabled=is_enabled,
                created_by_user_id=actor_user_id,
            )
        except IntegrityError as exc:
            raise AgentException.message("Team名称已存在", status_code=409) from exc
        await self.repo.replace_members(definition.id, rows)
        return await self._get_required(workspace_id, definition.id)

    async def list_definitions(
        self,
        workspace_id: UUID,
        actor_user_id: UUID,
        *,
        keyword: str | None = None,
        is_enabled: bool | None = None,
        limit: int,
        offset: int,
    ) -> TeamDefinitionPage:
        await WorkspaceService(self.db).require_active_membership(
            workspace_id,
            actor_user_id,
        )
        records, total = await self.repo.list_and_count(
            workspace_id,
            keyword=keyword,
            is_enabled=is_enabled,
            limit=limit,
            offset=offset,
        )
        return TeamDefinitionPage(tuple(records), total, limit, offset)

    async def get_definition(
        self,
        workspace_id: UUID,
        definition_id: UUID,
        actor_user_id: UUID,
    ) -> TeamDefinitionRecord:
        await WorkspaceService(self.db).require_active_membership(
            workspace_id,
            actor_user_id,
        )
        return await self._get_required(workspace_id, definition_id)

    async def update_definition(
        self,
        workspace_id: UUID,
        definition_id: UUID,
        actor_user_id: UUID,
        updates: TeamDefinitionUpdateFields,
        *,
        members: Sequence[TeamDefinitionMemberInput] | None = None,
    ) -> TeamDefinitionRecord:
        await self._require_write_access(workspace_id, actor_user_id)
        definition = await self._get_required_for_update(workspace_id, definition_id)
        if "name" in updates and updates["name"] != definition.name:
            await self._require_name_available(
                workspace_id,
                updates["name"],
                exclude_definition_id=definition.id,
            )
        # members 为 None 表示不调整名单；名单校验放在改字段之前，失败时定义不被改动。
        rows: list[MemberRow] | None = None
        if members is not None:
            rows = await self._require_valid_members(workspace_id, members)

        # updates 只包含客户端显式提交的字段，字段名与 TeamDefinitionRecord 列名一致。
        for field_name, value in updates.items():
            setattr(definition, field_name, value)
        # 预检查之后仍可能有并发请求抢先占用同名，由部分唯一索引兜底并转成 409。
        try:
            await self.repo.update(definition)
        except IntegrityError as exc:
            raise AgentException.message("Team名称已存在", status_code=409) from exc
        if rows is not None:
            await self.repo.replace_members(definition.id, rows)
        return await self._get_required(workspace_id, definition.id)

    async def delete_definition(
        self,
        workspace_id: UUID,
        definition_id: UUID,
        actor_user_id: UUID,
    ) -> None:
        await self._require_write_access(workspace_id, actor_user_id)
        definition = await self._get_required_for_update(workspace_id, definition_id)
        await self.repo.soft_delete(definition)

    async def require_launch_roster(
        self,
        definition_id: UUID,
        workspace_id: UUID,
        *,
        snapshot: tuple[TeamRosterMember, ...] | None = None,
    ) -> TeamLaunchRoster:
        """校验团队状态和实际执行成员。已有会话沿用选定团队时的名单。"""
        definition = await self._get_required(workspace_id, definition_id)
        if not definition.is_enabled:
            raise AgentException.message("Team已停用", status_code=409)
        if snapshot is None:
            ordered = sorted(definition.members, key=lambda item: (item.sort_order, item.id))
            snapshot = tuple(
                TeamRosterMember(item.name, item.role, item.agent_id) for item in ordered
            )
        for item in snapshot:
            try:
                await self.agent_definition_service.require_runnable(item.agent_id, workspace_id)
            except AgentException as exc:
                raise AgentException.message(
                    f"Team成员「{item.name}」不可用：{exc.message}",
                    {"member": item.name, "agent_id": item.agent_id},
                    status_code=exc.status_code,
                ) from exc
        return TeamLaunchRoster(
            definition_id=definition.id,
            name=definition.name,
            members=snapshot,
        )

    async def _require_valid_members(
        self,
        workspace_id: UUID,
        members: Sequence[TeamDefinitionMemberInput],
    ) -> list[MemberRow]:
        """校验名单非空、成员名不重复且不是保留名、Agent 均属于本工作区；同一 Agent 可出现多次。"""
        if not members:
            raise AgentException.message("Team至少需要1个成员", status_code=422)
        seen: set[str] = set()
        duplicated: set[str] = set()
        for member in members:
            if member.name in RESERVED_MEMBER_NAMES:
                raise AgentException.message(
                    "成员名不能是 lead 或 *",
                    {"name": member.name},
                    status_code=422,
                )
            if member.name in seen:
                duplicated.add(member.name)
            seen.add(member.name)
        if duplicated:
            raise AgentException.message(
                "成员名在Team内必须唯一",
                {"names": sorted(duplicated)},
                status_code=422,
            )
        await self.agent_definition_service.require_bindable_agent_ids(
            workspace_id,
            [member.agent_id for member in members],
        )
        return [
            MemberRow(
                agent_id=member.agent_id,
                name=member.name,
                role=member.role,
                sort_order=member.sort_order,
            )
            for member in members
        ]

    async def _get_required(self, workspace_id: UUID, definition_id: UUID) -> TeamDefinitionRecord:
        definition = await self.repo.get(workspace_id, definition_id)
        if definition is None:
            raise AgentException.message("Team不存在", status_code=404)
        return definition

    async def _get_required_for_update(
        self,
        workspace_id: UUID,
        definition_id: UUID,
    ) -> TeamDefinitionRecord:
        """加行锁读取，串行化同一 Team 定义的并发更新、删除与名单替换。"""
        definition = await self.repo.get_for_update(workspace_id, definition_id)
        if definition is None:
            raise AgentException.message("Team不存在", status_code=404)
        return definition

    async def _require_write_access(self, workspace_id: UUID, actor_user_id: UUID) -> None:
        await AuthorizationService(self.db).require(
            workspace_id, actor_user_id, Permission.TEAM_DEFINITION_WRITE
        )

    async def _require_name_available(
        self,
        workspace_id: UUID,
        name: str,
        *,
        exclude_definition_id: UUID | None = None,
    ) -> None:
        existing = await self.repo.get_by_name(
            workspace_id,
            name,
            exclude_definition_id=exclude_definition_id,
        )
        if existing is not None:
            raise AgentException.message("Team名称已存在", status_code=409)


# ---------- 数据库操作：HTTP 接口经 AsyncSession 直接执行，交回值对象 ----------


def _member_inputs(items: list[TeamDefinitionMemberItem]) -> list[TeamDefinitionMemberInput]:
    """把请求 Schema 中的成员转换为 Service 的输入值对象。"""
    return [
        TeamDefinitionMemberInput(
            agent_id=item.agent_id,
            name=item.name,
            role=item.role,
            sort_order=item.sort_order,
        )
        for item in items
    ]


def definition_response(record: TeamDefinitionRecord) -> TeamDefinitionResponse:
    """组装响应，成员按 (sort_order, id) 升序并带上 Agent 名称；在脚本内读关系。"""
    response = TeamDefinitionResponse.model_validate(record)
    ordered = sorted(record.members, key=lambda item: (item.sort_order, item.id))
    members: list[TeamDefinitionMemberResponse] = []
    for item in ordered:
        # 成员 Agent 没有加载出来时（如已被软删除）名称留空。
        agent_name = None
        if item.agent is not None:
            agent_name = item.agent.name
        members.append(
            TeamDefinitionMemberResponse(
                agent_id=item.agent_id,
                agent_name=agent_name,
                name=item.name,
                role=item.role,
                sort_order=item.sort_order,
            )
        )
    return response.model_copy(update={"members": members})


async def create_definition(
    db: AsyncSession, workspace_id: UUID, actor_user_id: UUID, payload: TeamDefinitionCreateRequest
) -> TeamDefinitionResponse:
    record = await TeamDefinitionService(db).create_definition(
        workspace_id=workspace_id,
        actor_user_id=actor_user_id,
        name=payload.name,
        description=payload.description,
        is_enabled=payload.is_enabled,
        members=_member_inputs(payload.members),
    )
    return definition_response(record)


async def list_definitions(
    db: AsyncSession,
    workspace_id: UUID,
    actor_user_id: UUID,
    keyword: str | None,
    is_enabled: bool | None,
    limit: int,
    offset: int,
) -> TeamDefinitionListResponse:
    page = await TeamDefinitionService(db).list_definitions(
        workspace_id,
        actor_user_id,
        keyword=keyword,
        is_enabled=is_enabled,
        limit=limit,
        offset=offset,
    )
    return TeamDefinitionListResponse(
        items=[definition_response(record) for record in page.items],
        total=page.total,
        limit=page.limit,
        offset=page.offset,
    )


async def read_definition(
    db: AsyncSession, workspace_id: UUID, definition_id: UUID, actor_user_id: UUID
) -> TeamDefinitionResponse:
    record = await TeamDefinitionService(db).get_definition(workspace_id, definition_id, actor_user_id)
    return definition_response(record)


async def update_definition(
    db: AsyncSession,
    workspace_id: UUID,
    definition_id: UUID,
    actor_user_id: UUID,
    payload: TeamDefinitionUpdateRequest,
) -> TeamDefinitionResponse:
    """普通字段只改客户端显式提交的；名单单独传，未提交 members 时不调整名单。"""
    updates: TeamDefinitionUpdateFields = {}
    if payload.name is not None:
        updates["name"] = payload.name
    if "description" in payload.model_fields_set:
        updates["description"] = payload.description
    if payload.is_enabled is not None:
        updates["is_enabled"] = payload.is_enabled
    members = None
    if payload.members is not None:
        members = _member_inputs(payload.members)
    record = await TeamDefinitionService(db).update_definition(
        workspace_id, definition_id, actor_user_id, updates, members=members
    )
    return definition_response(record)


async def delete_definition(
    db: AsyncSession, workspace_id: UUID, definition_id: UUID, actor_user_id: UUID
) -> None:
    await TeamDefinitionService(db).delete_definition(workspace_id, definition_id, actor_user_id)
