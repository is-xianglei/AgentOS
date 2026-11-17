from collections.abc import Sequence
from dataclasses import dataclass
from typing import TypedDict

from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from agent.service import AgentDefinitionService
from core.errors import AgentException
from team_definition.models import RESERVED_MEMBER_NAMES, TeamDefinitionRecord
from team_definition.repository import MemberRow, TeamDefinitionRepository
from workspace.service import WorkspaceService


class TeamDefinitionUpdateFields(TypedDict, total=False):
    name: str
    description: str | None
    is_enabled: bool


@dataclass(frozen=True)
class TeamDefinitionMemberInput:
    """保存期的成员输入：成员名、角色、对应的自建 Agent 与顺序。"""

    agent_id: int
    name: str
    role: str
    sort_order: int = 0


@dataclass(frozen=True)
class TeamRosterMember:
    """建会话时快照进运行时团队的一名成员。"""

    name: str
    role: str
    agent_id: int


@dataclass(frozen=True)
class TeamLaunchRoster:
    """可用于新建会话的 Team 名单：name 作运行时团队名，成员按 (sort_order, id) 升序。"""

    definition_id: int
    name: str
    members: tuple[TeamRosterMember, ...]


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
        workspace_id: int,
        actor_user_id: int,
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
        workspace_id: int,
        actor_user_id: int,
        *,
        keyword: str | None = None,
        is_enabled: bool | None = None,
        limit: int,
        offset: int,
    ) -> TeamDefinitionPage:
        await self.db.run_sync(
            lambda sync_db: WorkspaceService(sync_db).require_active_membership(
                workspace_id,
                actor_user_id,
            )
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
        workspace_id: int,
        definition_id: int,
        actor_user_id: int,
    ) -> TeamDefinitionRecord:
        await self.db.run_sync(
            lambda sync_db: WorkspaceService(sync_db).require_active_membership(
                workspace_id,
                actor_user_id,
            )
        )
        return await self._get_required(workspace_id, definition_id)

    async def update_definition(
        self,
        workspace_id: int,
        definition_id: int,
        actor_user_id: int,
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
        workspace_id: int,
        definition_id: int,
        actor_user_id: int,
    ) -> None:
        await self._require_write_access(workspace_id, actor_user_id)
        definition = await self._get_required_for_update(workspace_id, definition_id)
        await self.repo.soft_delete(definition)

    async def require_launch_roster(
        self,
        definition_id: int,
        workspace_id: int,
    ) -> TeamLaunchRoster:
        """按可信工作区取可用于新建会话的名单，供运行时准入时预建运行时团队。

        定义不存在 404、已停用 409；任一成员的 Agent 不可运行时沿用 Agent 的错误码，
        details 带上成员名。名单在建会话时快照，之后改定义不影响已有会话。
        """
        definition = await self._get_required(workspace_id, definition_id)
        if not definition.is_enabled:
            raise AgentException.message("Team已停用", status_code=409)
        # 关系声明里已有同样的 order_by，这里再排一次，不依赖加载方式。
        ordered = sorted(definition.members, key=lambda item: (item.sort_order, item.id))
        members: list[TeamRosterMember] = []
        for item in ordered:
            try:
                await self.agent_definition_service.require_runnable(item.agent_id, workspace_id)
            except AgentException as exc:
                raise AgentException.message(
                    f"Team成员「{item.name}」不可用：{exc.message}",
                    {"member": item.name, "agent_id": item.agent_id},
                    status_code=exc.status_code,
                ) from exc
            members.append(TeamRosterMember(name=item.name, role=item.role, agent_id=item.agent_id))
        return TeamLaunchRoster(
            definition_id=definition.id,
            name=definition.name,
            members=tuple(members),
        )

    async def _require_valid_members(
        self,
        workspace_id: int,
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

    async def _get_required(self, workspace_id: int, definition_id: int) -> TeamDefinitionRecord:
        definition = await self.repo.get(workspace_id, definition_id)
        if definition is None:
            raise AgentException.message("Team不存在", status_code=404)
        return definition

    async def _get_required_for_update(
        self,
        workspace_id: int,
        definition_id: int,
    ) -> TeamDefinitionRecord:
        """加行锁读取，串行化同一 Team 定义的并发更新、删除与名单替换。"""
        definition = await self.repo.get_for_update(workspace_id, definition_id)
        if definition is None:
            raise AgentException.message("Team不存在", status_code=404)
        return definition

    async def _require_write_access(self, workspace_id: int, actor_user_id: int) -> None:
        await self.db.run_sync(
            lambda sync_db: WorkspaceService(sync_db).require_workspace_role(
                workspace_id,
                actor_user_id,
                {"owner", "admin"},
            )
        )

    async def _require_name_available(
        self,
        workspace_id: int,
        name: str,
        *,
        exclude_definition_id: int | None = None,
    ) -> None:
        existing = await self.repo.get_by_name(
            workspace_id,
            name,
            exclude_definition_id=exclude_definition_id,
        )
        if existing is not None:
            raise AgentException.message("Team名称已存在", status_code=409)
