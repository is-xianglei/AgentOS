"""部门域的数据层；模块末尾是 HTTP 接口经 AsyncSession 直接执行的数据库操作。"""

from dataclasses import dataclass
from typing import TYPE_CHECKING, TypedDict
from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession

from authorization.catalog import Permission
from authorization.service import AuthorizationService
from core.errors import AgentException
from core.responses import PageResponse
from database.integrity import unique_conflicts
from department.models import DepartmentRecord
from department.repository import DepartmentRepository
from department.schemas import (
    DepartmentAssignmentResponse,
    DepartmentCreateRequest,
    DepartmentMemberResponse,
    DepartmentResponse,
    DepartmentTreeResponse,
    UserBrief,
)
from user.directory_service import UserDirectoryService
from workspace.membership_service import MembershipService
from workspace.models import WorkspaceMemberRecord

if TYPE_CHECKING:
    from user.models import UserRecord

DEPARTMENT_CODE_INDEX = "uq_departments_workspace_code"
DEPARTMENT_ROOT_NAME_INDEX = "uq_departments_workspace_root_name"
DEPARTMENT_PARENT_NAME_INDEX = "uq_departments_workspace_parent_name"


class DepartmentUpdateFields(TypedDict, total=False):
    parent_id: UUID | None
    name: str
    code: str | None
    description: str | None
    manager_id: UUID | None
    sort_order: int
    is_active: bool


@dataclass(frozen=True)
class DepartmentTreeNode:
    department: DepartmentRecord
    children: tuple[DepartmentTreeNode, ...]
    manager: UserBrief | None = None
    member_count: int = 0
    total_member_count: int = 0


class DepartmentService:
    """部门业务规则、权限与跨域成员编排入口。"""

    def __init__(self, db: AsyncSession):
        self.db = db
        self.repo = DepartmentRepository(db)
        self.workspace_service = MembershipService(db)

    async def create_department(
        self,
        workspace_id: UUID,
        actor_user_id: UUID,
        name: str,
        parent_id: UUID | None = None,
        code: str | None = None,
        description: str | None = None,
        manager_id: UUID | None = None,
        sort_order: int = 0,
        is_active: bool = True,
    ) -> DepartmentRecord:
        await AuthorizationService(self.db).require(
            workspace_id, actor_user_id, Permission.DEPARTMENT_MANAGE
        )
        if manager_id is None:
            manager_id = actor_user_id
        # 父级或负责人在并发移除时可能失效；写入前取部门树锁并在锁内校验。
        await self.repo.lock_tree(workspace_id)
        if parent_id is not None:
            parent = await self.get_required(workspace_id, parent_id)
            if not parent.is_active:
                raise AgentException.message(
                    "不能在已停用部门下创建子部门",
                    {"field": "parent_id"},
                    status_code=409,
                    error_code="DEPARTMENT_PARENT_INACTIVE",
                )
        await self._validate_manager(workspace_id, manager_id)
        normalized_code = code.strip() or None if code is not None else None
        conflicts = {
            DEPARTMENT_CODE_INDEX: AgentException.message(
                "部门编码已被使用",
                {"field": "code"},
                status_code=409,
                error_code="DEPARTMENT_CODE_CONFLICT",
            ),
            DEPARTMENT_ROOT_NAME_INDEX: AgentException.message(
                "同级部门名称已被使用",
                {"field": "name"},
                status_code=409,
                error_code="DEPARTMENT_NAME_CONFLICT",
            ),
            DEPARTMENT_PARENT_NAME_INDEX: AgentException.message(
                "同级部门名称已被使用",
                {"field": "name"},
                status_code=409,
                error_code="DEPARTMENT_NAME_CONFLICT",
            ),
        }
        with unique_conflicts(conflicts):
            return await self.repo.create(
                workspace_id=workspace_id,
                parent_id=parent_id,
                name=name,
                code=normalized_code,
                description=description,
                manager_id=manager_id,
                sort_order=sort_order,
                is_active=is_active,
            )

    async def get_required(
        self,
        workspace_id: UUID,
        department_id: UUID,
    ) -> DepartmentRecord:
        department = await self.repo.get_by_id(workspace_id, department_id)
        if department is None:
            raise AgentException.message("部门不存在", status_code=404)
        return department

    async def has_department(self, workspace_id: UUID, department_id: UUID) -> bool:
        """列表筛选只匹配工作区内未删除的部门。"""
        return await self.repo.get_by_id(workspace_id, department_id) is not None

    async def get_department(
        self,
        workspace_id: UUID,
        department_id: UUID,
        actor_user_id: UUID,
    ) -> DepartmentRecord:
        await self.workspace_service.require_active_membership(workspace_id, actor_user_id)
        return await self.get_required(workspace_id, department_id)

    async def list_departments(
        self,
        workspace_id: UUID,
        actor_user_id: UUID,
    ) -> list[DepartmentRecord]:
        await self.workspace_service.require_active_membership(workspace_id, actor_user_id)
        return await self.repo.list_by_workspace(workspace_id)

    async def list_department_page(
        self,
        workspace_id: UUID,
        actor_user_id: UUID,
        *,
        limit: int,
        offset: int,
    ) -> PageResponse[DepartmentResponse]:
        await self.workspace_service.require_active_membership(workspace_id, actor_user_id)
        total = await self.repo.count_by_workspace(workspace_id)
        departments = await self.repo.list_by_workspace(workspace_id, limit=limit, offset=offset)
        items = await self.enrich_departments(workspace_id, departments)
        return PageResponse[DepartmentResponse](
            items=items, total=total, limit=limit, offset=offset
        )

    async def get_department_tree(
        self,
        workspace_id: UUID,
        actor_user_id: UUID,
    ) -> tuple[DepartmentTreeNode, ...]:
        departments = await self.list_departments(workspace_id, actor_user_id)
        return await self._enrich_tree(workspace_id, self._build_tree(departments))

    async def enrich_departments(
        self,
        workspace_id: UUID,
        departments: list[DepartmentRecord],
    ) -> list[DepartmentResponse]:
        if not departments:
            return []
        department_ids = [department.id for department in departments]
        member_rows = await self.workspace_service.list_members_by_department_ids(
            workspace_id,
            department_ids,
        )
        member_counts: dict[UUID, int] = {}
        for member, _ in member_rows:
            if member.department_id is not None:
                member_counts[member.department_id] = member_counts.get(member.department_id, 0) + 1
        manager_ids = [department.manager_id for department in departments if department.manager_id]
        users = await UserDirectoryService(self.db).list_users_by_ids(manager_ids)
        user_map = {user.id: user for user in users}
        responses: list[DepartmentResponse] = []
        for department in departments:
            member_count = member_counts.get(department.id, 0)
            manager = user_map.get(department.manager_id) if department.manager_id else None
            response = _department_response(
                department,
                manager=self._user_brief(manager),
                member_count=member_count,
                total_member_count=member_count,
            )
            responses.append(response)
        return responses

    async def update_department(
        self,
        workspace_id: UUID,
        department_id: UUID,
        actor_user_id: UUID,
        updates: DepartmentUpdateFields,
    ) -> DepartmentRecord:
        if "parent_id" in updates or "is_active" in updates or "manager_id" in updates:
            # 层级、启停和负责人变更共用事务锁，维护部门树及成员引用的一致性。
            await self.repo.lock_tree(workspace_id)
        department = await self.get_required(workspace_id, department_id)
        await self._require_manager_or_roles(workspace_id, actor_user_id, department)

        # updates 只包含客户端显式提交的字段；parent_id 为 None 表示移到顶级。
        if "parent_id" in updates:
            parent_id = updates["parent_id"]
            if parent_id == department.id:
                raise AgentException.message(
                    "部门不能以自身作为父部门",
                    {"field": "parent_id"},
                    status_code=400,
                    error_code="DEPARTMENT_PARENT_INVALID",
                )
            if parent_id is not None:
                # READ COMMITTED 下拿锁后的查询能看到先提交的移动。
                parent = await self.get_required(workspace_id, parent_id)
                if not parent.is_active:
                    raise AgentException.message(
                        "不能移动到已停用部门下",
                        {"field": "parent_id"},
                        status_code=409,
                        error_code="DEPARTMENT_PARENT_INACTIVE",
                    )
                # 移到自己的子孙部门下会让部门树形成环。
                descendants = await self.repo.list_descendants(workspace_id, department.id)
                if parent_id in {item.id for item in descendants}:
                    raise AgentException.message(
                        "不能将部门移动到其子孙部门下",
                        {"field": "parent_id"},
                        status_code=409,
                        error_code="DEPARTMENT_PARENT_CYCLE",
                    )
            department.parent_id = parent_id

        if "manager_id" in updates:
            manager_id = updates["manager_id"]
            await self._validate_manager(workspace_id, manager_id)
            department.manager_id = manager_id
        if "name" in updates:
            department.name = updates["name"]
        if "code" in updates:
            code = updates["code"]
            department.code = code.strip() or None if code is not None else None
        if "description" in updates:
            department.description = updates["description"]
        if "sort_order" in updates:
            department.sort_order = updates["sort_order"]
        if "is_active" in updates:
            department.is_active = updates["is_active"]
        conflicts = {
            DEPARTMENT_CODE_INDEX: AgentException.message(
                "部门编码已被使用",
                {"field": "code"},
                status_code=409,
                error_code="DEPARTMENT_CODE_CONFLICT",
            ),
            DEPARTMENT_ROOT_NAME_INDEX: AgentException.message(
                "同级部门名称已被使用",
                {"field": "name"},
                status_code=409,
                error_code="DEPARTMENT_NAME_CONFLICT",
            ),
            DEPARTMENT_PARENT_NAME_INDEX: AgentException.message(
                "同级部门名称已被使用",
                {"field": "name"},
                status_code=409,
                error_code="DEPARTMENT_NAME_CONFLICT",
            ),
        }
        with unique_conflicts(conflicts):
            return await self.repo.update(department)

    async def delete_department(
        self,
        workspace_id: UUID,
        department_id: UUID,
        actor_user_id: UUID,
    ) -> None:
        """软删除部门，要求部门管理权限；只能删除没有子部门且没有成员的叶子部门。"""
        await AuthorizationService(self.db).require(
            workspace_id, actor_user_id, Permission.DEPARTMENT_MANAGE
        )
        # 并发建子部门或移入部门未提交时，叶子检查看不到新子部门，删除后它会挂在已删除部门下；
        # 与 create_department、update_department 共用部门树锁串行化，锁内再加载和检查。
        await self.repo.lock_tree(workspace_id)
        department = await self.get_required(workspace_id, department_id)
        if await self.repo.has_children(workspace_id, department.id):
            raise AgentException.message("仅允许删除叶子部门", status_code=409)
        if await self.workspace_service.has_members_in_department_ids(
            workspace_id,
            [department.id],
        ):
            raise AgentException.message("部门仍有成员，不能删除", status_code=409)
        await self.repo.delete(department)

    async def batch_update_status(
        self,
        workspace_id: UUID,
        actor_user_id: UUID,
        department_ids: list[UUID],
        is_active: bool,
    ) -> int:
        """在部门树锁内校验全部目标，仅更新选中的部门。"""
        await AuthorizationService(self.db).require(
            workspace_id,
            actor_user_id,
            Permission.DEPARTMENT_MANAGE,
        )
        await self.repo.lock_tree(workspace_id)
        unique_ids = list(dict.fromkeys(department_ids))
        departments = await self.repo.list_by_ids(workspace_id, unique_ids)
        found_ids = {department.id for department in departments}
        missing_ids = [
            department_id for department_id in unique_ids if department_id not in found_ids
        ]
        if missing_ids:
            raise AgentException.message(
                "存在不存在的部门",
                {"department_ids": missing_ids},
                status_code=404,
                error_code="DEPARTMENT_NOT_FOUND",
            )
        updated_count = 0
        for department in departments:
            if department.is_active == is_active:
                continue
            department.is_active = is_active
            updated_count += 1
        await self.db.flush()
        return updated_count

    async def list_ancestors(
        self,
        workspace_id: UUID,
        department_id: UUID,
        actor_user_id: UUID,
    ) -> list[DepartmentRecord]:
        await self.workspace_service.require_active_membership(workspace_id, actor_user_id)
        await self.get_required(workspace_id, department_id)
        return await self.repo.list_ancestors(workspace_id, department_id)

    async def list_descendants(
        self,
        workspace_id: UUID,
        department_id: UUID,
        actor_user_id: UUID,
    ) -> list[DepartmentRecord]:
        await self.workspace_service.require_active_membership(workspace_id, actor_user_id)
        await self.get_required(workspace_id, department_id)
        return await self.repo.list_descendants(workspace_id, department_id)

    async def get_department_filter_ids(
        self,
        workspace_id: UUID,
        department_id: UUID,
        *,
        include_descendants: bool,
    ) -> list[UUID]:
        """返回成员列表筛选使用的部门 ID，由部门域统一校验层级。"""
        department = await self.get_required(workspace_id, department_id)
        department_ids = [department.id]
        if include_descendants:
            descendants = await self.repo.list_descendants(workspace_id, department.id)
            department_ids.extend(item.id for item in descendants)
        return department_ids

    async def list_members(
        self,
        workspace_id: UUID,
        department_id: UUID,
        actor_user_id: UUID,
        *,
        include_descendants: bool = False,
    ) -> list[tuple[WorkspaceMemberRecord, dict[str, object]]]:
        await self.workspace_service.require_active_membership(workspace_id, actor_user_id)
        department = await self.get_required(workspace_id, department_id)
        department_ids = [department.id]
        if include_descendants:
            descendants = await self.repo.list_descendants(workspace_id, department.id)
            department_ids.extend(item.id for item in descendants)
        return await self.workspace_service.list_members_by_department_ids(
            workspace_id,
            department_ids,
        )

    async def set_member_department(
        self,
        workspace_id: UUID,
        user_id: UUID,
        actor_user_id: UUID,
        department_id: UUID | None,
        job_title: str | None,
    ) -> WorkspaceMemberRecord:
        actor = await self.workspace_service.require_active_membership(
            workspace_id,
            actor_user_id,
        )
        member = await self.workspace_service.require_member_user_available(workspace_id, user_id)
        target: DepartmentRecord | None = None
        if department_id is not None:
            # 目标部门被并发删除且未提交时仍能读到它，成员会挂在已删除部门下；与 delete_department
            # 共用部门树锁，锁内再校验。移出部门不加锁：不会产生不一致，只会让并发删除更保守地拒绝。
            await self.repo.lock_tree(workspace_id)
            target = await self.get_required(workspace_id, department_id)
            if not target.is_active:
                raise AgentException.message(
                    "不能向已停用部门分配成员",
                    {"field": "department_id"},
                    status_code=409,
                    error_code="DEPARTMENT_INACTIVE",
                )

        # 有部门管理权限的成员可任意调整；部门负责人只能在自己负责的部门之间调动成员，
        # 成员原部门和目标部门（存在的那些）都必须由当前操作者负责。
        if not await AuthorizationService(self.db).allows_member(
            workspace_id, actor.id, Permission.DEPARTMENT_MANAGE
        ):
            managed_department_ids: set[UUID] = set()
            if member.department_id is not None:
                managed_department_ids.add(member.department_id)
            if target is not None:
                managed_department_ids.add(target.id)
            if not managed_department_ids:
                raise AgentException.message("无权管理该成员的部门归属", status_code=403)
            for managed_department_id in managed_department_ids:
                managed = await self.get_required(workspace_id, managed_department_id)
                if managed.manager_id != actor_user_id:
                    raise AgentException.message("无权跨负责人部门移动成员", status_code=403)

        return await self.workspace_service.set_member_department(
            workspace_id,
            user_id,
            department_id,
            job_title,
        )

    async def require_department_ids(
        self,
        workspace_id: UUID,
        department_ids: list[UUID],
    ) -> list[DepartmentRecord]:
        """供会话共享等跨域编排校验部门均属于工作区且处于启用状态。"""
        # 去重但保留传入顺序，报错时 invalid_ids 的顺序与请求一致。
        unique_ids = list(dict.fromkeys(department_ids))
        departments = await self.repo.list_by_ids(workspace_id, unique_ids)
        active_ids = {department.id for department in departments if department.is_active}
        invalid_ids: list[UUID] = []
        for department_id in unique_ids:
            if department_id not in active_ids:
                invalid_ids.append(department_id)
        if invalid_ids:
            raise AgentException.message(
                "共享目标包含无效部门",
                {"department_ids": invalid_ids},
                status_code=400,
                error_code="DEPARTMENT_TARGET_INVALID",
            )
        return departments

    async def clear_manager_assignments(self, workspace_id: UUID, user_id: UUID) -> None:
        """工作区移除成员时清除本域持有的部门负责人引用。"""
        await self.repo.lock_tree(workspace_id)
        await self.repo.clear_manager_assignments(workspace_id, user_id)

    async def get_member_department_scope_ids(
        self,
        workspace_id: UUID,
        user_id: UUID,
    ) -> list[UUID]:
        """返回成员直属部门及其有效祖先，供“共享给部门（含子部门）”判定。"""
        member = await self.workspace_service.require_active_membership(workspace_id, user_id)
        return await self.get_department_scope_ids(workspace_id, member.department_id)

    async def get_department_scope_ids(
        self,
        workspace_id: UUID,
        department_id: UUID | None,
    ) -> list[UUID]:
        """调用方已校验成员时，按直属部门解析自身及有效祖先。"""
        if department_id is None:
            return []
        department = await self.repo.get_by_id(workspace_id, department_id)
        if department is None or not department.is_active:
            return []
        ancestors = await self.repo.list_ancestors(workspace_id, department.id)
        # 停用的祖先自身不计入范围，但不截断更上层的祖先。
        scope_ids = [department.id]
        for ancestor in ancestors:
            if ancestor.is_active:
                scope_ids.append(ancestor.id)
        return scope_ids

    async def is_department_in_shared_departments(
        self,
        workspace_id: UUID,
        department_id: UUID | None,
        shared_department_ids: list[UUID],
    ) -> bool:
        """调用方已校验成员时，判断直属部门或任一祖先是否在共享范围内。"""
        if not shared_department_ids:
            return False
        scope_ids = await self.get_department_scope_ids(workspace_id, department_id)
        return not set(scope_ids).isdisjoint(shared_department_ids)

    async def is_user_in_shared_departments(
        self,
        workspace_id: UUID,
        user_id: UUID,
        shared_department_ids: list[UUID],
    ) -> bool:
        if not shared_department_ids:
            return False
        member = await self.workspace_service.require_active_membership(workspace_id, user_id)
        return await self.is_department_in_shared_departments(
            workspace_id,
            member.department_id,
            shared_department_ids,
        )

    async def _validate_manager(self, workspace_id: UUID, manager_id: UUID | None) -> None:
        if manager_id is not None:
            await self.workspace_service.require_active_user_ids(workspace_id, [manager_id])

    async def _require_manager_or_roles(
        self,
        workspace_id: UUID,
        actor_user_id: UUID,
        department: DepartmentRecord,
    ) -> None:
        member = await self.workspace_service.require_active_membership(
            workspace_id,
            actor_user_id,
        )
        if department.manager_id == actor_user_id or await AuthorizationService(self.db).allows_member(
            workspace_id, member.id, Permission.DEPARTMENT_MANAGE
        ):
            return
        raise AgentException.message("无权管理该部门", status_code=403)

    def _build_tree(
        self,
        departments: list[DepartmentRecord],
    ) -> tuple[DepartmentTreeNode, ...]:
        """按 parent_id 把平铺列表组装成树，保留列表原有的排序。"""
        department_ids = {department.id for department in departments}
        # 父部门不在列表中（如已软删除）的部门挂到根节点（键为 None）下。
        children_by_parent: dict[UUID | None, list[DepartmentRecord]] = {}
        for department in departments:
            parent_id = department.parent_id
            if parent_id not in department_ids:
                parent_id = None
            children_by_parent.setdefault(parent_id, []).append(department)

        visited: set[UUID] = set()

        def build(department: DepartmentRecord, path: frozenset[UUID]) -> DepartmentTreeNode:
            # path 是从根到当前节点的部门 ID，重复出现说明存在环。
            if department.id in path:
                raise AgentException.message(
                    "部门层级存在循环，无法生成部门树",
                    status_code=500,
                    error_code="DEPARTMENT_TREE_CORRUPT",
                )
            visited.add(department.id)
            next_path = path | {department.id}
            child_nodes: list[DepartmentTreeNode] = []
            for child in children_by_parent.get(department.id, []):
                child_nodes.append(build(child, next_path))
            return DepartmentTreeNode(department=department, children=tuple(child_nodes))

        root_nodes: list[DepartmentTreeNode] = []
        for root in children_by_parent.get(None, []):
            root_nodes.append(build(root, frozenset()))
        # 环上的部门互为父子，从根出发永远到达不了，用访问数量兜底检测。
        if len(visited) != len(departments):
            raise AgentException.message(
                "部门层级存在循环，无法生成部门树",
                status_code=500,
                error_code="DEPARTMENT_TREE_CORRUPT",
            )
        return tuple(root_nodes)

    async def _enrich_tree(
        self,
        workspace_id: UUID,
        nodes: tuple[DepartmentTreeNode, ...],
    ) -> tuple[DepartmentTreeNode, ...]:
        departments: list[DepartmentRecord] = []

        def collect(node: DepartmentTreeNode) -> None:
            departments.append(node.department)
            for child in node.children:
                collect(child)

        for node in nodes:
            collect(node)
        if not departments:
            return nodes
        member_rows = await self.workspace_service.list_members_by_department_ids(
            workspace_id,
            [department.id for department in departments],
        )
        direct_counts: dict[UUID, int] = {}
        for member, _ in member_rows:
            if member.department_id is not None:
                direct_counts[member.department_id] = direct_counts.get(member.department_id, 0) + 1
        manager_ids = [department.manager_id for department in departments if department.manager_id]
        users = await UserDirectoryService(self.db).list_users_by_ids(manager_ids)
        user_map = {user.id: user for user in users}

        def enrich(node: DepartmentTreeNode) -> DepartmentTreeNode:
            children = tuple(enrich(child) for child in node.children)
            total = direct_counts.get(node.department.id, 0) + sum(
                child.total_member_count for child in children
            )
            manager_id = node.department.manager_id
            return DepartmentTreeNode(
                department=node.department,
                children=children,
                manager=self._user_brief(user_map.get(manager_id) if manager_id else None),
                member_count=direct_counts.get(node.department.id, 0),
                total_member_count=total,
            )

        return tuple(enrich(node) for node in nodes)

    @staticmethod
    def _user_brief(user: UserRecord | None) -> UserBrief | None:
        if user is None:
            return None
        return UserBrief(
            id=user.id,
            name=user.full_name or user.username,
            email=user.email,
            avatar_url=user.avatar_url,
        )


# ---------- 数据库操作：HTTP 接口经 AsyncSession 直接执行，交回值对象 ----------


def _department_response(
    department: DepartmentRecord,
    *,
    manager: UserBrief | None,
    member_count: int,
    total_member_count: int,
) -> DepartmentResponse:
    """从部门列和已查询的摘要构造响应，避免异步 ORM 关系触发隐式查询。"""
    return DepartmentResponse(
        id=department.id,
        workspace_id=department.workspace_id,
        parent_id=department.parent_id,
        name=department.name,
        code=department.code,
        description=department.description,
        manager_id=department.manager_id,
        manager=manager,
        member_count=member_count,
        total_member_count=total_member_count,
        sort_order=department.sort_order,
        is_active=department.is_active,
        created_at=department.created_at,
        updated_at=department.updated_at,
    )


def _tree_response(node: DepartmentTreeNode) -> DepartmentTreeResponse:
    """递归把部门树节点转换为响应 Schema。"""
    department = _department_response(
        node.department,
        manager=node.manager,
        member_count=node.member_count,
        total_member_count=node.total_member_count,
    )
    children = [_tree_response(child) for child in node.children]
    return DepartmentTreeResponse(**department.model_dump(), children=children)


async def create_department(
    db: AsyncSession, workspace_id: UUID, actor_user_id: UUID, payload: DepartmentCreateRequest
) -> DepartmentResponse:
    service = DepartmentService(db)
    department = await service.create_department(
        workspace_id=workspace_id,
        actor_user_id=actor_user_id,
        name=payload.name,
        parent_id=payload.parent_id,
        code=payload.code,
        description=payload.description,
        manager_id=payload.manager_id,
        sort_order=payload.sort_order,
        is_active=payload.is_active,
    )
    responses = await service.enrich_departments(workspace_id, [department])
    return responses[0]


async def list_departments(
    db: AsyncSession,
    workspace_id: UUID,
    actor_user_id: UUID,
    *,
    limit: int,
    offset: int,
) -> PageResponse[DepartmentResponse]:
    return await DepartmentService(db).list_department_page(
        workspace_id,
        actor_user_id,
        limit=limit,
        offset=offset,
    )


async def read_department_tree(
    db: AsyncSession, workspace_id: UUID, actor_user_id: UUID
) -> list[DepartmentTreeResponse]:
    tree = await DepartmentService(db).get_department_tree(workspace_id, actor_user_id)
    return [_tree_response(node) for node in tree]


async def read_department(
    db: AsyncSession, workspace_id: UUID, department_id: UUID, actor_user_id: UUID
) -> DepartmentResponse:
    service = DepartmentService(db)
    department = await service.get_department(workspace_id, department_id, actor_user_id)
    responses = await service.enrich_departments(workspace_id, [department])
    return responses[0]


async def update_department(
    db: AsyncSession,
    workspace_id: UUID,
    department_id: UUID,
    actor_user_id: UUID,
    updates: DepartmentUpdateFields,
) -> DepartmentResponse:
    """部分更新部门；updates 只含客户端显式提交的字段，显式提交 null 的可空字段会被清空。"""
    service = DepartmentService(db)
    department = await service.update_department(workspace_id, department_id, actor_user_id, updates)
    responses = await service.enrich_departments(workspace_id, [department])
    return responses[0]


async def delete_department(
    db: AsyncSession, workspace_id: UUID, department_id: UUID, actor_user_id: UUID
) -> None:
    await DepartmentService(db).delete_department(workspace_id, department_id, actor_user_id)


async def batch_update_status(
    db: AsyncSession,
    workspace_id: UUID,
    actor_user_id: UUID,
    department_ids: list[UUID],
    is_active: bool,
) -> int:
    return await DepartmentService(db).batch_update_status(
        workspace_id,
        actor_user_id,
        department_ids,
        is_active,
    )


async def list_ancestors(
    db: AsyncSession, workspace_id: UUID, department_id: UUID, actor_user_id: UUID
) -> list[DepartmentResponse]:
    service = DepartmentService(db)
    departments = await service.list_ancestors(workspace_id, department_id, actor_user_id)
    return await service.enrich_departments(workspace_id, departments)


async def list_descendants(
    db: AsyncSession, workspace_id: UUID, department_id: UUID, actor_user_id: UUID
) -> list[DepartmentResponse]:
    service = DepartmentService(db)
    departments = await service.list_descendants(workspace_id, department_id, actor_user_id)
    return await service.enrich_departments(workspace_id, departments)


async def list_department_members(
    db: AsyncSession,
    workspace_id: UUID,
    department_id: UUID,
    actor_user_id: UUID,
    include_descendants: bool,
) -> list[DepartmentMemberResponse]:
    members = await DepartmentService(db).list_members(
        workspace_id,
        department_id,
        actor_user_id,
        include_descendants=include_descendants,
    )
    roles = await AuthorizationService(db).member_roles([member.id for member, _ in members])
    response: list[DepartmentMemberResponse] = []
    for member, user in members:
        # 用户信息来自跨域返回的 dict[str, object]，可空字段只接受字符串。
        full_name = user["full_name"]
        if not isinstance(full_name, str):
            full_name = None
        avatar_url = user["avatar_url"]
        if not isinstance(avatar_url, str):
            avatar_url = None
        response.append(
            DepartmentMemberResponse(
                id=member.id,
                workspace_id=member.workspace_id,
                user_id=member.user_id,
                username=str(user["username"]),
                email=str(user["email"]),
                full_name=full_name,
                avatar_url=avatar_url,
                roles=roles.get(member.id, []),
                department_id=member.department_id,
                job_title=member.job_title,
                joined_at=member.joined_at,
            )
        )
    return response


async def set_member_department(
    db: AsyncSession,
    workspace_id: UUID,
    user_id: UUID,
    actor_user_id: UUID,
    department_id: UUID | None,
    job_title: str | None,
) -> DepartmentAssignmentResponse:
    member = await DepartmentService(db).set_member_department(
        workspace_id=workspace_id,
        user_id=user_id,
        actor_user_id=actor_user_id,
        department_id=department_id,
        job_title=job_title,
    )
    return DepartmentAssignmentResponse.model_validate(member)
