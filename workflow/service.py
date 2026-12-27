"""Workflow 域的数据层；模块末尾是 HTTP 接口经 AsyncSession 直接执行的数据库操作。"""

from collections.abc import Sequence
from dataclasses import dataclass
from typing import TypedDict
from uuid import UUID

from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from agent.service import AgentDefinitionService
from authorization.catalog import Permission
from authorization.service import AuthorizationService
from core.errors import AgentException
from workflow.models import WorkflowMode, WorkflowRecord, WorkflowTurnRecord
from workflow.repository import WorkflowRepository
from workflow.schemas import (
    WorkflowAgentItem,
    WorkflowAgentResponse,
    WorkflowCreateRequest,
    WorkflowListResponse,
    WorkflowResponse,
    WorkflowUpdateRequest,
)
from workspace.service import WorkspaceService


class WorkflowUpdateFields(TypedDict, total=False):
    name: str
    description: str | None
    mode: WorkflowMode
    is_enabled: bool


@dataclass(frozen=True)
class WorkflowMemberInput:
    """保存期的成员输入，仅携带绑定关系与顺序。"""

    agent_id: UUID
    sort_order: int = 0


@dataclass(frozen=True)
class WorkflowRunMember:
    """运行期成员视图，已按 (sort_order, agent_id) 升序。"""

    agent_id: UUID
    sort_order: int


@dataclass(frozen=True)
class WorkflowPlanMember:
    """冻结计划里的一名成员：Agent ID 与冻结时的名称（顺序模式的交接提示、汇总时的成员名用它）。"""

    agent_id: UUID
    name: str


@dataclass(frozen=True)
class WorkflowPlan:
    """Workflow 回合冻结的编排计划与已落库的决策（§13.1）：续跑按它继续，不重新读定义、不重新路由。

    routed_agent_id 是智能路由已落库的决策；merge_agent_ids 是并行汇总已落库的输入（参与汇总的成员，按计划顺序）。
    """

    mode: WorkflowMode
    members: tuple[WorkflowPlanMember, ...]
    routed_agent_id: UUID | None = None
    merge_agent_ids: tuple[UUID, ...] | None = None

    def member(self, agent_id: UUID) -> WorkflowPlanMember:
        for item in self.members:
            if item.agent_id == agent_id:
                return item
        raise AgentException.message("Workflow计划里没有这个成员", {"agent_id": agent_id})

    @classmethod
    def of(cls, record: WorkflowTurnRecord) -> WorkflowPlan:
        merge = record.merge_agent_ids
        return cls(
            mode=WorkflowMode(record.mode),
            members=tuple(
                WorkflowPlanMember(agent_id=UUID(item["agent_id"]), name=item["name"])
                for item in record.members
            ),
            routed_agent_id=record.routed_agent_id,
            merge_agent_ids=tuple(UUID(item) for item in merge) if merge is not None else None,
        )


@dataclass(frozen=True)
class WorkflowModeMeta:
    mode: WorkflowMode
    name: str
    description: str


@dataclass(frozen=True)
class WorkflowPage:
    items: tuple[WorkflowRecord, ...]
    total: int
    limit: int
    offset: int


# 三种模式的静态元数据，不落库；差异全部体现在运行时编排器。
_MODE_METAS: tuple[WorkflowModeMeta, ...] = (
    WorkflowModeMeta(
        mode=WorkflowMode.SEQUENTIAL,
        name="顺序执行",
        description="成员按 sort_order 依次执行，后一个成员同时收到用户原始提问与前一个成员的输出。",
    ),
    WorkflowModeMeta(
        mode=WorkflowMode.PARALLEL,
        name="并行执行",
        description="全部成员并发执行同一提问，最终由 LLM 汇总各成员结果；至少需要 2 个成员。",
    ),
    WorkflowModeMeta(
        mode=WorkflowMode.LLM_ROUTING,
        name="智能路由",
        description="由 LLM 依据成员描述挑选唯一一个成员执行，其余成员不运行；至少需要 2 个成员。",
    ),
)


class WorkflowService:
    """Workflow 定义、成员绑定与工作区权限的业务入口。"""

    def __init__(self, db: AsyncSession):
        self.db = db
        self.repo = WorkflowRepository(db)
        self.agent_definition_service = AgentDefinitionService(db)

    async def create_workflow(
        self,
        *,
        workspace_id: UUID,
        actor_user_id: UUID,
        name: str,
        description: str | None,
        mode: WorkflowMode,
        is_enabled: bool,
        members: Sequence[WorkflowMemberInput],
    ) -> WorkflowRecord:
        await self._require_write_access(workspace_id, actor_user_id)
        await self._require_name_available(workspace_id, name)
        normalized_members = await self._require_bindable_members(workspace_id, members)
        # 名称预检查无法阻止并发创建同名 Workflow，由唯一索引兜底并转成 409。
        try:
            workflow = await self.repo.create(
                workspace_id=workspace_id,
                name=name,
                description=description,
                mode=mode.value,
                is_enabled=is_enabled,
                created_by_user_id=actor_user_id,
            )
        except IntegrityError as exc:
            raise AgentException.message("Workflow名称已存在", status_code=409) from exc

        await self.repo.replace_members(workflow.id, normalized_members)
        return await self._get_required(workspace_id, workflow.id)

    async def list_workflows(
        self,
        workspace_id: UUID,
        actor_user_id: UUID,
        *,
        keyword: str | None = None,
        is_enabled: bool | None = None,
        limit: int,
        offset: int,
    ) -> WorkflowPage:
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
        return WorkflowPage(tuple(records), total, limit, offset)

    async def get_workflow(
        self,
        workspace_id: UUID,
        workflow_id: UUID,
        actor_user_id: UUID,
    ) -> WorkflowRecord:
        await WorkspaceService(self.db).require_active_membership(
            workspace_id,
            actor_user_id,
        )
        return await self._get_required(workspace_id, workflow_id)

    async def update_workflow(
        self,
        workspace_id: UUID,
        workflow_id: UUID,
        actor_user_id: UUID,
        updates: WorkflowUpdateFields,
        *,
        members: Sequence[WorkflowMemberInput] | None = None,
    ) -> WorkflowRecord:
        await self._require_write_access(workspace_id, actor_user_id)
        workflow = await self._get_required_for_update(workspace_id, workflow_id)
        if "name" in updates and updates["name"] != workflow.name:
            await self._require_name_available(
                workspace_id,
                updates["name"],
                exclude_workflow_id=workflow.id,
            )
        # members 为 None 表示不调整成员；成员校验放在改字段之前，校验失败时 workflow 不被改动。
        normalized_members: dict[UUID, int] | None = None
        if members is not None:
            normalized_members = await self._require_bindable_members(workspace_id, members)

        # updates 只包含客户端显式提交的字段；mode 在库里存字符串，需要取枚举值。
        for field_name, value in updates.items():
            if isinstance(value, WorkflowMode):
                value = value.value
            setattr(workflow, field_name, value)
        # 预检查之后仍可能有并发请求抢先占用同名，由唯一索引兜底并转成 409。
        try:
            await self.repo.update(workflow)
        except IntegrityError as exc:
            raise AgentException.message("Workflow名称已存在", status_code=409) from exc
        if normalized_members is not None:
            await self.repo.replace_members(workflow.id, normalized_members)
        return await self._get_required(workspace_id, workflow.id)

    async def delete_workflow(
        self,
        workspace_id: UUID,
        workflow_id: UUID,
        actor_user_id: UUID,
    ) -> None:
        await self._require_write_access(workspace_id, actor_user_id)
        workflow = await self._get_required_for_update(workspace_id, workflow_id)
        await self.repo.soft_delete(workflow)

    async def require_runnable(self, workflow_id: UUID, workspace_id: UUID) -> WorkflowRecord:
        """按可信工作区读取可运行Workflow，供Session和编排运行时复用。"""
        workflow = await self._get_required(workspace_id, workflow_id)
        if not workflow.is_enabled:
            raise AgentException.message("Workflow已停用", status_code=409)
        return workflow

    async def get_run_members(
        self,
        workflow_id: UUID,
        workspace_id: UUID,
    ) -> tuple[WorkflowRunMember, ...]:
        """返回可运行Workflow的成员序列，按 (sort_order, agent_id) 升序。

        成员 Agent 自身是否可运行由运行时逐个经 AgentDefinitionService.require_runnable 校验，
        这里只负责编排顺序，不重复查询 Agent。
        """
        workflow = await self.require_runnable(workflow_id, workspace_id)
        # 关系声明里已有同样的 order_by，这里再排一次，不依赖加载方式。
        ordered = sorted(workflow.agents, key=lambda item: (item.sort_order, item.agent_id))
        run_members: list[WorkflowRunMember] = []
        for item in ordered:
            member = WorkflowRunMember(agent_id=item.agent_id, sort_order=item.sort_order)
            run_members.append(member)
        return tuple(run_members)

    # ---- Workflow 回合的编排状态（§13.1） ----

    async def turn_plan(self, turn_id: UUID) -> WorkflowPlan | None:
        """回合已冻结的编排计划与已落库的决策；还没冻结时为 None。"""
        record = await self.repo.get_turn(turn_id)
        if record is None:
            return None
        return WorkflowPlan.of(record)

    async def freeze_turn_plan(
        self,
        session_id: UUID,
        turn_id: UUID,
        workflow_id: UUID,
        workspace_id: UUID,
    ) -> WorkflowPlan:
        """冻结本回合的编排计划：可运行校验、模式与按 (sort_order, agent_id) 排好的成员（含名称）。已冻结过时
        原样返回（续跑重进同一步）。成员 Agent 自身是否可运行由运行时在执行它之前校验。"""
        existing = await self.turn_plan(turn_id)
        if existing is not None:
            return existing
        workflow = await self.require_runnable(workflow_id, workspace_id)
        try:
            mode = WorkflowMode(workflow.mode)
        except ValueError as exc:
            raise AgentException.message(
                "Workflow编排模式无效", {"workflow_id": workflow_id, "mode": workflow.mode}
            ) from exc
        ordered = sorted(workflow.agents, key=lambda item: (item.sort_order, item.agent_id))
        members = [{"agent_id": str(item.agent_id), "name": item.agent.name} for item in ordered]
        record = WorkflowTurnRecord(
            turn_id=turn_id,
            session_id=session_id,
            workflow_id=workflow_id,
            mode=mode.value,
            members=members,
        )
        return WorkflowPlan.of(await self.repo.add_turn(record))

    async def record_route(self, turn_id: UUID, agent_id: UUID) -> None:
        """智能路由的决策落库；已有决策时不改（续跑按已落库的决策继续）。"""
        record = await self._require_turn(turn_id)
        if record.routed_agent_id is None:
            record.routed_agent_id = agent_id
        await self.db.flush()

    async def record_merge_inputs(self, turn_id: UUID, agent_ids: Sequence[UUID]) -> None:
        """并行汇总的输入（参与汇总的成员）落库；已有时不改。"""
        record = await self._require_turn(turn_id)
        if record.merge_agent_ids is None:
            record.merge_agent_ids = [str(agent_id) for agent_id in agent_ids]
        await self.db.flush()

    async def checkpoint(self, turn_id: UUID, stream_offset: int | None) -> None:
        """记录已折叠进事件流的编排状态水位。"""
        if stream_offset is None:
            return
        record = await self._require_turn(turn_id)
        record.stream_offset = stream_offset
        await self.db.flush()

    async def turn_stream_watermark(self, turn_id: UUID) -> int:
        """Workflow 已持久化编排状态对应的最大事件序号。"""
        record = await self.repo.get_turn(turn_id)
        return 0 if record is None else record.stream_offset or 0

    async def _require_turn(self, turn_id: UUID) -> WorkflowTurnRecord:
        record = await self.repo.get_turn(turn_id)
        if record is None:
            raise AgentException.message("Workflow回合还没有冻结编排计划", {"turn_id": str(turn_id)})
        return record

    @staticmethod
    def list_modes() -> tuple[WorkflowModeMeta, ...]:
        """三种内置编排模式的静态元数据，不查库。"""
        return _MODE_METAS

    async def _require_bindable_members(
        self,
        workspace_id: UUID,
        members: Sequence[WorkflowMemberInput],
    ) -> dict[UUID, int]:
        """校验成员非空、无重复且均属于本工作区，返回 {agent_id: sort_order}。"""
        if not members:
            raise AgentException.message("Workflow至少需要绑定1个成员Agent")
        agent_ids = [member.agent_id for member in members]
        seen_ids: set[UUID] = set()
        duplicated_ids: set[UUID] = set()
        for agent_id in agent_ids:
            if agent_id in seen_ids:
                duplicated_ids.add(agent_id)
            seen_ids.add(agent_id)
        if duplicated_ids:
            raise AgentException.message(
                "同一Agent不能在Workflow中重复绑定",
                {"agent_ids": sorted(duplicated_ids)},
                status_code=422,
            )
        await self.agent_definition_service.require_bindable_agent_ids(workspace_id, agent_ids)
        # 上面已排除重复 agent_id，转成字典不会丢成员。
        return {member.agent_id: member.sort_order for member in members}

    async def _get_required(self, workspace_id: UUID, workflow_id: UUID) -> WorkflowRecord:
        workflow = await self.repo.get(workspace_id, workflow_id)
        if workflow is None:
            raise AgentException.message("Workflow不存在", status_code=404)
        return workflow

    async def _get_required_for_update(
        self,
        workspace_id: UUID,
        workflow_id: UUID,
    ) -> WorkflowRecord:
        """加行锁读取，串行化同一 Workflow 的并发更新、删除与成员替换。"""
        workflow = await self.repo.get_for_update(workspace_id, workflow_id)
        if workflow is None:
            raise AgentException.message("Workflow不存在", status_code=404)
        return workflow

    async def _require_write_access(self, workspace_id: UUID, actor_user_id: UUID) -> None:
        await AuthorizationService(self.db).require(
            workspace_id, actor_user_id, Permission.WORKFLOW_WRITE
        )

    async def _require_name_available(
        self,
        workspace_id: UUID,
        name: str,
        *,
        exclude_workflow_id: UUID | None = None,
    ) -> None:
        existing = await self.repo.get_by_name(
            workspace_id,
            name,
            exclude_workflow_id=exclude_workflow_id,
        )
        if existing is not None:
            raise AgentException.message("Workflow名称已存在", status_code=409)


# ---------- 数据库操作：HTTP 接口经 AsyncSession 直接执行，交回值对象 ----------


def _member_inputs(items: list[WorkflowAgentItem]) -> list[WorkflowMemberInput]:
    """把请求 Schema 中的成员转换为 Service 的输入值对象。"""
    return [
        WorkflowMemberInput(agent_id=item.agent_id, sort_order=item.sort_order) for item in items
    ]


def workflow_response(record: WorkflowRecord) -> WorkflowResponse:
    """组装响应，成员按 (sort_order, agent_id) 升序并带上 Agent 名称；在脚本内读关系。"""
    response = WorkflowResponse.model_validate(record)
    members = sorted(record.agents, key=lambda item: (item.sort_order, item.agent_id))
    agents: list[WorkflowAgentResponse] = []
    for item in members:
        # 成员 Agent 没有加载出来时（如已被软删除）名称留空。
        agent_name = None
        if item.agent is not None:
            agent_name = item.agent.name
        agents.append(
            WorkflowAgentResponse(
                agent_id=item.agent_id,
                agent_name=agent_name,
                sort_order=item.sort_order,
            )
        )
    return response.model_copy(update={"agents": agents})


async def create_workflow(
    db: AsyncSession, workspace_id: UUID, actor_user_id: UUID, payload: WorkflowCreateRequest
) -> WorkflowResponse:
    record = await WorkflowService(db).create_workflow(
        workspace_id=workspace_id,
        actor_user_id=actor_user_id,
        name=payload.name,
        description=payload.description,
        mode=payload.mode,
        is_enabled=payload.is_enabled,
        members=_member_inputs(payload.agents),
    )
    return workflow_response(record)


async def list_workflows(
    db: AsyncSession,
    workspace_id: UUID,
    actor_user_id: UUID,
    keyword: str | None,
    is_enabled: bool | None,
    limit: int,
    offset: int,
) -> WorkflowListResponse:
    page = await WorkflowService(db).list_workflows(
        workspace_id,
        actor_user_id,
        keyword=keyword,
        is_enabled=is_enabled,
        limit=limit,
        offset=offset,
    )
    return WorkflowListResponse(
        items=[workflow_response(record) for record in page.items],
        total=page.total,
        limit=page.limit,
        offset=page.offset,
    )


async def read_workflow(
    db: AsyncSession, workspace_id: UUID, workflow_id: UUID, actor_user_id: UUID
) -> WorkflowResponse:
    record = await WorkflowService(db).get_workflow(workspace_id, workflow_id, actor_user_id)
    return workflow_response(record)


async def update_workflow(
    db: AsyncSession,
    workspace_id: UUID,
    workflow_id: UUID,
    actor_user_id: UUID,
    payload: WorkflowUpdateRequest,
) -> WorkflowResponse:
    """普通字段只改客户端显式提交的；成员单独传，未提交 agents 时不调整成员。"""
    updates: WorkflowUpdateFields = {}
    if payload.name is not None:
        updates["name"] = payload.name
    if "description" in payload.model_fields_set:
        updates["description"] = payload.description
    if payload.mode is not None:
        updates["mode"] = payload.mode
    if payload.is_enabled is not None:
        updates["is_enabled"] = payload.is_enabled
    members = None
    if payload.agents is not None:
        members = _member_inputs(payload.agents)
    record = await WorkflowService(db).update_workflow(
        workspace_id, workflow_id, actor_user_id, updates, members=members
    )
    return workflow_response(record)


async def delete_workflow(
    db: AsyncSession,
    workspace_id: UUID,
    workflow_id: UUID,
    actor_user_id: UUID,
) -> None:
    await WorkflowService(db).delete_workflow(workspace_id, workflow_id, actor_user_id)
