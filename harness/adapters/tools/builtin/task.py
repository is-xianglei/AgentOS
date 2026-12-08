"""任务工具：I/O 型（PydanticTool）。

业务读写经 ctx.read / ctx.write 各起一个短事务；写入提交之后，全量任务快照经 ctx.bus 发出。
"""

import json
from dataclasses import dataclass
from typing import Any, Literal

from pydantic import BaseModel, Field, model_validator
from sqlalchemy.orm import Session

from core.events import RuntimeEvent
from harness.domain.tool import (
    ALL_PROFILES,
    ALL_PROFILES_AND_DELEGATE,
    PydanticTool,
    ReplayPolicy,
    ToolContext,
    tool_policy,
)
from task.models import TaskRecord
from task.schemas import TaskResponse
from task.service import TaskService


@dataclass(frozen=True)
class _TaskChanged:
    """写脚本交回的结果：已序列化的任务，与提交后要发的全量快照事件。"""

    data: dict[str, Any]
    snapshot: RuntimeEvent


def _task_data(task: TaskRecord) -> dict[str, Any]:
    """将任务实体序列化为可直接 json.dumps 的字典；须在事务内调用。"""
    return TaskResponse.model_validate(task).model_dump(mode="json")


def create_task(
    db: Session,
    session_id: int,
    subject: str,
    description: str,
    owner: str,
    blocked_by: list[int],
) -> _TaskChanged:
    """创建任务并交回结果与快照事件。"""
    change = TaskService(db).create(
        session_id=session_id,
        subject=subject,
        description=description,
        owner=owner,
        blocked_by=blocked_by,
    )
    return _TaskChanged(_task_data(change.task), change.snapshot)


def update_task(
    db: Session,
    session_id: int,
    task_id: int,
    subject: str | None,
    description: str | None,
    status: str | None,
    owner: str | None,
    blocked_by: list[int] | None,
    add_blocked_by: list[int] | None,
    remove_blocked_by: list[int] | None,
) -> _TaskChanged:
    """更新任务字段、状态或阻塞关系，交回结果与快照事件。"""
    change = TaskService(db).update(
        session_id=session_id,
        task_id=task_id,
        subject=subject,
        description=description,
        status=status,
        owner=owner,
        blocked_by=blocked_by,
        add_blocked_by=add_blocked_by,
        remove_blocked_by=remove_blocked_by,
    )
    return _TaskChanged(_task_data(change.task), change.snapshot)


def get_task(db: Session, session_id: int, task_id: int) -> dict[str, Any] | None:
    """按 ID 取任务详情；不存在时为 None。"""
    task = TaskService(db).get(session_id, task_id)
    return None if task is None else _task_data(task)


def list_tasks(db: Session, session_id: int) -> str:
    """列出本会话全部任务，渲染成带状态标记的文本。"""
    tasks = TaskService(db).list_by_session(session_id)
    if not tasks:
        return "(no tasks)"
    lines: list[str] = []
    for task in tasks:
        marker = _STATUS_MARKERS.get(task.status, "[?]")
        blocked = f" (blocked by: {list(task.blocked_by)})" if task.blocked_by else ""
        lines.append(f"{marker} #{task.id}: {task.subject}{blocked}")
    return "\n".join(lines)


async def _emit_snapshot(ctx: ToolContext, snapshot: RuntimeEvent) -> None:
    """写入已经提交，在这里把全量快照推给前端；没有事件出口时丢弃。"""
    if ctx.bus is not None:
        await ctx.bus.emit(snapshot)


# TaskList 文本中的状态标记;未知状态显示为 [?]。
_STATUS_MARKERS = {"pending": "[ ]", "in_progress": "[>]", "completed": "[x]"}


# ---------------------------------------------------------------------------
# TaskCreate:创建任务
# ---------------------------------------------------------------------------
class TaskCreateInput(BaseModel):
    subject: str = Field(description="任务主题(必填)")
    description: str | None = Field(default=None, description="任务描述")
    owner: str | None = Field(
        default=None,
        description="兼容字段,系统使用当前运行身份作为负责人,忽略调用方提交的值",
    )
    blocked_by: list[int] | None = Field(
        default=None,
        description="阻塞当前任务的任务ID列表",
    )


class TaskCreateTool(PydanticTool):
    name = "TaskCreate"
    description = "在当前会话中创建一个新任务,返回该任务的详细信息。"
    input_model = TaskCreateInput
    policy = tool_policy(
        "TaskCreate",
        "leaf",
        bindable_profiles=ALL_PROFILES,
        callable_profiles=ALL_PROFILES_AND_DELEGATE,
        replay=ReplayPolicy.SAFE,
    )

    async def run(self, args: TaskCreateInput, ctx: ToolContext) -> str:
        change = await ctx.require_write()(
            create_task,
            ctx.session_id,
            args.subject,
            args.description or "",
            ctx.principal_name or "lead",
            args.blocked_by or [],
        )
        await _emit_snapshot(ctx, change.snapshot)
        return json.dumps(change.data, ensure_ascii=False)


# ---------------------------------------------------------------------------
# TaskGet:按 id 查询单个任务详情
# ---------------------------------------------------------------------------
class TaskGetInput(BaseModel):
    id: int = Field(description="要查询的任务ID(必填)")


class TaskGetTool(PydanticTool):
    name = "TaskGet"
    description = "按任务ID查询当前会话中某个任务的详细信息;任务不存在时返回提示。"
    input_model = TaskGetInput
    policy = tool_policy(
        "TaskGet",
        "leaf",
        bindable_profiles=ALL_PROFILES,
        callable_profiles=ALL_PROFILES_AND_DELEGATE,
        replay=ReplayPolicy.SAFE,
    )

    async def run(self, args: TaskGetInput, ctx: ToolContext) -> str:
        data = await ctx.require_read()(get_task, ctx.session_id, args.id)
        if data is None:
            return f"任务不存在: #{args.id}"
        return json.dumps(data, ensure_ascii=False)


# ---------------------------------------------------------------------------
# TaskUpdate:更新任务字段/状态/阻塞关系
# ---------------------------------------------------------------------------
class TaskUpdateInput(BaseModel):
    id: int = Field(description="要更新的任务ID(必填)")
    subject: str | None = Field(default=None, description="任务主题")
    description: str | None = Field(default=None, description="任务描述")
    status: Literal["pending", "in_progress", "completed"] | None = Field(
        default=None, description="任务状态"
    )
    owner: str | None = Field(
        default=None,
        description="兼容字段,系统使用当前运行身份,忽略调用方提交的负责人名称",
    )
    blocked_by: list[int] | None = Field(
        default=None,
        description="阻塞任务列表(整体替换),与 add_blocked_by/remove_blocked_by 互斥",
    )
    add_blocked_by: list[int] | None = Field(
        default=None,
        description="追加到阻塞任务列表的任务ID",
    )
    remove_blocked_by: list[int] | None = Field(
        default=None,
        description="从阻塞任务列表移除的任务ID",
    )

    @model_validator(mode="after")
    def validate_blocked_by(self):
        # blocked_by(整体替换)与 add/remove(增量)互斥
        uses_incremental = self.add_blocked_by is not None or self.remove_blocked_by is not None
        if self.blocked_by is not None and uses_incremental:
            raise ValueError("blocked_by 与 add_blocked_by/remove_blocked_by 不能同时使用")
        return self


class TaskUpdateTool(PydanticTool):
    name = "TaskUpdate"
    description = "更新当前会话中某个任务的字段、状态或阻塞关系,返回更新后的任务详情。"
    input_model = TaskUpdateInput
    policy = tool_policy(
        "TaskUpdate",
        "leaf",
        bindable_profiles=ALL_PROFILES,
        callable_profiles=ALL_PROFILES_AND_DELEGATE,
        replay=ReplayPolicy.SAFE,
    )

    async def run(self, args: TaskUpdateInput, ctx: ToolContext) -> str:
        # 调用方提交了 owner 才改负责人,且只能改成当前运行身份;未提交则不改。
        owner = ctx.principal_name if args.owner is not None else None
        change = await ctx.require_write()(
            update_task,
            ctx.session_id,
            args.id,
            args.subject,
            args.description,
            args.status,
            owner,
            args.blocked_by,
            args.add_blocked_by,
            args.remove_blocked_by,
        )
        await _emit_snapshot(ctx, change.snapshot)
        return json.dumps(change.data, ensure_ascii=False)


# ---------------------------------------------------------------------------
# TaskList:列出本会话所有任务
# ---------------------------------------------------------------------------
class TaskListInput(BaseModel):
    """TaskList 无需任何入参。"""


class TaskListTool(PydanticTool):
    name = "TaskList"
    description = "列出当前会话中的所有任务,以带状态标记的文本形式返回。"
    input_model = TaskListInput
    policy = tool_policy(
        "TaskList",
        "leaf",
        bindable_profiles=ALL_PROFILES,
        callable_profiles=ALL_PROFILES_AND_DELEGATE,
        replay=ReplayPolicy.SAFE,
    )

    async def run(self, args: TaskListInput, ctx: ToolContext) -> str:
        return await ctx.require_read()(list_tasks, ctx.session_id)
