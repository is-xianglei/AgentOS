"""主 Agent 应用开发上下文的文件读取与草稿保存工具。"""

from __future__ import annotations

import asyncio
import json
from dataclasses import replace
from typing import TYPE_CHECKING, Annotated, Any, Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, ValidateAs

from application.actions import read_editable_source
from application.context import (
    APPLICATION_DEVELOPMENT_KIND,
    ApplicationDevelopmentState,
    load_development_context,
    template_ui_skill,
)
from application.definition import ApplicationDefinition
from application.schemas import ReleaseIds
from application.workspace import open_workspace
from authorization.catalog import Permission
from authorization.service import AuthorizationService
from core.errors import AgentException
from database.engine import AsyncSessionLocal
from harness.adapters.tools.builtin.application_runtime import APPLICATION_PREVIEW_CONTEXT_TOOLS
from harness.adapters.tools.builtin.application_workspace import ApplicationOntologyReleasesTool
from harness.adapters.tools.builtin.bash import BashInput, BashTool
from harness.adapters.tools.builtin.edit import EditTool
from harness.adapters.tools.builtin.glob import GlobTool
from harness.adapters.tools.builtin.grep import GrepTool
from harness.adapters.tools.builtin.read import ReadTool
from harness.adapters.tools.builtin.write import WriteTool
from harness.domain.tool import (
    CONTEXT_LEADS,
    LEAD_ONLY,
    PydanticTool,
    ReplayPolicy,
    ToolContext,
    tool_policy,
)
from session.contexts import register_context_tools
from session.service import SessionContextView, SessionService

if TYPE_CHECKING:
    from application.service import ApplicationDevelopmentContext


async def _development_target(
    ctx: ToolContext, *, write: bool
) -> tuple[SessionContextView, ApplicationDevelopmentContext]:
    db = ctx.require_db()
    if ctx.user_id is None or ctx.workspace_id is None:
        raise AgentException.message("应用开发工具缺少可信用户或工作区")
    if write and ctx.plan_mode:
        raise AgentException.message("规划期间不能修改应用草稿", status_code=403)
    permission = Permission.APPLICATION_WRITE if write else Permission.APPLICATION_READ
    await AuthorizationService(db).require(ctx.workspace_id, ctx.user_id, permission)
    context, target = await load_development_context(db, ctx, lock=False)
    baseline = ApplicationDevelopmentState.model_validate(context.state)
    if not ctx.plan_mode and baseline.expected_edit_sequence != target.edit_sequence:
        raise AgentException.message(
            "草稿已变化，请先调用 application_describe_draft，再重新读取并合并源码",
            {"current_edit_sequence": target.edit_sequence},
            status_code=409,
            error_code="application_version_conflict",
        )
    return context, target


async def _update_baseline(ctx: ToolContext, context: SessionContextView, sequence: int) -> None:
    assert ctx.user_id is not None and ctx.workspace_id is not None and ctx.turn_id is not None
    state = ApplicationDevelopmentState(expected_edit_sequence=sequence)
    await SessionService(ctx.require_db()).update_turn_context_state(
        ctx.session_id,
        ctx.turn_id,
        ctx.user_id,
        ctx.workspace_id,
        context.id,
        APPLICATION_DEVELOPMENT_KIND,
        state.model_dump(mode="json"),
    )


class ApplicationDescribeDraftInput(BaseModel):
    """描述本轮上下文已选中的草稿。"""

    model_config = ConfigDict(extra="forbid")


class ApplicationDescribeDraftTool(PydanticTool[ApplicationDescribeDraftInput]):
    name = "application_describe_draft"
    description = (
        "查看当前应用草稿、工程模板及登记的 SDK 版本、编辑序号、最近构建、运行定义和受保护文件。"
        "has_unsaved_changes 为 true 时，工程中可能有尚未进入构建的改动。"
        "模板内置界面开发规范时，ui_skill 提供只读入口、组件和组合示例名。"
        "查当前应用关联的本体时，按 ontology_bindings 读取名称、发布版 ID 和版本号。"
        "ontology_bindings_complete 为 false 表示清单不完整。"
        "规划期间只读，其他模式下同步本会话编辑基线。"
    )
    input_model = ApplicationDescribeDraftInput
    policy = tool_policy(
        name,
        "read",
        bindable_profiles=LEAD_ONLY,
        callable_profiles=CONTEXT_LEADS,
        replay=ReplayPolicy.SAFE,
    )

    async def run(self, args: ApplicationDescribeDraftInput, ctx: ToolContext) -> str:
        from application.service import ApplicationService

        db = ctx.require_db()
        if ctx.user_id is None or ctx.workspace_id is None:
            raise AgentException.message("应用开发工具缺少可信用户或工作区")
        authorization = AuthorizationService(db)
        await authorization.require(ctx.workspace_id, ctx.user_id, Permission.APPLICATION_READ)
        context, target = await load_development_context(db, ctx, lock=False)
        can_read = await authorization.allowed(
            ctx.workspace_id, ctx.user_id, Permission.ONTOLOGY_READ
        )
        service = ApplicationService(db)
        bindings = []
        if can_read:
            bindings = await service.ontology_bindings(
                ctx.workspace_id, list(target.ontology_release_ids)
            )
        baseline = context.state.get("expected_edit_sequence")
        if not ctx.plan_mode and baseline != target.edit_sequence:
            await _update_baseline(ctx, context, target.edit_sequence)
        data = {
            "name": target.name,
            "description": target.description,
            "application_id": target.application_id,
            "application_version_id": target.application_version_id,
            "template_version": target.template_version,
            "runtime_sdk_version": target.runtime_sdk_version,
            "expected_edit_sequence": target.edit_sequence,
            "has_unsaved_changes": await service.workspace_dirty(target.application_version_id),
            "latest_build_id": target.latest_build_id,
            "ontology_release_ids": target.ontology_release_ids,
            "ontology_bindings": [item.model_dump(mode="json") for item in bindings],
            "ontology_bindings_complete": can_read,
            "definition": target.definition.model_dump(mode="json"),
            "protected_files": target.protected_files,
        }
        ui_skill = template_ui_skill(target.protected_files)
        if ui_skill is not None:
            data["ui_skill"] = ui_skill
        return json.dumps(data, ensure_ascii=False, default=str)


class ApplicationBashInput(BashInput):
    model_config = ConfigDict(extra="forbid")

    # 可写字段与 BashInput 保持同型，输入校验和工具 Schema 仍只允许 false。
    run_in_background: Annotated[bool, ValidateAs(Literal[False], bool)] = Field(
        default=False, description="应用命令仅支持前台执行"
    )
    cwd: str | None = Field(default=None, description="当前应用工程中的工作目录")


class ApplicationDiskTool(PydanticTool[BaseModel]):
    """保留通用工具的参数和实现，仅在应用开发主线注入当前草稿的磁盘与审核策略。"""

    def __init__(self, tool: PydanticTool[Any], *, write: bool = False) -> None:
        self.tool = tool
        self.write = write
        self.name = tool.name
        self.description = tool.description.replace("会话沙箱", "当前应用工程")
        self.input_model = tool.input_model
        if isinstance(tool, BashTool):
            self.input_model = ApplicationBashInput
            self.description = "在当前应用工程中执行前台命令。结束后清理子进程，不支持后台任务。"
        self.policy = tool_policy(
            self.name,
            "mutation" if write else "read",
            bindable_profiles=LEAD_ONLY,
            callable_profiles=CONTEXT_LEADS,
            requires_approval=write,
            replay=ReplayPolicy.NEVER if write else ReplayPolicy.SAFE,
        )

    @property
    def parameters(self) -> dict[str, Any]:
        schema = self.input_model.model_json_schema()
        for prop in schema["properties"].values():
            if "description" in prop:
                text = prop["description"].replace("会话沙箱", "当前应用工程")
                prop["description"] = text.replace("会话工作区", "工程根目录")
        return schema

    async def run(self, args: BaseModel, ctx: ToolContext) -> str:
        _, target = await _development_target(ctx, write=self.write)
        async with open_workspace(ctx, target, write=self.write) as workspace:
            return await self.tool.run(args, replace(ctx, disk=workspace, sandbox=None))


class ApplicationSaveDraftInput(BaseModel):
    model_config = ConfigDict(extra="forbid")

    definition: ApplicationDefinition | None = Field(default=None, description="完整 V2 运行定义")
    ontology_release_ids: ReleaseIds | None = Field(default=None, description="完整本体发布版绑定")


def _source_changes(
    original: bytes, snapshot: bytes, protected: tuple[str, ...]
) -> tuple[list[str], list[str]]:
    before = read_editable_source(original, protected)
    after = read_editable_source(snapshot, protected)
    changed = sorted(path for path, content in after.items() if before.get(path) != content)
    return changed, sorted(before.keys() - after.keys())


class ApplicationSaveDraftTool(PydanticTool[ApplicationSaveDraftInput]):
    name = "application_save_draft"
    description = (
        "将当前应用工程中的源码保存为草稿并触发构建，无需传入文件内容或编辑序号。"
        "省略定义或绑定则保留已有值。传入 definition 会完整替换运行定义，"
        "漏传其中的 ui_commands 会清空页面命令。"
    )
    input_model = ApplicationSaveDraftInput
    policy = tool_policy(
        name,
        "mutation",
        bindable_profiles=LEAD_ONLY,
        callable_profiles=CONTEXT_LEADS,
        requires_approval=True,
        replay=ReplayPolicy.NEVER,
    )

    async def run(self, args: ApplicationSaveDraftInput, ctx: ToolContext) -> str:
        from application.service import ApplicationService

        context, target = await _development_target(ctx, write=True)
        assert ctx.workspace_id is not None and ctx.user_id is not None
        db = ctx.require_db()
        service = ApplicationService(db)
        draft = (
            ctx.workspace_id,
            ctx.user_id,
            target.application_id,
            target.application_version_id,
            target.edit_sequence,
        )
        async with open_workspace(ctx, target, write=True) as workspace:
            snapshot = await workspace.snapshot()
            async with db.begin_nested():
                original = await service.get_development_source(*draft)
                changed_paths, deleted_paths = await asyncio.to_thread(
                    _source_changes, original, snapshot, target.protected_files
                )
                version = await service.save_development_source(
                    *draft,
                    snapshot,
                    definition=args.definition,
                    ontology_release_ids=args.ontology_release_ids,
                )
                await _update_baseline(ctx, context, version.edit_sequence)
                await workspace.saved(version.edit_sequence)
        data = {
            "status": "saved",
            "application_version_id": version.id,
            "expected_edit_sequence": version.edit_sequence,
            "changed_paths": changed_paths,
            "deleted_paths": deleted_paths,
            "build_id": version.build_id,
        }
        return json.dumps(data, ensure_ascii=False, default=str)


class ApplicationWaitForBuildInput(BaseModel):
    model_config = ConfigDict(extra="forbid")

    build_id: UUID = Field(description="当前草稿的 latest_build_id 或保存回执中的 build_id")
    wait_seconds: int = Field(default=20, ge=1, le=30, description="单次等待秒数，最多 30 秒")


class ApplicationWaitForBuildTool(PydanticTool[ApplicationWaitForBuildInput]):
    name = "application_wait_for_build"
    description = (
        "查询当前草稿已有构建的状态与诊断，不触发新构建。单次最多等待 30 秒。"
        "若仍在构建中可再次等待，失败时检查诊断涉及的源码。"
    )
    input_model = ApplicationWaitForBuildInput
    policy = tool_policy(
        name,
        "read",
        bindable_profiles=LEAD_ONLY,
        callable_profiles=CONTEXT_LEADS,
        replay=ReplayPolicy.SAFE,
    )

    async def run(self, args: ApplicationWaitForBuildInput, ctx: ToolContext) -> str:
        from application.service import ApplicationService

        if ctx.user_id is None or ctx.workspace_id is None:
            raise AgentException.message("应用开发工具缺少可信用户或工作区")
        db = ctx.require_db()
        await AuthorizationService(db).require(
            ctx.workspace_id, ctx.user_id, Permission.APPLICATION_READ
        )
        _, target = await load_development_context(db, ctx, lock=False)
        build_target = (
            ctx.workspace_id,
            ctx.user_id,
            target.application_id,
            target.application_version_id,
            args.build_id,
        )
        build = await ApplicationService(db).get_draft_build(*build_target)
        if build is None:
            raise AgentException.message(
                "当前应用草稿中不存在该构建",
                status_code=404,
                error_code="application_build_not_found",
            )
        deadline = asyncio.get_running_loop().time() + args.wait_seconds
        next_action = "wait_for_build_again"
        seen_committed = False
        while True:
            async with AsyncSessionLocal() as read_db:
                committed = await ApplicationService(read_db).get_draft_build(*build_target)
            if committed is None:
                if not seen_committed and build.status == "queued":
                    # 同批保存的构建只有执行事务可见，外层提交后 Worker 才能认领。
                    next_action = "wait_for_build_next_tool_batch"
                    break
                raise AgentException.message(
                    "当前应用草稿中不存在该构建", status_code=404,
                    error_code="application_build_not_found",
                )
            seen_committed = True
            build = committed
            if build.status == "succeeded":
                next_action = "continue"
                break
            if build.status == "failed":
                next_action = "inspect_diagnostics"
                break
            remaining = deadline - asyncio.get_running_loop().time()
            if remaining <= 0:
                break
            await asyncio.sleep(min(1.0, remaining))
        diagnostic_data = [
            item.model_dump(mode="json", exclude_none=True) for item in build.diagnostics
        ]
        return json.dumps(
            {
                "build_id": build.id,
                "application_version_id": build.application_version_id,
                "edit_sequence": build.edit_sequence,
                "status": build.status,
                "phase": build.phase,
                "error_code": build.error_code,
                "error_message": build.error_message,
                "diagnostics": diagnostic_data,
                "next_action": next_action,
            },
            ensure_ascii=False,
            default=str,
        )


APPLICATION_DEVELOPMENT_CONTEXT_TOOLS = (
    # 两类主代理都从本轮绑定的草稿开始查询，不能继承普通会话的默认搜索范围。
    ApplicationOntologyReleasesTool(development=True),
    ApplicationDescribeDraftTool(),
    ApplicationDiskTool(GlobTool()),
    ApplicationDiskTool(GrepTool()),
    ApplicationDiskTool(ReadTool()),
    ApplicationDiskTool(EditTool(), write=True),
    ApplicationDiskTool(WriteTool(), write=True),
    ApplicationDiskTool(BashTool(), write=True),
    ApplicationSaveDraftTool(),
    ApplicationWaitForBuildTool(),
    *APPLICATION_PREVIEW_CONTEXT_TOOLS,
)
register_context_tools(APPLICATION_DEVELOPMENT_KIND, APPLICATION_DEVELOPMENT_CONTEXT_TOOLS)
