"""主 Agent 从普通对话创建或选择应用，在工作区及开发会话中查询本体发布版。"""

from __future__ import annotations

import json
from typing import Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field

from application.context import (
    APPLICATION_DEVELOPMENT_KIND,
    create_development_session,
    load_development_context,
)
from application.schemas import ApplicationCreateRequest, ApplicationDevelopRequest
from authorization.catalog import Permission
from authorization.service import AuthorizationService
from core.errors import AgentException
from core.events import RuntimeEvent
from harness.adapters.tools.builtin.ontology import ontology_contract
from harness.domain.tool import (
    CONTEXT_LEADS,
    LEAD_ONLY,
    PydanticTool,
    ReplayPolicy,
    ToolContext,
    tool_policy,
)
from ontology.service import OntologyService
from ontology.snapshot import normalize_snapshot
from session.service import SessionService


async def _authorize(
    ctx: ToolContext, permission: Permission, *, development: bool = False
) -> tuple[UUID, UUID]:
    if (
        not ctx.is_context_lead
        or ctx.turn_id is None
        or ctx.workspace_id is None
        or ctx.user_id is None
    ):
        raise AgentException.message("应用工具仅供工作区主 Agent 调用", status_code=403)
    db = ctx.require_db()
    sessions = SessionService(db)
    if development:
        await sessions.require_turn_context(
            ctx.session_id,
            ctx.turn_id,
            ctx.user_id,
            ctx.workspace_id,
            APPLICATION_DEVELOPMENT_KIND,
            lock=False,
        )
    else:
        if ctx.profile == "user_agent":
            raise AgentException.message("该应用工具仅供系统默认 Agent 调用", status_code=403)
        await sessions.require_write_access(ctx.session_id, ctx.user_id, ctx.workspace_id)
    await AuthorizationService(db).require(ctx.workspace_id, ctx.user_id, permission)
    return ctx.workspace_id, ctx.user_id


class ApplicationCatalogInput(BaseModel):
    model_config = ConfigDict(extra="forbid")

    application_id: UUID | None = None
    page: int = Field(default=1, ge=1, le=2**31 - 1)
    page_size: int = Field(default=20, ge=1, le=100)


class ApplicationCatalogTool(PydanticTool[ApplicationCatalogInput]):
    name = "application_catalog"
    description = "列出当前用户可访问的应用。传入 application_id 时查看该应用的草稿和发布版。"
    input_model = ApplicationCatalogInput
    policy = tool_policy(
        name,
        "read",
        bindable_profiles=LEAD_ONLY,
        callable_profiles=LEAD_ONLY,
        replay=ReplayPolicy.SAFE,
    )

    async def run(self, args: ApplicationCatalogInput, ctx: ToolContext) -> str:
        from application.service import ApplicationService

        workspace_id, user_id = await _authorize(ctx, Permission.APPLICATION_READ)
        service = ApplicationService(ctx.require_db())
        if args.application_id is None:
            applications = await service.list_applications(
                workspace_id, user_id, page=args.page, page_size=args.page_size
            )
            return applications.model_dump_json()
        versions = await service.list_versions(
            workspace_id, user_id, args.application_id, page=args.page, page_size=args.page_size
        )
        return versions.model_dump_json(exclude={"items": {"__all__": {"definition"}}})


class ApplicationOntologyReleasesInput(BaseModel):
    model_config = ConfigDict(extra="forbid")

    name: str | None = Field(
        default=None,
        description="本体名称的全部或一部分，用于模糊搜索。仅在两个 ID 都省略时生效。",
    )
    ontology_id: UUID | None = Field(
        default=None,
        description=(
            "本体的 UUID，可从本体列表的 items[].id 获取。"
            "单独传入时列出该本体的已发布版本；同时传入发布版 ID 时校验版本归属。"
        ),
    )
    ontology_release_id: UUID | None = Field(
        default=None,
        description=(
            "发布版本的 UUID，可从本体列表的 items[].current_release_id 或版本列表的 "
            "ontology_release_id 获取。传入后读取该发布版的对象字段、关系和动作参数。"
        ),
    )
    page: int = Field(
        default=1,
        ge=1,
        le=2**31 - 1,
        description="工作区本体列表页码，从 1 开始，每页 50 条。仅在两个 ID 都省略时生效。",
    )


class ApplicationDevelopmentOntologyReleasesInput(ApplicationOntologyReleasesInput):
    ontology_release_id: UUID | None = Field(
        default=None,
        description=(
            "读取草稿契约时使用 ontology_bindings[].ontology_release_id，"
            "仅在明确调整绑定时使用候选发布版 ID。"
        ),
    )
    scope: Literal["workspace"] | None = Field(
        default=None,
        description="无 ID 和名称时默认只看当前草稿绑定。明确要列出工作区本体时传 workspace。",
    )


class ApplicationOntologyReleasesTool(PydanticTool[ApplicationOntologyReleasesInput]):
    name = "application_ontology_releases"
    description = (
        "创建或修改应用前查询当前工作区的本体和发布版本。"
        "两个 ID 都省略时列出本体和当前发布版，传 name 可按名称缩小范围。"
        "传 ontology_id 列出该本体的所有已发布版本，"
        "传 ontology_release_id 读取指定发布版的对象字段、关系方向及动作参数。"
    )
    input_model = ApplicationOntologyReleasesInput
    policy = tool_policy(
        name,
        "read",
        bindable_profiles=LEAD_ONLY,
        callable_profiles=CONTEXT_LEADS,
        replay=ReplayPolicy.SAFE,
    )

    def __init__(self, *, development: bool = False) -> None:
        self._development = development
        if development:
            self.input_model = ApplicationDevelopmentOntologyReleasesInput
            self.description = (
                "无参列出当前应用草稿绑定的本体名称、ID、发布版 ID 和版本号。"
                "用 ontology_bindings 中的 ontology_release_id 查询对象字段、关系方向及动作参数。"
                "仅在用户明确要求查找工作区本体或调整绑定时，传 name 搜索工作区，"
                "或传 scope=workspace 分页列出全部本体。传 ontology_id 列出该本体的发布版本。"
            )

    async def run(self, args: ApplicationOntologyReleasesInput, ctx: ToolContext) -> str:
        from application.service import ApplicationService

        db = ctx.require_db()
        authorization = AuthorizationService(db)
        scope = None
        if isinstance(args, ApplicationDevelopmentOntologyReleasesInput):
            scope = args.scope
        # 审核会补上默认页码，单独传页码也不能扩大查询范围。
        list_bindings = (
            self._development
            and scope is None
            and not (args.name or "").strip()
            and args.ontology_id is None
            and args.ontology_release_id is None
        )
        target = None
        if ctx.plan_mode or list_bindings:
            _, target = await load_development_context(db, ctx, lock=False)
            assert ctx.workspace_id is not None and ctx.user_id is not None
            workspace_id, user_id = ctx.workspace_id, ctx.user_id
            await authorization.require(workspace_id, user_id, Permission.APPLICATION_WRITE)
        else:
            workspace_id, user_id = await _authorize(
                ctx, Permission.APPLICATION_WRITE, development=self._development
            )
        await authorization.require(workspace_id, user_id, Permission.ONTOLOGY_READ)
        if ctx.plan_mode:
            assert target is not None
            if args.ontology_release_id not in target.ontology_release_ids:
                raise AgentException.message("规划期间只能查询草稿绑定的本体发布版", status_code=403)
        elif target is not None:
            bindings = await ApplicationService(db).ontology_bindings(
                workspace_id, list(target.ontology_release_ids)
            )
            data = {
                "scope": "application",
                "application_id": target.application_id,
                "application_version_id": target.application_version_id,
                "ontology_bindings": [item.model_dump(mode="json") for item in bindings],
            }
            return json.dumps(data, ensure_ascii=False, default=str)
        service = OntologyService(db)
        if args.ontology_release_id is not None:
            contracts = await service.release_contracts(workspace_id, [args.ontology_release_id])
            contract = contracts.get(args.ontology_release_id)
            if contract is None or (args.ontology_id and args.ontology_id != contract.ontology_id):
                raise AgentException.message("本体发布版不存在或不属于当前本体", status_code=404)
            data = {
                "ontology_id": contract.ontology_id,
                "ontology_release_id": contract.release_id,
                "version_number": contract.version_number,
                "current_release_id": contract.current_release_id,
                **ontology_contract(normalize_snapshot(contract.snapshot)),
            }
            return json.dumps(data, ensure_ascii=False, default=str)
        if args.ontology_id is not None:
            releases = await service.release_details(workspace_id, ontology_id=args.ontology_id)
            items = [
                {"ontology_release_id": item.release_id, "version_number": item.version_number}
                for item in releases.values()
            ]
            return json.dumps(items, ensure_ascii=False, default=str)
        page = await service.list_page(
            workspace_id, name=args.name, domain=None, page=args.page, page_size=50
        )
        return page.model_dump_json()


async def _open_development(
    ctx: ToolContext,
    workspace_id: UUID,
    user_id: UUID,
    application_id: UUID,
    version_id: UUID,
) -> str:
    """新会话固定到目标草稿，原会话中正在执行的轮次继续使用原来的上下文。"""
    session = await create_development_session(
        ctx.require_db(), user_id, workspace_id, application_id, version_id
    )
    data = {
        "session_id": str(session.id),
        "application_id": str(application_id),
        "application_version_id": str(version_id),
        "name": session.title,
    }
    if ctx.bus is not None:
        from runtime.execution import defer_after_commit

        bus = ctx.bus
        event = RuntimeEvent(type="application_development_ready", data=data)
        defer_after_commit(lambda: bus.emit(event))
    return json.dumps(data, ensure_ascii=False)


class ApplicationCreateTool(PydanticTool[ApplicationCreateRequest]):
    name = "application_create"
    description = (
        "创建应用和首份草稿，绑定一个或多个不同本体的发布版并打开独立开发会话。"
        "在 description 中保留用户要求的功能、指标和交互，便于开发会话按要求编写源码。"
    )
    input_model = ApplicationCreateRequest
    policy = tool_policy(
        name,
        "mutation",
        bindable_profiles=LEAD_ONLY,
        callable_profiles=LEAD_ONLY,
        requires_approval=True,
        replay=ReplayPolicy.NEVER,
    )

    async def run(self, args: ApplicationCreateRequest, ctx: ToolContext) -> str:
        from application.service import ApplicationService

        workspace_id, user_id = await _authorize(ctx, Permission.APPLICATION_WRITE)
        db = ctx.require_db()
        async with db.begin_nested():
            created = await ApplicationService(db).create(workspace_id, user_id, args)
            return await _open_development(
                ctx, workspace_id, user_id, created.id, created.application_version_id
            )


class ApplicationDevelopInput(ApplicationDevelopRequest):
    application_id: UUID
    application_version_id: UUID
    version_type: Literal["draft", "release"]


class ApplicationDevelopTool(PydanticTool[ApplicationDevelopInput]):
    name = "application_develop"
    description = (
        "选择已有草稿继续开发，或从指定发布版派生独立新草稿并打开开发会话。"
        "仅派生新草稿时可指定 version_number 和 ontology_release_ids，"
        "只能更换源版本已绑定本体的发布版。"
    )
    input_model = ApplicationDevelopInput
    policy = tool_policy(
        name,
        "mutation",
        bindable_profiles=LEAD_ONLY,
        callable_profiles=LEAD_ONLY,
        requires_approval=True,
        replay=ReplayPolicy.NEVER,
    )

    async def run(self, args: ApplicationDevelopInput, ctx: ToolContext) -> str:
        from application.service import ApplicationService

        workspace_id, user_id = await _authorize(ctx, Permission.APPLICATION_WRITE)
        db = ctx.require_db()
        version_id = args.application_version_id
        async with db.begin_nested():
            if args.version_type == "release":
                request = ApplicationDevelopRequest(
                    version_number=args.version_number,
                    ontology_release_ids=args.ontology_release_ids,
                )
                draft = await ApplicationService(db).develop(
                    workspace_id, user_id, args.application_id, version_id, request
                )
                version_id = draft.id
            elif args.version_number is not None:
                raise AgentException.message("选择已有草稿时不能指定新版本号")
            elif args.ontology_release_ids is not None:
                raise AgentException.message("选择已有草稿时不能更换本体发布版")
            return await _open_development(
                ctx, workspace_id, user_id, args.application_id, version_id
            )
