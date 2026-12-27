"""主 Agent 与 iframe 共用的运行身份、能力检查和本体访问。"""

from dataclasses import dataclass, field
from typing import Any, Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, JsonValue, ValidationError
from sqlalchemy.ext.asyncio import AsyncSession

from application.definition import (
    ApplicationDefinition,
    CapabilityIssue,
    OntologyDefinition,
    RuntimeCapabilities,
    compatible_definition,
)
from application.repository import ApplicationRepository
from application.runtime_versions import RUNTIME_SDK_VERSIONS
from authorization.catalog import Permission
from authorization.service import AuthorizationService
from core.errors import AgentException
from ontology.service import OntologyService, ReleaseContract
from ontology.snapshot import canonical_json, find_element, sha256_text
from ontology_runtime.governance import ActionOutcome, GovernanceService
from ontology_runtime.queries import AggregateQuery, ObjectQuery, RelatedQuery
from ontology_runtime.service import OntologyRuntimeService
from session.models import (
    APPLICATION_DEVELOPMENT_KIND,
    APPLICATION_RUNTIME_KIND,
    APPLICATION_TARGET_KIND,
)
from session.schemas import ApplicationPageContext
from session.service import SessionService

RuntimeMode = Literal["development", "production"]


class RuntimeBinding(BaseModel):
    ontology_id: UUID
    ontology_release_id: UUID
    version_number: str
    compatibility: Literal["compatible", "incompatible", "unavailable"]


class ActionInput(BaseModel):
    model_config = ConfigDict(extra="forbid")

    target_instance_id: str | None = Field(default=None, min_length=1, max_length=64)
    parameters: dict[str, JsonValue] = Field(default_factory=dict)
    client_request_id: UUID


@dataclass(frozen=True)
class RuntimeAccess:
    workspace_id: UUID
    user_id: UUID
    session_id: UUID
    application_id: UUID
    application_version_id: UUID
    edit_sequence: int
    build_id: UUID
    mode: RuntimeMode
    sdk_version: str
    ontologies: tuple[RuntimeBinding, ...]
    definition: ApplicationDefinition
    capabilities: RuntimeCapabilities
    contracts: dict[UUID, ReleaseContract] = field(repr=False)
    for_write: bool = False


def _expired() -> AgentException:
    return AgentException.message(
        "当前会话的应用版本或构建不可用，请重新打开应用",
        status_code=409,
        error_code="application_session_expired",
    )


def _denied(access: RuntimeAccess, ontology_id: UUID, element_id: str, code: str) -> AgentException:
    issues = [
        issue.model_dump(mode="json")
        for issue in access.capabilities.issues
        if issue.ontology_id == ontology_id
        and (not issue.element_id or str(issue.element_id) == element_id)
    ]
    if issues:
        return AgentException.message(
            "该能力暂不可用，请检查本体版本和访问权限",
            {"issues": issues},
            status_code=409,
            error_code="application_ontology_incompatible",
        )
    return AgentException.message("超出应用已授权的能力范围", status_code=403, error_code=code)


class ApplicationRuntimeService:
    def __init__(self, db: AsyncSession):
        self.db = db
        self.repo = ApplicationRepository(db)
        self.auth = AuthorizationService(db)

    async def production_target(
        self,
        workspace_id: UUID,
        user_id: UUID,
        application_id: UUID,
        version_id: UUID | None = None,
    ) -> tuple[UUID, str]:
        await self.auth.require(workspace_id, user_id, Permission.APPLICATION_READ)
        application = await self.repo.get_visible(workspace_id, user_id, application_id, lock=True)
        if application is None or application.current_version_id is None:
            raise AgentException.message("应用尚未发布或无权查看", status_code=404)
        target_version_id = (
            application.current_version_id if version_id is None else version_id
        )
        if (
            target_version_id != application.current_version_id
            and application.developer_user_id != user_id
        ):
            raise AgentException.message("应用版本不存在或无权查看", status_code=404)
        version = await self.repo.get_version(application_id, target_version_id)
        if version is None or version.version_type != "release":
            raise AgentException.message("应用版本不存在", status_code=404)
        return target_version_id, application.name

    async def validate_application_context(
        self,
        workspace_id: UUID,
        user_id: UUID,
        session_id: UUID,
        page: ApplicationPageContext,
        *,
        for_write: bool = False,
    ) -> RuntimeAccess:
        """入队和工具调用分别按真实会话、用户及已加载构建计算当前可用能力。"""
        access = await self.resolve(
            workspace_id, user_id, session_id, build_id=page.build_id, for_write=for_write
        )
        if (
            access.application_version_id != page.application_version_id
            or access.build_id != page.build_id
        ):
            raise AgentException.message(
                "发言时的应用版本或构建已变化，请刷新页面", status_code=409
            )
        if page.preview_element is not None and access.mode != "development":
            raise AgentException.message("仅应用开发会话可附加预览元素", status_code=403)
        allowed = {
            (ontology.ontology_id, obj.object_type_id)
            for ontology in access.capabilities.ontologies
            for obj in ontology.objects
        }
        if any((item.ontology_id, item.object_type_id) not in allowed for item in page.selected):
            raise AgentException.message("页面选中对象超出当前应用的授权范围", status_code=403)
        return access

    async def resolve(
        self,
        workspace_id: UUID,
        user_id: UUID,
        session_id: UUID,
        *,
        application_id: UUID | None = None,
        build_id: UUID | None = None,
        for_write: bool = False,
    ) -> RuntimeAccess:
        await self.auth.require(workspace_id, user_id, Permission.APPLICATION_READ)
        context = await SessionService(self.db).require_active_context(
            session_id, user_id, workspace_id
        )
        if context.target_kind != APPLICATION_TARGET_KIND or context.kind not in {
            APPLICATION_RUNTIME_KIND,
            APPLICATION_DEVELOPMENT_KIND,
        }:
            raise _expired()
        version = await self.repo.get_version(application_id, context.target_id)
        if version is None:
            raise _expired()
        application = await self.repo.get_visible(
            workspace_id, user_id, version.application_id, lock=for_write
        )
        if application is None:
            raise AgentException.message("应用不存在或无权查看", status_code=404)
        mode: RuntimeMode
        if context.kind == APPLICATION_DEVELOPMENT_KIND:
            mode = "development"
            if for_write:
                raise AgentException.message("开发预览仅允许读取数据", status_code=403)
            if (
                application.developer_user_id != user_id
                or version.version_type != "draft"
                or not build_id
            ):
                raise _expired()
            runtime = await self.repo.get_runtime(version.id)
            if not runtime or build_id not in {runtime.active_build_id, runtime.candidate_build_id}:
                raise _expired()
        else:
            mode = "production"
            if version.version_type != "release" or (build_id and build_id != version.build_id):
                raise _expired()
            build_id = version.build_id
            if for_write and version.id != application.current_version_id:
                raise AgentException.message(
                    "线上版本已切换，请打开当前正式版本并重新确认操作",
                    status_code=409,
                    error_code="application_version_conflict",
                )
        if not build_id:
            raise _expired()
        build = await self.repo.get_build(application.id, build_id)
        if (
            not build
            or build.application_version_id != version.id
            or build.status != "succeeded"
            or not build.output_artifact_id
        ):
            raise _expired()
        template = await self.repo.get_template(build.template_release_id)
        if not template or template.runtime_sdk_version not in RUNTIME_SDK_VERSIONS:
            raise AgentException.message(
                "应用运行 SDK 版本不可用",
                status_code=409,
                error_code="runtime_protocol_unsupported",
            )
        if mode == "production":
            release_ids = await self.repo.binding_ids(version.id)
            raw = version.definition
        else:
            # 新编辑尚未验证时，iframe 仍按上次成功构建声明的能力运行。
            release_ids = [UUID(x) for x in build.ontology_release_ids]
            raw = build.definition_snapshot
        definition = ApplicationDefinition.model_validate(raw)
        can_read = await self.auth.allowed(workspace_id, user_id, Permission.ONTOLOGY_READ)
        can_execute = (
            can_read
            and mode == "production"
            and application.current_version_id == version.id
            and await self.auth.allowed(workspace_id, user_id, Permission.ONTOLOGY_EXECUTE)
        )
        if for_write and not can_execute:
            raise AgentException.message("没有执行本体动作的权限", status_code=403)
        contracts = await OntologyService(self.db).release_contracts(workspace_id, release_ids)
        bindings: list[RuntimeBinding] = []
        capabilities = RuntimeCapabilities(ui_commands=definition.ui_commands)
        declared = {x.ontology_id: x for x in definition.ontologies}
        for release_id in release_ids:
            contract = contracts.get(release_id)
            if not contract:
                # 被删除本体只取原归属和版本号，用于向页面解释降级。
                refs = await OntologyService(self.db).release_details(
                    workspace_id, release_ids=[release_id], include_deleted=True
                )
                ref = refs.get(release_id)
                if not ref:
                    raise _expired()
                ontology_id = ref.ontology_id
                number = ref.version_number
            else:
                ontology_id = contract.ontology_id
                number = contract.version_number
            binding = RuntimeBinding(
                ontology_id=ontology_id,
                ontology_release_id=release_id,
                version_number=number,
                compatibility="compatible",
            )
            bindings.append(binding)
            if not can_read or not contract or contract.current_snapshot is None:
                binding.compatibility = "unavailable"
                message = "正式投影暂不可用" if can_read else "没有本体读取权限"
                capabilities.issues.append(
                    CapabilityIssue(ontology_id=ontology_id, message=message)
                )
                continue
            item = declared.get(ontology_id)
            if item is None:
                continue
            allowed, issues = compatible_definition(
                item, contract.snapshot, contract.current_snapshot
            )
            if issues:
                binding.compatibility = "incompatible"
                capabilities.issues.extend(issues)
            if not can_execute:
                allowed.actions = []
            capabilities.ontologies.append(allowed)
        return RuntimeAccess(
            workspace_id=workspace_id,
            user_id=user_id,
            session_id=session_id,
            application_id=application.id,
            application_version_id=version.id,
            edit_sequence=build.edit_sequence,
            build_id=build.id,
            mode=mode,
            sdk_version=RUNTIME_SDK_VERSIONS[template.runtime_sdk_version],
            ontologies=tuple(bindings),
            definition=definition,
            capabilities=capabilities,
            contracts={item.ontology_id: item for item in contracts.values()} if can_read else {},
            for_write=for_write,
        )

    @staticmethod
    def _scope(access: RuntimeAccess, ontology_id: UUID) -> OntologyDefinition:
        for scope in access.capabilities.ontologies:
            if scope.ontology_id == ontology_id:
                return scope
        raise _denied(access, ontology_id, "", "ontology_not_allowed")

    async def read(
        self,
        access: RuntimeAccess,
        ontology_id: UUID,
        method: str,
        element_id: str,
        query: dict[str, Any],
        instance_id: str | None = None,
    ) -> dict[str, Any]:
        scope = self._scope(access, ontology_id)
        contract = access.contracts[ontology_id]
        element_id = str(element_id)
        type_id = element_id
        link_id = None
        if method != "objects.detail" and instance_id is not None:
            raise AgentException.message("仅对象详情接受单独的实例 ID", status_code=422)
        try:
            parsed: ObjectQuery | AggregateQuery
            if method == "links.related":
                parsed = RelatedQuery.model_validate(query)
                link_id = element_id
                link = next((x for x in scope.links if str(x.link_type_id) == link_id), None)
                if not link or parsed.direction not in link.directions:
                    raise _denied(access, ontology_id, element_id, "link_type_not_allowed")
                info = find_element(contract.current_snapshot or {}, "link_types", link_id)
                if not info:
                    raise _expired()
                endpoint = "target" if parsed.direction == "outgoing" else "source"
                type_id = info[f"{endpoint}_object_type_id"]
            elif method == "objects.list":
                parsed = ObjectQuery.model_validate(query)
            elif method == "objects.detail":
                if not instance_id or query:
                    raise AgentException.message("对象详情需要指定实例 ID", status_code=422)
                parsed = ObjectQuery()
            elif method == "objects.aggregate":
                parsed = AggregateQuery.model_validate(query)
            else:
                raise AgentException.message("不支持的应用查询方法", status_code=422)
        except ValidationError as exc:
            raise AgentException.message("本体查询参数不正确", status_code=422) from exc

        obj = next((x for x in scope.objects if str(x.object_type_id) == type_id), None)
        if not obj:
            raise _denied(access, ontology_id, type_id, "object_type_not_allowed")
        if not set(parsed.filters).issubset(obj.filter_fields):
            raise _denied(access, ontology_id, type_id, "filter_not_allowed")
        if isinstance(parsed, AggregateQuery):
            fields = [x.field for x in parsed.metrics if x.field]
        else:
            fields = parsed.fields or obj.fields
            if any(item.field not in obj.sort_fields for item in parsed.sort):
                raise _denied(access, ontology_id, type_id, "sort_not_allowed")
            if not parsed.page_size:
                parsed.page_size = min(20, obj.max_page_size)
            if parsed.page_size > obj.max_page_size:
                raise AgentException.message("超过应用声明的分页上限", status_code=422)
        if not set(fields).issubset(obj.fields):
            raise _denied(access, ontology_id, type_id, "field_not_allowed")
        return await OntologyRuntimeService(self.db).query_objects(
            contract, type_id, fields, parsed, instance_id=instance_id, link_type_id=link_id
        )

    def require_action(
        self, access: RuntimeAccess, ontology_id: UUID, action_id: str
    ) -> ReleaseContract:
        scope = self._scope(access, ontology_id)
        if not access.for_write or not any(str(x.action_id) == action_id for x in scope.actions):
            raise _denied(access, ontology_id, action_id, "action_not_allowed")
        return access.contracts[ontology_id]

    async def run_action(
        self,
        access: RuntimeAccess,
        ontology_id: UUID,
        action_id: str,
        payload: dict[str, Any],
    ) -> ActionOutcome:
        action_id = str(action_id)
        contract = self.require_action(access, ontology_id, action_id)
        try:
            request = ActionInput.model_validate(payload)
        except ValidationError as exc:
            raise AgentException.message("动作请求参数不正确", status_code=422) from exc
        scope = [
            access.application_version_id,
            access.session_id,
            ontology_id,
            action_id,
            request.client_request_id,
        ]
        return await GovernanceService(self.db).run_action(
            access.workspace_id,
            ontology_id,
            action_id,
            request.target_instance_id,
            request.parameters,
            False,
            access.user_id,
            trigger_source=f"application:{access.application_version_id}",
            session_id=access.session_id,
            expected_release_id=contract.current_release_id,
            idempotency_key="application:" + sha256_text(canonical_json(scope)),
        )

    async def action_status(
        self, access: RuntimeAccess, ontology_id: UUID, action_id: str, log_id: UUID
    ) -> dict[str, Any]:
        # 旧版本可以读取原发起结果，即使当前版本已禁止再次执行该动作。
        if ontology_id not in access.contracts or access.mode != "production":
            raise _denied(access, ontology_id, action_id, "action_not_allowed")
        return await GovernanceService(self.db).application_status(
            ontology_id,
            str(action_id),
            log_id,
            access.application_version_id,
            access.session_id,
            access.user_id,
        )
