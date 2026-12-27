"""模型服务的数据层：供应商与角色的业务规则与工作区隔离。

连通性探测与上游元数据探测要发 HTTP 或调模型，在动作层 model_service/actions.py；
这里只读写数据库，保存时的测试结果由动作层测完后交回。
"""

from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any
from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession

from core.errors import AgentException
from database.integrity import unique_conflicts
from model_service.credentials import decrypt_key, encrypt_key
from model_service.models import (
    ModelProviderRecord,
    ModelRoleRecord,
    WorkspaceModelPolicyRecord,
)
from model_service.policy import (
    DEFAULT_SCENARIO_MAX_TOKENS,
    MODEL_SCENARIOS,
    effective_reasoning_config,
    fast_capabilities,
    reasoning_capabilities,
)
from model_service.repository import ModelServiceRepository
from model_service.schemas import (
    ModelProviderInput,
    ModelProviderResponse,
    ModelProviderUpdate,
    WorkspaceModelPolicyRequest,
    WorkspaceModelPolicyResponse,
    WorkspaceModelSetupStatusResponse,
    provider_extra_config,
)
from user.service import UserService

# 场景角色指派的唯一约束 (workspace_id, role_key)，含已取消的指派（重新指派复用旧行）：并发首次指派按它识别。
ROLE_INDEX = "uq_model_roles_workspace_role"
ROLE_LABELS = {
    "agent": "主智能体",
    "subagent": "子智能体",
    "subagent_fast": "子智能体（快速）",
    "compact": "上下文压缩",
    "memory_selector": "记忆检索",
    "memory_extractor": "记忆提取",
    "memory_dream": "记忆整理",
    "workflow": "工作流",
}
# 只声明项目现有适配器实际支持的协议，避免原生或云平台入口保存后才发现不能运行。
# 每项依次为：供应商标识、显示名、默认服务地址、是否自动填充地址、是否必须填写密钥。
_PROVIDERS = [
    ("openai_compatible", "OpenAI 兼容", "https://api.openai.com/v1", False, True),
    ("openai", "OpenAI", "https://api.openai.com/v1", False, True),
    ("deepseek", "DeepSeek", "https://api.deepseek.com/v1", True, True),
    ("zhipu", "智谱 GLM", "https://open.bigmodel.cn/api/paas/v4", True, True),
    ("minimax", "MiniMax", "https://api.minimaxi.com/v1", True, True),
    ("siliconflow", "硅基流动", "https://api.siliconflow.cn/v1", True, True),
    ("moonshot", "Kimi / Moonshot", "https://api.moonshot.cn/v1", True, True),
    ("qwen_compat", "通义千问（兼容模式）", "https://dashscope.aliyuncs.com/compatible-mode/v1", True, True),
    ("anthropic", "Anthropic 原生", "https://api.anthropic.com", True, True),
    ("audio_compatible", "音频转写（OpenAI 兼容）", "", False, False),
]


def provider_schemas() -> list[dict[str, Any]]:
    """返回前端配置表单使用的供应商清单及各自支持的模型用途。"""
    schemas: list[dict[str, Any]] = []
    for key, label, url, autofill, required in _PROVIDERS:
        # Anthropic 走原生客户端，只支持对话；其余都走 OpenAI 兼容协议。
        if key == "anthropic":
            engine = "native"
            supports_types = ["chat"]
        elif key == "audio_compatible":
            engine = "openai"
            supports_types = ["audio"]
        else:
            engine = "openai"
            supports_types = ["chat", "embedding", "reranker", "audio"]
        schemas.append(
            {
                "id": key,
                "label": label,
                "engine": engine,
                "supports_types": supports_types,
                "base_url_template": url,
                "autofill_base_url": autofill,
                "api_key_required": required,
            }
        )
    return schemas


def public_provider(record: ModelProviderRecord) -> ModelProviderResponse:
    """转换为对外响应：密钥只在服务端使用，已配置时一律返回掩码。"""
    data = {
        key: getattr(record, key)
        for key in ModelProviderResponse.model_fields
        if key != "api_key"
    }
    data["extra_config"] = effective_reasoning_config(record.provider, record.extra_config or {})
    data["api_key"] = "********" if record.api_key else ""
    return ModelProviderResponse.model_validate(data)


# 连接参数：任一变化都要重新做连通性测试；手动测试的结果也只对测试时的这组参数有效。
CONNECTION_FIELDS = (
    "provider",
    "provider_type",
    "base_url",
    "api_key",
    "model_name",
    "extra_config",
)
# 保存时会被改写的全部字段（请求可编辑的字段加密钥）；写回前按它们判断期间是否被别人改过。
_EDITABLE_FIELDS = (
    *(name for name in ModelProviderInput.model_fields if name != "api_key"),
    "api_key",
)


@dataclass(frozen=True)
class ProviderEndpoint:
    """连通性测试用的端点配置（值对象）：动作层据此建模型客户端或直接发 HTTP，不持有 ORM 实例。"""

    provider_id: UUID | None
    workspace_id: UUID
    provider: str
    provider_type: str
    base_url: str
    api_key: str = field(repr=False)
    model_name: str
    extra_config: dict[str, Any]

    @classmethod
    def of(cls, record: ModelProviderRecord) -> ProviderEndpoint:
        return cls(
            provider_id=record.provider_id,
            workspace_id=record.workspace_id,
            provider=record.provider,
            provider_type=record.provider_type,
            base_url=record.base_url,
            api_key=decrypt_key(record.api_key),
            model_name=record.model_name,
            extra_config=provider_extra_config(record.extra_config or {}),
        )

    def connection_params(self) -> dict[str, Any]:
        return {name: getattr(self, name) for name in CONNECTION_FIELDS}


@dataclass(frozen=True)
class SavedProvider:
    """保存前读到的已有供应商：写回时库里的可编辑字段仍是 state，才说明期间没有被别人改过。"""

    provider_id: UUID
    state: dict[str, Any] = field(repr=False)

    @classmethod
    def of(cls, record: ModelProviderRecord) -> SavedProvider:
        return cls(record.provider_id, _editable_state(record))


def _editable_state(record: ModelProviderRecord) -> dict[str, Any]:
    state = {name: getattr(record, name) for name in _EDITABLE_FIELDS}
    # 计划与加锁后的比较采用相同的有效配置，旧窗口值不会触发探测或冲突。
    state["extra_config"] = provider_extra_config(record.extra_config or {})
    return state


@dataclass(frozen=True)
class ProviderSaveInput:
    """保存供应商的完整输入：部分更新已用已保存的值补齐，key 是最终生效的密钥。"""

    existing: SavedProvider | None
    payload: ModelProviderInput
    key: str = field(repr=False)


@dataclass(frozen=True)
class ProviderSavePlan:
    """通过校验的保存计划；needs_test 时动作层先用 endpoint 做连通性测试，通过后再按计划条件写回。"""

    existing: SavedProvider | None
    endpoint: ProviderEndpoint
    values: dict[str, Any] = field(repr=False)
    needs_test: bool


class ModelService:
    def __init__(self, db: AsyncSession):
        self.db = db
        self.repo = ModelServiceRepository(db)

    async def require_provider(
        self,
        workspace_id: UUID,
        provider_id: UUID,
        *,
        chat: bool = False,
    ) -> ModelProviderRecord:
        """按工作区查询供应商；chat=True 时还要求是已启用的对话模型。"""
        record = await self.repo.get_provider(workspace_id, provider_id)
        if record is None or record.is_deleted:
            raise AgentException.message("模型供应商不存在或不属于当前工作区", status_code=404)
        if chat and (not record.is_active or record.provider_type != "chat"):
            raise AgentException.message("请选择已启用的对话模型", status_code=400)
        return record

    async def require_assignable(self, workspace_id: UUID, provider_id: UUID) -> None:
        """指派前锁定模型，防止并发停用、删除后留下失效引用。"""
        provider = await self._lock_provider(workspace_id, provider_id)
        if not provider.is_active or provider.provider_type != "chat":
            raise AgentException.message("请选择已启用的对话模型", status_code=400)

    async def list_providers(self, workspace_id: UUID) -> list[ModelProviderResponse]:
        return [public_provider(row) for row in await self.repo.list_providers(workspace_id)]

    async def setup_status(self, workspace_id: UUID) -> WorkspaceModelSetupStatusResponse:
        """按当前工作区模型配置推导首次使用所需状态。"""
        providers = await self.repo.list_providers(workspace_id)
        roles = await self.repo.list_roles(workspace_id)
        active_chat_models = [
            provider
            for provider in providers
            if provider.is_active and provider.provider_type == "chat"
        ]
        agent_provider_id = next(
            (role.provider_id for role in roles if role.role_key == "agent"),
            None,
        )
        agent_model = next(
            (
                provider
                for provider in active_chat_models
                if provider.provider_id == agent_provider_id
            ),
            None,
        )
        missing: list[str] = []
        if not active_chat_models:
            missing.append("active_chat_model")
        if agent_model is None:
            missing.append("default_chat_model")
        elif agent_model.last_test_status != "success":
            missing.append("verified_chat_model")
        return WorkspaceModelSetupStatusResponse(
            ready=not missing,
            can_manage=False,
            model_count=len(active_chat_models),
            missing=missing,
        )

    async def resolve_save_input(
        self,
        workspace_id: UUID,
        payload: ModelProviderInput | ModelProviderUpdate,
        provider_id: UUID | None = None,
    ) -> ProviderSaveInput:
        """保存第一步：读出已保存的供应商，部分更新用已保存的值补齐，算出最终生效的密钥。"""
        existing = None
        if provider_id:
            existing = SavedProvider.of(await self.require_provider(workspace_id, provider_id))

        # 部分更新：用已保存的值补齐未提交字段，再按完整输入统一校验。
        if isinstance(payload, ModelProviderUpdate):
            if existing is None:
                raise AgentException.message("更新模型服务需要供应商 ID", status_code=400)
            values = {
                name: existing.state[name]
                for name in ModelProviderInput.model_fields
                if name != "api_key"
            }
            values.update(payload.model_dump(exclude_unset=True))
            payload = ModelProviderInput.model_validate(values)

        # 未提交或提交空密钥时沿用已保存的密钥。
        key = ""
        if payload.api_key:
            key = payload.api_key.get_secret_value().strip()
        if not key and existing is not None and existing.state["api_key"]:
            if (
                payload.base_url.rstrip("/") != existing.state["base_url"].rstrip("/")
                or payload.provider != existing.state["provider"]
            ):
                raise AgentException.message("更换服务地址或供应商时请重新填写密钥", status_code=400)
            key = decrypt_key(existing.state["api_key"])
        return ProviderSaveInput(existing=existing, payload=payload, key=key)

    async def plan_save(self, workspace_id: UUID, save: ProviderSaveInput) -> ProviderSavePlan:
        """保存第二步（输入已由动作层校验）：核对角色引用，算出要写的值与是否需要连通性测试。"""
        existing = save.existing
        payload = save.payload
        await self._check_role_refs(workspace_id, existing, payload.provider_type, payload.is_active)
        values = payload.model_dump(exclude={"api_key"})
        values["base_url"] = values["base_url"].rstrip("/")
        values["extra_config"] = effective_reasoning_config(payload.provider, payload.extra_config)
        # 留空密钥时复用原密文。主动替换时不依赖旧密钥仍可解密，且必须重测。
        previous_key = existing.state["api_key"] if existing else ""
        supplied = payload.api_key.get_secret_value().strip() if payload.api_key else ""
        if not supplied and previous_key and previous_key != save.key:
            values["api_key"] = previous_key
        else:
            values["api_key"] = encrypt_key(save.key)
        # 只有保存后处于启用状态才测试：新建、重新启用，或连接参数有变化。
        if not payload.is_active:
            needs_test = False
        elif existing is None or not existing.state["is_active"]:
            needs_test = True
        else:
            needs_test = bool(supplied) or any(
                existing.state[name] != values[name]
                for name in CONNECTION_FIELDS
                if name != "api_key"
            )
        endpoint = ProviderEndpoint(
            provider_id=existing.provider_id if existing is not None else None,
            workspace_id=workspace_id,
            provider=values["provider"],
            provider_type=values["provider_type"],
            base_url=values["base_url"],
            api_key=save.key,
            model_name=values["model_name"],
            extra_config=dict(values["extra_config"]),
        )
        return ProviderSavePlan(
            existing=existing,
            endpoint=endpoint,
            values=values,
            needs_test=needs_test,
        )

    async def _check_role_refs(
        self,
        workspace_id: UUID,
        existing: SavedProvider | None,
        provider_type: str,
        is_active: bool,
    ) -> None:
        """被模型角色引用的供应商不能停用或改用途，否则角色会指向不可用的模型。"""
        if existing is None:
            return
        if existing.state["provider_type"] == provider_type and is_active:
            return
        role_rows = await self.repo.list_roles(workspace_id)
        roles = [row.role_key for row in role_rows if row.provider_id == existing.provider_id]
        if roles:
            raise AgentException.message(
                "请先解除模型角色指派，再停用或修改用途",
                {"roles": roles},
                status_code=409,
            )

        from agent.service import AgentDefinitionService

        await AgentDefinitionService(self.db).require_model_unused(workspace_id, existing.provider_id)

    async def apply_save(
        self,
        workspace_id: UUID,
        plan: ProviderSavePlan,
        tested_at: datetime | None,
    ) -> ModelProviderResponse:
        """保存第三步：按计划写库；tested_at 非空表示保存前的连通性测试已通过。

        更新已有供应商时先锁行，库里的可编辑字段与计划所依据的不符说明期间被别人改过，报 409 不覆盖；
        角色引用在锁内再核对一次（计划之后可能有人刚把角色指派给它）。
        """
        values = dict(plan.values)
        if tested_at is not None:
            values["last_tested_at"] = tested_at
            values["last_test_status"] = "success"
        if plan.existing is None:
            record = ModelProviderRecord(workspace_id=workspace_id)
        else:
            record = await self._lock_provider(workspace_id, plan.existing.provider_id)
            if _editable_state(record) != plan.existing.state:
                raise AgentException.message("模型服务配置已被修改，请刷新后重试", status_code=409)
            await self._check_role_refs(
                workspace_id, plan.existing, values["provider_type"], values["is_active"]
            )
        for name, value in values.items():
            setattr(record, name, value)
        await self.repo.save(record)
        return public_provider(record)

    async def _lock_provider(self, workspace_id: UUID, provider_id: UUID) -> ModelProviderRecord:
        """锁住供应商行（只改普通列，与角色外键检查的 KEY SHARE 兼容）。"""
        record = await self.repo.get_provider_for_update(workspace_id, provider_id)
        if record is None or record.is_deleted:
            raise AgentException.message("模型供应商不存在或不属于当前工作区", status_code=404)
        return record

    async def delete_provider(self, workspace_id: UUID, provider_id: UUID) -> None:
        """软删除供应商，仍被模型角色引用时拒绝。"""
        record = await self._lock_provider(workspace_id, provider_id)
        role_rows = await self.repo.list_roles(workspace_id)
        roles = [row.role_key for row in role_rows if row.provider_id == provider_id]
        if roles:
            raise AgentException.message(
                "该模型正在被角色引用，请先取消指派",
                {"roles": roles},
                status_code=409,
            )
        from agent.service import AgentDefinitionService

        await AgentDefinitionService(self.db).require_model_unused(workspace_id, provider_id)
        await self.repo.delete(record)

    async def record_test_result(
        self,
        workspace_id: UUID,
        endpoint: ProviderEndpoint,
        success: bool,
    ) -> None:
        """记下手动测试已保存供应商的时间与结果：测试期间连接参数被改过时报 409，旧参数的结果不记到新配置上。"""
        if endpoint.provider_id is None:
            raise AgentException.message("手动测试需要已保存的供应商", status_code=400)
        record = await self._lock_provider(workspace_id, endpoint.provider_id)
        if ProviderEndpoint.of(record).connection_params() != endpoint.connection_params():
            raise AgentException.message(
                "测试期间模型服务配置已被修改，请重新测试", status_code=409
            )
        record.last_tested_at = datetime.now(UTC)
        if success:
            record.last_test_status = "success"
        else:
            record.last_test_status = "failed"
        await self.repo.save(record)

    async def list_roles(self, workspace_id: UUID) -> list[dict[str, Any]]:
        """列出全部场景角色及其当前指派；未指派的角色 provider_id 为 None。"""
        role_rows = await self.repo.list_roles(workspace_id)
        provider_rows = await self.repo.list_providers(workspace_id)
        provider_id_by_role = {row.role_key: row.provider_id for row in role_rows}
        provider_by_id = {row.provider_id: row for row in provider_rows}

        result: list[dict[str, Any]] = []
        for key, label in ROLE_LABELS.items():
            provider_id = provider_id_by_role.get(key)
            provider_name = None
            if provider_id is not None and provider_id in provider_by_id:
                provider_name = provider_by_id[provider_id].display_name
            result.append(
                {
                    "role_key": key,
                    "label": label,
                    "required_type": "chat",
                    "provider_id": provider_id,
                    "provider_name": provider_name,
                }
            )
        return result

    async def read_policy(self, workspace_id: UUID) -> WorkspaceModelPolicyResponse:
        record = await self.repo.get_workspace_policy(workspace_id)
        configured = record.max_tokens_by_scenario if record is not None else {}
        values = {
            scenario: configured.get(scenario, DEFAULT_SCENARIO_MAX_TOKENS[scenario])
            for scenario in MODEL_SCENARIOS
        }
        return WorkspaceModelPolicyResponse(max_tokens_by_scenario=values)

    async def update_policy(
        self, workspace_id: UUID, payload: WorkspaceModelPolicyRequest,
    ) -> WorkspaceModelPolicyResponse:
        record = await self.repo.get_workspace_policy(workspace_id)
        if record is None:
            record = WorkspaceModelPolicyRecord(workspace_id=workspace_id)
            self.db.add(record)
        record.max_tokens_by_scenario = dict(payload.max_tokens_by_scenario)
        await self.repo.save(record)
        return WorkspaceModelPolicyResponse(
            max_tokens_by_scenario=dict(record.max_tokens_by_scenario),
        )

    async def assign_role(
        self,
        workspace_id: UUID,
        role_key: str,
        provider_id: UUID | None,
    ) -> None:
        """给场景角色指派对话模型；provider_id 为 None 表示取消指派。"""
        if role_key not in ROLE_LABELS:
            raise AgentException.message("模型角色不存在", status_code=404)
        # 唯一约束 (workspace_id, role_key) 包含软删除的行，所以重新指派时复用旧行。
        row = await self.repo.get_role_including_deleted(workspace_id, role_key)
        if provider_id is None:
            if row is not None:
                await self.repo.delete(row)
            return
        await self.require_assignable(workspace_id, provider_id)
        if row is None:
            row = ModelRoleRecord(workspace_id=workspace_id, role_key=role_key)
        row.provider_id = provider_id
        row.is_deleted = False
        row.deleted_at = None
        await self.repo.save(row)

    async def preferences(
        self,
        workspace_id: UUID,
        user_id: UUID,
        provider_id: UUID | None = None,
        *,
        update: bool = False,
    ) -> dict[str, UUID | None]:
        """读取（update=True 时先写入）用户在该工作区的默认对话模型。

        偏好按工作区分别保存在用户 preferences 中；update 时 provider_id 为 None 表示清除。
        """
        user = await UserService(self.db).get_user(user_id)
        if update:
            if provider_id is not None:
                await self.require_provider(workspace_id, provider_id, chat=True)
            new_preferences = dict(user.preferences or {})
            defaults = dict(new_preferences.get("model_defaults_by_workspace") or {})
            defaults[str(workspace_id)] = str(provider_id) if provider_id is not None else None
            new_preferences["model_defaults_by_workspace"] = defaults
            user = await UserService(self.db).update_user(
                user_id,
                preferences=new_preferences,
            )

        preferences = user.preferences or {}
        defaults = preferences.get("model_defaults_by_workspace") or {}
        stored_id = defaults.get(str(workspace_id))
        value = UUID(stored_id) if stored_id else None
        # 偏好指向的模型已删除、停用或改了用途时，视为没有偏好。
        if value:
            record = await self.repo.get_provider(workspace_id, value)
            if record is None or not record.is_active or record.provider_type != "chat":
                value = None
        return {"default_model_provider_id": value}

    async def select_provider(
        self,
        workspace_id: UUID,
        user_id: UUID | None,
        provider_id: UUID | None = None,
        scenario: str = "agent",
    ) -> ModelProviderRecord | None:
        """按优先级选择本次使用的对话模型。

        顺序：显式指定 > 用户默认（仅 agent 场景）> 场景角色指派 > agent 角色指派。
        返回 None 表示工作区尚未配置该场景可用的模型。
        """
        if provider_id:
            return await self.require_provider(workspace_id, provider_id, chat=True)

        if user_id is not None and scenario == "agent":
            user_preferences = await self.preferences(workspace_id, user_id)
            preference = user_preferences["default_model_provider_id"]
            if preference:
                row = await self.repo.get_provider(workspace_id, preference)
                if row and row.is_active and row.provider_type == "chat":
                    return row

        role_rows = await self.repo.list_roles(workspace_id)
        provider_id_by_role = {row.role_key: row.provider_id for row in role_rows}
        target = provider_id_by_role.get(scenario) or provider_id_by_role.get("agent")
        if target:
            return await self.require_provider(workspace_id, target, chat=True)

        return None

    async def capabilities(self, workspace_id: UUID, user_id: UUID) -> dict[str, Any]:
        """汇总前端模型选择器所需信息；顶层能力字段取当前主模型的配置。"""
        provider_rows = await self.repo.list_providers(workspace_id)
        rows = [row for row in provider_rows if row.is_active and row.provider_type == "chat"]
        main = await self.select_provider(workspace_id, user_id)
        workflow = await self.select_provider(workspace_id, user_id, scenario="workflow")

        models: list[dict[str, Any]] = []
        for row in rows:
            models.append(
                {
                    "provider_id": row.provider_id,
                    "display_name": row.display_name,
                    "model_name": row.model_name,
                    **reasoning_capabilities(row.extra_config, row.provider),
                    **fast_capabilities(row.provider, row.extra_config),
                }
            )

        # 没有可用主模型时，不承诺思考档位，快速档位按模型默认行为提示。
        if main is not None:
            main_reasoning = reasoning_capabilities(main.extra_config, main.provider)
            main_fast = fast_capabilities(main.provider, main.extra_config)
        else:
            main_reasoning = reasoning_capabilities({})
            main_fast = {"fast_behavior": "model_default"}

        return {
            "main_provider_id": main.provider_id if main else None,
            "workflow_provider_id": workflow.provider_id if workflow else None,
            "allow_model_switch": True,
            "models": models,
            **main_reasoning,
            **main_fast,
        }


# ---------- 数据库操作：HTTP 接口经 AsyncSession 直接执行，交回值对象 ----------
# 保存与手动测试夹着外部 I/O（连通性测试），按「读取操作 → 事务外测试 → 条件写回」拆开（§5.6、§12）。


async def read_save_input(
    db: AsyncSession,
    workspace_id: UUID,
    payload: ModelProviderInput | ModelProviderUpdate,
    provider_id: UUID | None,
) -> ProviderSaveInput:
    return await ModelService(db).resolve_save_input(workspace_id, payload, provider_id)


async def plan_provider_save(
    db: AsyncSession,
    workspace_id: UUID,
    save: ProviderSaveInput,
) -> ProviderSavePlan:
    return await ModelService(db).plan_save(workspace_id, save)


async def apply_provider_save(
    db: AsyncSession,
    workspace_id: UUID,
    plan: ProviderSavePlan,
    tested_at: datetime | None,
) -> ModelProviderResponse:
    """条件写回：已有供应商的可编辑字段仍是计划所依据的值才写。"""
    return await ModelService(db).apply_save(workspace_id, plan, tested_at)


async def read_provider_endpoint(
    db: AsyncSession,
    workspace_id: UUID,
    provider_id: UUID,
) -> ProviderEndpoint:
    return ProviderEndpoint.of(await ModelService(db).require_provider(workspace_id, provider_id))


async def select_model_endpoint(
    db: AsyncSession,
    workspace_id: UUID,
    user_id: UUID | None,
    provider_id: UUID | None,
    scenario: str,
) -> ProviderEndpoint | None:
    """读取操作：一次模型解析选中的工作区端点（选择顺序见 ModelService.select_provider）；工作区没有可用配置时为 None。

    模型解析器（harness/adapters/models/resolver.py）经它读配置，读完事务即结束，建客户端在事务之外。
    """
    record = await ModelService(db).select_provider(workspace_id, user_id, provider_id, scenario)
    if record is None:
        return None
    return ProviderEndpoint.of(record)


async def select_model_endpoint_by_name(
    db: AsyncSession,
    workspace_id: UUID,
    model_name: str,
) -> ProviderEndpoint:
    """为旧后台任务按冻结模型名解析唯一端点，不猜测同名连接。"""
    matches = [
        record for record in await ModelService(db).repo.list_providers(workspace_id)
        if record.is_active and record.provider_type == "chat" and record.model_name == model_name
    ]
    if len(matches) != 1:
        raise AgentException.message(
            "后台任务冻结的模型无法唯一匹配工作区端点，请重新排队",
            {"model_name": model_name, "matching_endpoints": len(matches)},
        )
    return ProviderEndpoint.of(matches[0])


async def record_provider_test(
    db: AsyncSession, workspace_id: UUID, endpoint: ProviderEndpoint, success: bool
) -> None:
    """条件写回手动测试的结果：连接参数仍是测试时的那组才记。"""
    await ModelService(db).record_test_result(workspace_id, endpoint, success)


async def list_providers(db: AsyncSession, workspace_id: UUID) -> list[ModelProviderResponse]:
    return await ModelService(db).list_providers(workspace_id)


async def read_setup_status(
    db: AsyncSession, workspace_id: UUID,
) -> WorkspaceModelSetupStatusResponse:
    return await ModelService(db).setup_status(workspace_id)


async def delete_provider(db: AsyncSession, workspace_id: UUID, provider_id: UUID) -> None:
    await ModelService(db).delete_provider(workspace_id, provider_id)


async def list_roles(db: AsyncSession, workspace_id: UUID) -> list[dict[str, Any]]:
    return await ModelService(db).list_roles(workspace_id)


async def read_workspace_policy(
    db: AsyncSession, workspace_id: UUID, scenario: str,
) -> int:
    if scenario not in MODEL_SCENARIOS:
        raise AgentException.message("模型场景不存在", {"scenario": scenario})
    policy = await ModelService(db).read_policy(workspace_id)
    return policy.max_tokens_by_scenario[scenario]


async def read_policy(
    db: AsyncSession, workspace_id: UUID,
) -> WorkspaceModelPolicyResponse:
    return await ModelService(db).read_policy(workspace_id)


async def update_policy(
    db: AsyncSession, workspace_id: UUID, payload: WorkspaceModelPolicyRequest,
) -> WorkspaceModelPolicyResponse:
    return await ModelService(db).update_policy(workspace_id, payload)


async def assign_role(
    db: AsyncSession,
    workspace_id: UUID,
    role_key: str,
    provider_id: UUID | None,
) -> None:
    """给场景角色指派对话模型；provider_id 为 None 表示取消指派。

    同一角色还没有指派行时没有行可锁，并发首次指派都插入，后到者撞 ROLE_INDEX 返回 409。
    """
    conflict = AgentException.message(
        "该模型角色正被其他请求同时指派，请刷新后重试", {"role_key": role_key}, status_code=409
    )
    with unique_conflicts({ROLE_INDEX: conflict}):
        await ModelService(db).assign_role(workspace_id, role_key, provider_id)


async def read_preferences(
    db: AsyncSession,
    workspace_id: UUID,
    user_id: UUID,
) -> dict[str, UUID | None]:
    return await ModelService(db).preferences(workspace_id, user_id)


async def update_preferences(
    db: AsyncSession, workspace_id: UUID, user_id: UUID, provider_id: UUID | None
) -> dict[str, UUID | None]:
    return await ModelService(db).preferences(workspace_id, user_id, provider_id, update=True)


async def read_capabilities(db: AsyncSession, workspace_id: UUID, user_id: UUID) -> dict[str, Any]:
    return await ModelService(db).capabilities(workspace_id, user_id)
