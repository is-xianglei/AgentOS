"""模型服务的数据层：供应商与角色的业务规则与工作区隔离（docs/short-transaction-design.md §3.1）。

连通性探测与上游元数据探测要发 HTTP 或调模型，在动作层 model_service/actions.py；
这里只读写数据库，保存时的测试结果由动作层测完后交回。
"""

from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from sqlalchemy.orm import Session

from core.errors import AgentException
from model_service.models import ModelProviderRecord, ModelRoleRecord
from model_service.policy import (
    MODES,
    fast_capabilities,
    reasoning_capabilities,
)
from model_service.repository import ModelServiceRepository
from model_service.schemas import (
    ModelProviderInput,
    ModelProviderResponse,
    ModelProviderUpdate,
)
from user.service import UserService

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
    data["api_key"] = "********" if record.api_key else ""
    return ModelProviderResponse.model_validate(data)


@dataclass(frozen=True)
class ProviderSaveInput:
    """保存供应商的完整输入：部分更新已用已保存的值补齐，key 是最终生效的密钥。"""

    existing: ModelProviderRecord | None
    payload: ModelProviderInput
    key: str


@dataclass(frozen=True)
class ProviderSavePlan:
    """通过校验的保存计划；needs_test 时动作层先用 candidate 做连通性测试，通过后再写库。"""

    existing: ModelProviderRecord | None
    candidate: ModelProviderRecord
    values: dict[str, Any]
    needs_test: bool


class ModelService:
    def __init__(self, db: Session):
        self.db = db
        self.repo = ModelServiceRepository(db)

    def require_provider(
        self,
        workspace_id: int,
        provider_id: str,
        *,
        chat: bool = False,
    ) -> ModelProviderRecord:
        """按工作区查询供应商；chat=True 时还要求是已启用的对话模型。"""
        record = self.repo.get_provider(workspace_id, provider_id)
        if record is None or record.is_deleted:
            raise AgentException.message("模型供应商不存在或不属于当前工作区", status_code=404)
        if chat and (not record.is_active or record.provider_type != "chat"):
            raise AgentException.message("请选择已启用的对话模型", status_code=400)
        return record

    def list_providers(self, workspace_id: int) -> list[ModelProviderResponse]:
        return [public_provider(row) for row in self.repo.list_providers(workspace_id)]

    def resolve_save_input(
        self,
        workspace_id: int,
        payload: ModelProviderInput | ModelProviderUpdate,
        provider_id: str | None = None,
    ) -> ProviderSaveInput:
        """保存第一步：读出已保存的供应商，部分更新用已保存的值补齐，算出最终生效的密钥。"""
        existing = None
        if provider_id:
            existing = self.require_provider(workspace_id, provider_id)

        # 部分更新：用已保存的值补齐未提交字段，再按完整输入统一校验。
        if isinstance(payload, ModelProviderUpdate):
            if existing is None:
                raise AgentException.message("更新模型服务需要供应商 ID", status_code=400)
            values = {
                name: getattr(existing, name)
                for name in ModelProviderInput.model_fields
                if name != "api_key"
            }
            values.update(payload.model_dump(exclude_unset=True))
            payload = ModelProviderInput.model_validate(values)

        # 未提交或提交空密钥时沿用已保存的密钥。
        key = ""
        if payload.api_key:
            key = payload.api_key.get_secret_value().strip()
        if not key and existing is not None:
            key = existing.api_key
        return ProviderSaveInput(existing=existing, payload=payload, key=key)

    def plan_save(self, workspace_id: int, save: ProviderSaveInput) -> ProviderSavePlan:
        """保存第二步（输入已由动作层校验）：核对角色引用，算出要写的值与是否需要连通性测试。"""
        existing = save.existing
        payload = save.payload
        # 被模型角色引用的供应商不能停用或改用途，否则角色会指向不可用的模型。
        if existing and (existing.provider_type != payload.provider_type or not payload.is_active):
            role_rows = self.repo.list_roles(workspace_id)
            roles = [row.role_key for row in role_rows if row.provider_id == existing.provider_id]
            if roles:
                raise AgentException.message(
                    "请先解除模型角色指派，再停用或修改用途",
                    {"roles": roles},
                    status_code=409,
                )
        values = payload.model_dump(exclude={"api_key"})
        values["base_url"] = values["base_url"].rstrip("/")
        values["api_key"] = save.key
        connection_fields = (
            "provider",
            "provider_type",
            "base_url",
            "api_key",
            "model_name",
            "extra_config",
        )
        # 只有保存后处于启用状态才测试：新建、重新启用，或连接参数有变化。
        if not payload.is_active:
            needs_test = False
        elif existing is None or not existing.is_active:
            needs_test = True
        else:
            needs_test = any(
                getattr(existing, field) != values[field] for field in connection_fields
            )
        # 用临时对象做连通性测试，测试失败时已保存的记录保持不变。
        candidate = ModelProviderRecord(workspace_id=workspace_id, **values)
        return ProviderSavePlan(
            existing=existing,
            candidate=candidate,
            values=values,
            needs_test=needs_test,
        )

    def apply_save(
        self,
        plan: ProviderSavePlan,
        tested_at: datetime | None,
    ) -> ModelProviderResponse:
        """保存第三步：按计划写库；tested_at 非空表示保存前的连通性测试已通过。"""
        values = dict(plan.values)
        if tested_at is not None:
            values["last_tested_at"] = tested_at
            values["last_test_status"] = "success"
        record = plan.existing or plan.candidate
        for name, value in values.items():
            setattr(record, name, value)
        self.repo.save(record)
        return public_provider(record)

    def delete_provider(self, workspace_id: int, provider_id: str) -> None:
        """软删除供应商，仍被模型角色引用时拒绝。"""
        record = self.require_provider(workspace_id, provider_id)
        role_rows = self.repo.list_roles(workspace_id)
        roles = [row.role_key for row in role_rows if row.provider_id == provider_id]
        if roles:
            raise AgentException.message(
                "该模型正在被角色引用，请先取消指派",
                {"roles": roles},
                status_code=409,
            )
        self.repo.delete(record)

    def record_test_result(self, record: ModelProviderRecord, success: bool) -> None:
        """记下手动测试已保存供应商的时间与结果。"""
        record.last_tested_at = datetime.now(UTC)
        if success:
            record.last_test_status = "success"
        else:
            record.last_test_status = "failed"
        self.repo.save(record)

    def list_roles(self, workspace_id: int) -> list[dict[str, Any]]:
        """列出全部场景角色及其当前指派；未指派的角色 provider_id 为 None。"""
        role_rows = self.repo.list_roles(workspace_id)
        provider_rows = self.repo.list_providers(workspace_id)
        provider_id_by_role = {row.role_key: row.provider_id for row in role_rows}
        provider_by_id = {row.provider_id: row for row in provider_rows}

        result: list[dict[str, Any]] = []
        for key, label in ROLE_LABELS.items():
            provider_id = provider_id_by_role.get(key)
            provider_name = None
            if provider_id in provider_by_id:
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

    def assign_role(self, workspace_id: int, role_key: str, provider_id: str | None) -> None:
        """给场景角色指派对话模型；provider_id 为 None 表示取消指派。"""
        if role_key not in ROLE_LABELS:
            raise AgentException.message("模型角色不存在", status_code=404)
        # 唯一约束 (workspace_id, role_key) 包含软删除的行，所以重新指派时复用旧行。
        row = self.repo.get_role_including_deleted(workspace_id, role_key)
        if provider_id is None:
            if row is not None:
                self.repo.delete(row)
            return
        self.require_provider(workspace_id, provider_id, chat=True)
        if row is None:
            row = ModelRoleRecord(workspace_id=workspace_id, role_key=role_key)
        row.provider_id = provider_id
        row.is_deleted = False
        row.deleted_at = None
        self.repo.save(row)

    def preferences(
        self,
        workspace_id: int,
        user_id: int,
        provider_id: str | None = None,
        *,
        update: bool = False,
    ) -> dict[str, str | None]:
        """读取（update=True 时先写入）用户在该工作区的默认对话模型。

        偏好按工作区分别保存在用户 preferences 中；update 时 provider_id 为 None 表示清除。
        """
        user = UserService(self.db).get_user(user_id)
        if update:
            if provider_id is not None:
                self.require_provider(workspace_id, provider_id, chat=True)
            new_preferences = dict(user.preferences or {})
            defaults = dict(new_preferences.get("model_defaults_by_workspace") or {})
            defaults[str(workspace_id)] = provider_id
            new_preferences["model_defaults_by_workspace"] = defaults
            user = UserService(self.db).update_user(
                user_id,
                preferences=new_preferences,
            )

        preferences = user.preferences or {}
        defaults = preferences.get("model_defaults_by_workspace") or {}
        # 该工作区从未设置过时才回落到旧版全局字段；显式清除（存为 None）不回落。
        value = defaults.get(str(workspace_id), preferences.get("default_model_provider_id"))
        # 偏好指向的模型已删除、停用或改了用途时，视为没有偏好。
        if value:
            record = self.repo.get_provider(workspace_id, value)
            if record is None or not record.is_active or record.provider_type != "chat":
                value = None
        return {"default_model_provider_id": value}

    def select_provider(
        self,
        workspace_id: int,
        user_id: int | None,
        provider_id: str | None = None,
        scenario: str = "agent",
    ) -> ModelProviderRecord | None:
        """按优先级选择本次使用的对话模型。

        顺序：显式指定 > 用户默认（仅 agent 场景）> 场景角色指派 > agent 角色指派
        > 工作区第一个启用的对话模型。返回 None 表示工作区没有可用配置。
        """
        if provider_id:
            return self.require_provider(workspace_id, provider_id, chat=True)

        if user_id is not None and scenario == "agent":
            user_preferences = self.preferences(workspace_id, user_id)
            preference = user_preferences["default_model_provider_id"]
            if preference:
                row = self.repo.get_provider(workspace_id, preference)
                if row and row.is_active and row.provider_type == "chat":
                    return row

        role_rows = self.repo.list_roles(workspace_id)
        provider_id_by_role = {row.role_key: row.provider_id for row in role_rows}
        target = provider_id_by_role.get(scenario) or provider_id_by_role.get("agent")
        if target:
            return self.require_provider(workspace_id, target, chat=True)

        for row in self.repo.list_providers(workspace_id):
            if row.is_active and row.provider_type == "chat":
                return row
        return None

    def capabilities(self, workspace_id: int, user_id: int) -> dict[str, Any]:
        """汇总前端模型选择器所需信息；顶层能力字段取当前主模型的配置。"""
        provider_rows = self.repo.list_providers(workspace_id)
        rows = [row for row in provider_rows if row.is_active and row.provider_type == "chat"]
        main = self.select_provider(workspace_id, user_id)
        workflow = self.select_provider(workspace_id, user_id, scenario="workflow")

        models: list[dict[str, Any]] = []
        for row in rows:
            models.append(
                {
                    "provider_id": row.provider_id,
                    "display_name": row.display_name,
                    "model_name": row.model_name,
                    **reasoning_capabilities(row.extra_config),
                    **fast_capabilities(row.provider, row.extra_config),
                }
            )

        # 没有可用主模型时，不承诺思考档位和极速模式。
        if main is not None:
            main_reasoning = reasoning_capabilities(main.extra_config)
            main_fast = fast_capabilities(main.provider, main.extra_config)
        else:
            main_reasoning = reasoning_capabilities({})
            main_fast = {
                "supports_fast": False,
                "turbo_supported": False,
                "fast_behavior": "model_default",
            }

        return {
            "main_provider_id": main.provider_id if main else None,
            "workflow_provider_id": workflow.provider_id if workflow else None,
            "allow_model_switch": True,
            "models": models,
            "modes": MODES,
            **main_reasoning,
            **main_fast,
        }
