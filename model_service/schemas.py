"""模型服务的公开请求与响应契约。"""

from datetime import datetime
from typing import Annotated, Any, Literal
from uuid import UUID

from pydantic import (
    AfterValidator,
    BaseModel,
    ConfigDict,
    Field,
    SecretStr,
    field_validator,
    model_validator,
)

ProviderType = Literal["chat", "embedding", "reranker", "audio"]
ReasoningKey = Literal["low", "medium", "high", "xhigh", "max"]
ThinkingEffort = Literal["fast", "low", "medium", "high", "xhigh", "max"]


def provider_extra_config(value: dict[str, Any]) -> dict[str, Any]:
    """窗口容量由模型探测。复制后过滤旧配置，避免读取时修改 ORM 的 MutableDict。"""
    config = dict(value)
    config.pop("context_length", None)
    return config


ProviderExtraConfig = Annotated[dict[str, Any], AfterValidator(provider_extra_config)]


class ModelProviderInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    display_name: str = Field(min_length=1, max_length=100)
    provider_type: ProviderType = "chat"
    provider: str = Field(min_length=1, max_length=40)
    base_url: str = ""
    api_key: SecretStr | None = None
    model_name: str = Field(min_length=1, max_length=200)
    extra_config: ProviderExtraConfig = Field(default_factory=dict)
    is_active: bool = True

    @field_validator("display_name", "model_name", "provider", "base_url", mode="before")
    @classmethod
    def trim_text(cls, value: Any) -> Any:
        return value.strip() if isinstance(value, str) else value


class ModelProviderUpdate(BaseModel):
    """更新允许省略字段；显式空密钥保留已有值，其余字段不能为 null。"""

    model_config = ConfigDict(extra="forbid")
    display_name: str | None = Field(default=None, min_length=1, max_length=100)
    provider_type: ProviderType | None = None
    provider: str | None = Field(default=None, min_length=1, max_length=40)
    base_url: str | None = None
    api_key: SecretStr | None = None
    model_name: str | None = Field(default=None, min_length=1, max_length=200)
    extra_config: ProviderExtraConfig | None = None
    is_active: bool | None = None

    @model_validator(mode="before")
    @classmethod
    def normalize_update(cls, value: Any) -> Any:
        if not isinstance(value, dict):
            return value
        for field, item in value.items():
            if field != "api_key" and item is None:
                raise ValueError("更新字段不能为 null；留空密钥表示保留已有密钥")
        # 只提交旧窗口字段时保留其他配置。显式提交空对象仍表示清空。
        extra = value.get("extra_config")
        if isinstance(extra, dict) and extra.keys() == {"context_length"}:
            value = dict(value)
            del value["extra_config"]
        return value


class ModelProviderResponse(BaseModel):
    model_config = {"from_attributes": True}
    provider_id: UUID
    display_name: str
    provider_type: ProviderType
    provider: str
    base_url: str
    api_key: str
    model_name: str
    extra_config: ProviderExtraConfig
    is_active: bool
    last_tested_at: datetime | None = None
    last_test_status: Literal["success", "failed"] | None = None


class ModelConnectionRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    provider: str
    provider_type: ProviderType = "chat"
    base_url: str = ""
    api_key: SecretStr = Field(default_factory=lambda: SecretStr(""))
    provider_id: UUID | None = None

    @field_validator("provider", "base_url", mode="after")
    @classmethod
    def trim_connection(cls, value: str) -> str:
        return value.strip().rstrip("/")


class ModelProbeRequest(ModelConnectionRequest):
    model_config = ConfigDict(str_strip_whitespace=True)
    model_name: str = Field(min_length=1, max_length=200)


class ReasoningProbeRequest(ModelProbeRequest):
    active: bool = False
    thinking_protocol: Literal["openai", "deepseek", "chat_template"] | None = None


class ModelBatchItem(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    model_name: str = Field(min_length=1, max_length=200)
    display_name: str = Field(min_length=1, max_length=100)
    extra_config: ProviderExtraConfig = Field(default_factory=dict)


class ModelBatchRequest(ModelConnectionRequest):
    models: list[ModelBatchItem] = Field(min_length=1, max_length=20)

    @model_validator(mode="after")
    def unique_model_names(self) -> "ModelBatchRequest":
        if len({item.model_name for item in self.models}) != len(self.models):
            raise ValueError("同一批次不能重复添加相同模型")
        return self


class DiscoveredModel(BaseModel):
    model_name: str
    context_length: int | None
    reasoning: dict[str, Any]


class ModelTestResponse(BaseModel):
    success: bool
    latency_ms: int
    error: str | None = None


class ModelRoleRequest(BaseModel):
    provider_id: UUID


class ModelRoleResponse(BaseModel):
    role_key: str
    label: str
    required_type: ProviderType = "chat"
    provider_id: UUID | None = None
    provider_name: str | None = None


class WorkspaceModelSetupState(BaseModel):
    ready: bool
    model_count: int
    missing: list[str]


class WorkspaceModelSetupStatusResponse(WorkspaceModelSetupState):
    can_manage: bool


class WorkspaceModelPolicyRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    max_tokens_by_scenario: dict[str, int]

    @field_validator("max_tokens_by_scenario")
    @classmethod
    def validate_scenarios(cls, value: dict[str, int]) -> dict[str, int]:
        from model_service.policy import MODEL_SCENARIOS

        if set(value) != set(MODEL_SCENARIOS):
            raise ValueError("必须为每个模型场景设置输出上限")
        if any(type(tokens) is not int or not 1 <= tokens <= 1_000_000 for tokens in value.values()):
            raise ValueError("模型输出上限须为 1 至 1000000 的整数")
        return value


class WorkspaceModelPolicyResponse(BaseModel):
    max_tokens_by_scenario: dict[str, int]


class ModelPreferencesRequest(BaseModel):
    default_model_provider_id: UUID | None = None
