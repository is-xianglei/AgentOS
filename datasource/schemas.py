"""外部数据库数据源 API 契约。"""

from datetime import datetime
from typing import Any, Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, SecretStr, field_validator

SourceType = Literal["mysql", "postgresql", "starrocks"]


def _validate_ssl_config(value: Any) -> dict[str, str]:
    if not isinstance(value, dict) or set(value) - {"ca_file"}:
        raise ValueError("TLS 配置仅允许设置 CA 证书文件路径")
    ca_file = value.get("ca_file")
    if ca_file is not None and (not isinstance(ca_file, str) or not ca_file.strip()):
        raise ValueError("CA 证书文件路径必须是非空字符串")
    return {"ca_file": ca_file.strip()} if ca_file else {}


class DataSourceCreate(BaseModel):
    model_config = ConfigDict(extra="forbid")
    name: str = Field(min_length=1, max_length=120)
    source_type: SourceType
    host: str = Field(min_length=1, max_length=255)
    port: int = Field(gt=0, le=65535)
    database_name: str = Field(min_length=1, max_length=255)
    username: str = Field(min_length=1, max_length=255)
    password: SecretStr = Field(min_length=1)
    ssl_config: dict[str, str] = Field(
        default_factory=dict,
        description="默认不使用 TLS。指定服务端可读取的 ca_file 后启用 TLS 并校验证书和主机名。",
    )
    extra_config: dict[str, Any] = Field(default_factory=dict)

    @field_validator("name", "host", "database_name", "username", mode="before")
    @classmethod
    def trim_text(cls, value: Any) -> Any:
        return value.strip() if isinstance(value, str) else value

    @field_validator("ssl_config")
    @classmethod
    def validate_ssl_config(cls, value: Any) -> dict[str, str]:
        return _validate_ssl_config(value)


class DataSourceUpdate(BaseModel):
    model_config = ConfigDict(extra="forbid")
    name: str | None = Field(default=None, min_length=1, max_length=120)
    host: str | None = Field(default=None, min_length=1, max_length=255)
    port: int | None = Field(default=None, gt=0, le=65535)
    database_name: str | None = Field(default=None, min_length=1, max_length=255)
    username: str | None = Field(default=None, min_length=1, max_length=255)
    password: SecretStr | None = None
    ssl_config: dict[str, str] | None = Field(
        default=None,
        description="省略时保留原设置。传空对象关闭 TLS，指定 ca_file 启用 TLS 并校验证书和主机名。",
    )
    extra_config: dict[str, Any] | None = None

    @field_validator("ssl_config")
    @classmethod
    def validate_ssl_config(cls, value: Any) -> dict[str, str] | None:
        return None if value is None else _validate_ssl_config(value)


class DataSourceResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)
    id: UUID
    name: str
    source_type: SourceType
    host: str
    port: int
    database_name: str
    username: str
    connection_version: int
    status: str
    last_error: str | None
    custom_ca_enabled: bool = False
    created_at: datetime | None = None
    updated_at: datetime | None = None


class DataSourceTestResponse(BaseModel):
    success: bool
    source_type: SourceType
    latency_ms: int
    error: str | None = None


class DataSourceGrantInput(BaseModel):
    member_id: UUID
    can_query: bool = True


class DataSourceGrantResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)
    id: UUID
    data_source_id: UUID
    member_id: UUID
    can_query: bool


class DataSourceGrantReplace(BaseModel):
    grants: list[DataSourceGrantInput] = Field(default_factory=list)


class MetadataColumn(BaseModel):
    name: str
    source_type: str | None = None
    nullable: bool | None = None
    comment: str | None = Field(default=None, description="源库字段注释")


class MetadataTable(BaseModel):
    schema_name: str | None = None
    name: str
    kind: str
    comment: str | None = Field(default=None, description="源库表或视图注释")
    columns: list[MetadataColumn]


class MetadataResponse(BaseModel):
    items: list[MetadataTable]
