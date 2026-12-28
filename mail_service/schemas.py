"""工作区邮件配置的输入与脱敏响应。"""

import re
from ipaddress import ip_address
from typing import Literal

from pydantic import BaseModel, ConfigDict, EmailStr, Field, SecretStr, field_validator

MailSecurity = Literal["starttls", "tls"]


class MailSettingsRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    enabled: bool = True
    host: str = Field(min_length=1, max_length=253)
    port: int = Field(default=587, ge=1, le=65535)
    security: MailSecurity = "starttls"
    from_email: EmailStr
    username: str = Field(default="", max_length=320)
    password: SecretStr | None = Field(default=None, max_length=4096, repr=False)
    timeout_seconds: int = Field(default=10, ge=1, le=120)

    @field_validator("host", "username", mode="before")
    @classmethod
    def trim_text(cls, value: object) -> object:
        if isinstance(value, str):
            return value.strip()
        return value

    @field_validator("host")
    @classmethod
    def validate_host(cls, value: str) -> str:
        try:
            return str(ip_address(value))
        except ValueError:
            # 主机与端口分开存储，不能把协议、路径或认证信息带入 SMTP 客户端。
            labels = value.removesuffix(".").split(".")
            for label in labels:
                if not re.fullmatch(r"[a-zA-Z0-9](?:[a-zA-Z0-9-]{0,61}[a-zA-Z0-9])?", label):
                    raise ValueError("请输入 SMTP 主机名或 IP 地址") from None
            return value.lower()


class MailSettingsResponse(BaseModel):
    configured: bool
    skipped: bool
    enabled: bool = True
    host: str = ""
    port: int = 587
    security: MailSecurity = "starttls"
    from_email: str = ""
    username: str = ""
    has_password: bool = False
    timeout_seconds: int = 10
    public_base_url: str | None


class MailTestResponse(BaseModel):
    success: bool
