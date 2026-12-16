from datetime import datetime
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field

from artifact.constants import MAX_ARTIFACT_BYTES


class ArtifactLookupRequest(BaseModel):
    sha256: str = Field(
        min_length=64,
        max_length=64,
        pattern=r"^[0-9a-fA-F]{64}$",
        description="文件原始字节的 SHA-256 十六进制摘要",
    )
    size: int = Field(strict=True, ge=1, le=MAX_ARTIFACT_BYTES, description="文件大小（字节）")

    model_config = ConfigDict(extra="forbid")


class ArtifactResponse(BaseModel):
    id: UUID = Field(description="附件ID")
    filename: str = Field(description="原始文件名")
    content_type: str = Field(description="媒体类型")
    size: int = Field(description="文件大小（字节）")
    sha256: str = Field(description="内容 SHA-256")
    created_at: datetime = Field(description="上传时间")

    model_config = ConfigDict(from_attributes=True)

