"""对象字段映射建议的请求、响应和结构化模型 Schema。"""

from typing import Any, Literal
from uuid import UUID

from pydantic import AliasChoices, BaseModel, ConfigDict, Field


class MappingSuggestionRequest(BaseModel):
    model_config = ConfigDict(populate_by_name=True, extra="forbid")

    dataset_ids: list[UUID] = Field(
        min_length=1,
        max_length=50,
        validation_alias=AliasChoices("dataset_ids", "datasetIds"),
        description="需要生成建议的数据集 ID，最多 50 个",
    )


class FieldMappingSuggestion(BaseModel):
    model_config = ConfigDict(extra="forbid")

    column: str = Field(min_length=1)
    property: str = Field(min_length=1)
    verdict: Literal["match", "unsure"]
    confidence: float = Field(ge=0, le=1)
    reason: str = Field(default="", max_length=1000)
    source: Literal["knowledge", "rule", "llm", "agent"]


class SkippedColumn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    column: str = Field(min_length=1)
    reason: str = Field(min_length=1, max_length=1000)


class DatasetMappingSuggestion(BaseModel):
    model_config = ConfigDict(extra="forbid")

    dataset_id: UUID
    dataset_name: str
    object_type_id: UUID | None = None
    pairing_verdict: Literal["match", "unsure"] | None = None
    pairing_reason: str = ""
    primary_key_column: str | None = None
    existing_object_type_id: UUID | None = None
    field_mappings: list[FieldMappingSuggestion] = Field(default_factory=list)
    skipped_columns: list[SkippedColumn] = Field(default_factory=list)
    error: str | None = None


class MappingSuggestionsResponse(BaseModel):
    model_config = ConfigDict(extra="forbid")

    llm_available: bool
    knowledge_hits: int = Field(ge=0)
    suggestions: list[DatasetMappingSuggestion] = Field(default_factory=list)


class MappingBinding(BaseModel):
    model_config = ConfigDict(extra="forbid")

    property: str = Field(min_length=1, max_length=128)
    column: str = Field(min_length=1, max_length=255)


class MappingPatchChange(BaseModel):
    model_config = ConfigDict(extra="forbid")

    dataset_id: UUID
    object_type_id: UUID
    bindings: list[MappingBinding] = Field(default_factory=list, max_length=200)
    primary_key_column: str | None = Field(default=None, max_length=255)


class MappingPatchRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", populate_by_name=True)

    ontology_id: UUID
    version_id: UUID
    base_revision: str = Field(min_length=1, max_length=100)
    changes: list[MappingPatchChange] = Field(min_length=1, max_length=50)
    overwrite: bool = False


class MappingPatchResult(BaseModel):
    revision: str
    applied: list[dict[str, Any]] = Field(default_factory=list)
    conflicts: list[dict[str, Any]] = Field(default_factory=list)
    skipped: list[dict[str, Any]] = Field(default_factory=list)


class LLMColumnConcept(BaseModel):
    model_config = ConfigDict(extra="forbid")

    column: str = Field(min_length=1)
    concept: str = Field(default="", max_length=500)


class LLMPairing(BaseModel):
    model_config = ConfigDict(extra="forbid")

    object_type_id: UUID | None = None
    verdict: Literal["match", "unsure", "skip"] = "unsure"
    reason: str = Field(default="", max_length=1000)


class LLMFieldMapping(BaseModel):
    model_config = ConfigDict(extra="forbid")

    column: str = Field(min_length=1)
    property: str | None = None
    verdict: Literal["match", "unsure", "skip"] = "unsure"
    reason: str = Field(default="", max_length=1000)


class LLMSuggestionOutput(BaseModel):
    """LLM 单批映射输出，字段均受限于当前提示词中的清单。"""

    model_config = ConfigDict(extra="forbid")

    pairing: LLMPairing | None = None
    column_concepts: list[LLMColumnConcept] = Field(default_factory=list)
    field_mappings: list[LLMFieldMapping] = Field(default_factory=list)
    primary_key_column: str | None = None


# 兼容早期内部命名，避免调用方依赖模型类名。
LLMappingOutput = LLMSuggestionOutput

