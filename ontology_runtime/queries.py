"""正式实例的分页、关系与聚合查询参数。"""

from dataclasses import dataclass
from typing import Annotated, Literal, Self
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, model_validator

FilterValues = Annotated[list[str | int | float | bool | None], Field(min_length=1, max_length=200)]


class SortField(BaseModel):
    model_config = ConfigDict(extra="forbid")

    field: str
    direction: Literal["asc", "desc"] = "asc"


class ObjectQuery(BaseModel):
    model_config = ConfigDict(extra="forbid")

    fields: list[str] | None = Field(default=None, min_length=1)
    filters: dict[str, FilterValues] = Field(default_factory=dict, max_length=100)
    sort: list[SortField] = Field(default_factory=list, max_length=20)
    page: int = Field(default=1, ge=1, le=2**31 - 1)
    page_size: int | None = Field(default=None, ge=1, le=1000)


class RelatedQuery(ObjectQuery):
    instance_id: str = Field(min_length=1, max_length=64)
    direction: Literal["outgoing", "incoming"]


@dataclass(frozen=True)
class RelationScope:
    ontology_id: UUID
    release_id: UUID
    link_type_id: str
    origin_id: UUID
    direction: str


class Metric(BaseModel):
    model_config = ConfigDict(extra="forbid")

    operation: Literal["count", "sum", "avg", "min", "max"]
    field: str | None = None

    @model_validator(mode="after")
    def require_field(self) -> Self:
        if self.operation != "count" and not self.field:
            raise ValueError("数值聚合需要指定字段")
        return self


class AggregateQuery(BaseModel):
    model_config = ConfigDict(extra="forbid")

    filters: dict[str, FilterValues] = Field(default_factory=dict, max_length=100)
    metrics: list[Metric] = Field(min_length=1, max_length=50)
