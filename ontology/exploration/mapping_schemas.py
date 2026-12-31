"""对话使用增量连线计划，写入工具只能引用已在当前会话预览的方案。"""

from typing import Annotated, Self
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, StrictBool, StringConstraints, model_validator

from ontology.mapping_suggestions.schemas import MappingBinding

ColumnName = Annotated[str, StringConstraints(min_length=1, max_length=255)]


class ObjectConnection(BaseModel):
    model_config = ConfigDict(extra="forbid")

    object_type_id: UUID = Field(description="当前编辑版本中的对象类型 ID")
    dataset_id: UUID = Field(description="已保存的数据集 ID，不能传流水线 ID")
    bindings: list[MappingBinding] = Field(min_length=1, max_length=200)
    primary_key_columns: list[ColumnName] | None = Field(
        default=None, min_length=1, max_length=32,
        description="默认使用主键属性对应列。只有需要显式身份列或复合身份时填写",
    )


class RelationBinding(MappingBinding):
    dataset_id: UUID | None = Field(
        default=None, description="关系属性的来源数据集。两表有同名列时必须明确来源",
    )


class LinkConnection(BaseModel):
    model_config = ConfigDict(extra="forbid")

    link_type_id: UUID = Field(description="当前编辑版本中的关系类型 ID")
    edge_dataset_id: UUID | None = Field(
        default=None, description="单表两列直接引用两端对象主键时填写，包含外键列和独立关系表",
    )
    src_dataset_id: UUID | None = Field(default=None, description="双表连接的源对象数据集")
    tgt_dataset_id: UUID | None = Field(default=None, description="双表连接的目标对象数据集")
    src_key: ColumnName = Field(description="按关系方向取源端列，双表时为源表连接列")
    tgt_key: ColumnName = Field(description="按关系方向取目标端列，双表时为目标表连接列")
    bindings: list[RelationBinding] = Field(default_factory=list, max_length=200)

    @model_validator(mode="after")
    def validate_sources(self) -> Self:
        if self.edge_dataset_id is not None:
            if self.src_dataset_id or self.tgt_dataset_id:
                raise ValueError("单表关系只填写 edge_dataset_id")
        elif not self.src_dataset_id or not self.tgt_dataset_id:
            raise ValueError("双表连接须同时指定源、目标数据集")
        elif self.src_dataset_id == self.tgt_dataset_id:
            raise ValueError("同一数据集的两端请用 edge_dataset_id 直接连接对象主键")
        return self


class MappingPlan(BaseModel):
    model_config = ConfigDict(extra="forbid")

    base_revision: str = Field(min_length=1, max_length=100, description="读取映射上下文时的 revision")
    objects: list[ObjectConnection] = Field(default_factory=list, max_length=50)
    links: list[LinkConnection] = Field(default_factory=list, max_length=100)
    overwrite: StrictBool = Field(default=False, description="仅明确改接已有连线时开启，保留未提及属性")

    @model_validator(mode="after")
    def unique_targets(self) -> Self:
        if not self.objects and not self.links:
            raise ValueError("至少提交一个对象或关系映射")
        pairs = {(obj.object_type_id, obj.dataset_id) for obj in self.objects}
        if len(pairs) != len(self.objects):
            raise ValueError("同一数据集到同一对象的属性请合并到一个映射")
        if len({link.link_type_id for link in self.links}) != len(self.links):
            raise ValueError("同一关系的端点和属性请合并到一个映射")
        groups: list[ObjectConnection | LinkConnection] = [*self.objects, *self.links]
        for group in groups:
            if len({b.property for b in group.bindings}) != len(group.bindings):
                raise ValueError("同一映射不能重复绑定同一属性")
        return self


class PendingMapping(BaseModel):
    preview_id: UUID
    version_id: UUID
    dataset_fingerprint: str
    plan: MappingPlan
