"""应用运行定义 V2。校验固定契约，按当前正式投影裁剪可用能力。"""

from collections.abc import Sequence
from typing import Any, Literal, Self
from uuid import UUID

from jsonschema import Draft202012Validator, SchemaError
from pydantic import BaseModel, ConfigDict, Field, ValidationError, model_validator
from sqlalchemy.ext.asyncio import AsyncSession

from core.errors import AgentException
from ontology.sentinels import action_rule_error
from ontology.service import OntologyService
from ontology.snapshot import element_fingerprint, find_element


def _unique(values: Sequence[Any], label: str) -> None:
    if len(values) != len(set(values)):
        raise ValueError(f"{label}不能重复")


class DefinitionModel(BaseModel):
    model_config = ConfigDict(extra="forbid")


class ObjectDefinition(DefinitionModel):
    object_type_id: UUID
    fields: list[str] = Field(min_length=1)
    filter_fields: list[str] = Field(default_factory=list)
    sort_fields: list[str] = Field(default_factory=list)
    max_page_size: int = Field(default=100, gt=0, le=1000)

    @model_validator(mode="after")
    def check_fields(self) -> Self:
        _unique(self.fields, "对象字段")
        _unique(self.filter_fields, "筛选字段")
        _unique(self.sort_fields, "排序字段")
        if not set(self.fields).issuperset(self.filter_fields + self.sort_fields):
            raise ValueError("筛选和排序只能使用已声明的可读字段")
        return self


class LinkDefinition(DefinitionModel):
    link_type_id: UUID
    directions: list[Literal["incoming", "outgoing"]] = Field(min_length=1)

    @model_validator(mode="after")
    def check_directions(self) -> Self:
        _unique(self.directions, "关系方向")
        return self


class ActionDefinition(DefinitionModel):
    action_id: UUID


class OntologyDefinition(DefinitionModel):
    ontology_id: UUID
    objects: list[ObjectDefinition] = Field(default_factory=list)
    links: list[LinkDefinition] = Field(default_factory=list)
    actions: list[ActionDefinition] = Field(default_factory=list)

    @model_validator(mode="after")
    def check_ids(self) -> Self:
        _unique([x.object_type_id for x in self.objects], "对象类型")
        _unique([x.link_type_id for x in self.links], "关系类型")
        _unique([x.action_id for x in self.actions], "业务动作")
        return self


class UICommandDefinition(DefinitionModel):
    name: str = Field(pattern=r"^[a-zA-Z_][a-zA-Z0-9_.-]{0,127}$")
    description: str = Field(min_length=1, max_length=1000)
    input_schema: dict[str, Any]

    @model_validator(mode="after")
    def check_schema(self) -> Self:
        if self.input_schema.get("type") != "object":
            raise ValueError("页面命令参数必须是对象")
        # 命令结构自包含，后续验证载荷时无需解析外部资源。
        nodes: list[Any] = [self.input_schema]
        while nodes:
            node = nodes.pop()
            if isinstance(node, dict):
                if {"$ref", "$dynamicRef", "$recursiveRef"} & node.keys():
                    raise ValueError("页面命令参数结构不能引用其他结构")
                nodes.extend(node.values())
            elif isinstance(node, list):
                nodes.extend(node)
        try:
            Draft202012Validator.check_schema(self.input_schema)
        except SchemaError as exc:
            raise ValueError("页面命令参数的 JSON Schema 无效") from exc
        return self


class ApplicationDefinition(DefinitionModel):
    schema_version: Literal[2] = 2
    ontologies: list[OntologyDefinition] = Field(default_factory=list)
    ui_commands: list[UICommandDefinition] = Field(default_factory=list)

    @model_validator(mode="after")
    def check_declarations(self) -> Self:
        _unique([x.ontology_id for x in self.ontologies], "本体")
        _unique([x.name for x in self.ui_commands], "页面命令")
        return self


class CapabilityIssue(BaseModel):
    ontology_id: UUID
    message: str
    element_id: UUID | None = None
    field: str | None = None


class RuntimeCapabilities(ApplicationDefinition):
    issues: list[CapabilityIssue] = Field(default_factory=list)


def _action_matches(action_id: UUID, pinned: dict[str, Any], current: dict[str, Any]) -> bool:
    before = find_element(pinned, "actions", str(action_id))
    after = find_element(current, "actions", str(action_id))
    if not before or not after or element_fingerprint(before) != element_fingerprint(after):
        return False
    target_id = before.get("object_type_id")
    if not target_id or not find_element(current, "object_types", target_id):
        return False
    dependencies = [before.get("validation_function_id")]
    for rule in before.get("rules") or []:
        if not rule.get("enabled", True):
            continue
        config = rule.get("config") or {}
        dependencies.append(config.get("function_id"))
        if config.get("value_source") == "function":
            dependencies.append(config.get("function_id") or config.get("value"))
        for key in ("property_mappings", "parameter_mappings"):
            for mapping in config.get(key) or []:
                if mapping.get("source_type") == "function":
                    dependencies.append(mapping.get("function_id") or mapping.get("source_value"))
        if not _effect_matches(target_id, config, pinned, current):
            return False
    for function_id in dependencies:
        if not function_id:
            continue
        source = find_element(pinned, "functions", function_id)
        active = find_element(current, "functions", function_id)
        if not source or not active or element_fingerprint(source) != element_fingerprint(active):
            return False
    return True


def _effect_matches(
    target_id: str, config: dict[str, Any], pinned: dict[str, Any], current: dict[str, Any]
) -> bool:
    """动作定义本身未变时，仍需检查实际写入的对象字段、关系和端点。"""
    link_id = config.get("link_type_id")
    if link_id:
        original = find_element(pinned, "link_types", link_id)
        active = find_element(current, "link_types", link_id)
        if (
            not original
            or not active
            or element_fingerprint(original) != element_fingerprint(active)
        ):
            return False
    if config.get("type") == "update_property":
        fields = [config.get("target_property")]
    elif config.get("type") == "create_object":
        target_id = config.get("target_object_type_id") or ""
        fields = [x.get("target_property") for x in config.get("property_mappings") or []]
    else:
        return True
    old_type = find_element(pinned, "object_types", target_id)
    new_type = find_element(current, "object_types", target_id)
    if not old_type or not new_type:
        return False
    old = {x["name"]: x for x in old_type.get("properties") or []}
    new = {x["name"]: x for x in new_type.get("properties") or []}
    for name in fields:
        if name not in old or name not in new:
            return False
        if any(old[name].get(k) != new[name].get(k) for k in ("type", "source", "validation")):
            return False
    return True


def compatible_definition(
    declaration: OntologyDefinition, pinned: dict[str, Any], current: dict[str, Any]
) -> tuple[OntologyDefinition, list[CapabilityIssue]]:
    """只比较声明依赖的结构。单个字段失效时保留同对象上的其他字段。"""
    identity = declaration.ontology_id
    allowed = OntologyDefinition(ontology_id=identity)
    issues: list[CapabilityIssue] = []

    def issue(element_id: UUID, message: str, field: str | None = None) -> None:
        issues.append(
            CapabilityIssue(
                ontology_id=identity, element_id=element_id, field=field, message=message
            )
        )

    for obj in declaration.objects:
        type_id = obj.object_type_id
        before = find_element(pinned, "object_types", str(type_id))
        after = find_element(current, "object_types", str(type_id))
        if not before or not after:
            issue(type_id, "对象类型不存在")
            continue
        original = {x["name"]: x for x in before.get("properties") or []}
        active = {x["name"]: x for x in after.get("properties") or []}
        fields = []
        for name in obj.fields:
            if name not in original or name not in active:
                issue(type_id, f"字段 {name} 不存在", name)
            elif any(original[name].get(k) != active[name].get(k) for k in ("type", "source")):
                issue(type_id, f"字段 {name} 的类型或来源已变更", name)
            else:
                fields.append(name)
        if fields:
            allowed.objects.append(
                ObjectDefinition(
                    object_type_id=type_id,
                    fields=fields,
                    sort_fields=[x for x in obj.sort_fields if x in fields],
                    filter_fields=[x for x in obj.filter_fields if x in fields],
                    max_page_size=obj.max_page_size,
                )
            )

    granted_types = {str(obj.object_type_id) for obj in allowed.objects}
    for link in declaration.links:
        link_id = link.link_type_id
        before = find_element(pinned, "link_types", str(link_id))
        after = find_element(current, "link_types", str(link_id))
        endpoints = ("source_object_type_id", "target_object_type_id")
        if (
            before
            and after
            and all(
                before.get(key) == after.get(key) and after.get(key) in granted_types
                for key in endpoints
            )
        ):
            allowed.links.append(link)
        else:
            issue(link_id, "关系端点已变化或未声明两端的对象权限")

    for action in declaration.actions:
        active_action = find_element(current, "actions", str(action.action_id))
        if active_action and (message := action_rule_error(active_action)):
            issue(action.action_id, message, "rules")
            continue
        if _action_matches(action.action_id, pinned, current):
            allowed.actions.append(action)
        else:
            issue(action.action_id, "业务动作、目标、规则或依赖函数缺失或已变更")
    return allowed, issues


async def validate_definition(
    db: AsyncSession,
    workspace_id: UUID,
    ontology_release_ids: Sequence[UUID],
    definition: ApplicationDefinition | dict[str, Any],
    *,
    require_compatible: bool = False,
    expected_ontology_ids: set[UUID] | None = None,
) -> ApplicationDefinition:
    """保存时针对固定结构校验，发布与回滚时同时核对正式投影。"""
    try:
        definition = ApplicationDefinition.model_validate(definition)
    except ValidationError as exc:
        raise AgentException.message("应用运行定义格式错误", status_code=422) from exc
    contracts = await OntologyService(db).release_contracts(
        workspace_id, ontology_release_ids, lock=require_compatible
    )
    by_owner = {item.ontology_id: item for item in contracts.values()}
    if not contracts or len(by_owner) != len(ontology_release_ids):
        raise AgentException.message("本体发布版不存在或重复绑定了同一本体", status_code=422)
    if expected_ontology_ids is not None and by_owner.keys() != expected_ontology_ids:
        raise AgentException.message(
            "开发新版只能更换源版本已绑定本体的发布版，不能增删或替换本体",
            status_code=422,
        )
    if require_compatible and any(x.current_snapshot is None for x in contracts.values()):
        raise AgentException.message(
            "绑定的本体正式投影不可用",
            status_code=409,
            error_code="application_ontology_incompatible",
        )
    for item in definition.ontologies:
        contract = by_owner.get(item.ontology_id)
        if contract is None:
            raise AgentException.message("运行定义引用了未绑定的本体", status_code=422)
        snapshot = contract.snapshot
        current = contract.current_snapshot if require_compatible else snapshot
        _, issues = compatible_definition(item, snapshot, current or {})
        if issues:
            details = {"issues": [x.model_dump(mode="json") for x in issues]}
            raise AgentException.message(
                "应用运行定义与本体结构不兼容",
                details,
                status_code=409 if require_compatible else 422,
                error_code="application_ontology_incompatible",
            )
    return definition
