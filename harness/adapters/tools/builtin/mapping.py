"""Agent 的对象字段映射工具。"""

from __future__ import annotations

import json
from collections.abc import Callable
from uuid import UUID

from pydantic import BaseModel

from authorization.catalog import Permission
from authorization.service import AuthorizationService
from core.errors import AgentException
from harness.app.ports import ModelResolver
from harness.domain.tool import (
    PydanticTool,
    ReplayPolicy,
    ToolCaller,
    ToolContext,
    ToolProfile,
    tool_policy,
)
from ontology import snapshot as snap
from ontology.mapping_suggestions.schemas import (
    MappingPatchRequest,
    MappingSuggestionRequest,
)
from ontology.mapping_suggestions.service import MappingSuggestionService
from ontology.service import OntologyService

_PROFILES: frozenset[ToolProfile] = frozenset({"user_agent", "workflow_node", "delegate"})


async def _authorize(ctx: ToolContext, permission: Permission) -> tuple[UUID, UUID]:
    if ctx.workspace_id is None or ctx.user_id is None:
        raise AgentException.message("映射工具需要可信用户与工作区")
    await AuthorizationService(ctx.require_db()).require(ctx.workspace_id, ctx.user_id, permission)
    return ctx.workspace_id, ctx.user_id


class MappingContextInput(BaseModel):
    ontology_id: UUID
    version_id: UUID


class MappingContextTool(PydanticTool[MappingContextInput]):
    name = "read_mapping_context"
    description = "读取本体草稿的映射上下文、对象属性、已有对象映射和当前 revision。"
    input_model = MappingContextInput
    policy = tool_policy(
        name,
        "leaf",
        bindable_profiles=_PROFILES,
        callable_profiles=_PROFILES,
        replay=ReplayPolicy.SAFE,
    )

    async def run(self, args: MappingContextInput, ctx: ToolContext) -> str:
        workspace_id, _ = await _authorize(ctx, Permission.ONTOLOGY_READ)
        ontology_service = OntologyService(ctx.require_db())
        ontology = await ontology_service.get_ontology(workspace_id, args.ontology_id)
        version = await ontology_service.get_version(ontology, args.version_id)
        data = snap.normalize_snapshot(version.snapshot)
        result = {
            "ontology_id": str(args.ontology_id),
            "version_id": str(args.version_id),
            "revision": snap.revision_token(version.revision, version.snapshot_hash),
            "node_kind": version.node_kind,
            "lifecycle_status": version.lifecycle_status,
            "object_types": data["object_types"],
            "mappings": data["mappings"],
        }
        return json.dumps(result, ensure_ascii=False, default=str)


class SuggestMappingConnectionsInput(MappingSuggestionRequest):
    ontology_id: UUID
    version_id: UUID


class SuggestMappingConnectionsTool(PydanticTool[SuggestMappingConnectionsInput]):
    name = "suggest_mapping_connections"
    description = "为指定数据集生成对象实体字段映射建议，结果需要用户确认后再写入草稿。"
    input_model = SuggestMappingConnectionsInput
    policy = tool_policy(
        name,
        "leaf",
        bindable_profiles=_PROFILES,
        callable_profiles=_PROFILES,
        replay=ReplayPolicy.SAFE,
    )

    def __init__(self, models: Callable[[], ModelResolver]) -> None:
        self._models = models

    async def run(self, args: SuggestMappingConnectionsInput, ctx: ToolContext) -> str:
        workspace_id, user_id = await _authorize(ctx, Permission.ONTOLOGY_READ)
        service = MappingSuggestionService(ctx.require_db(), model_resolver=self._models())
        run_id = ToolCaller.subagent_run_of(ctx.call.caller_key) if ctx.call is not None else None
        result = await service.generate(
            workspace_id,
            user_id,
            args.ontology_id,
            args.version_id,
            args.dataset_ids,
            session_id=ctx.session_id,
            turn_id=ctx.turn_id,
            run_id=run_id,
        )
        return json.dumps(result.model_dump(mode="json"), ensure_ascii=False)


class ApplyMappingPatchTool(PydanticTool[MappingPatchRequest]):
    name = "apply_mapping_patch"
    description = "将经过确认的对象字段映射补丁写入编辑中的本体草稿，不触发试跑、发布或数据灌入。"
    input_model = MappingPatchRequest
    policy = tool_policy(
        name,
        "mutation",
        bindable_profiles=_PROFILES,
        callable_profiles=_PROFILES,
        requires_approval=True,
        replay=ReplayPolicy.NEVER,
    )

    def __init__(self, models: Callable[[], ModelResolver]) -> None:
        self._models = models

    async def run(self, args: MappingPatchRequest, ctx: ToolContext) -> str:
        workspace_id, user_id = await _authorize(ctx, Permission.ONTOLOGY_WRITE)
        service = MappingSuggestionService(ctx.require_db(), model_resolver=self._models())
        result = await service.apply_patch(
            workspace_id,
            user_id,
            args,
        )
        return json.dumps(result.model_dump(mode="json"), ensure_ascii=False)
