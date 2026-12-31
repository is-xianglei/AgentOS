"""生成和复核草稿计划，推理期间不持有数据库事务。"""

import json
import logging
from typing import Any
from uuid import UUID

from core.errors import AgentException, safe_exception_info
from harness.app.ports import ModelCallError, ResolvedModel
from harness.domain.context import Context
from harness.domain.messages import UserMessage
from harness.domain.prompts.ontology_draft import ONTOLOGY_DRAFT
from ontology.exploration import converter
from ontology.exploration.draft_logic import DraftPlan, compile_draft

logger = logging.getLogger(__name__)

type PlanKey = tuple[str, str, str]


def _failed_keys(result: dict[str, Any], *, code: str | None = None) -> set[PlanKey]:
    return {
        (item["section"], item["source_kind"], item["name"])
        for item in result["diagnostics"]
        if code is None or item["code"] == code
    }


def _partition(
    plan: DraftPlan, targets: set[PlanKey], *, matching: bool,
) -> DraftPlan:
    """修复范围由首次编译的来源标识确定，避免模型在补丁中改动其他任务。"""
    actions = [
        a for a in plan.actions if (("actions", "behaviors", a.behavior) in targets) == matching
    ]
    functions = [
        fn for fn in plan.functions if (("functions", "rules", fn.rule) in targets) == matching
    ]
    sentinels = [
        s for s in plan.sentinels
        if (("sentinels", s.source_kind, s.source_name) in targets) == matching
    ]
    return DraftPlan(
        actions=actions, functions=functions, sentinels=sentinels, warnings=plan.warnings,
    )


def _patch_plan(original: DraftPlan, patch: DraftPlan, targets: set[PlanKey]) -> DraftPlan:
    corrections = _partition(patch, targets, matching=True)
    # 未返回的依赖项可能在其上游修复后自然恢复，保留原始定义重新编译。
    changed: set[PlanKey] = {
        ("actions", "behaviors", action.behavior) for action in corrections.actions
    }
    changed.update(("functions", "rules", fn.rule) for fn in corrections.functions)
    changed.update(("sentinels", s.source_kind, s.source_name) for s in corrections.sentinels)
    merged = _partition(original, changed, matching=False)
    merged.actions.extend(corrections.actions)
    merged.functions.extend(corrections.functions)
    merged.sentinels.extend(corrections.sentinels)
    merged.warnings = list(dict.fromkeys([*original.warnings, *patch.warnings]))
    return merged


def _improved(previous: dict[str, Any], candidate: dict[str, Any]) -> bool:
    """编译通过的元素不能倒退，包括被其他规则间接影响的计算属性。"""
    before, after = previous["coverage"], candidate["coverage"]
    if not _failed_keys(candidate).issubset(_failed_keys(previous)):
        return False
    gains = len(candidate["diagnostics"]) < len(previous["diagnostics"])
    for name in ("actions", "validations", "calculations", "monitors", "responses", "paths"):
        if after[name]["passed"] < before[name]["passed"]:
            return False
        gains = gains or after[name]["passed"] > before[name]["passed"]
    return gains


async def generate_candidate(
    resolved: ResolvedModel,
    canvas: dict[str, Any],
    markdown: str,
    document_id: UUID,
    session_id: UUID,
    used_ids: dict[str, str],
    *,
    turn_id: UUID | None = None,
    previous_plan: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """同份需求可从上次未完成的计划继续；仅修复失败来源，禁止覆盖已成功的配置。"""
    structure = converter.convert(canvas, used_ids=used_ids)
    obj_names = {o["id"]: o["name"] for o in canvas["objects"]}
    names = {}
    for obj in structure["snapshot"]["object_types"]:
        source = obj["source"]
        if source["canvas_kind"] == "objects":
            names[obj["id"]] = obj_names[source["canvas_id"]]
    relations = []
    for link in structure["snapshot"]["link_types"]:
        relation = {
            "name": link["name"],
            "display_name": link["display_name"],
            "source": names[link["source_object_type_id"]],
            "target": names[link["target_object_type_id"]],
        }
        relations.append(relation)
    material: dict[str, Any] = {"document": markdown, "canvas": canvas, "relations": relations}
    settings = resolved.settings.for_usage("ontology_draft", session_id=session_id, turn_id=turn_id)

    async def propose() -> DraftPlan:
        message = UserMessage(text=json.dumps(material, ensure_ascii=False, separators=(",", ":")))
        context = Context(instruction=ONTOLOGY_DRAFT, messages=(message,), output_type=DraftPlan)
        return await resolved.client.complete_structured(context, settings)

    attempts: list[dict[str, Any]] = []

    def compile_plan(plan: DraftPlan, ids: dict[str, str], source: str) -> dict[str, Any]:
        compiled = compile_draft(
            canvas, plan, document_id=document_id, session_id=session_id, used_ids=ids,
        )
        attempt = {
            "source": source,
            "plan": plan.model_dump(mode="json"),
            "diagnostics": compiled["diagnostics"],
            "coverage": compiled["coverage"],
        }
        attempts.append(attempt)
        return compiled

    try:
        if previous_plan:
            plan = DraftPlan.model_validate(previous_plan)
        else:
            plan = await propose()
    except (ModelCallError, ValueError, TypeError) as exc:
        logger.warning(
            "本体草稿模型调用失败",
            exc_info=safe_exception_info(exc),
            extra={"session_id": str(session_id), "document_id": str(document_id)},
        )
        raise AgentException.message(
            "生成本体执行配置失败，请检查工作区模型及其结构化输出能力后重试",
            status_code=503,
        ) from exc

    result = compile_plan(plan, structure["id_map"], "previous" if previous_plan else "model")
    chosen = 0
    # 只移除编译器确认没有对应来源的计划项。缺失的合法来源和受阻的下游仍需重新验证。
    unknown = _failed_keys(result, code="unknown_plan_source")
    if unknown:
        plan = _partition(plan, unknown, matching=False)
        result = compile_plan(plan, result["id_map"], "remove_unknown_sources")
        chosen = len(attempts) - 1
    targets = _failed_keys(result)
    if targets:
        material["previous_plan"] = _partition(plan, targets, matching=True).model_dump()
        material["issues"] = result["repair_issues"]
        material["diagnostics"] = result["diagnostics"]
        try:
            patch = await propose()
        except (ModelCallError, ValueError, TypeError) as exc:
            logger.warning(
                "本体草稿局部修复失败，保留首次编译结果",
                exc_info=safe_exception_info(exc),
                extra={"session_id": str(session_id), "document_id": str(document_id)},
            )
            result["warnings"].append("修复模型未返回有效补丁，已保留原编译结果")
            attempts.append({"source": "repair", "error": "invalid_response"})
        else:
            updated = _patch_plan(plan, patch, targets)
            repaired = compile_plan(updated, result["id_map"], "repair")
            if _improved(result, repaired):
                chosen = len(attempts) - 1
                result = repaired
            else:
                result["warnings"].append("局部修复未改善覆盖情况或导致回退，已保留原编译结果")
    result["compilation"] = {
        "attempts": attempts,
        "selected": chosen,
        "coverage": result["coverage"],
        "diagnostics": result["diagnostics"],
        "reused": result["reused"],
        "model_notes": result["model_notes"],
    }
    return result
