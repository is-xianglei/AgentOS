"""探索对话中的正式映射试跑，复用工作台的校验、投影、冻结与失败处理。"""

from typing import Any
from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession

from authorization.catalog import Permission
from authorization.service import AuthorizationService
from ontology import actions
from ontology.errors import ontology_error
from ontology.exploration import EXPLORATION_KIND, TARGET_KIND, service
from ontology.service import revision_of
from session.models import SessionContextRecord

_ISSUE_FIELDS = ("code", "kind", "id", "name", "field", "target_id", "target_name", "message")


def _trial_issue(issue: dict[str, Any]) -> dict[str, Any]:
    # 正式试跑的执行错误可能含底层异常，只有业务门禁提示可以返回给模型。
    if issue.get("code") == "trial_execution_failed":
        return {
            "code": "trial_execution_failed",
            "message": "试跑执行失败，请根据试跑记录 ID 查看服务端日志",
        }
    return {name: issue[name] for name in _ISSUE_FIELDS if name in issue}


async def run_mapping_trial(
    db: AsyncSession,
    context: SessionContextRecord,
    user_id: UUID,
    workspace_id: UUID,
    base_revision: str,
) -> dict[str, Any]:
    """仅试跑当前会话绑定的修订。通过即冻结，不发布、不灌入、不返回样本。"""
    await AuthorizationService(db).require(workspace_id, user_id, Permission.ONTOLOGY_EXECUTE)
    # 审批等待期间会话或版本都可能有变，沿用应用草稿的加锁顺序。
    await db.refresh(context, with_for_update={"key_share": True})
    if (
        context.is_deleted
        or context.status != "active"
        or context.kind != EXPLORATION_KIND
        or context.target_kind != TARGET_KIND
        or context.target_id != service._state(context).version_id
    ):
        raise ontology_error("exploration_context_not_found", "试跑绑定已变化，请重新核对当前版本")
    version = await service._resolve_target(db, context, user_id, workspace_id, for_update=True)
    revision = revision_of(version)
    if revision != base_revision:
        raise ontology_error(
            "conflict", "试跑前草稿已变化，请重新核对映射", {"current_revision": revision},
        )
    if not version.snapshot.get("mappings"):
        raise ontology_error("validation_failed", "请先保存对象映射后再试跑")

    trial = await actions.run_trial(db, workspace_id, version.ontology_id, version.id, user_id)
    result = trial.result
    counts = result["counts"]
    passed = trial.status == "passed"
    warnings = [_trial_issue(item) for item in result["warnings"]]
    if passed and not counts["objects"]:
        warnings.append({
            "code": "mapping_objects_empty",
            "message": "未生成对象实例，请核对已批准数据版本、数据行数和主键列",
        })
    if passed and version.snapshot.get("link_mappings") and not counts["links"]:
        warnings.append({
            "code": "mapping_links_empty",
            "message": "已配置关系映射但未生成关系实例，请核对两端对象主键、关联列与取值",
        })
    return {
        "trial_id": str(trial.id),
        "target_version_id": str(trial.version_id),
        "revision": revision,
        "status": trial.status,
        "frozen": passed,
        "counts": {key: counts[key] for key in ("objects", "links", "facts", "datasets")},
        "errors": [_trial_issue(item) for item in result["errors"]],
        "warnings": warnings,
        "actions_executed": result["actions_executed"],
        "side_effects": result["side_effects"],
    }
