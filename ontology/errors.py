"""本体接口的错误码目录（docs/ontology-design.html「错误码」）：码、HTTP 状态和默认中文消息。

前端按 error.code 分支，消息只用于展示；调用方可以给更具体的消息，但不得改码的语义。
"""

from typing import Any

from core.errors import AgentException

ERRORS: dict[str, tuple[int, str]] = {
    "ontology_not_found": (404, "本体不存在或已删除"),
    "version_not_found": (404, "版本不存在或已删除"),
    "object_type_not_found": (404, "对象类型不存在"),
    "link_type_not_found": (404, "关系类型不存在"),
    "instance_not_found": (404, "实例不存在"),
    "action_not_found": (404, "动作不存在"),
    "function_not_found": (404, "函数不存在"),
    "sentinel_event_not_found": (404, "当前发布下不存在该哨兵事件"),
    "sentinel_not_found": (404, "哨兵不存在"),
    "mapping_not_found": (404, "映射不存在"),
    "action_log_not_found": (404, "动作日志不存在"),
    "dataset_not_found": (404, "数据集不存在"),
    "domain_not_found": (404, "领域不存在或已删除"),
    "version_not_editable": (403, "只有编辑中的草稿可以写"),
    "ontology_permission_denied": (403, "需要工作区管理员权限"),
    "ontology_name_conflict": (409, "工作区内已有同名本体"),
    "domain_name_conflict": (409, "工作区内已有同名领域"),
    "domain_code_conflict": (409, "工作区内已有同编码领域"),
    "domain_in_use": (409, "领域仍被本体使用"),
    "conflict": (409, "草稿已被其他人修改，请刷新后再保存"),
    "version_not_deletable": (409, "只能删除没有下级分支、也没有运行中试跑的草稿"),
    "trial_requires_editing_draft": (409, "只有编辑中的草稿可以试跑"),
    "trial_already_running": (409, "该草稿已有试跑在运行"),
    "draft_base_outdated": (409, "草稿基线不是当前发布，需要从最新发布重新分草稿"),
    "impact_requires_draft": (409, "只有草稿可以做影响分析"),
    "promotion_requires_draft": (409, "只有草稿可以发布"),
    "trial_ready_required": (409, "草稿还没有试跑通过"),
    "trial_run_mismatch": (409, "试跑记录已变化，需要刷新"),
    "impact_hash_mismatch": (409, "影响分析已变化，请重新确认"),
    "release_blocked": (409, "仍有阻断项，不能发布"),
    "runtime_state_conflict": (409, "试跑候选会覆盖当前发布版中的非数据湖运行态事实"),
    "current_release_missing": (409, "本体还没有发布"),
    "legacy_projection_changed": (409, "历史实例的数量和期望值不一致"),
    "legacy_projection_empty": (409, "没有可认领的历史实例"),
    "mapping_target_unbound": (409, "映射没有绑定对象类型"),
    "mapping_not_in_current_release": (409, "线上映射与当前发布快照不一致"),
    "dataset_review_pending": (409, "成品数据集还在待审核"),
    "dataset_rejected": (409, "成品数据集已被驳回"),
    "decision_already_made": (409, "这条审批已经裁决过"),
    "release_context_changed": (409, "待审批动作所属的发布已不是当前发布"),
    "sentinel_state_conflict": (409, "哨兵运行状态已被其他会话修改，请刷新后重试"),
    "ontology_import_validation_failed": (422, "导入包校验失败"),
    "validation_failed": (422, "参数或结构校验失败"),
    "exploration_context_not_found": (404, "业务澄清上下文不存在或已关闭"),
    "exploration_question_not_found": (404, "澄清问题不存在"),
    "exploration_question_not_open": (409, "该澄清问题已经销账"),
    "exploration_canvas_conflict": (409, "画布已被其他写入修改，请刷新后重试"),
    "exploration_canvas_invalid": (422, "业务画布结构不合法"),
    "exploration_target_not_editable": (409, "目标草稿不在编辑中，业务澄清上下文已转为只读"),
    "exploration_gates_blocked": (409, "质量门还有阻塞项，不能生成需求文档"),
    "exploration_document_not_found": (404, "需求文档不存在"),
    "exploration_draft_not_found": (404, "草稿留档不存在"),
    "exploration_draft_not_pending": (409, "该草稿留档已被应用或丢弃，不能重复操作"),
    "exploration_draft_stale": (409, "画布已变化，该草稿留档已过期，请重新生成草稿"),
    "exploration_draft_document_stale": (409, "需求文档已过期，请重新生成文档后再转草稿"),
    "exploration_diagram_kind_invalid": (422, "图种类不合法"),
    "exploration_diagram_target_missing": (404, "画布还没有可用于出图的目标"),
    "exploration_diagram_target_required": (422, "有多个候选目标，需要指定 name"),
    "ontology_projection_not_ready": (503, "图投影正在重建或已失败，稍后重试，或调用重建接口"),
    "neo4j_unavailable": (503, "Neo4j 连接不上"),
}


def ontology_error(
    code: str,
    message: str | None = None,
    details: dict[str, Any] | None = None,
) -> AgentException:
    """按错误码构造业务异常；码不在目录里是编程错误。"""
    status, default_message = ERRORS[code]
    return AgentException.message(
        message or default_message, details, status_code=status, error_code=code
    )
