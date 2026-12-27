"""n8n 托管工作流的纯逻辑（docs/data-integration-design.html N2、N3，照参考 steward/service.py 与 runner.py）。

只处理已经取回的 JSON：契约校验、快照哈希与版本证据、骨架工作流、从 execution 里取行。HTTP 调用在
dataset/pipeline/n8n/actions.py。报错原文照参考。
"""

import re
import secrets
import uuid
from collections.abc import Mapping
from typing import Any

from dataset.pipeline.contract import canonical_json_hash

WEBHOOK_TYPE = "n8n-nodes-base.webhook"
WRITABLE_FIELDS = ("name", "nodes", "connections", "settings", "staticData")
REVISION_FIELDS = ("versionId", "updatedAt")
_FORBIDDEN_TRIGGERS = {
    "n8n-nodes-base.scheduleTrigger",
    "n8n-nodes-base.cron",
    "n8n-nodes-base.manualTrigger",
}
_STATIC_PATH_RE = re.compile(r"^[A-Za-z0-9._~-]+(?:/[A-Za-z0-9._~-]+)*$")
_HIGH_ENTROPY_RE = re.compile(
    r"(?:^|[-/])(?:[0-9a-f]{32,}|[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-"
    r"[0-9a-f]{4}-[0-9a-f]{12})$",
    re.IGNORECASE,
)
_CORRELATION_KEYS = {"run_id", "runId", "correlation_id", "correlationId"}


class N8nContractError(ValueError):
    """n8n 工作流不满足平台托管约束，消息是给用户看的中文原文。"""


def sanitize(workflow: Mapping[str, Any]) -> dict[str, Any]:
    body = {key: workflow[key] for key in WRITABLE_FIELDS if key in workflow}
    body.setdefault("settings", {})
    return body


def revision(workflow: Mapping[str, Any] | None) -> dict[str, Any]:
    data = workflow or {}
    return {
        "versionId": data.get("versionId"),
        "activeVersionId": data.get("activeVersionId"),
        "updatedAt": data.get("updatedAt"),
    }


def require_revision(workflow: Mapping[str, Any], *, context: str) -> dict[str, Any]:
    current = revision(workflow)
    if any(not current.get(field) for field in REVISION_FIELDS):
        raise N8nContractError(
            f"{context}无法确认当前 n8n 工作流版本，平台已安全中止操作。"
            "请稍后重试；若持续失败，请由管理员检查 n8n 公共 API 兼容性。"
        )
    return current


def evidence(workflow: Mapping[str, Any], *, context: str) -> dict[str, Any]:
    """发布凭证里的工作流证据：版本与快照哈希。"""
    return {
        "revision": require_revision(workflow, context=context),
        "snapshot_hash": canonical_json_hash(sanitize(workflow)),
    }


def require_evidence(
    expected: Mapping[str, Any] | None, workflow: Mapping[str, Any], *, context: str
) -> dict[str, Any]:
    """试跑校验后工作流发生变化即拒绝（照参考 require_workflow_validation_evidence）。"""
    expected = expected or {}
    expected_revision = expected.get("revision") or {}
    if not expected_revision or not expected.get("snapshot_hash"):
        raise N8nContractError(f"{context}平台内部一致性检查尚未完成，操作已安全中止。")
    current = evidence(workflow, context=context)
    drift = [
        field
        for field in REVISION_FIELDS
        if current["revision"].get(field) != expected_revision.get(field)
    ]
    if (
        expected_revision.get("activeVersionId")
        and current["revision"].get("activeVersionId")
        and current["revision"]["activeVersionId"] != expected_revision["activeVersionId"]
    ):
        drift.append("activeVersionId")
    if current["snapshot_hash"] != expected["snapshot_hash"]:
        drift.append("workflowSnapshot")
    if drift:
        raise N8nContractError(
            f"{context}检测到 n8n 工作流在试跑校验后发生漂移（{', '.join(drift)}）。"
            "平台已自动使旧校验结果失效。请返回执行预览，平台会重新完成一致性校验。"
        )
    return current


def require_published_revision(
    definition: Mapping[str, Any], workflow: Mapping[str, Any], *, require_active: bool
) -> dict[str, Any]:
    """运行前确认远端仍是发布时审核过的同一版本（照参考）。"""
    published = dict((definition.get("n8n") or {}).get("revision") or {})
    if any(not published.get(field) for field in REVISION_FIELDS):
        raise N8nContractError(
            "该流水线的发布快照缺少 n8n revision 信息，不能安全运行。"
            "请停用并归档该历史版本，然后新建流水线替代。"
        )
    current = require_revision(workflow, context="运行前")
    drift = [field for field in REVISION_FIELDS if current.get(field) != published.get(field)]
    if (
        published.get("activeVersionId")
        and current.get("activeVersionId")
        and current["activeVersionId"] != published["activeVersionId"]
    ):
        drift.append("activeVersionId")
    if drift:
        details = "，".join(
            f"{field}: 发布={published.get(field)} / 当前={current.get(field)}" for field in drift
        )
        raise N8nContractError(
            f"检测到 n8n 工作流在平台发布后发生版本漂移（{details}）。"
            "为避免按旧数据契约执行新逻辑，本次运行已中止；请停用并归档旧版本，再新建流水线替代。"
        )
    if require_active and not workflow.get("active"):
        raise N8nContractError("n8n 工作流已在远端被停用，与平台发布快照不一致，本次运行已中止。")
    return current


def webhook_path(name: str) -> str:
    """同参考 bootstrap：ob-{slug}-{128 bit 随机串}。"""
    slug = re.sub(r"[^a-z0-9-]+", "-", name.lower()).strip("-")[:24]
    token = secrets.token_hex(16)
    return f"ob-{slug}-{token}" if slug else f"ob-{token}"


def skeleton(name: str, path: str) -> dict[str, Any]:
    """新建流水线的骨架工作流：Webhook → 输出(NoOp)，不激活。"""
    return {
        "name": name,
        "nodes": [
            {
                "id": str(uuid.uuid4()),
                "name": "Webhook",
                "type": WEBHOOK_TYPE,
                "typeVersion": 2,
                "position": [0, 300],
                "parameters": {"path": path, "httpMethod": "POST", "responseMode": "lastNode"},
            },
            {
                "id": str(uuid.uuid4()),
                "name": "输出",
                "type": "n8n-nodes-base.noOp",
                "typeVersion": 1,
                "position": [260, 300],
                "parameters": {},
            },
        ],
        "connections": {"Webhook": {"main": [[{"node": "输出", "type": "main", "index": 0}]]}},
        "settings": {},
    }


def clone_payload(source: Mapping[str, Any], name: str) -> dict[str, Any]:
    """克隆：复制编排并换新 webhook 路径，避免两条工作流共用一个入口。"""
    payload = sanitize(source)
    payload["name"] = name
    for node in payload.get("nodes") or []:
        if not isinstance(node, dict) or node.get("type") != WEBHOOK_TYPE:
            continue
        params = node.get("parameters")
        if isinstance(params, dict) and params.get("path"):
            params["path"] = webhook_path(name)
    return payload


def find_webhook_path(workflow: Mapping[str, Any]) -> str | None:
    for node in workflow.get("nodes") or []:
        if isinstance(node, Mapping) and node.get("type") == WEBHOOK_TYPE:
            params = node.get("parameters")
            if not isinstance(params, Mapping):
                continue
            path = params.get("path")
            if path:
                return str(path)
    return None


def summarize(workflow: Mapping[str, Any]) -> dict[str, Any]:
    nodes = [node for node in workflow.get("nodes") or [] if isinstance(node, Mapping)]
    return {
        "node_count": len(nodes),
        "nodes": [
            {
                "name": node.get("name"),
                "type": str(node.get("type") or "").removeprefix("n8n-nodes-base."),
                "disabled": bool(node.get("disabled")),
            }
            for node in nodes
        ],
        "connections": len(workflow.get("connections") or {}),
        "has_trigger": any(node.get("type") == WEBHOOK_TYPE for node in nodes),
        "webhook_path": find_webhook_path(workflow),
    }


def validate_managed(workflow: Mapping[str, Any] | None) -> dict[str, str]:
    """照参考 validate_managed_workflow_contract：唯一 POST Webhook 根节点、唯一可达末端输出节点。"""
    raw_nodes = (workflow or {}).get("nodes")
    if not isinstance(raw_nodes, list) or not raw_nodes:
        raise N8nContractError("工作流没有任何节点，不能作为平台托管流水线。")
    enabled = [node for node in raw_nodes if isinstance(node, dict) and not node.get("disabled")]
    if not enabled:
        raise N8nContractError("工作流没有任何已启用节点，不能发布。")
    by_name: dict[str, dict[str, Any]] = {}
    node_ids: set[str] = set()
    for node in enabled:
        name = str(node.get("name") or "").strip()
        node_id = str(node.get("id") or "").strip()
        if not name or not node_id:
            raise N8nContractError("每个已启用节点都必须具有非空且稳定的 id/name。")
        if name in by_name:
            raise N8nContractError(
                f"节点名称「{name}」重复；n8n execution 的 runData 按名称索引，无法安全定位输出。"
            )
        if node_id in node_ids:
            raise N8nContractError(f"节点 id「{node_id}」重复，无法形成不可变发布契约。")
        by_name[name] = node
        node_ids.add(node_id)
    webhooks = [node for node in enabled if str(node.get("type")) == WEBHOOK_TYPE]
    if len(webhooks) != 1:
        raise N8nContractError(
            f"平台托管流水线必须且只能有 1 个已启用 Webhook 触发器，当前为 {len(webhooks)} 个。"
        )
    webhook = webhooks[0]
    webhook_name = str(webhook["name"])
    params = webhook.get("parameters") or {}
    if str(params.get("httpMethod") or "").upper() != "POST":
        raise N8nContractError(
            "平台固定以 POST 调度 n8n，Webhook 的 httpMethod 必须明确设为 POST。"
        )
    if str(params.get("responseMode") or "") != "lastNode":
        raise N8nContractError(
            "Webhook responseMode 必须设为 lastNode，平台不支持立即响应、流式响应或 Respond 节点旁路。"
        )
    auth = str(params.get("authentication") or "none").strip().lower()
    if auth not in ("", "none") or webhook.get("credentials"):
        raise N8nContractError(
            "当前平台尚未配置托管 Webhook 凭据，Webhook authentication 必须为 none；"
            "系统不会伪造 HMAC 或假装已发送认证信息。"
        )
    path = str(params.get("path") or "").strip()
    if not path or not _STATIC_PATH_RE.fullmatch(path):
        raise N8nContractError(
            "Webhook path 必须是非空静态安全路径，不能包含 :variable、模板、查询串或首尾斜杠。"
        )
    if not _HIGH_ENTROPY_RE.search(path):
        raise N8nContractError(
            "Webhook path 必须以至少 128 bit 的随机 token（32 位十六进制或 UUID）结尾。"
        )
    for node in enabled:
        node_type = str(node.get("type") or "")
        if node_type in _FORBIDDEN_TRIGGERS:
            raise N8nContractError(
                f"平台托管流水线禁止已启用的 {node_type.rsplit('.', 1)[-1]}；运行计划必须由数据任务池统一管理。"
            )
        if node is not webhook and node_type.lower().endswith("trigger"):
            raise N8nContractError(
                f"平台托管流水线存在额外触发器「{node.get('name')}」，只能保留唯一 Webhook 根节点。"
            )
    adjacency: dict[str, set[str]] = {name: set() for name in by_name}
    incoming: set[str] = set()
    connections = (workflow or {}).get("connections") or {}
    if not isinstance(connections, dict):
        raise N8nContractError("workflow.connections 必须是对象。")
    for source, groups in connections.items():
        source = str(source)
        if source not in by_name:
            if isinstance(groups, dict) and groups.get("main"):
                raise N8nContractError(
                    f"连接源节点「{source}」不存在或已禁用，不能参与托管执行流。"
                )
            continue
        if not isinstance(groups, dict):
            raise N8nContractError(f"节点「{source}」的 connections 结构非法。")
        lanes = groups.get("main")
        if lanes is None or lanes == []:
            continue
        if not isinstance(lanes, list):
            raise N8nContractError(f"节点「{source}」的 main 输出必须是分支数组。")
        for lane_index, lane in enumerate(lanes):
            if not isinstance(lane, list) or not lane:
                raise N8nContractError(
                    f"节点「{source}」的 main[{lane_index}] 是悬空分支；每条声明分支都必须汇入唯一输出节点。"
                )
            for edge in lane:
                if not isinstance(edge, dict) or not edge.get("node"):
                    raise N8nContractError(f"节点「{source}」的 main[{lane_index}] 包含非法连接。")
                if str(edge.get("type") or "main") != "main":
                    raise N8nContractError(f"节点「{source}」的托管执行流只支持 main 连接。")
                target = str(edge["node"])
                if target not in by_name:
                    raise N8nContractError(f"连接目标节点「{target}」不存在或已禁用。")
                adjacency[source].add(target)
                incoming.add(target)
    roots = set(by_name) - incoming
    if roots != {webhook_name}:
        extra = "、".join(sorted(roots - {webhook_name})) or "（Webhook 不是根节点）"
        raise N8nContractError(f"托管执行流只能有唯一 Webhook 根节点；检测到额外根节点：{extra}。")
    reachable: set[str] = set()
    stack = [webhook_name]
    while stack:
        current = stack.pop()
        if current in reachable:
            continue
        reachable.add(current)
        stack.extend(adjacency[current] - reachable)
    if reachable != set(by_name):
        missing = "、".join(sorted(set(by_name) - reachable))
        raise N8nContractError(f"存在无法从 Webhook 到达的已启用节点：{missing}。")
    sinks = [name for name in reachable if not adjacency[name]]
    if len(sinks) != 1 or sinks[0] == webhook_name:
        raise N8nContractError(
            f"托管执行流必须汇入 1 个且仅 1 个末端输出节点，当前为 {len(sinks)} 个："
            f"{'、'.join(sorted(sinks)) or '无'}。"
        )
    output = by_name[sinks[0]]
    if str(output.get("type") or "") == "n8n-nodes-base.httpRequest":
        options = (output.get("parameters") or {}).get("options") or {}
        response = (options.get("response") or {}).get("response") or {}
        if str(response.get("responseFormat") or "").lower() == "file":
            raise N8nContractError(
                f"末端输出节点「{output.get('name')}」配置为 File/binary 响应。"
                "请继续接平台文件网关上传节点，并以普通 JSON file_ref 作为唯一末端输出。"
            )
    return {
        "webhook_node_id": str(webhook["id"]),
        "webhook_node_name": webhook_name,
        "webhook_path": path,
        "output_node_id": str(output["id"]),
        "output_node_name": str(output["name"]),
    }


# ------------------------------------------------------------------ execution 取数


def has_run_id(execution: Mapping[str, Any], run_id: str) -> bool:
    """execution 数据里必须能找到本次 run_id，避免并发执行串线（照参考）。"""

    def contains(value: Any) -> bool:
        if isinstance(value, dict):
            for key, child in value.items():
                if key in _CORRELATION_KEYS and str(child) == run_id:
                    return True
                if contains(child):
                    return True
        elif isinstance(value, list):
            return any(contains(child) for child in value)
        return False

    return contains((execution.get("data") or {}).get("resultData") or {})


def response_execution_id(body: Any) -> str | None:
    if not isinstance(body, dict):
        return None
    for key in ("executionId", "execution_id"):
        value = body.get(key)
        if value is not None and str(value).strip():
            return str(value)
    meta = body.get("meta")
    return response_execution_id(meta) if isinstance(meta, dict) else None


def normalize_items(items: list[Any], limit: int) -> list[dict[str, Any]]:
    if len(items) > limit:
        raise N8nContractError(
            f"n8n 单次输出超过平台安全上限：上限 {limit} 行，实际 {len(items)} 行。"
            "本次运行已失败且不会截断入湖；请在 n8n 中分页/分批输出。"
        )
    rows: list[dict[str, Any]] = []
    for item in items:
        if isinstance(item, dict):
            value = item.get("json")
            rows.append(dict(value if isinstance(value, dict) else item))
        else:
            rows.append({"value": item})
    return rows


def extract_rows(
    execution: Mapping[str, Any], output_node: str, limit: int
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """只读契约指定输出节点的一次、单 main 分支 items（照参考 _extract_execution_rows）。"""
    meta: dict[str, Any] = {
        "execution_id": execution.get("id"),
        "execution_status": execution.get("status"),
        "started_at": execution.get("startedAt"),
        "stopped_at": execution.get("stoppedAt"),
    }
    result = (execution.get("data") or {}).get("resultData") or {}
    error = result.get("error") or {}
    if error:
        node = error.get("node")
        node_name = node.get("name") if isinstance(node, dict) else node
        meta["error"] = f"{error.get('message', '')}" + (
            f"（节点 {node_name}）" if node_name else ""
        )
    last_node = result.get("lastNodeExecuted")
    meta["last_node"] = last_node
    if meta["execution_status"] != "success":
        detail = meta.get("error") or f"status={meta.get('execution_status') or 'unknown'}"
        raise N8nContractError(f"n8n 执行未成功：{detail}")
    if last_node != output_node:
        raise N8nContractError(
            f"n8n 最后执行节点「{last_node or '无'}」与发布契约输出节点「{output_node}」不一致；"
            "拒绝猜测其他节点输出。"
        )
    runs = (result.get("runData") or {}).get(output_node)
    if not isinstance(runs, list) or len(runs) != 1:
        actual = len(runs) if isinstance(runs, list) else 0
        raise N8nContractError(
            f"发布契约输出节点「{output_node}」必须且只能执行 1 次，实际 {actual} 次；"
            "循环/分批多次执行必须先在 n8n 内汇总为单一输出。"
        )
    data = runs[0].get("data") if isinstance(runs[0], dict) else None
    if not isinstance(data, dict):
        raise N8nContractError(f"输出节点「{output_node}」缺少 execution data。")
    main = data.get("main")
    if not isinstance(main, list) or len(main) != 1:
        actual = len(main) if isinstance(main, list) else 0
        raise N8nContractError(
            f"输出节点「{output_node}」必须且只能产生 1 个 main 分支，实际 {actual} 个。"
        )
    items = main[0]
    if not isinstance(items, list):
        raise N8nContractError(f"输出节点「{output_node}」的 main[0] 必须是 n8n item 数组。")
    binary = [item for item in items if isinstance(item, dict) and item.get("binary")]
    if binary:
        raise N8nContractError(
            f"输出节点「{output_node}」仍携带 {len(binary)} 个 binary item。"
            "平台不会把 n8n 二进制直接写入行数据；请先上传到本次 Webhook 提供的 "
            "file_gateway，再让末节点只输出普通 JSON 与 file_ref。"
        )
    return normalize_items(items, limit), meta


def strip_control_keys(value: Any) -> Any:
    """去掉行里回显的 file_gateway 与 incremental（照参考）。"""
    if isinstance(value, dict):
        return {
            key: strip_control_keys(child)
            for key, child in value.items()
            if key not in {"file_gateway", "incremental"}
        }
    if isinstance(value, list):
        return [strip_control_keys(child) for child in value]
    return value


def contains_text(value: Any, needle: str) -> bool:
    if isinstance(value, str):
        return needle in value
    if isinstance(value, dict):
        return any(contains_text(child, needle) for child in value.values())
    if isinstance(value, list):
        return any(contains_text(child, needle) for child in value)
    return False
