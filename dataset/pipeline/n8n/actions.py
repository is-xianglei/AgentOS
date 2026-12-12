"""n8n 引擎的动作层（docs/data-integration-design.html N1～N3，照参考 steward/service.py 与 runner.py）。

REST 客户端用 httpx；工作流约束、证据与取数的纯逻辑在 dataset/pipeline/n8n_contract.py。所有 n8n 报错都转成
N8nEngineError，由调用方转成接口错误。
"""

import asyncio
import contextlib
import time
import uuid
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

import httpx

from core.config import settings
from dataset.pipeline import n8n_contract as wf
from dataset.pipeline.contract import canonical_json_hash
from dataset.pipeline.n8n_contract import N8nContractError

_POLL_SECONDS = 2.0
_ACTIVATE_SETTLE_SECONDS = 1.5
ROW_LIMIT = 50_000


class N8nEngineError(RuntimeError):
    """n8n 不可用、调用失败或工作流不满足托管约束；消息是给用户看的中文原文。"""


class N8nDriftError(N8nEngineError):
    """试跑校验之后工作流发生了变化：调用方要作废发布凭证。"""


class N8nApiError(N8nEngineError):
    def __init__(self, status_code: int, message: str):
        super().__init__(f"HTTP {status_code}: {message}")
        self.status_code = status_code


def configured() -> bool:
    return bool((settings.n8n_api_url or "").strip() and (settings.n8n_api_key or "").strip())


def api_base(url: str) -> str:
    """同参考 normalize_n8n_api_base：补协议与 /api/v1 后缀。"""
    base = url.strip().rstrip("/")
    if not base.startswith(("http://", "https://")):
        base = f"http://{base}"
    return base if base.endswith("/api/v1") else f"{base}/api/v1"


class N8nClient:
    def __init__(
        self,
        base_url: str,
        api_key: str,
        *,
        timeout: float,
        transport: httpx.AsyncBaseTransport | None = None,
    ):
        self.base = api_base(base_url)
        self.instance_root = self.base.removesuffix("/api/v1")
        self._key = api_key
        self._timeout = timeout
        self._transport = transport

    def _client(self, timeout: float | None = None) -> httpx.AsyncClient:
        return httpx.AsyncClient(
            timeout=timeout or self._timeout,
            transport=self._transport,
            headers={"X-N8N-API-KEY": self._key},
        )

    async def request(self, method: str, path: str, *, json: Any = None, params: Any = None) -> Any:
        try:
            async with self._client() as client:
                response = await client.request(
                    method, f"{self.base}{path}", json=json, params=params
                )
        except httpx.HTTPError as exc:
            raise N8nEngineError(f"无法连接 n8n（{type(exc).__name__}）") from exc
        if response.status_code >= 400:
            try:
                body = response.json()
                message = str(body.get("message") or body) if isinstance(body, dict) else str(body)
            except ValueError:
                message = response.text[:300]
            raise N8nApiError(response.status_code, message[:300])
        return response.json() if response.content else {}

    async def get_workflow(self, workflow_id: str) -> dict[str, Any]:
        return await self.request("GET", f"/workflows/{workflow_id}")

    async def create_workflow(self, payload: Mapping[str, Any]) -> dict[str, Any]:
        return await self.request("POST", "/workflows", json=wf.sanitize(payload))

    async def delete_workflow(self, workflow_id: str) -> None:
        await self.request("DELETE", f"/workflows/{workflow_id}")

    async def activate(self, workflow_id: str) -> dict[str, Any]:
        return await self.request("POST", f"/workflows/{workflow_id}/activate")

    async def deactivate(self, workflow_id: str) -> dict[str, Any]:
        return await self.request("POST", f"/workflows/{workflow_id}/deactivate")

    async def list_executions(self, workflow_id: str, limit: int = 20) -> list[dict[str, Any]]:
        data = await self.request(
            "GET", "/executions", params={"workflowId": workflow_id, "limit": limit}
        )
        return list(data.get("data") or []) if isinstance(data, dict) else []

    async def get_execution(self, execution_id: str) -> dict[str, Any]:
        return await self.request(
            "GET", f"/executions/{execution_id}", params={"includeData": "true"}
        )

    async def trigger_webhook(
        self, path: str, payload: Mapping[str, Any], timeout: float
    ) -> tuple[int, Any]:
        url = f"{self.instance_root}/webhook/{path.lstrip('/')}"
        try:
            async with self._client(timeout) as client:
                response = await client.post(url, json=dict(payload))
        except httpx.HTTPError as exc:
            raise N8nEngineError(f"Webhook 触发失败（{type(exc).__name__}）") from exc
        try:
            body: Any = response.json()
        except ValueError:
            body = response.text
        return response.status_code, body


def client() -> N8nClient:
    if not configured():
        raise N8nEngineError(
            "启动环境缺少 AGENTOS_N8N_API_URL 或 AGENTOS_N8N_API_KEY；请补齐配置后重启平台。"
        )
    return N8nClient(
        settings.n8n_api_url or "", settings.n8n_api_key or "", timeout=settings.n8n_timeout_seconds
    )


def _contract(call: Any) -> Any:
    try:
        return call()
    except N8nContractError as exc:
        raise N8nEngineError(str(exc)) from exc


def _evidence(call: Any) -> Any:
    try:
        return call()
    except N8nContractError as exc:
        raise N8nDriftError(str(exc)) from exc


async def set_active(
    n8n: N8nClient, workflow_id: str, *, enabled: bool, context: str
) -> dict[str, Any]:
    """切换远端激活状态并回读确认；失败时尽力恢复原状态（照参考 _set_remote_active）。"""
    before = await n8n.get_workflow(workflow_id)
    was_active = bool(before.get("active"))
    if was_active == enabled:
        return before
    try:
        await (n8n.activate(workflow_id) if enabled else n8n.deactivate(workflow_id))
        after = await n8n.get_workflow(workflow_id)
        if bool(after.get("active")) != enabled:
            raise N8nEngineError("n8n 返回成功但状态未改变")
        return after
    except N8nEngineError as exc:
        verb = "启用" if enabled else "停用"
        try:
            await (n8n.activate(workflow_id) if was_active else n8n.deactivate(workflow_id))
        except N8nEngineError as restore:
            raise N8nEngineError(
                f"{context}：{verb} n8n 工作流失败：{exc}且恢复原状态失败（{restore}）。请立即人工核对远端状态。"
            ) from exc
        raise N8nEngineError(f"{context}：{verb} n8n 工作流失败：{exc}") from exc


# ------------------------------------------------------------------ 新建、克隆、归档


@dataclass(frozen=True)
class CreatedWorkflow:
    workflow_id: str
    webhook_path: str
    workflow: dict[str, Any]


async def create_skeleton(n8n: N8nClient, name: str) -> CreatedWorkflow:
    path = wf.webhook_path(name)
    created = await n8n.create_workflow(wf.skeleton(name, path))
    return CreatedWorkflow(workflow_id=str(created.get("id")), webhook_path=path, workflow=created)


async def clone_workflow(n8n: N8nClient, workflow_id: str, name: str) -> CreatedWorkflow:
    try:
        source = await n8n.get_workflow(workflow_id)
    except N8nEngineError as exc:
        raise N8nEngineError(f"无法读取原 n8n 工作流（workflow {workflow_id}）：{exc}") from exc
    payload = wf.clone_payload(source, name)
    created = await n8n.create_workflow(payload)
    return CreatedWorkflow(
        workflow_id=str(created.get("id")),
        webhook_path=wf.find_webhook_path(payload) or "",
        workflow=created,
    )


async def deactivate_for_archive(workflow_id: str) -> None:
    try:
        n8n = client()
    except N8nEngineError as exc:
        raise N8nEngineError(
            "归档前必须连接 n8n 并确认工作流已停用；当前无法取得 n8n 客户端。"
        ) from exc
    try:
        await set_active(n8n, workflow_id, enabled=False, context="归档")
    except N8nEngineError as exc:
        raise N8nEngineError(f"归档前无法确认 n8n 工作流已停用：{exc}") from exc


# ------------------------------------------------------------------ 触发与取数


async def trigger_and_collect(
    n8n: N8nClient,
    workflow_id: str,
    path: str,
    payload: Mapping[str, Any],
    *,
    output_node: str,
    wait_seconds: int,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """POST webhook → 按 run_id 精确关联 execution → 只取输出节点 items（照参考 trigger_and_collect）。"""
    request = dict(payload)
    run_id = str(request.get("run_id") or uuid.uuid4())
    request["run_id"] = run_id
    before = {str(item.get("id")) for item in await n8n.list_executions(workflow_id)}
    status, body = await n8n.trigger_webhook(path, request, float(wait_seconds))
    if status == 404:
        raise N8nEngineError(
            f"Webhook 触发返回 404：工作流可能未激活，或 webhook path「{path}」不正确。"
        )
    if status >= 400:
        raise N8nEngineError(f"Webhook 触发失败 (HTTP {status}): {str(body)[:300]}")
    deadline = time.monotonic() + wait_seconds
    execution: dict[str, Any] | None = None
    exact = wf.response_execution_id(body)
    while time.monotonic() < deadline:
        candidates = (
            [exact]
            if exact
            else [
                str(item.get("id"))
                for item in await n8n.list_executions(workflow_id)
                if str(item.get("id")) not in before
            ]
        )
        for candidate in candidates:
            detail = await n8n.get_execution(candidate)
            if detail.get("status") not in ("success", "error", "crashed", "canceled"):
                continue
            if wf.has_run_id(detail, run_id):
                execution = detail
                break
        if execution is not None:
            break
        await asyncio.sleep(_POLL_SECONDS)
    if execution is None:
        raise N8nEngineError(
            f"无法在 {wait_seconds} 秒内把 Webhook 请求与 n8n execution 精确关联（run_id={run_id}）。"
            "为避免并发任务串线，本次运行已失败且不会采用最新执行或Webhook 响应体。"
            "请确认 n8n 保存成功/失败 execution 数据，且 Webhook 输入中的 run_id 未被清除。"
        )
    rows, meta = _contract(lambda: wf.extract_rows(execution, output_node, ROW_LIMIT))
    meta["run_id"] = run_id
    return rows, meta


@dataclass(frozen=True)
class PreviewResult:
    rows: list[dict[str, Any]]
    meta: dict[str, Any]
    evidence: dict[str, Any]


async def preview(
    definition: Mapping[str, Any],
    *,
    published: bool,
    payload: Mapping[str, Any],
) -> PreviewResult:
    """试运行：未发布时临时激活、取数后停用并复核快照未变；已发布时核对发布版本，必要时临时激活后恢复。"""
    n8n = client()
    workflow_id = str((definition.get("n8n") or {}).get("workflow_id") or "")
    workflow = await n8n.get_workflow(workflow_id)
    contract = _contract(lambda: wf.validate_managed(workflow))
    if published:
        _contract(lambda: wf.require_published_revision(definition, workflow, require_active=False))
        contract = dict((definition.get("n8n") or {}).get("managed_contract") or contract)
    activated = False
    try:
        if not workflow.get("active"):
            await set_active(n8n, workflow_id, enabled=True, context="执行预览")
            activated = True
            await asyncio.sleep(_ACTIVATE_SETTLE_SECONDS)
        rows, meta = await trigger_and_collect(
            n8n,
            workflow_id,
            contract["webhook_path"],
            payload,
            output_node=contract["output_node_name"],
            wait_seconds=settings.n8n_wait_seconds,
        )
    finally:
        if activated:
            with contextlib.suppress(N8nEngineError):
                await set_active(n8n, workflow_id, enabled=False, context="执行预览后恢复")
    after = await n8n.get_workflow(workflow_id)
    evidence = _contract(lambda: wf.evidence(after, context="执行预览后"))
    if canonical_json_hash(wf.sanitize(workflow)) != evidence["snapshot_hash"]:
        raise N8nEngineError("n8n 工作流在执行预览期间发生编排变化，请重新执行预览。")
    return PreviewResult(rows=rows, meta=meta, evidence=evidence)


async def run_published(
    definition: Mapping[str, Any], payload: Mapping[str, Any]
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """任务池正式运行：核对远端仍是发布时的版本且已激活，按发布契约的 webhook 与输出节点取数。"""
    n8n = client()
    workflow_id = str((definition.get("n8n") or {}).get("workflow_id") or "")
    workflow = await n8n.get_workflow(workflow_id)
    _contract(lambda: wf.require_published_revision(definition, workflow, require_active=True))
    contract = dict((definition.get("n8n") or {}).get("managed_contract") or {})
    if not contract.get("webhook_path") or not contract.get("output_node_name"):
        contract = _contract(lambda: wf.validate_managed(workflow))
    rows, meta = await trigger_and_collect(
        n8n,
        workflow_id,
        contract["webhook_path"],
        payload,
        output_node=contract["output_node_name"],
        wait_seconds=settings.n8n_wait_seconds,
    )
    return rows, meta


# ------------------------------------------------------------------ 发布与启停


async def activate_for_publish(
    definition: Mapping[str, Any], expected: Mapping[str, Any], *, keep_active: bool
) -> dict[str, Any]:
    """发布：复核试跑证据 → 激活并固化 revision → 不启用时随即停用；任一步失败都补偿停用（照参考）。"""
    n8n = client()
    workflow_id = str((definition.get("n8n") or {}).get("workflow_id") or "")
    workflow = await n8n.get_workflow(workflow_id)
    _evidence(lambda: wf.require_evidence(expected, workflow, context="发布前"))
    contract = _contract(lambda: wf.validate_managed(workflow))
    if workflow.get("active"):
        raise N8nEngineError(
            "该草稿工作流已在 n8n 侧激活，平台无法确认其生命周期来源。请先在 n8n 停用，再由平台执行发布。"
        )
    try:
        published = await set_active(n8n, workflow_id, enabled=True, context="发布")
        if _contract(lambda: wf.validate_managed(published)) != contract:
            raise N8nEngineError("n8n 工作流在激活期间发生拓扑变化，无法形成稳定发布契约。")
        _evidence(lambda: wf.require_evidence(expected, published, context="发布激活后"))
        revision = _contract(lambda: wf.require_revision(published, context="发布后"))
        if revision.get("activeVersionId") and revision["versionId"] != revision["activeVersionId"]:
            raise N8nEngineError(
                "n8n 当前编辑版本与实际激活版本不一致"
                f"（versionId={revision['versionId']}，activeVersionId={revision['activeVersionId']}），"
                "无法形成可靠发布快照。"
            )
        if not keep_active:
            await set_active(n8n, workflow_id, enabled=False, context="发布但不启用")
        return {"managed_contract": contract, "revision": revision}
    except N8nEngineError as exc:
        try:
            await set_active(n8n, workflow_id, enabled=False, context="发布失败补偿")
        except N8nEngineError as compensation:
            raise N8nEngineError(
                f"发布失败（{exc}），且补偿停用 n8n 工作流也失败（{compensation}）。"
                "远端可能仍处于激活状态，请立即人工核对。"
            ) from exc
        raise


async def set_published_enabled(definition: Mapping[str, Any], enabled: bool) -> bool:
    """启停已发布流水线的远端工作流；启用前核对发布版本。返回切换前的激活状态，供失败时恢复。"""
    n8n = client()
    workflow_id = str((definition.get("n8n") or {}).get("workflow_id") or "")
    workflow = await n8n.get_workflow(workflow_id)
    if enabled:
        _contract(lambda: wf.require_published_revision(definition, workflow, require_active=False))
    await set_active(n8n, workflow_id, enabled=enabled, context="启用" if enabled else "停用")
    return bool(workflow.get("active"))


async def restore_active(definition: Mapping[str, Any], active: bool) -> None:
    workflow_id = str((definition.get("n8n") or {}).get("workflow_id") or "")
    await set_active(client(), workflow_id, enabled=active, context="恢复原状态")
