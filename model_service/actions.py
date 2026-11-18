"""模型服务的动作层：连通性探测与上游元数据探测（docs/short-transaction-design.md §3.1、§12）。

探测要发 HTTP 或调模型，不属于数据层；供应商的读写是数据层 model_service/service.py 末尾的事务脚本，经工作单元网关执行。
保存与手动测试的形状是「读脚本 → 事务外探测 → 条件写回」：探测期间不持有事务，写回时库里的配置已不是读到的那份即报 409。
"""

import asyncio
import io
import logging
import math
import time
import wave
from contextlib import aclosing
from dataclasses import replace
from datetime import UTC, datetime
from typing import Any

import httpx

from core.config import settings
from core.errors import AgentException
from harness.app.ports import Effort, ResolvedModel, error_type_name
from harness.app.uow_port import DetachedUnitOfWork
from harness.domain.context import Context
from harness.domain.messages import UserMessage
from model_service.models import ModelProviderRecord
from model_service.policy import REASONING_KEYS, reasoning_capabilities, validate_reasoning_config
from model_service.schemas import (
    ModelProbeRequest,
    ModelProviderInput,
    ModelProviderResponse,
    ModelProviderUpdate,
    ModelTestResponse,
)
from model_service import service as model_scripts
from model_service.service import ProviderEndpoint, provider_schemas

logger = logging.getLogger(__name__)
# 对话模型连通性测试的输出上限：只需要一句极短回复。
_PROBE_MAX_TOKENS = 32


def validate_provider(payload: ModelProviderInput, key: str) -> None:
    """保存或探测前的统一校验；key 为最终生效的密钥（可能沿用已保存的值）。

    地址按 httpx 的 URL 解析校验，所以放在动作层，数据层只接收校验过的输入。
    """
    specs = {spec["id"]: spec for spec in provider_schemas()}
    spec = specs.get(payload.provider)
    if spec is None or payload.provider_type not in spec["supports_types"]:
        raise AgentException.message("不支持该供应商协议或用途", status_code=400)
    if not payload.display_name or not payload.model_name:
        raise AgentException.message("显示名称和模型名不能为空", status_code=400)
    if not payload.base_url:
        raise AgentException.message("模型服务地址不能为空", status_code=400)

    # 地址里不允许带凭据或查询参数，避免密钥混进地址后被保存、展示或写入日志。
    url_error = "模型服务地址须为无凭据、查询参数的 HTTP 或 HTTPS 地址"
    try:
        url = httpx.URL(payload.base_url)
        url_is_valid = (
            url.scheme in {"http", "https"}
            and bool(url.host)
            and not url.userinfo
            and not url.query
            and not url.fragment
        )
    except (httpx.InvalidURL, ValueError) as exc:
        raise AgentException.message(url_error, status_code=400) from exc
    if not url_is_valid:
        raise AgentException.message(url_error, status_code=400)

    if spec["api_key_required"] and not key:
        raise AgentException.message("请填写模型服务密钥", status_code=400)
    if key.startswith("****"):
        raise AgentException.message("密钥掩码不能用作模型服务密钥", status_code=400)
    if payload.extra_config.get("api_protocol") not in {None, "chat_completions"}:
        raise AgentException.message(
            "当前支持 Chat Completions 或 Anthropic 原生消息协议", status_code=400
        )
    validate_reasoning_config(payload.extra_config, payload.provider_type)
    if payload.extra_config.get("thinking_protocol") not in {
        None, "openai", "deepseek", "chat_template",
    }:
        raise AgentException.message("不支持该思考参数协议", status_code=400)
    if payload.provider == "anthropic":
        # Anthropic 的思考预算按 token 计，须不少于 1024 且小于单次最大输出。
        max_tokens = settings.llm_default_max_tokens
        if "thinking_budget_tokens" in payload.extra_config:
            budget = payload.extra_config["thinking_budget_tokens"]
            if type(budget) is not int or not 1024 <= budget < max_tokens:
                raise AgentException.message(
                    "Anthropic 思考预算须为至少1024且小于最大输出限制的整数",
                    status_code=400,
                )
        # 档位映射成整数时同样是思考预算，适用相同范围；字符串档位名不受此限。
        levels = reasoning_capabilities(payload.extra_config)["reasoning_effort_levels"]
        values = [row["value"] for row in levels]
        for value in values:
            if type(value) is int and not 1024 <= value < max_tokens:
                raise AgentException.message(
                    "Anthropic 思考预算须至少为1024且小于最大输出限制",
                    status_code=400,
                )
    context = payload.extra_config.get("context_length")
    if context is not None and (type(context) is not int or context <= 0):
        raise AgentException.message("上下文窗口必须为正整数", status_code=400)


def build_model(endpoint: ProviderEndpoint, effort: Effort | None) -> ResolvedModel:
    """按端点配置构造模型客户端及其默认调用参数，effort 为请求的思考强度。

    构造细节在模型适配层，它收供应商记录：这里按端点值现建一个不入会话的临时记录交给它。
    局部导入：模型服务域的模块加载不依赖适配层（阶段 7 由组装根收拢）。
    """
    from harness.adapters.models.builder import build_resolved_model

    record = ModelProviderRecord(
        provider_id=endpoint.provider_id,
        workspace_id=endpoint.workspace_id,
        provider=endpoint.provider,
        provider_type=endpoint.provider_type,
        base_url=endpoint.base_url,
        api_key=endpoint.api_key,
        model_name=endpoint.model_name,
        extra_config=dict(endpoint.extra_config),
    )
    return build_resolved_model(record, effort)


async def ping(record: ProviderEndpoint) -> ModelTestResponse:
    """用最小请求测试连通性；任何失败都转换为不含敏感信息的结果，不向上抛出。"""
    started = time.perf_counter()
    try:
        if record.provider_type == "chat":
            await _probe_chat(record)
        else:
            await _probe_http(record)
        return ModelTestResponse(
            success=True, latency_ms=round((time.perf_counter() - started) * 1000)
        )
    except Exception as exc:
        # 上游异常可能包含密钥或连接串，只向客户端暴露分类后的安全信息。
        status = getattr(exc, "status_code", None)
        # 中立 LLM 异常取原始 SDK 类名,保持对外文案与日志字段口径不变。
        exception_type = error_type_name(exc)
        error = f"上游 HTTP {status}" if status else f"无法连接模型服务（{exception_type}）"
        logger.warning(
            "模型服务测试失败",
            extra={"exception_type": exception_type, "upstream_status": status},
        )
        return ModelTestResponse(
            success=False,
            latency_ms=round((time.perf_counter() - started) * 1000),
            error=error,
        )


async def _probe_chat(record: ProviderEndpoint) -> None:
    """对话模型：发一条极短消息，要求流式输出产出有效的终局结果。"""
    resolved = build_model(record, Effort.FAST)
    # 连通性测试只要很短的回复，输出上限按本次调用传入，不改客户端实例。
    probe_settings = replace(resolved.settings, max_tokens=_PROBE_MAX_TOKENS)
    context: Context[None] = Context(
        instruction=None, messages=(UserMessage(text="Reply OK"),)
    )
    result = None
    async with (
        asyncio.timeout(30),
        aclosing(resolved.client.stream(context, probe_settings)) as stream,
    ):
        async for event in stream:
            if event.kind.value == "turn_result":
                result = event.result
    if result is None or not (result.text or result.tool_calls):
        raise ValueError("模型流未产出有效终局结果")


async def _probe_http(record: ProviderEndpoint) -> None:
    """向量、重排和音频转写模型：直接调用对应接口，并校验返回结构。"""
    headers: dict[str, str] = {}
    if record.api_key:
        headers = {"Authorization": f"Bearer {record.api_key}"}
    async with httpx.AsyncClient(timeout=20) as client:
        if record.provider_type == "audio":
            # 生成 1 秒 16kHz 单声道静音 WAV，只用来确认转写接口可用。
            sample = io.BytesIO()
            with wave.open(sample, "wb") as audio:
                audio.setnchannels(1)
                audio.setsampwidth(2)
                audio.setframerate(16000)
                audio.writeframes(bytes(32000))
            response = await client.post(
                f"{record.base_url}/audio/transcriptions",
                headers=headers,
                data={"model": record.model_name},
                files={"file": ("probe.wav", sample.getvalue(), "audio/wav")},
            )
        elif record.provider_type == "embedding":
            body = {"model": record.model_name, "input": ["test"]}
            response = await client.post(
                f"{record.base_url}/embeddings", headers=headers, json=body
            )
        else:
            body = {"model": record.model_name, "query": "test", "documents": ["test"]}
            response = await client.post(
                f"{record.base_url}/rerank", headers=headers, json=body
            )
        response.raise_for_status()
        data = response.json()

    if not isinstance(data, dict):
        raise ValueError("上游响应须为对象")
    if record.provider_type == "embedding":
        rows = data.get("data")
        vector = None
        if isinstance(rows, list) and rows and isinstance(rows[0], dict):
            vector = rows[0].get("embedding")
        if not isinstance(vector, list) or not vector:
            raise ValueError("上游未返回有效向量")
        for value in vector:
            if type(value) not in {int, float} or not math.isfinite(value):
                raise ValueError("上游未返回有效向量")
    elif record.provider_type == "reranker":
        rows = data.get("results")
        if not isinstance(rows, list) or not rows:
            raise ValueError("上游未返回有效重排结果")
        # 只发送了一篇文档，每条结果都必须指向下标 0，且分数是有限数值。
        for row in rows:
            if (
                not isinstance(row, dict)
                or type(row.get("index")) is not int
                or row["index"] != 0
                or type(row.get("relevance_score")) not in {int, float}
                or not math.isfinite(row["relevance_score"])
            ):
                raise ValueError("上游未返回有效重排结果")
    elif not isinstance(data.get("text"), str):
        raise ValueError("上游未返回转写结果")


async def save_provider(
    uow: DetachedUnitOfWork,
    workspace_id: int,
    payload: ModelProviderInput | ModelProviderUpdate,
    provider_id: str | None = None,
) -> ModelProviderResponse:
    """新建或更新供应商；连接参数变化时先做连通性测试，测试失败不落库。

    读出与补齐、校验、核对角色引用、探测、写库的先后与报错顺序都与拆分前一致；探测在事务之外，
    写回时已有供应商的配置已被别人改过即报 409，不覆盖。
    """
    save = await uow.read(model_scripts.read_save_input, workspace_id, payload, provider_id)
    validate_provider(save.payload, save.key)
    plan = await uow.read(model_scripts.plan_provider_save, workspace_id, save)
    tested_at = None
    if plan.needs_test:
        result = await ping(plan.endpoint)
        if not result.success:
            raise AgentException.message(
                "模型服务连通性校验失败", {"error": result.error}, status_code=400
            )
        tested_at = datetime.now(UTC)
    return await uow.write(model_scripts.apply_provider_save, workspace_id, plan, tested_at)


async def test_provider(
    uow: DetachedUnitOfWork,
    workspace_id: int,
    provider_id: str,
) -> ModelTestResponse:
    """手动测试已保存的供应商，并按测试时的连接参数条件记下本次测试时间与结果。"""
    endpoint = await uow.read(model_scripts.read_provider_endpoint, workspace_id, provider_id)
    result = await ping(endpoint)
    await uow.write(model_scripts.record_provider_test, workspace_id, endpoint, result.success)
    return result


async def probe_metadata(
    uow: DetachedUnitOfWork,
    workspace_id: int,
    payload: ModelProbeRequest,
) -> dict[str, Any]:
    """读取上游 /models 中目标模型的元数据，找不到时返回空字典。"""
    key = payload.api_key.get_secret_value().strip()
    # 编辑已有供应商且未重新填写密钥时，沿用已保存的密钥。
    if payload.provider_id:
        endpoint = await uow.read(
            model_scripts.read_provider_endpoint, workspace_id, payload.provider_id
        )
        key = key or endpoint.api_key
    # 先校验地址再带密钥发请求，避免把已保存的密钥发往不合规的地址。
    candidate = ModelProviderInput(
        display_name="能力探测",
        provider=payload.provider,
        provider_type=payload.provider_type,
        base_url=payload.base_url,
        model_name=payload.model_name,
    )
    validate_provider(candidate, key)

    base_url = payload.base_url.rstrip("/")
    if payload.provider == "anthropic":
        headers = {"x-api-key": key, "anthropic-version": "2023-06-01"}
        endpoint = base_url + "/v1/models"
    else:
        headers = {}
        if key:
            headers = {"Authorization": f"Bearer {key}"}
        endpoint = base_url + "/models"

    try:
        async with httpx.AsyncClient(timeout=10) as client:
            response = await client.get(endpoint, headers=headers)
            response.raise_for_status()
            data = response.json()
        if not isinstance(data, (dict, list)):
            raise ValueError("模型元数据须为对象或列表")
        # 兼容 {"data": [...]}、{"models": [...]} 和直接返回列表三种格式。
        if isinstance(data, dict):
            rows = data.get("data", data.get("models", []))
        else:
            rows = data
        if not isinstance(rows, list):
            raise ValueError("模型元数据列表格式错误")
        for row in rows:
            if not isinstance(row, dict):
                continue
            if (row.get("id") or row.get("name")) == payload.model_name:
                return row
        return {}
    except httpx.HTTPStatusError as exc:
        raise AgentException.message(
            "模型元数据探测失败",
            {"upstream_status": exc.response.status_code},
            status_code=400,
        ) from exc
    except (httpx.HTTPError, ValueError, TypeError) as exc:
        raise AgentException.message(
            "无法读取模型元数据，请检查服务地址和密钥", status_code=400
        ) from exc


async def detect_context(
    uow: DetachedUnitOfWork,
    workspace_id: int,
    payload: ModelProbeRequest,
) -> dict[str, Any]:
    """从模型元数据中识别上下文窗口；各家字段名不同，按顺序取第一个有效值。"""
    metadata = await probe_metadata(uow, workspace_id, payload)
    for key in ("context_length", "max_model_len", "context_window", "max_context_length"):
        value = metadata.get(key)
        if type(value) is int and value > 0:
            return {
                "context_length": value,
                "source": "models_endpoint",
                "source_label": "模型元数据",
                "confidence": "high",
                "notes": [],
            }
    return {
        "context_length": 0,
        "source": "none",
        "source_label": "未知",
        "confidence": "none",
        "notes": ["上游未声明该模型的上下文窗口，请查阅供应商文档后手动填写。"],
    }


async def detect_reasoning(
    uow: DetachedUnitOfWork,
    workspace_id: int,
    payload: ModelProbeRequest,
) -> dict[str, Any]:
    """从模型元数据中识别支持的思考档位，只保留系统认识的档位名。"""
    metadata = await probe_metadata(uow, workspace_id, payload)
    values = metadata.get("supported_reasoning_efforts", metadata.get("reasoning_efforts"))

    levels: list[dict[str, str]] = []
    if isinstance(values, list):
        for key in REASONING_KEYS:
            if key in values:
                levels.append({"key": key, "value": key})
    if not levels:
        return {
            "levels": [],
            "default": None,
            "source": "unknown",
            "complete": False,
            "numeric_range": None,
        }

    default = metadata.get("default_reasoning_effort")
    if default not in {row["key"] for row in levels}:
        default = levels[0]["key"]
    return {
        "levels": levels,
        "default": default,
        "source": "model_metadata",
        "complete": True,
        "numeric_range": None,
    }
