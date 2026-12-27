"""模型服务的动作层：连通性探测与上游元数据探测。

探测要发 HTTP 或调模型，不属于数据层；供应商的读写是数据层 model_service/service.py 末尾的数据库操作，由 AsyncSession 执行。
保存与手动测试的形状是「读取操作 → 事务外探测 → 条件写回」：探测期间不持有事务，写回时库里的配置已不是读到的那份即报 409。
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
from uuid import UUID

import httpx
from sqlalchemy.ext.asyncio import AsyncSession

from core.config import settings
from core.errors import AgentException, safe_exception_info
from harness.app.model_timeout import model_timeout
from harness.app.ports import Effort, ModelStatusError, error_type_name
from harness.domain.context import Context
from harness.domain.messages import UserMessage
from model_service import service as model_scripts
from model_service.policy import (
    DEEPSEEK_ALIASES,
    DEEPSEEK_KEYS,
    REASONING_KEYS,
    reasoning_capabilities,
    resolve_thinking_protocol,
    validate_reasoning_config,
)
from model_service.schemas import (
    DiscoveredModel,
    ModelBatchRequest,
    ModelConnectionRequest,
    ModelProbeRequest,
    ModelProviderInput,
    ModelProviderResponse,
    ModelProviderUpdate,
    ModelTestResponse,
    ReasoningProbeRequest,
)
from model_service.service import ProviderEndpoint, provider_schemas

logger = logging.getLogger(__name__)


def validate_connection(
    payload: ModelConnectionRequest | ModelProviderInput,
    key: str,
) -> None:
    """保存或探测前的统一校验；key 为最终生效的密钥（可能沿用已保存的值）。

    地址按 httpx 的 URL 解析校验，所以放在动作层，数据层只接收校验过的输入。
    """
    specs = {spec["id"]: spec for spec in provider_schemas()}
    spec = specs.get(payload.provider)
    if spec is None or payload.provider_type not in spec["supports_types"]:
        raise AgentException.message("不支持该供应商协议或用途", status_code=400)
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


def validate_provider(payload: ModelProviderInput, key: str) -> None:
    validate_connection(payload, key)
    if not payload.display_name or not payload.model_name:
        raise AgentException.message("显示名称和模型名不能为空", status_code=400)
    if payload.extra_config.get("api_protocol") not in (None, "chat_completions"):
        raise AgentException.message(
            "当前支持 Chat Completions 或 Anthropic 原生消息协议", status_code=400
        )
    validate_reasoning_config(payload.extra_config, payload.provider_type, payload.provider)
    max_retries = payload.extra_config.get("max_retries", 2)
    timeout_seconds = payload.extra_config.get("timeout_seconds")
    max_output_tokens = payload.extra_config.get("max_output_tokens")
    if type(max_retries) is not int or not 0 <= max_retries <= 10:
        raise AgentException.message("模型重试次数须为 0 至 10 的整数", status_code=400)
    if timeout_seconds is not None and (
        type(timeout_seconds) not in {int, float} or timeout_seconds <= 0
    ):
        raise AgentException.message("模型请求超时须为正数", status_code=400)
    if max_output_tokens is not None and (
        type(max_output_tokens) is not int or not 1 <= max_output_tokens <= 1_000_000
    ):
        raise AgentException.message("模型输出上限须为 1 至 1000000 的整数", status_code=400)
    if payload.extra_config.get("thinking_protocol") not in (
        None, "openai", "deepseek", "chat_template",
    ):
        raise AgentException.message("不支持该思考参数协议", status_code=400)
    if payload.provider == "anthropic":
        # Anthropic 的思考预算按 token 计，须不少于 1024 且小于单次最大输出。
        max_tokens = 131072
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
            exc_info=safe_exception_info(exc),
            extra={"exception_type": exception_type, "upstream_status": status},
        )
        return ModelTestResponse(
            success=False,
            latency_ms=round((time.perf_counter() - started) * 1000),
            error=error,
        )


async def _probe_chat(record: ProviderEndpoint, effort: Effort = Effort.FAST) -> None:
    """对话模型：发一条极短消息，要求流式输出产出有效的终局结果。"""
    from harness.bootstrap import probe_model

    resolved = probe_model(record)
    # 连通性测试只要很短的回复，输出上限按本次调用传入，不改客户端实例。
    probe_settings = replace(
        resolved.settings, effort=effort, max_tokens=settings.llm_probe_max_tokens
    )
    context: Context[None] = Context(
        instruction=None, messages=(UserMessage(text="Reply OK"),)
    )
    result = None
    async with (
        model_timeout(30) as bind,
        aclosing(resolved.client.stream(context, bind(probe_settings))) as stream,
    ):
        async for event in stream:
            if event.kind.value == "turn_result":
                result = event.result
    if effort != Effort.FAST and result is not None and result.thinking:
        return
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
        raise TypeError("上游响应须为对象")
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
    db: AsyncSession,
    workspace_id: UUID,
    payload: ModelProviderInput | ModelProviderUpdate,
    provider_id: UUID | None = None,
) -> ModelProviderResponse:
    """新建或更新供应商；连接参数变化时先做连通性测试，测试失败不落库。

    读出与补齐、校验、核对角色引用、探测、写库的先后与报错顺序都与拆分前一致；探测在事务之外，
    写回时已有供应商的配置已被别人改过即报 409，不覆盖。
    """
    save = await model_scripts.read_save_input(db, workspace_id, payload, provider_id)
    validate_provider(save.payload, save.key)
    plan = await model_scripts.plan_provider_save(db, workspace_id, save)
    tested_at = None
    if plan.needs_test:
        result = await ping(plan.endpoint)
        if not result.success:
            raise AgentException.message(
                "模型服务连通性校验失败", {"error": result.error}, status_code=400
            )
        tested_at = datetime.now(UTC)
    return await model_scripts.apply_provider_save(db, workspace_id, plan, tested_at)


async def test_provider(
    db: AsyncSession,
    workspace_id: UUID,
    provider_id: UUID,
) -> ModelTestResponse:
    """手动测试已保存的供应商，并按测试时的连接参数条件记下本次测试时间与结果。"""
    endpoint = await model_scripts.read_provider_endpoint(db, workspace_id, provider_id)
    result = await ping(endpoint)
    await model_scripts.record_provider_test(db, workspace_id, endpoint, result.success)
    return result


async def _probe_key(
    db: AsyncSession,
    workspace_id: UUID,
    payload: ModelConnectionRequest,
) -> str:
    """只有原来的供应商与地址能复用已有密钥，复制配置同样遵守这个约束。"""
    key = payload.api_key.get_secret_value().strip()
    if payload.provider_id:
        endpoint = await model_scripts.read_provider_endpoint(db, workspace_id, payload.provider_id)
        if not key:
            if (
                endpoint.provider != payload.provider
                or endpoint.base_url.rstrip("/") != payload.base_url
            ):
                raise AgentException.message("更换服务地址或供应商时请重新填写密钥", status_code=400)
            key = endpoint.api_key
    validate_connection(payload, key)
    return key


async def batch_create_providers(
    db: AsyncSession,
    workspace_id: UUID,
    payload: ModelBatchRequest,
) -> list[ModelProviderResponse]:
    """共用连接配置，全部探测成功后再在一次请求事务内写入。"""
    key = await _probe_key(db, workspace_id, payload)
    plans: list[model_scripts.ProviderSavePlan] = []
    for item in payload.models:
        candidate = ModelProviderInput(
            provider=payload.provider,
            provider_type=payload.provider_type,
            base_url=payload.base_url,
            model_name=item.model_name,
            display_name=item.display_name,
            extra_config=item.extra_config,
        )
        validate_provider(candidate, key)
        save = model_scripts.ProviderSaveInput(None, candidate, key)
        plans.append(await model_scripts.plan_provider_save(db, workspace_id, save))

    # 只读鉴权/凭据查询已结束，不让长批次占着数据库连接等待上游。
    await db.commit()
    results: list[ModelProviderResponse] = []
    for start in range(0, len(plans), 4):
        group = plans[start:start + 4]
        checks = await asyncio.gather(*(ping(plan.endpoint) for plan in group))
        for plan, check in zip(group, checks, strict=True):
            if not check.success:
                details = {"model_name": plan.endpoint.model_name, "error": check.error}
                raise AgentException.message("模型测试失败，本批次未保存", details, status_code=400)
    tested_at = datetime.now(UTC)
    for plan in plans:
        result = await model_scripts.apply_provider_save(db, workspace_id, plan, tested_at)
        results.append(result)
    return results


async def _model_metadata(
    payload: ModelConnectionRequest,
    key: str,
) -> dict[str, dict[str, Any]]:
    """按协议读取上游模型列表，只跟随游标，不使用上游返回的跳转地址。"""
    if payload.provider == "anthropic":
        headers = {"x-api-key": key, "anthropic-version": "2023-06-01"}
        url = payload.base_url + "/v1/models"
    else:
        headers = {"Authorization": f"Bearer {key}"} if key else {}
        url = payload.base_url + "/models"

    models: dict[str, dict[str, Any]] = {}
    params: dict[str, str] = {}
    cursors: set[str] = set()
    try:
        async with asyncio.timeout(20), httpx.AsyncClient(timeout=10) as client:
            while True:
                response = await client.get(url, headers=headers, params=params)
                response.raise_for_status()
                data = response.json()
                rows = data
                if isinstance(data, dict):
                    rows = data.get("data", data.get("models"))
                if not isinstance(rows, list):
                    raise ValueError("模型列表结构错误")
                for row in rows:
                    if isinstance(row, str):
                        row = {"id": row}
                    if not isinstance(row, dict):
                        continue
                    name = row.get("id") or row.get("name")
                    if isinstance(name, str) and 0 < len(name.strip()) <= 200:
                        models.setdefault(name.strip(), row)
                if not isinstance(data, dict) or data.get("has_more") is not True:
                    return models
                cursor = data.get("last_id")
                if not isinstance(cursor, str) or not cursor or cursor in cursors:
                    raise ValueError("模型列表分页游标无效")
                cursors.add(cursor)
                param = "after_id" if payload.provider == "anthropic" else "after"
                params = {param: cursor}
    except (httpx.HTTPError, ValueError, TimeoutError) as exc:
        status = exc.response.status_code if isinstance(exc, httpx.HTTPStatusError) else None
        logger.warning(
            "模型列表探测失败，供应商=%s，异常类型=%s，状态码=%s",
            payload.provider, type(exc).__name__, status,
        )
        details = {"upstream_status": status}
        raise AgentException.message(
            "无法读取模型列表，请检查地址和密钥，或手动填写模型 ID", details, status_code=400
        ) from exc


def _reasoning_metadata(metadata: dict[str, Any], protocol: str) -> dict[str, Any]:
    values = metadata.get("supported_reasoning_efforts", metadata.get("reasoning_efforts"))
    preferred = metadata.get("default_reasoning_effort")
    keys = REASONING_KEYS
    if protocol == "deepseek":
        keys = DEEPSEEK_KEYS
        effort = metadata.get("effort")
        if isinstance(effort, dict):
            values = effort.get("supported_levels", values)
            preferred = effort.get("default_level", preferred)
        if isinstance(values, list):
            values = [DEEPSEEK_ALIASES.get(v, v) for v in values if isinstance(v, str)]
        if isinstance(preferred, str):
            preferred = DEEPSEEK_ALIASES.get(preferred, preferred)
        else:
            preferred = "high"
    levels: list[dict[str, str]] = []
    if isinstance(values, list):
        for key in keys:
            if key in values:
                levels.append({"key": key, "value": key})
    source = "unknown"
    default = None
    if levels:
        source = "model_metadata"
        default = preferred
        if default not in [level["key"] for level in levels]:
            default = levels[0]["key"]
    elif metadata.get("supports_reasoning_effort") is False:
        source = "unsupported"
    return {
        "levels": levels,
        "default": default,
        "source": source,
        "complete": source != "unknown",
        "numeric_range": None,
    }


async def detect_models(
    db: AsyncSession,
    workspace_id: UUID,
    payload: ModelConnectionRequest,
) -> list[DiscoveredModel]:
    """返回经过筛选的元数据，避免把上游响应中的私有字段透传给前端。"""
    from harness.adapters.models.context_capacity import metadata_context_length

    key = await _probe_key(db, workspace_id, payload)
    rows = await _model_metadata(payload, key)
    protocol = resolve_thinking_protocol(payload.provider, {})
    models: list[DiscoveredModel] = []
    for name, row in rows.items():
        model = DiscoveredModel(
            model_name=name,
            context_length=metadata_context_length(row),
            reasoning=_reasoning_metadata(row, protocol),
        )
        models.append(model)
    return models


async def detect_context(
    db: AsyncSession,
    workspace_id: UUID,
    payload: ModelProbeRequest,
) -> dict[str, Any]:
    """直接查询所选模型，使用与实际请求相同的元数据读取规则。"""
    from harness.adapters.models.context_capacity import ModelCapacityReader

    key = await _probe_key(db, workspace_id, payload)
    reader = ModelCapacityReader(
        "anthropic" if payload.provider == "anthropic" else "openai",
        (payload.base_url.strip(), key or "no-key"),
    )
    try:
        value = await reader.probe(payload.model_name.strip(), timeout=10.0)
    except Exception as exc:
        status = getattr(exc, "status_code", None)
        logger.warning(
            "模型容量探测失败",
            extra={
                "model_id": payload.model_name,
                "error_type": type(exc).__name__,
                "upstream_status": status,
            },
        )
        if status is not None:
            raise AgentException.message(
                "模型元数据探测失败", {"upstream_status": status}, status_code=400,
            ) from exc
        raise AgentException.message(
            "无法读取模型元数据，请检查服务地址和密钥", status_code=400,
        ) from exc
    if value is not None:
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
        "notes": ["模型服务未提供该模型的上下文容量，窗口大小未知。"],
    }


async def detect_reasoning(
    db: AsyncSession,
    workspace_id: UUID,
    payload: ReasoningProbeRequest,
) -> dict[str, Any]:
    """默认只读元数据。主动验证经过与实际生成相同的适配器，成功仅代表请求被接受。"""
    key = await _probe_key(db, workspace_id, payload)
    if payload.provider_type != "chat":
        raise AgentException.message("只有对话模型支持思考强度探测", status_code=400)
    protocol = payload.thinking_protocol or resolve_thinking_protocol(payload.provider, {})
    if not payload.active:
        rows = await _model_metadata(payload, key)
        return _reasoning_metadata(rows.get(payload.model_name.strip(), {}), protocol)

    keys = DEEPSEEK_KEYS if protocol == "deepseek" else REASONING_KEYS
    preferred = "high" if protocol == "deepseek" else "medium"
    levels = [{"key": name, "value": name} for name in keys]
    extra: dict[str, Any] = {
        "supports_reasoning_effort": True,
        "reasoning_effort_levels": levels,
        "default_reasoning_effort": preferred,
    }
    if payload.thinking_protocol:
        extra["thinking_protocol"] = payload.thinking_protocol
    endpoint = ProviderEndpoint(
        provider_id=payload.provider_id,
        workspace_id=workspace_id,
        provider=payload.provider,
        provider_type="chat",
        base_url=payload.base_url,
        api_key=key,
        model_name=payload.model_name.strip(),
        extra_config=extra,
    )
    await db.commit()
    accepted: list[dict[str, str]] = []
    statuses = dict.fromkeys(keys, "unknown")
    for level in levels:
        name = level["key"]
        try:
            await _probe_chat(endpoint, Effort(name))
        except Exception as exc:
            status = getattr(exc, "status_code", None)
            logger.warning(
                "模型思考参数验证未通过，模型=%s，档位=%s，类型=%s，状态码=%s",
                endpoint.model_name, name, error_type_name(exc), status,
            )
            if isinstance(exc, ModelStatusError) and status in (400, 422):
                statuses[name] = "rejected"
                continue
            # 鉴权失败、限流、网络异常等均不能推断能力，也不继续消耗额度。
            break
        statuses[name] = "accepted"
        accepted.append(level)
    default = None
    if accepted:
        default = preferred if statuses[preferred] == "accepted" else accepted[0]["key"]
    return {
        "levels": accepted,
        "default": default,
        "source": "active_probe",
        "statuses": statuses,
        "complete": "unknown" not in statuses.values(),
        "numeric_range": None,
    }
