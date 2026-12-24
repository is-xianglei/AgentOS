"""数据流水线的动作层（docs/data-integration-design.html「D3 数据流水线」）。

Python 脚本在会话沙箱驱动里执行（P1）：每次起一台带 agentos-pipeline 标签的沙箱，写入脚本与执行器，
命令结束读回 result.json，最后销毁。试运行结果暂存 MinIO（P2），发布前逐项复核凭证（P3）。
n8n 在本期只做配置与探活（D3b 接入引擎）。
"""

import asyncio
import contextlib
import dataclasses
import json
import logging
import os
import time
import uuid
from dataclasses import dataclass
from typing import Any, Literal
from uuid import UUID

import httpx
from sqlalchemy.ext.asyncio import AsyncSession

from core import object_storage
from core.config import settings
from core.errors import AgentException, DatabaseTimeoutError
from core.object_storage import ObjectStorageUnavailable
from core.storage_names import DRY_RUN
from dataset.assets import actions as asset_actions
from dataset.assets.service import UploadScope
from dataset.pipeline import contract
from dataset.pipeline import n8n_contract as wf
from dataset.pipeline import service as pipeline_scripts
from dataset.pipeline.n8n import actions as n8n_actions
from dataset.pipeline.schemas import (
    ArchiveResult,
    DryRunOutput,
    DryRunResult,
    DryRunRows,
    N8nStatus,
    PipelineCreate,
    PipelineItem,
    PublishResult,
    PythonStatus,
    ScriptCancelResult,
    ScriptExecution,
    ScriptSaveResult,
    StewardStatus,
    ValidationIssue,
    ValidationResult,
)
from dataset.pipeline.service import (
    PipelineContext,
    attestation_complete,
    n8n_workflow_id,
    publish_precheck,
    require_runnable,
)
from dataset.service import dataset_error, utc_now
from datasource import service as datasource_service
from datasource.actions import read_rows
from datasource.models import DataSourceRecord

logger = logging.getLogger(__name__)

ROW_LIMIT = 50_000
SAMPLE_ROWS = 50
STDOUT_TAIL = 200_000
STAGE_LIMIT = 100_000
_N8N_PROBE_TTL = 10.0
_PUBLISH_STALE = (
    "最近一次试运行校验凭证与暂存输出不一致，平台已拒绝发布。请重新执行预览并校验字段定义。"
)

# 沙箱里的执行器：照参考约定把脚本结果放进全局变量 result；编译文件名用 <string>，前端据此定位行号。
RUNNER = r"""
import contextlib
import io
import json
import os
import traceback


def result_format_error(result):
    # JSON 的 default=str 会抹去二进制值的类型，必须在沙箱内、序列化之前检查。
    rows = result if isinstance(result, list) else [result]
    for index, row in enumerate(rows, start=1):
        cells = row.items() if isinstance(row, dict) else (("value", row),)
        for key, value in cells:
            if isinstance(value, (bytes, bytearray)) and str(key) != "content":
                return (
                    f"第 {index} 行的列「{key}」是二进制值（{len(value)} bytes），"
                    "无法作为行数据入湖。请先在脚本中转码。"
                )
    return None


def main():
    with open("script.py", encoding="utf-8") as handle:
        source = handle.read()
    namespace = {"__name__": "__main__"}
    if os.path.exists("params.json"):
        with open("params.json", encoding="utf-8") as handle:
            namespace["OB_RUN_PARAMS"] = json.load(handle)
    buffer = io.StringIO()
    payload = {"ok": True}
    try:
        with contextlib.redirect_stdout(buffer), contextlib.redirect_stderr(buffer):
            exec(compile(source, "<string>", "exec"), namespace)
        if "result" not in namespace:
            raise NameError(
                "脚本未定义输出变量 result：请将最终结果赋值为 result（list[dict]，每行一个 {列名: 值} 对象）"
            )
        result = namespace["result"]
        if hasattr(result, "to_dict"):
            result = result.to_dict(orient="records")
        payload["result"] = result
        payload["format_error"] = result_format_error(result)
    except BaseException as exc:
        frames = exc.__traceback__.tb_next if exc.__traceback__ is not None else None
        payload = {
            "ok": False,
            "ename": type(exc).__name__,
            "evalue": str(exc),
            "traceback": "".join(traceback.format_exception(type(exc), exc, frames)),
        }
    payload["stdout"] = buffer.getvalue()[-200000:]
    with open("result.json", "w", encoding="utf-8") as handle:
        json.dump(payload, handle, ensure_ascii=False, default=str)


main()
"""


class PipelineEngineError(RuntimeError):
    """执行环境故障（沙箱不可用、超时、取消），不是脚本本身的错误。"""


@dataclass(frozen=True)
class ScriptRun:
    rows: list[dict[str, Any]]
    stdout: str
    error: str | None
    traceback: str
    duration_ms: int
    format_error: str | None = None
    row_count: int | None = None


@dataclass
class _InFlight:
    cancel: asyncio.Event


# 进程内的在途执行：取消按「流水线 + 用户」查找（同参考 _IN_FLIGHT）；多进程部署时只能取消本进程的执行。
_IN_FLIGHT: dict[str, _InFlight] = {}


async def run_python(
    script: str,
    *,
    timeout: int,
    params: dict[str, Any] | None = None,
    cancel: asyncio.Event | None = None,
) -> ScriptRun:
    """在一台临时沙箱里执行脚本；执行环境故障抛 PipelineEngineError，脚本报错放进结果。"""
    from harness.bootstrap import sandbox_config, sandbox_driver
    from harness.domain.sandbox import (
        CommandSpec,
        CommandState,
        FileWrite,
        OutputCursor,
        SandboxError,
        SandboxUser,
    )

    try:
        driver = sandbox_driver()
        spec = dataclasses.replace(sandbox_config().spec, labels=(("agentos-pipeline", "1"),))
    except AgentException as exc:
        raise PipelineEngineError(f"Python 执行环境不可用：{exc.message}") from exc
    started = time.monotonic()
    try:
        ref = await driver.create(spec)
    except SandboxError as exc:
        raise PipelineEngineError(f"无法创建 Python 执行沙箱：{type(exc).__name__}") from exc
    try:
        workdir = f"{driver.layout(ref).workspace}/pipeline-run"
        files = [
            FileWrite(f"{workdir}/script.py", script.encode("utf-8")),
            FileWrite(f"{workdir}/runner.py", RUNNER.encode("utf-8")),
        ]
        if params is not None:
            files.append(FileWrite(f"{workdir}/params.json", json.dumps(params).encode("utf-8")))
        await driver.write_files(ref, files, run_as=SandboxUser.AGENT)
        command_id = uuid.uuid7()
        await driver.start_command(
            ref,
            CommandSpec(
                command_id=command_id,
                script="python3 runner.py",
                cwd=workdir,
                run_as=SandboxUser.AGENT,
                timeout_seconds=timeout + 5,
            ),
        )
        deadline = time.monotonic() + timeout
        while True:
            progress = await driver.poll_command(
                ref, command_id, OutputCursor(), max_bytes=4096, tail=True
            )
            if progress.state.terminal:
                break
            if cancel is not None and cancel.is_set():
                await driver.stop_command(ref, command_id, reason="requested")
                raise PipelineEngineError("本次执行已被用户取消。")
            if time.monotonic() > deadline:
                await driver.stop_command(ref, command_id, reason="timeout")
                raise PipelineEngineError(f"脚本执行超过平台时限（{timeout} 秒），本次执行已终止。")
            await asyncio.sleep(0.25)
        if progress.state == CommandState.TIMED_OUT:
            raise PipelineEngineError(f"脚本执行超过平台时限（{timeout} 秒），本次执行已终止。")
        try:
            raw = await driver.read_file(
                ref,
                f"{workdir}/result.json",
                run_as=SandboxUser.AGENT,
                max_bytes=settings.sandbox_file_max_bytes,
            )
        except SandboxError as exc:
            detail = (progress.stderr or progress.stdout or "").strip()[-500:]
            raise PipelineEngineError(
                f"脚本执行未产生结果（退出码 {progress.exit_code}）：{detail or type(exc).__name__}"
            ) from exc
    except SandboxError as exc:
        raise PipelineEngineError(f"Python 执行沙箱出错：{type(exc).__name__}") from exc
    finally:
        try:
            await driver.destroy(ref)
        except Exception:
            logger.warning("销毁流水线执行沙箱失败，沙箱 ID=%s", ref.external_id, exc_info=True)
    duration = int((time.monotonic() - started) * 1000)
    payload = json.loads(raw)
    stdout = str(payload.get("stdout") or "")[-STDOUT_TAIL:]
    if not payload.get("ok"):
        return ScriptRun(
            rows=[],
            stdout=stdout,
            error=f"脚本执行失败（{payload.get('ename')}）：{payload.get('evalue')}",
            traceback=str(payload.get("traceback") or ""),
            duration_ms=duration,
        )
    result = payload.get("result")
    format_error = str(payload["format_error"]) if payload.get("format_error") else None
    row_count = None
    try:
        rows = contract.normalize_rows(result, ROW_LIMIT)
    except contract.PipelineContractError as exc:
        if not isinstance(result, list):
            raise
        format_error = str(exc)
        row_count = len(result)
        rows = contract.normalize_rows(result[:SAMPLE_ROWS], SAMPLE_ROWS)
    return ScriptRun(
        rows=rows,
        stdout=stdout,
        error=None,
        traceback="",
        duration_ms=duration,
        format_error=format_error,
        row_count=row_count,
    )


def execution_view(run: ScriptRun) -> ScriptExecution:
    ok = run.error is None
    row_count = run.row_count if run.row_count is not None else len(run.rows)
    return ScriptExecution(
        ok=ok,
        format_valid=ok and run.format_error is None,
        format_error=run.format_error,
        row_count=row_count if ok else 0,
        columns=contract.output_columns(run.rows, SAMPLE_ROWS),
        sample=run.rows[:SAMPLE_ROWS],
        stdout=run.stdout,
        error=run.error,
        traceback=run.traceback,
        duration_ms=run.duration_ms,
        timeout_seconds=settings.python_script_timeout_seconds,
    )


# ------------------------------------------------------------------ 脚本页


async def _python_context(
    db: AsyncSession, workspace_id: UUID, user_id: UUID, pipeline_id: UUID
) -> PipelineContext:
    context = await pipeline_scripts.read_pipeline_context(db, workspace_id, user_id, pipeline_id)
    if context.engine != "python":
        raise dataset_error("validation_failed", "该流水线不是 Python 脚本流水线。")
    return context


async def _run_script(script: str, cancel: asyncio.Event | None = None) -> ScriptRun:
    try:
        return await run_python(
            script, timeout=settings.python_script_timeout_seconds, cancel=cancel
        )
    except PipelineEngineError as exc:
        raise dataset_error("pipeline_engine_unavailable", str(exc)) from exc


async def execute_script(
    db: AsyncSession, workspace_id: UUID, user_id: UUID, pipeline_id: UUID, script: str
) -> ScriptExecution:
    await _python_context(db, workspace_id, user_id, pipeline_id)
    if not script.strip():
        raise dataset_error("validation_failed", "脚本内容为空，无法执行。")
    key = f"{pipeline_id}:{user_id}"
    if key in _IN_FLIGHT:
        raise dataset_error("conflict", "该流水线有正在执行的脚本，请等待完成或先取消上一次执行。")
    flight = _InFlight(cancel=asyncio.Event())
    _IN_FLIGHT[key] = flight
    try:
        return execution_view(await _run_script(script, flight.cancel))
    finally:
        _IN_FLIGHT.pop(key, None)


def cancel_script(user_id: UUID, pipeline_id: UUID) -> ScriptCancelResult:
    flight = _IN_FLIGHT.get(f"{pipeline_id}:{user_id}")
    if flight is None:
        return ScriptCancelResult(cancelled=False)
    flight.cancel.set()
    return ScriptCancelResult(cancelled=True)


async def save_script(
    db: AsyncSession, workspace_id: UUID, user_id: UUID, pipeline_id: UUID, script: str
) -> ScriptSaveResult:
    """照参考：服务端重新执行并复验，通过才保存。"""
    context = await _python_context(db, workspace_id, user_id, pipeline_id)
    if context.status == "published":
        raise dataset_error(
            "conflict", "流水线已发布，脚本已封版不可修改。如需变更，请新建流水线。"
        )
    if not script.strip():
        raise dataset_error("validation_failed", "脚本内容为空，无法保存。")
    run = await _run_script(script)
    if run.error is not None:
        raise dataset_error("validation_failed", f"保存前校验执行失败，脚本未保存：{run.error}")
    if run.format_error is not None:
        raise dataset_error(
            "validation_failed", f"保存前格式校验未通过，脚本未保存：{run.format_error}"
        )
    execution = execution_view(run)
    pipeline = await pipeline_scripts.save_pipeline_script(
        db,
        workspace_id,
        user_id,
        pipeline_id,
        script,
        execution.columns,
        execution.row_count,
        execution.duration_ms,
    )
    return ScriptSaveResult(pipeline=pipeline, execution=execution)


# ------------------------------------------------------------------ 试运行


async def _read_dry_run(pipeline_id: UUID, dry_run_id: str) -> dict[str, Any]:
    """预览、校验与发布共用同一份暂存结果。"""
    key = DRY_RUN.pattern.format(pipeline_id=pipeline_id, dry_run_id=dry_run_id)
    data = await object_storage.get_object(key)
    return json.loads(data)


def _gate(context: PipelineContext, rows: list[dict[str, Any]], max_rows: int) -> DryRunOutput:
    """入湖预检：有契约按契约改名并硬校验，问题写进 gate_error 而不是让请求失败（同参考）。"""
    gate_error: str | None = None
    gated = rows
    if context.definitions:
        try:
            gated = contract.apply_contract(context.target_name, context.definitions, rows)
        except contract.PipelineContractError as exc:
            gate_error = str(exc)
            gated = rows
    keys = contract.primary_keys(context.definitions)
    if keys:
        pk, pk_source = ",".join(keys), "pipeline"
    elif context.target_primary_key:
        pk, pk_source = ",".join(context.target_primary_key), "lake"
    else:
        pk, pk_source = "", ""
    columns = contract.output_columns(gated, SAMPLE_ROWS)
    drift = None
    if context.target_exists and context.target_columns:
        added = [name for name in columns if name not in context.target_columns]
        missing = [name for name in context.target_columns if name not in columns]
        if added or missing:
            drift = {"added": added, "missing": missing}
    warnings: list[str] = []
    if len(rows) > STAGE_LIMIT:
        warnings.append(
            f"输出 {len(rows):,} 行超出暂存上限 {STAGE_LIMIT:,} 行："
            f"「展开查看全部」与第 3 步全量校验仅覆盖前 {STAGE_LIMIT:,} 行"
        )
    return DryRunOutput(
        dataset_name=context.target_name,
        dataset_exists=context.target_exists,
        rows_out=len(rows),
        columns=columns,
        raw_columns=contract.output_columns(rows, STAGE_LIMIT),
        sample=gated[:max_rows],
        gate_error=gate_error,
        pk=pk,
        pk_source=pk_source,
        warnings=warnings,
        drift=drift,
    )


def _owner() -> str:
    return f"{os.getpid()}:{uuid.uuid4().hex[:16]}"


def _lock_seconds() -> int:
    return settings.n8n_wait_seconds + 60


async def _n8n_preview(
    db: AsyncSession,
    workspace_id: UUID,
    user_id: UUID,
    context: PipelineContext,
    dry_run_id: str,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """n8n 试运行：持工作流锁调 webhook 取数，校验输出里的 file_ref；失败时删掉本次上传的文件。"""
    pipeline_id = context.pipeline_id
    owner = _owner()
    await pipeline_scripts.acquire_engine_lock(
        db, workspace_id, pipeline_id, owner, _lock_seconds()
    )
    try:
        scope = UploadScope(
            workspace_id=workspace_id,
            pipeline_id=pipeline_id,
            workflow_id=n8n_workflow_id(context.definition),
            invocation_id=dry_run_id,
            purpose="preview",
            owner_user_id=user_id,
        )
        payload: dict[str, Any] = {"source": "agentos-dry-run", "run_id": dry_run_id}
        gateway = asset_actions.file_gateway(scope)
        if gateway is not None:
            payload["file_gateway"] = gateway
        try:
            result = await n8n_actions.preview(
                context.definition, published=context.status == "published", payload=payload
            )
            rows = wf.strip_control_keys(result.rows)
            if gateway is not None and wf.contains_text(rows, gateway["token"]):
                raise n8n_actions.N8nEngineError(
                    "末端输出包含本次文件网关短时令牌。请删除该字段，只保留上传响应中的 file_ref。"
                )
            rows = await asset_actions.keep_preview_refs(
                db, workspace_id, pipeline_id, dry_run_id, rows
            )
        except n8n_actions.N8nEngineError as exc:
            await asset_actions.abandon_refs(db, pipeline_id, dry_run_id)
            raise dataset_error("validation_failed", f"试运行失败：{exc}") from exc
        except AgentException as exc:
            await asset_actions.abandon_refs(db, pipeline_id, dry_run_id)
            raise dataset_error("validation_failed", f"试运行失败：{exc.message}") from exc
    finally:
        await pipeline_scripts.release_engine_lock(db, workspace_id, pipeline_id, owner)
    return rows, {**result.meta, "workflow_evidence": result.evidence}


async def _require_sql_source(
    db: AsyncSession, workspace_id: UUID, user_id: UUID, context: PipelineContext
) -> DataSourceRecord:
    """试运行、校验与发布均复核当前授权和草稿绑定的连接版本。"""
    sql = context.definition.get("sql") or {}
    try:
        source_id = UUID(str(sql.get("data_source_id")))
    except (TypeError, ValueError) as exc:
        raise dataset_error("validation_failed", "数据库流水线的数据源 ID 无效") from exc
    source = await datasource_service.require_use(db, workspace_id, user_id, source_id)
    expected_version = sql.get("connection_version")
    if expected_version is not None and int(expected_version) != source.connection_version:
        raise dataset_error("conflict", "数据库连接配置已变更，请重新保存并试运行")
    return source


async def dry_run(
    db: AsyncSession, workspace_id: UUID, user_id: UUID, pipeline_id: UUID, max_rows: int
) -> DryRunResult:
    """同步执行一次，不建运行记录、不入湖；结果暂存 MinIO，每条流水线只留最近一次（P2）。"""
    context = await pipeline_scripts.read_pipeline_context(db, workspace_id, user_id, pipeline_id)
    require_runnable(context, purpose="试运行")
    dry_run_id = str(uuid.uuid4())
    sql_sample = False
    column_types: dict[str, str] = {}
    output_meta: dict[str, Any] = {}
    if context.engine == "n8n":
        rows, engine_meta = await _n8n_preview(db, workspace_id, user_id, context, dry_run_id)
    elif context.engine == "sql":
        sql = dict(context.definition.get("sql") or {})
        source = await _require_sql_source(db, workspace_id, user_id, context)
        started = time.monotonic()
        try:
            rows = await read_rows(
                source,
                str(sql.get("query") or ""),
                preview_rows=max_rows + 1,
                column_types=column_types,
            )
        except AgentException, DatabaseTimeoutError:
            raise
        except Exception as exc:
            raise dataset_error("validation_failed", f"试运行失败：{type(exc).__name__}") from exc
        # 源端多取一行识别截断，探测行不进入预览、分页和输出校验和。
        sql_sample = len(rows) > max_rows
        rows = rows[:max_rows]
        output_meta = {"sql_sample": sql_sample, "raw_column_types": column_types}
        engine_meta = {
            "duration_ms": int((time.monotonic() - started) * 1000),
            "source_type": source.source_type,
            "data_source_id": str(source.id),
            "connection_version": source.connection_version,
            "execution_hash": contract.execution_hash(
                context.definition, context.source_dataset_id
            ),
        }
    else:
        try:
            run = await run_python(context.script, timeout=settings.python_script_timeout_seconds)
        except PipelineEngineError as exc:
            raise dataset_error("validation_failed", f"试运行失败：{exc}") from exc
        if run.error is not None:
            raise dataset_error("validation_failed", f"试运行失败：{run.error}")
        if run.format_error is not None:
            raise dataset_error("validation_failed", f"试运行输出格式不合格：{run.format_error}")
        rows = run.rows
        engine_meta = {"duration_ms": run.duration_ms, "stdout_tail": run.stdout[-500:]}
    outputs = [
        {
            "source": {
                "dataset_id": None,
                "filename": context.name,
                "route": "A",
                "kind": context.engine,
            },
            "table_name": None,
            "rows": rows[:STAGE_LIMIT],
            "rows_in": len(rows),
            "rows_out": len(rows),
            "route": "A",
            "meta": output_meta,
            "multi_source": False,
        }
    ]
    payload = {
        "pipeline_id": str(pipeline_id),
        "dry_run_id": dry_run_id,
        "created_at": utc_now().isoformat(),
        "engine_meta": engine_meta,
        "truncated": sql_sample or len(rows) > STAGE_LIMIT,
        "outputs": outputs,
        "output_checksum": contract.canonical_json_hash(outputs),
    }
    key = DRY_RUN.pattern.format(pipeline_id=pipeline_id, dry_run_id=dry_run_id)
    # 只替换当前流水线的试运行目录，不影响同级的文件资产。
    directory = key.rpartition("/")[0] + "/"
    try:
        await object_storage.remove_prefix(directory)
        await object_storage.put_object(
            key,
            json.dumps(payload, ensure_ascii=False, default=str).encode("utf-8"),
            "application/json",
        )
    except ObjectStorageUnavailable as exc:
        raise dataset_error(
            "object_storage_unavailable", "对象存储不可用，试运行结果无法暂存"
        ) from exc
    output = _gate(context, rows, max_rows)
    output.raw_column_types = column_types
    if sql_sample:
        output.warnings.append(
            f"仅预览前 {max_rows:,} 行，字段校验只检查本次预览样本，正式同步时逐批校验实际数据。"
        )
    return DryRunResult(
        dry_run_id=dry_run_id,
        engine=context.engine,
        rows_in=len(rows),
        rows_out=len(rows),
        outputs=[output],
    )


async def _load_dry_run(pipeline_id: UUID, dry_run_id: str, missing: str) -> dict[str, Any]:
    try:
        uuid.UUID(dry_run_id)
    except ValueError as exc:
        raise dataset_error("validation_failed", "非法的 dry_run_id") from exc
    try:
        payload = await _read_dry_run(pipeline_id, dry_run_id)
    except (ObjectStorageUnavailable, ValueError) as exc:
        raise dataset_error("dry_run_not_found", missing) from exc
    if payload.get("pipeline_id") != str(pipeline_id):
        raise dataset_error("validation_failed", "试运行结果与流水线不匹配")
    return payload


async def dry_run_rows(
    db: AsyncSession,
    workspace_id: UUID,
    pipeline_id: UUID,
    dry_run_id: str,
    output_index: int,
    page: int,
    page_size: int,
    *,
    view: Literal["mapped", "raw"] = "mapped",
) -> DryRunRows:
    context = await pipeline_scripts.read_pipeline_context(db, workspace_id, None, pipeline_id)
    payload = await _load_dry_run(pipeline_id, dry_run_id, "试运行结果不存在或已过期，请重新执行")
    outputs = list(payload.get("outputs") or [])
    if output_index >= len(outputs):
        raise dataset_error("dry_run_not_found", "产物序号超出范围")
    raw_rows = list(outputs[output_index].get("rows") or [])
    rows = raw_rows
    if view == "mapped" and len(outputs) == 1 and context.definitions:
        try:
            rows = contract.apply_contract(context.target_name, context.definitions, rows)
        except contract.PipelineContractError:
            rows = raw_rows
    start = (page - 1) * page_size
    return DryRunRows(
        total=len(rows),
        page=page,
        page_size=page_size,
        columns=contract.output_columns(rows, len(rows) if view == "raw" else 200),
        rows=rows[start : start + page_size],
    )


# ------------------------------------------------------------------ 校验与发布


async def validate_definitions(
    db: AsyncSession,
    workspace_id: UUID,
    user_id: UUID,
    pipeline_id: UUID,
    dry_run_id: str,
    definitions: list[dict[str, Any]],
) -> ValidationResult:
    """用暂存的 SQL 样本或其他引擎的完整输出校验字段，通过后记录发布凭证。"""
    context = await pipeline_scripts.read_pipeline_context(db, workspace_id, user_id, pipeline_id)
    payload = await _load_dry_run(
        pipeline_id,
        dry_run_id,
        "试运行结果不存在或已过期，请回到「执行预览」重新执行流水线",
    )
    if payload.get("dry_run_id") != dry_run_id:
        raise dataset_error(
            "validation_failed", "试运行结果 id 与暂存内容不匹配，平台已拒绝使用该结果"
        )
    outputs = list(payload.get("outputs") or [])
    checksum = payload.get("output_checksum")
    if not checksum or checksum != contract.canonical_json_hash(outputs):
        raise dataset_error(
            "validation_failed",
            "试运行输出校验和缺失或不匹配，暂存内容不能作为发布依据。请重新执行预览。",
        )
    if len(outputs) != 1:
        raise dataset_error(
            "validation_failed",
            "该流水线单次执行产出多个数据集，流水线级字段契约暂不适用（主键请在任务/资产湖粒度管理）。",
        )
    meta = payload.get("engine_meta") or {}
    evidence = dict(meta.get("workflow_evidence") or {})
    if context.engine == "n8n":
        execution_hash = contract.canonical_json_hash(evidence)
    else:
        execution_hash = contract.execution_hash(context.definition, context.source_dataset_id)
    if context.engine == "sql":
        # 另一页可能已经替换草稿，不能用旧查询的结果为新查询签发校验凭证。
        if meta.get("execution_hash") != execution_hash:
            raise dataset_error("conflict", "SQL 或数据源已变更，请重新试运行并校验字段契约")
        sample = bool((outputs[0].get("meta") or {}).get("sql_sample"))
        if sample != bool(payload.get("truncated")):
            raise dataset_error("validation_failed", _PUBLISH_STALE)
        # 只复核平台侧的授权和连接版本。源库数据由正式同步逐批校验。
        await _require_sql_source(db, workspace_id, user_id, context)
    issues = contract.validate_preview(
        definitions,
        outputs[0].get("rows") or [],
        truncated=bool(payload.get("truncated")),
        is_sql=context.engine == "sql",
    )
    normalized = contract.normalize_definitions(definitions)
    if context.engine == "n8n":
        if not normalized:
            issues.insert(
                0,
                {
                    "field_key": "",
                    "severity": "error",
                    "message": "n8n 流水线发布前必须定义至少一个输出字段，并完成主键/类型校验",
                },
            )
        if not evidence:
            raise dataset_error(
                "validation_failed",
                "试运行输出校验和缺失或不匹配，暂存内容不能作为发布依据。请重新执行预览。",
            )
    keys = ",".join(contract.primary_keys(normalized))
    declared = ",".join(context.target_primary_key)
    if context.target_exists and declared and keys and keys != declared:
        issues.append(
            {
                "field_key": "",
                "severity": "warning",
                "message": f"主键与资产湖数据集「{context.target_name}」已固化的主键（{declared}）不一致："
                "下次「全量覆盖」运行将重写湖中声明并重建实例身份；增量/合并（append/upsert）入库在对齐前会硬失败",
            }
        )
    valid = not any(item["severity"] == "error" for item in issues)
    attestation = (
        {
            "version": 1,
            "engine": context.engine,
            "column_definitions_hash": contract.definitions_hash(definitions),
            "execution_hash": execution_hash,
            "workflow_evidence": evidence or None,
            "dry_run_id": dry_run_id,
            "output_checksum": checksum,
            "dry_run_created_at": payload.get("created_at"),
            "validated_at": utc_now().isoformat(),
        }
        if valid
        else None
    )
    await pipeline_scripts.record_pipeline_attestation(
        db,
        workspace_id,
        user_id,
        pipeline_id,
        attestation,
    )
    return ValidationResult(
        valid=valid, errors=[ValidationIssue.model_validate(item) for item in issues]
    )


async def publish(
    db: AsyncSession, workspace_id: UUID, user_id: UUID, pipeline_id: UUID, enable: bool
) -> PublishResult:
    """照参考 require_publish_attestation：凭证任一项对不上就作废并拒绝发布。"""
    context = await pipeline_scripts.read_pipeline_context(db, workspace_id, user_id, pipeline_id)
    publish_precheck(context)
    if not attestation_complete(context.attestation):
        raise dataset_error(
            "validation_failed",
            "发布前请通过流水线编辑向导执行预览并校验字段定义。",
        )
    attestation = dict(context.attestation or {})

    async def reject(message: str) -> AgentException:
        await pipeline_scripts.invalidate_pipeline_attestation(db, workspace_id, pipeline_id)
        return dataset_error("validation_failed", message)

    if attestation["column_definitions_hash"] != contract.definitions_hash(context.definitions):
        raise await reject(
            "字段定义在最近一次校验后发生变化，旧校验结果已失效。请重新校验字段定义。"
        )
    # n8n 在激活前核对远端工作流，Python 与 SQL 直接核对已保存的执行定义。
    if context.engine != "n8n" and attestation["execution_hash"] != contract.execution_hash(
        context.definition, context.source_dataset_id
    ):
        raise await reject(
            "流水线编排或数据源在最近一次校验后发生变化，旧校验结果已失效。请重新执行预览并校验字段定义。"
        )
    try:
        payload = await _read_dry_run(pipeline_id, attestation["dry_run_id"])
    except (ObjectStorageUnavailable, ValueError) as exc:
        raise await reject(
            "最近一次试运行结果不存在或已过期，请重新执行预览并校验字段定义。"
        ) from exc
    outputs = list(payload.get("outputs") or [])
    if (
        payload.get("pipeline_id") != str(pipeline_id)
        or payload.get("dry_run_id") != attestation["dry_run_id"]
        or len(outputs) != 1
        or contract.canonical_json_hash(outputs) != payload.get("output_checksum")
        or payload.get("output_checksum") != attestation["output_checksum"]
    ):
        raise await reject(_PUBLISH_STALE)
    sql_sample = context.engine == "sql" and bool((outputs[0].get("meta") or {}).get("sql_sample"))
    if sql_sample != bool(payload.get("truncated")):
        raise await reject(_PUBLISH_STALE)
    if context.engine == "sql":
        meta = payload.get("engine_meta") or {}
        if meta.get("execution_hash") != attestation["execution_hash"]:
            raise await reject(_PUBLISH_STALE)
        await _require_sql_source(db, workspace_id, user_id, context)
    if context.engine != "n8n":
        return await pipeline_scripts.publish_pipeline(
            db,
            workspace_id,
            user_id,
            pipeline_id,
            enable,
            attestation,
        )
    owner = _owner()
    await pipeline_scripts.acquire_engine_lock(
        db, workspace_id, pipeline_id, owner, _lock_seconds()
    )
    try:
        try:
            release = await n8n_actions.activate_for_publish(
                context.definition, attestation.get("workflow_evidence") or {}, keep_active=enable
            )
        except n8n_actions.N8nDriftError as exc:
            raise await reject(str(exc)) from exc
        except n8n_actions.N8nEngineError as exc:
            raise dataset_error("validation_failed", str(exc)) from exc
        release["webhook_path"] = release["managed_contract"]["webhook_path"]
        try:
            return await pipeline_scripts.publish_pipeline(
                db,
                workspace_id,
                user_id,
                pipeline_id,
                enable,
                attestation,
                release,
            )
        except BaseException:
            if enable:
                with contextlib.suppress(n8n_actions.N8nEngineError):
                    await n8n_actions.restore_active(context.definition, False)
            raise
    finally:
        await pipeline_scripts.release_engine_lock(db, workspace_id, pipeline_id, owner)


# ------------------------------------------------------------------ 启停、归档、克隆、新建（n8n 要同步远端）


async def set_enabled(
    db: AsyncSession, workspace_id: UUID, user_id: UUID, pipeline_id: UUID, enabled: bool
) -> PipelineItem:
    current = await pipeline_scripts.read_pipeline(db, workspace_id, pipeline_id)
    if current.engine != "n8n" or current.status != "published" or current.enabled == enabled:
        return await pipeline_scripts.set_pipeline_enabled(
            db, workspace_id, user_id, pipeline_id, enabled
        )
    await pipeline_scripts.read_pipeline_context(db, workspace_id, user_id, pipeline_id)
    await pipeline_scripts.check_pipeline_unreferenced(db, workspace_id, pipeline_id, "enable")
    owner = _owner()
    await pipeline_scripts.acquire_engine_lock(
        db, workspace_id, pipeline_id, owner, _lock_seconds()
    )
    try:
        try:
            was_active = await n8n_actions.set_published_enabled(current.definition, enabled)
        except n8n_actions.N8nEngineError as exc:
            raise dataset_error("validation_failed", str(exc)) from exc
        try:
            return await pipeline_scripts.set_pipeline_enabled(
                db, workspace_id, user_id, pipeline_id, enabled
            )
        except BaseException:
            with contextlib.suppress(n8n_actions.N8nEngineError):
                await n8n_actions.restore_active(current.definition, was_active)
            raise
    finally:
        await pipeline_scripts.release_engine_lock(db, workspace_id, pipeline_id, owner)


async def archive(
    db: AsyncSession, workspace_id: UUID, user_id: UUID, pipeline_id: UUID
) -> ArchiveResult:
    context = await pipeline_scripts.read_pipeline_context(db, workspace_id, user_id, pipeline_id)
    workflow_id = n8n_workflow_id(context.definition)
    if context.engine == "n8n" and workflow_id:
        await pipeline_scripts.check_pipeline_unreferenced(db, workspace_id, pipeline_id, "archive")
        try:
            await n8n_actions.deactivate_for_archive(workflow_id)
        except n8n_actions.N8nEngineError as exc:
            raise dataset_error("validation_failed", str(exc)) from exc
    return await pipeline_scripts.archive_pipeline(db, workspace_id, user_id, pipeline_id)


def _n8n_definition(created: n8n_actions.CreatedWorkflow) -> dict[str, Any]:
    return {
        "engine": "n8n",
        "nodes": [],
        "edges": [],
        "n8n": {"workflow_id": created.workflow_id, "webhook_path": created.webhook_path},
    }


async def clone(
    db: AsyncSession, workspace_id: UUID, user_id: UUID, pipeline_id: UUID
) -> PipelineItem:
    context = await pipeline_scripts.read_pipeline_context(db, workspace_id, user_id, pipeline_id)
    workflow_id = n8n_workflow_id(context.definition)
    if context.engine != "n8n" or not workflow_id:
        return await pipeline_scripts.clone_pipeline(db, workspace_id, user_id, pipeline_id)
    name = await pipeline_scripts.next_clone_name(db, workspace_id, user_id, pipeline_id)
    try:
        n8n = n8n_actions.client()
        created = await n8n_actions.clone_workflow(n8n, workflow_id, name)
    except n8n_actions.N8nEngineError as exc:
        raise dataset_error("validation_failed", str(exc)) from exc
    try:
        return await pipeline_scripts.clone_pipeline(
            db,
            workspace_id,
            user_id,
            pipeline_id,
            name,
            _n8n_definition(created),
        )
    except BaseException:
        with contextlib.suppress(n8n_actions.N8nEngineError):
            await n8n.delete_workflow(created.workflow_id)
        raise


async def bootstrap(
    db: AsyncSession, workspace_id: UUID, user_id: UUID, name: str, description: str
) -> dict[str, Any]:
    """新建 n8n 流水线：在 n8n 建骨架工作流（不激活），同时建草稿流水线（照参考 bootstrap）。"""
    title = name.strip()
    if not title:
        raise dataset_error("validation_failed", "流水线名称不能为空。")
    if await pipeline_scripts.pipeline_name_taken(db, workspace_id, title):
        raise dataset_error("validation_failed", f"已存在同名受管流水线「{title}」，请换一个名称。")
    try:
        n8n = n8n_actions.client()
        created = await n8n_actions.create_skeleton(n8n, title)
    except n8n_actions.N8nApiError as exc:
        raise dataset_error(
            "pipeline_engine_unavailable", f"n8n API 错误 (HTTP {exc.status_code}): {exc}"
        ) from exc
    except n8n_actions.N8nEngineError as exc:
        raise dataset_error("validation_failed", str(exc)) from exc
    try:
        pipeline = await pipeline_scripts.create_pipeline(
            db,
            workspace_id,
            user_id,
            PipelineCreate(
                name=title,
                domain="智能编排",
                description=description,
                definition=_n8n_definition(created),
            ),
        )
    except BaseException:
        with contextlib.suppress(n8n_actions.N8nEngineError):
            await n8n.delete_workflow(created.workflow_id)
        raise
    return {
        "id": pipeline.id,
        "name": pipeline.name,
        "description": pipeline.description,
        "n8nWorkflowId": created.workflow_id,
        "status": "draft",
        "pipelineId": pipeline.id,
        "pipelineStatus": pipeline.status,
        "conversationId": None,
        "createdAt": pipeline.created_at,
        "updatedAt": pipeline.updated_at,
        "active": False,
        "summary": wf.summarize(created.workflow or wf.skeleton(title, created.webhook_path)),
    }


# ------------------------------------------------------------------ n8n 可用性（D3a）

_n8n_probe: tuple[float, bool, str | None] | None = None


async def _probe_n8n(base: str, key: str) -> tuple[bool, str | None]:
    """探活 GET /workflows?limit=1，结果缓存 10 秒（同参考 ob:n8n:ping）。"""
    global _n8n_probe
    now = time.monotonic()
    if _n8n_probe is not None and now - _n8n_probe[0] < _N8N_PROBE_TTL:
        return _n8n_probe[1], _n8n_probe[2]
    try:
        async with httpx.AsyncClient(timeout=settings.n8n_timeout_seconds) as client:
            response = await client.get(
                f"{base}/workflows", params={"limit": 1}, headers={"X-N8N-API-KEY": key}
            )
        reachable, error = (
            (True, None) if response.status_code < 400 else (False, f"HTTP {response.status_code}")
        )
    except httpx.HTTPError as exc:
        reachable, error = False, f"{type(exc).__name__}: {exc}"[:300]
    _n8n_probe = (now, reachable, error)
    return reachable, error


async def steward_status(db: AsyncSession, workspace_id: UUID) -> StewardStatus:
    url = (settings.n8n_api_url or "").strip()
    key = (settings.n8n_api_key or "").strip()
    configured = bool(url and key)
    n8n = N8nStatus(
        configured=configured, enabled=True, api_url=n8n_actions.api_base(url) if url else ""
    )
    if configured:
        n8n.reachable, n8n.error = await _probe_n8n(n8n.api_url, key)
    counts = await pipeline_scripts.pipeline_status_counts(db, workspace_id)
    return StewardStatus(
        n8n=n8n,
        python=PythonStatus(configured=bool((settings.sandbox_driver or "").strip())),
        llmReady=False,
        pipelineCounts=counts,
    )
