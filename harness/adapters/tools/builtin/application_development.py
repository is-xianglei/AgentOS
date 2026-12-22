"""主 Agent 应用开发上下文的文件读取与草稿保存工具。"""

from __future__ import annotations

import asyncio
import io
import json
import stat
import zipfile
from pathlib import PurePosixPath
from typing import TYPE_CHECKING, Annotated
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, StringConstraints

from application.context import (
    APPLICATION_DEVELOPMENT_KIND,
    ApplicationDevelopmentState,
    load_development_context,
)
from application.definition import ApplicationDefinition
from application.schemas import ReleaseIds
from authorization.catalog import Permission
from authorization.service import AuthorizationService
from core.errors import AgentException
from database.engine import AsyncSessionLocal
from harness.adapters.tools.builtin.application_runtime import APPLICATION_PREVIEW_CONTEXT_TOOLS
from harness.domain.tool import LEAD_ONLY, PydanticTool, ReplayPolicy, ToolContext, tool_policy
from session.contexts import register_context_tools
from session.service import SessionContextView, SessionService

if TYPE_CHECKING:
    from application.service import ApplicationDevelopmentContext

MAX_FILE_BYTES = 2 * 1024 * 1024
MAX_BATCH_FILES = 100
MAX_LIST_RESULTS = 1_000
_APPLICATION_SOURCE_LIMIT = 32 * 1024 * 1024
_APPLICATION_SOURCE_EXPANDED_LIMIT = 128 * 1024 * 1024
_APPLICATION_SOURCE_FILE_LIMIT = 10_000
ApplicationPath = Annotated[str, StringConstraints(min_length=1, max_length=512)]


def _checked_path(path: str, protected_files: tuple[str, ...]) -> str:
    parts = path.split("/")
    parsed = PurePosixPath(path)
    if (
        "\\" in path
        or ":" in path
        or "\x00" in path
        or parsed.is_absolute()
        or any(part in {"", ".", "..", ".git", "node_modules"} for part in parts)
    ):
        raise AgentException.message("应用文件路径无效")
    normalized = parsed.as_posix()
    if any(_paths_overlap(normalized, item) for item in protected_files):
        raise AgentException.message(
            "该文件由系统模板管理，不能通过 Agent 修改",
            {"path": normalized},
            status_code=403,
            error_code="application_file_protected",
        )
    return normalized


def _paths_overlap(first: str, second: str) -> bool:
    return first == second or first.startswith(f"{second}/") or second.startswith(f"{first}/")


def _archive_path(path: str) -> str:
    """校验制品里的路径安全性，但允许后续过滤镜像管理的保护文件。"""
    parts = path.split("/")
    parsed = PurePosixPath(path)
    if (
        "\\" in path
        or ":" in path
        or "\x00" in path
        or parsed.is_absolute()
        or any(part in {"", ".", "..", ".git", "node_modules"} for part in parts)
    ):
        raise AgentException.message("应用源码包含无效文件路径", {"path": path}, status_code=422)
    return parsed.as_posix()


def _read_archive(data: bytes, protected_files: tuple[str, ...]) -> dict[str, bytes]:
    if len(data) > _APPLICATION_SOURCE_LIMIT:
        raise AgentException.message("应用源码超过读取上限", status_code=413)
    try:
        with zipfile.ZipFile(io.BytesIO(data)) as archive:
            files: dict[str, bytes] = {}
            entries = archive.infolist()
            if (
                len(entries) > _APPLICATION_SOURCE_FILE_LIMIT
                or sum(item.file_size for item in entries) > _APPLICATION_SOURCE_EXPANDED_LIMIT
            ):
                raise AgentException.message(
                    "应用源码解压后超过大小或文件数量限制", status_code=422
                )
            entry_paths: set[str] = set()
            file_paths: set[str] = set()
            for item in entries:
                raw_path = item.orig_filename.rstrip("/")
                path = _archive_path(raw_path)
                if path in entry_paths or item.flag_bits & 1:
                    raise AgentException.message("应用源码包含重复或加密文件", status_code=422)
                entry_paths.add(path)
                if item.is_dir():
                    continue
                if stat.S_ISLNK(item.external_attr >> 16):
                    raise AgentException.message(
                        "应用源码不支持符号链接", {"path": path}, status_code=422
                    )
                if path in file_paths:
                    raise AgentException.message("应用源码包含重复文件路径", status_code=422)
                if item.file_size > MAX_FILE_BYTES:
                    raise AgentException.message(
                        "应用文件超过 2 MiB", {"path": path}, status_code=413
                    )
                file_paths.add(path)
                if any(_paths_overlap(path, protected) for protected in protected_files):
                    continue
                files[path] = archive.read(item)
            if any(
                parent.as_posix() in file_paths
                for path in entry_paths
                for parent in PurePosixPath(path).parents
                if parent.as_posix() != "."
            ):
                raise AgentException.message("应用源码包含文件与目录路径冲突", status_code=422)
            if archive.testzip() is not None:
                raise AgentException.message("应用源码 ZIP 校验失败", status_code=422)
            return files
    except (zipfile.BadZipFile, OSError, EOFError) as exc:
        raise AgentException.message("无法读取应用源码 ZIP", status_code=422) from exc


def _write_archive(files: dict[str, bytes]) -> bytes:
    if not files or "package.json" not in files:
        raise AgentException.message("应用工程必须包含根目录 package.json", status_code=422)
    stream = io.BytesIO()
    with zipfile.ZipFile(stream, "w", compression=zipfile.ZIP_DEFLATED) as archive:
        for path in sorted(files):
            archive.writestr(zipfile.ZipInfo(path), files[path], compress_type=zipfile.ZIP_DEFLATED)
    result = stream.getvalue()
    if len(result) > _APPLICATION_SOURCE_LIMIT:
        raise AgentException.message("应用源码超过 32 MiB", status_code=413)
    return result


async def _source_files(
    ctx: ToolContext,
    *,
    expected_edit_sequence: int | None = None,
) -> tuple[SessionContextView, ApplicationDevelopmentContext, dict[str, bytes]]:
    from application.service import ApplicationService

    db = ctx.require_db()
    if ctx.user_id is None or ctx.workspace_id is None:
        raise AgentException.message("应用开发工具缺少可信用户或工作区")
    permission = Permission.APPLICATION_READ
    if expected_edit_sequence is not None:
        permission = Permission.APPLICATION_WRITE
    await AuthorizationService(db).require(ctx.workspace_id, ctx.user_id, permission)
    context, target = await load_development_context(db, ctx)
    baseline = ApplicationDevelopmentState.model_validate(context.state)
    if (
        baseline.expected_edit_sequence != target.edit_sequence
        or expected_edit_sequence is not None
        and expected_edit_sequence != target.edit_sequence
    ):
        raise AgentException.message(
            "草稿已变化，请先调用 application_describe_draft，再重新读取并合并源码",
            {"current_edit_sequence": target.edit_sequence},
            status_code=409,
            error_code="application_version_conflict",
        )
    source = await ApplicationService(db).get_development_source(
        ctx.workspace_id,
        ctx.user_id,
        target.application_id,
        target.application_version_id,
        target.edit_sequence,
    )
    files = await asyncio.to_thread(_read_archive, source, target.protected_files)
    return context, target, files


async def _update_baseline(ctx: ToolContext, context: SessionContextView, sequence: int) -> None:
    assert ctx.user_id is not None and ctx.workspace_id is not None and ctx.turn_id is not None
    state = ApplicationDevelopmentState(expected_edit_sequence=sequence)
    await SessionService(ctx.require_db()).update_turn_context_state(
        ctx.session_id,
        ctx.turn_id,
        ctx.user_id,
        ctx.workspace_id,
        context.id,
        APPLICATION_DEVELOPMENT_KIND,
        state.model_dump(mode="json"),
    )


class ApplicationDescribeDraftInput(BaseModel):
    """描述本轮上下文已选中的草稿。"""

    model_config = ConfigDict(extra="forbid")


class ApplicationDescribeDraftTool(PydanticTool):
    name = "application_describe_draft"
    description = (
        "查看草稿、本体发布版、运行定义和受保护文件，并同步本会话编辑基线。"
        "发生冲突时先刷新，再读取最新源码合并修改。"
    )
    input_model = ApplicationDescribeDraftInput
    policy = tool_policy(
        name,
        "read",
        bindable_profiles=LEAD_ONLY,
        callable_profiles=LEAD_ONLY,
        replay=ReplayPolicy.SAFE,
    )

    async def run(self, args: ApplicationDescribeDraftInput, ctx: ToolContext) -> str:
        db = ctx.require_db()
        if ctx.user_id is None or ctx.workspace_id is None:
            raise AgentException.message("应用开发工具缺少可信用户或工作区")
        await AuthorizationService(db).require(
            ctx.workspace_id, ctx.user_id, Permission.APPLICATION_READ
        )
        context, target = await load_development_context(db, ctx)
        if context.state.get("expected_edit_sequence") != target.edit_sequence:
            await _update_baseline(ctx, context, target.edit_sequence)
        data = {
            "name": target.name,
            "description": target.description,
            "application_id": target.application_id,
            "application_version_id": target.application_version_id,
            "expected_edit_sequence": target.edit_sequence,
            "latest_build_id": target.latest_build_id,
            "ontology_release_ids": target.ontology_release_ids,
            "definition": target.definition.model_dump(mode="json"),
            "protected_files": target.protected_files,
        }
        return json.dumps(data, ensure_ascii=False, default=str)


class ApplicationListFilesInput(BaseModel):
    model_config = ConfigDict(extra="forbid")

    prefix: ApplicationPath | None = Field(default=None, description="目录前缀，不填时列出全部文件")
    limit: int = Field(default=500, ge=1, le=MAX_LIST_RESULTS)


class ApplicationListFilesTool(PydanticTool):
    name = "application_list_files"
    description = "列出当前应用源码文件。保护文件与 node_modules 不会出现在列表里。"
    input_model = ApplicationListFilesInput
    policy = tool_policy(
        name,
        "read",
        bindable_profiles=LEAD_ONLY,
        callable_profiles=LEAD_ONLY,
        replay=ReplayPolicy.SAFE,
    )

    async def run(self, args: ApplicationListFilesInput, ctx: ToolContext) -> str:
        _, target, files = await _source_files(ctx)
        prefix = _archive_path(args.prefix).rstrip("/") + "/" if args.prefix else ""
        paths = sorted(path for path in files if path.startswith(prefix))
        return json.dumps(
            {
                "expected_edit_sequence": target.edit_sequence,
                "files": paths[: args.limit],
                "total": len(paths),
                "truncated": len(paths) > args.limit,
            },
            ensure_ascii=False,
        )


class ApplicationReadFileInput(BaseModel):
    model_config = ConfigDict(extra="forbid")

    path: ApplicationPath
    offset: int = Field(default=0, ge=0)
    limit: int = Field(default=20_000, ge=1, le=100_000)


class ApplicationReadFileTool(PydanticTool):
    name = "application_read_file"
    description = "读取当前应用源码中的一个文本文件，可按字符偏移分页。"
    input_model = ApplicationReadFileInput
    policy = tool_policy(
        name,
        "read",
        bindable_profiles=LEAD_ONLY,
        callable_profiles=LEAD_ONLY,
        replay=ReplayPolicy.SAFE,
    )

    async def run(self, args: ApplicationReadFileInput, ctx: ToolContext) -> str:
        _, target, files = await _source_files(ctx)
        path = _checked_path(args.path, target.protected_files)
        content = files.get(path)
        if content is None:
            raise AgentException.message("应用文件不存在", {"path": path}, status_code=404)
        try:
            text = content.decode("utf-8")
        except UnicodeDecodeError as exc:
            raise AgentException.message("当前工具只读取 UTF-8 文本文件", {"path": path}) from exc
        segment = text[args.offset : args.offset + args.limit]
        return json.dumps(
            {
                "expected_edit_sequence": target.edit_sequence,
                "path": path,
                "content": segment,
                "total_characters": len(text),
                "next_offset": args.offset + len(segment)
                if args.offset + len(segment) < len(text)
                else None,
            },
            ensure_ascii=False,
        )


class ApplicationFileChange(BaseModel):
    model_config = ConfigDict(extra="forbid")

    path: ApplicationPath
    content: str = Field(max_length=MAX_FILE_BYTES)


class ApplicationApplyFileChangesInput(BaseModel):
    model_config = ConfigDict(extra="forbid")

    changes: list[ApplicationFileChange] = Field(default_factory=list, max_length=MAX_BATCH_FILES)
    delete_paths: list[ApplicationPath] = Field(default_factory=list, max_length=MAX_BATCH_FILES)
    expected_edit_sequence: int = Field(ge=0)
    definition: ApplicationDefinition | None = Field(default=None, description="完整 V2 运行定义")
    ontology_release_ids: ReleaseIds | None = Field(default=None, description="完整本体发布版绑定")


class ApplicationApplyFileChangesTool(PydanticTool):
    name = "application_apply_file_changes"
    description = (
        "将源码修改、V2 运行定义和本体发布版绑定整批保存到当前草稿。"
        "需提供本次读取时的编辑序号，省略定义或绑定则保留已有值。"
    )
    input_model = ApplicationApplyFileChangesInput
    policy = tool_policy(
        name,
        "mutation",
        bindable_profiles=LEAD_ONLY,
        callable_profiles=LEAD_ONLY,
        requires_approval=True,
        replay=ReplayPolicy.NEVER,
    )

    async def run(self, args: ApplicationApplyFileChangesInput, ctx: ToolContext) -> str:
        from application.service import ApplicationService

        if not (args.changes or args.delete_paths or args.definition or args.ontology_release_ids):
            raise AgentException.message("请提供源码、运行定义或本体绑定变更")
        if ctx.user_id is None or ctx.workspace_id is None:
            raise AgentException.message("应用开发工具缺少可信用户或工作区")
        if ctx.turn_id is None:
            raise AgentException.message("保存应用源码需要当前会话轮次")
        context, target, files = await _source_files(
            ctx, expected_edit_sequence=args.expected_edit_sequence
        )
        changed_paths = [_checked_path(item.path, target.protected_files) for item in args.changes]
        deleted_paths = [_checked_path(path, target.protected_files) for path in args.delete_paths]
        all_paths = changed_paths + deleted_paths
        if len(set(all_paths)) != len(all_paths):
            raise AgentException.message("同一批次不能重复修改或删除相同路径")
        for path in deleted_paths:
            files.pop(path, None)
        for path, item in zip(changed_paths, args.changes, strict=True):
            try:
                files[path] = item.content.encode("utf-8")
            except UnicodeEncodeError as exc:
                raise AgentException.message("文件内容不是有效 UTF-8 文本", {"path": path}) from exc
        for path, content in files.items():
            if len(content) > MAX_FILE_BYTES:
                raise AgentException.message("应用文件超过 2 MiB", {"path": path}, status_code=413)
        source_data = await asyncio.to_thread(_write_archive, files)
        db = ctx.require_db()
        async with db.begin_nested():
            version = await ApplicationService(db).save_development_source(
                ctx.workspace_id,
                ctx.user_id,
                target.application_id,
                target.application_version_id,
                args.expected_edit_sequence,
                source_data,
                definition=args.definition,
                ontology_release_ids=args.ontology_release_ids,
            )
            await _update_baseline(ctx, context, version.edit_sequence)
        data = {
            "status": "saved",
            "application_version_id": version.id,
            "expected_edit_sequence": version.edit_sequence,
            "changed_paths": changed_paths,
            "deleted_paths": deleted_paths,
            "build_id": version.build_id,
        }
        return json.dumps(data, ensure_ascii=False, default=str)


class ApplicationWaitForBuildInput(BaseModel):
    model_config = ConfigDict(extra="forbid")

    build_id: UUID
    wait_seconds: int = Field(default=20, ge=1, le=30, description="单次等待秒数，最多 30 秒")


class ApplicationWaitForBuildTool(PydanticTool):
    name = "application_wait_for_build"
    description = (
        "等待当前应用草稿的指定构建，最多等待 30 秒并返回状态与结构化错误诊断。"
        "若仍在构建中，可再次等待。构建失败时先读取诊断涉及的源码文件，再修复并重新提交。"
    )
    input_model = ApplicationWaitForBuildInput
    policy = tool_policy(
        name,
        "read",
        bindable_profiles=LEAD_ONLY,
        callable_profiles=LEAD_ONLY,
        replay=ReplayPolicy.SAFE,
    )

    async def run(self, args: ApplicationWaitForBuildInput, ctx: ToolContext) -> str:
        from application.service import ApplicationService

        if ctx.user_id is None or ctx.workspace_id is None:
            raise AgentException.message("应用开发工具缺少可信用户或工作区")
        db = ctx.require_db()
        _, target = await load_development_context(db, ctx, lock=False)
        build_target = (
            ctx.workspace_id,
            ctx.user_id,
            target.application_id,
            target.application_version_id,
            args.build_id,
        )
        build = await ApplicationService(db).get_draft_build(*build_target)
        if build is None:
            raise AgentException.message(
                "当前应用草稿中不存在该构建",
                status_code=404,
                error_code="application_build_not_found",
            )
        deadline = asyncio.get_running_loop().time() + args.wait_seconds
        next_action = "wait_for_build_again"
        seen_committed = False
        while True:
            async with AsyncSessionLocal() as read_db:
                committed = await ApplicationService(read_db).get_draft_build(*build_target)
            if committed is None:
                if not seen_committed and build.status == "queued":
                    # 同批保存的构建只有执行事务可见，外层提交后 Worker 才能认领。
                    next_action = "wait_for_build_next_tool_batch"
                    break
                raise AgentException.message(
                    "当前应用草稿中不存在该构建", status_code=404,
                    error_code="application_build_not_found",
                )
            seen_committed = True
            build = committed
            if build.status == "succeeded":
                next_action = "continue"
                break
            if build.status == "failed":
                next_action = "inspect_diagnostics"
                break
            remaining = deadline - asyncio.get_running_loop().time()
            if remaining <= 0:
                break
            await asyncio.sleep(min(1.0, remaining))
        diagnostic_data = [
            item.model_dump(mode="json", exclude_none=True) for item in build.diagnostics
        ]
        return json.dumps(
            {
                "build_id": build.id,
                "application_version_id": build.application_version_id,
                "edit_sequence": build.edit_sequence,
                "status": build.status,
                "phase": build.phase,
                "error_code": build.error_code,
                "error_message": build.error_message,
                "diagnostics": diagnostic_data,
                "next_action": next_action,
            },
            ensure_ascii=False,
            default=str,
        )


APPLICATION_DEVELOPMENT_CONTEXT_TOOLS = (
    ApplicationDescribeDraftTool(),
    ApplicationListFilesTool(),
    ApplicationReadFileTool(),
    ApplicationApplyFileChangesTool(),
    ApplicationWaitForBuildTool(),
    *APPLICATION_PREVIEW_CONTEXT_TOOLS,
)
register_context_tools(APPLICATION_DEVELOPMENT_KIND, APPLICATION_DEVELOPMENT_CONTEXT_TOOLS)
