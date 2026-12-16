"""主 Agent 应用开发上下文的文件读取与整批修订工具。"""

from __future__ import annotations

import io
import json
import stat
import zipfile
from pathlib import PurePosixPath
from typing import Annotated

from pydantic import BaseModel, ConfigDict, Field, StringConstraints

from application.context import (
    APPLICATION_DEVELOPMENT_KIND,
    ApplicationDevelopmentState,
    load_development_context,
)
from authorization.catalog import Permission
from authorization.service import AuthorizationService
from core.errors import AgentException
from harness.domain.tool import LEAD_ONLY, PydanticTool, ReplayPolicy, ToolContext, tool_policy
from session.contexts import register_context_tools
from session.service import SessionService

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
                raise AgentException.message("应用源码解压后超过大小或文件数量限制", status_code=422)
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
                    raise AgentException.message("应用文件超过 2 MiB", {"path": path}, status_code=413)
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
            archive.writestr(path, files[path])
    result = stream.getvalue()
    if len(result) > _APPLICATION_SOURCE_LIMIT:
        raise AgentException.message("应用源码超过 32 MiB", status_code=413)
    return result


async def _source_files(
    ctx: ToolContext, permission: Permission = Permission.APPLICATION_READ,
) -> tuple[object, ApplicationDevelopmentState, dict[str, bytes]]:
    from application.service import ApplicationService

    db = ctx.require_db()
    if ctx.user_id is None or ctx.workspace_id is None:
        raise AgentException.message("应用开发工具缺少可信用户或工作区")
    await AuthorizationService(db).require(ctx.workspace_id, ctx.user_id, permission)
    context, state = await load_development_context(db, ctx)
    source = await ApplicationService(db).get_development_source(
        ctx.workspace_id,
        ctx.user_id,
        state.application_id,
        state.base_revision_id,
    )
    target = await ApplicationService(db).get_development_context(
        ctx.workspace_id, ctx.user_id, state.application_id
    )
    if tuple(target.protected_files) != state.protected_files:
        raise AgentException.message(
            "应用固定的受保护文件清单已变化，请重新绑定开发上下文",
            status_code=409,
            error_code="application_context_stale",
        )
    return context, state, _read_archive(source, state.protected_files)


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
        _, _, files = await _source_files(ctx)
        prefix = _archive_path(args.prefix).rstrip("/") + "/" if args.prefix else ""
        paths = sorted(path for path in files if path.startswith(prefix))
        return json.dumps(
            {"files": paths[: args.limit], "total": len(paths), "truncated": len(paths) > args.limit},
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
        _, state, files = await _source_files(ctx)
        path = _checked_path(args.path, state.protected_files)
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
                "path": path,
                "content": segment,
                "total_characters": len(text),
                "next_offset": args.offset + len(segment) if args.offset + len(segment) < len(text) else None,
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
    summary: str = Field(default="", max_length=500)


class ApplicationApplyFileChangesTool(PydanticTool):
    name = "application_apply_file_changes"
    description = (
        "一次性提交当前应用的多文件新增、修改和删除。系统按当前会话基准修订校验并保存完整源码修订，"
        "随后排队构建候选预览。"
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

        if not args.changes and not args.delete_paths:
            raise AgentException.message("至少提供一个文件修改或删除操作")
        if ctx.user_id is None or ctx.workspace_id is None:
            raise AgentException.message("应用开发工具缺少可信用户或工作区")
        if ctx.turn_id is None:
            raise AgentException.message("保存应用源码需要当前会话轮次")
        context, state, files = await _source_files(ctx, Permission.APPLICATION_WRITE)
        changed_paths = [_checked_path(item.path, state.protected_files) for item in args.changes]
        deleted_paths = [_checked_path(path, state.protected_files) for path in args.delete_paths]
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
        source_data = _write_archive(files)
        revision = await ApplicationService(ctx.require_db()).save_development_source(
            ctx.workspace_id,
            ctx.user_id,
            state.application_id,
            state.base_revision_id,
            source_data,
            args.summary,
        )
        updated_state = state.model_copy(update={"base_revision_id": revision.id})
        await SessionService(ctx.require_db()).update_turn_context_state(
            ctx.session_id,
            ctx.turn_id,
            ctx.user_id,
            ctx.workspace_id,
            context.id,
            APPLICATION_DEVELOPMENT_KIND,
            updated_state.model_dump(mode="json"),
        )
        return json.dumps(
            {
                "status": "saved",
                "revision_id": str(revision.id),
                "revision_number": revision.revision_number,
                "changed_paths": changed_paths,
                "deleted_paths": deleted_paths,
                "build_status": "queued",
            },
            ensure_ascii=False,
        )


APPLICATION_DEVELOPMENT_CONTEXT_TOOLS = (
    ApplicationListFilesTool(),
    ApplicationReadFileTool(),
    ApplicationApplyFileChangesTool(),
)
register_context_tools(APPLICATION_DEVELOPMENT_KIND, APPLICATION_DEVELOPMENT_CONTEXT_TOOLS)
