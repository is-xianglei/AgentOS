from typing import Annotated, Any
from uuid import UUID

from fastapi import APIRouter, File, Query, Request, Response, UploadFile
from sqlalchemy.ext.asyncio import AsyncSession

from api.deps import CurrentUser, CurrentWorkspaceId, DatabaseSession
from api.pagination import PageLimit, PageOffset
from core.errors import AgentException
from core.responses import ApiResponse, ErrorBody, PageResponse, ok
from skill import actions as skill_actions
from skill import service as skill_scripts
from skill.schemas import (
    SkillCreateRequest,
    SkillDetailResponse,
    SkillEnabledRequest,
    SkillResponse,
    SkillUpdateRequest,
    SkillUploadResult,
    SkillValidateResult,
)

router = APIRouter()
SkillZipFile = Annotated[UploadFile, File(description="skill 的 zip 打包文件")]
SkillZipFiles = Annotated[list[UploadFile] | None, File(description="skill 的 zip 打包文件")]
ValidateZipFile = Annotated[UploadFile, File(description="待预检的 skill zip 打包文件")]

# 上传 zip 大小上限(字节):8MB,对齐官方 Agent Skills 规范。
_MAX_BUNDLE_BYTES = 8 * 1024 * 1024
_MAX_BATCH_UPLOAD_FILES = 100


def _check_bundle_size(data: bytes) -> bytes:
    """校验上传的 zip 体积不超过上限，通过时原样返回。"""
    if len(data) > _MAX_BUNDLE_BYTES:
        raise AgentException.message(
            f"bundle 体积超过上限 {_MAX_BUNDLE_BYTES} 字节({len(data)})",
            status_code=400,
        )
    return data


def _upload_error(exc: AgentException) -> ErrorBody:
    return ErrorBody(
        error_code=exc.error_code,
        message=exc.message,
        details=exc.details,
    )


async def _upload_skill_batch(
    db: AsyncSession,
    workspace_id: UUID,
    actor_user_id: UUID,
    files: list[UploadFile],
) -> list[SkillUploadResult]:
    """逐文件上传 Skill；每项在独立 savepoint 内写入，业务失败不污染其它文件。"""
    results: list[SkillUploadResult] = []
    for file in files:
        filename = file.filename or ""
        try:
            data = _check_bundle_size(await file.read(_MAX_BUNDLE_BYTES + 1))
            async with db.begin_nested():
                skill = await skill_actions.create_from_zip(
                    db,
                    workspace_id,
                    actor_user_id,
                    data,
                )
        except AgentException as exc:
            results.append(SkillUploadResult(filename=filename, error=_upload_error(exc)))
        else:
            results.append(SkillUploadResult(filename=filename, skill=skill))
    return results


@router.post(
    "/upload",
    summary="批量上传 zip 新建 skill(逐文件返回结果)",
    response_model=ApiResponse[list[SkillUploadResult]],
)
async def upload_skill(
    db: DatabaseSession,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    files: SkillZipFiles = None,
    file: SkillZipFile | None = None,
):
    """兼容旧的 ``file`` 字段，同时接受新的 ``files`` 多值字段。"""
    upload_files = list(files or [])
    if file is not None:
        upload_files.append(file)
    if not upload_files:
        raise AgentException.message("至少上传一个 skill zip 文件", status_code=422)
    if len(upload_files) > _MAX_BATCH_UPLOAD_FILES:
        raise AgentException.message(
            f"一次最多上传 {_MAX_BATCH_UPLOAD_FILES} 个 skill zip 文件",
            status_code=422,
        )
    # 整批先校验写权限。权限失败属于请求级错误，不应被包装成某个文件的失败项。
    await skill_scripts.check_write_access(db, workspace_id, current_user.id)
    data = await _upload_skill_batch(db, workspace_id, current_user.id, upload_files)
    return ok(data, request)


@router.post(
    "/validate",
    summary="预检 skill bundle(不落库)",
    response_model=ApiResponse[SkillValidateResult],
)
async def validate_skill(
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    file: ValidateZipFile,
):
    data = _check_bundle_size(await file.read())
    return ok(skill_actions.validate_zip(data), request)


@router.post(
    "",
    summary="JSON 新建 skill(服务端拼 SKILL.md,同名有效 skill 返回 409)",
    response_model=ApiResponse[SkillResponse],
)
async def create_skill(
    db: DatabaseSession,
    payload: SkillCreateRequest,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
):
    skill = await skill_actions.create_from_fields(
        db, workspace_id,
        current_user.id,
        **payload.model_dump(),
    )
    return ok(skill, request)


@router.get(
    "",
    summary="分页查询 Skill 列表",
    response_model=ApiResponse[PageResponse[SkillResponse]],
)
async def list_skills(
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    keyword: str | None = Query(default=None, max_length=128),
    is_enabled: bool | None = Query(default=None),
    limit: PageLimit = 50,
    offset: PageOffset = 0,
    *, db: DatabaseSession,
):
    skills = await skill_scripts.list_skills(
        db,
        workspace_id,
        keyword=keyword,
        is_enabled=is_enabled,
        limit=limit,
        offset=offset,
    )
    return ok(skills, request)


@router.get(
    "/{skill_id}",
    summary="查询 skill 详情(含 frontmatter、附属文件清单、正文)",
    response_model=ApiResponse[SkillDetailResponse],
)
async def get_skill(
    db: DatabaseSession,
    skill_id: UUID,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
):
    detail = await skill_actions.get_detail(db, workspace_id, skill_id)
    return ok(detail, request)


@router.put(
    "/{skill_id}",
    summary="JSON 更新 skill(name 不可改,可选字段缺省保留原值,保留附属文件)",
    response_model=ApiResponse[SkillResponse],
)
async def update_skill(
    db: DatabaseSession,
    skill_id: UUID,
    payload: SkillUpdateRequest,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
):
    if "is_enabled" in payload.model_fields_set and payload.is_enabled is None:
        raise AgentException.message("is_enabled 不能设置为空", status_code=400)
    fields = payload.model_dump(exclude={"is_enabled"})
    skill = await skill_actions.update_from_fields(
        db, workspace_id,
        skill_id,
        current_user.id,
        **fields,
    )
    if payload.is_enabled is not None:
        skill = await skill_scripts.set_skill_enabled(
            db,
            workspace_id,
            skill_id,
            current_user.id,
            payload.is_enabled,
        )
    return ok(skill, request)


@router.put(
    "/{skill_id}/bundle",
    summary="用 zip 覆盖指定 skill(SKILL.md 的 name 须与记录一致)",
    response_model=ApiResponse[SkillResponse],
)
async def replace_skill_bundle(
    db: DatabaseSession,
    skill_id: UUID,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    file: SkillZipFile,
):
    data = _check_bundle_size(await file.read())
    skill = await skill_actions.replace_from_zip(
        db, workspace_id,
        skill_id,
        current_user.id,
        data,
    )
    return ok(skill, request)


@router.patch(
    "/{skill_id}/enabled",
    summary="启用或禁用 skill(agent 绑定保留)",
    response_model=ApiResponse[SkillResponse],
)
async def set_skill_enabled(
    skill_id: UUID,
    payload: SkillEnabledRequest,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    skill = await skill_scripts.set_skill_enabled(
        db, workspace_id, skill_id, current_user.id, payload.enabled
    )
    return ok(skill, request)


@router.get(
    "/{skill_id}/export",
    summary="导出 skill 为 zip(可直接重新上传)",
    response_class=Response,
    responses={200: {"content": {"application/zip": {}}}},
)
async def export_skill(
    db: DatabaseSession,
    skill_id: UUID,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
) -> Response:
    archive = await skill_actions.export_zip(db, workspace_id, skill_id)
    # 与 SSE 一样属于统一响应外壳的例外:二进制下载无法套 {data, error, request_id}。
    return Response(
        content=archive.data,
        media_type="application/zip",
        headers={"Content-Disposition": f'attachment; filename="{archive.name}.zip"'},
    )


@router.delete(
    "/{skill_id}",
    summary="软删除 skill(同时清除 agent 绑定和市场安装关联)",
    response_model=ApiResponse[dict[str, Any]],
)
async def delete_skill(
    skill_id: UUID,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    deleted = await skill_scripts.delete_skill(db, workspace_id, skill_id, current_user.id)
    return ok({"deleted": deleted}, request)
