"""市场接口：分类、社区上架、平台管理员审核、浏览、安装与升级。

普通接口要求当前工作区的有效成员，写操作由 Service 再校验市场写权限；
审核接口使用 get_current_platform_admin，不看工作区。
"""

from typing import Annotated

from fastapi import APIRouter, Query, Request

from api.deps import CurrentUser, CurrentWorkspaceId, PlatformAdmin, DatabaseSession
from core.responses import ApiResponse, ok
from market import actions as market_actions
from market import service as market_scripts
from market.schemas import (
    ListingKind,
    MarketApproveRequest,
    MarketBrowsePage,
    MarketCategoryResponse,
    MarketInstallResult,
    MarketInstalledTargetResponse,
    MarketListingDetailResponse,
    MarketListingResponse,
    MarketMyListingItem,
    MarketReasonRequest,
    MarketReviewPage,
    MarketSubmitRequest,
    MarketVersionResponse,
    VersionStatus,
)
from market.service import MARKET_CATEGORIES

router = APIRouter()


@router.get(
    "/categories",
    summary="查询市场分类",
    response_model=ApiResponse[list[MarketCategoryResponse]],
)
async def list_categories(request: Request, current_user: CurrentUser, workspace_id: CurrentWorkspaceId):
    categories: list[MarketCategoryResponse] = []
    for key, label in MARKET_CATEGORIES.items():
        categories.append(MarketCategoryResponse(key=key, label=label))
    return ok(categories, request)


# ---------- 社区上架 ----------


@router.post(
    "/submissions",
    summary="提交上架申请或新版本",
    response_model=ApiResponse[MarketVersionResponse],
)
async def submit(
    payload: MarketSubmitRequest,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    version = await market_scripts.submit_version(
        db, workspace_id, current_user.id, payload
    )
    return ok(version, request)


@router.post(
    "/versions/{version_id}/withdraw",
    summary="撤回待审版本",
    response_model=ApiResponse[MarketVersionResponse],
)
async def withdraw_version(
    version_id: int,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    version = await market_scripts.withdraw_version(
        db, workspace_id, current_user.id, version_id
    )
    return ok(version, request)


@router.post(
    "/listings/{listing_id}/delist",
    summary="作者下架条目",
    response_model=ApiResponse[MarketListingResponse],
)
async def delist_listing(
    listing_id: int,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    listing = await market_scripts.delist_listing(
        db, workspace_id, current_user.id, listing_id
    )
    return ok(listing, request)


@router.post(
    "/listings/{listing_id}/relist",
    summary="作者重新上架条目",
    response_model=ApiResponse[MarketListingResponse],
)
async def relist_listing(
    listing_id: int,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    listing = await market_scripts.relist_listing(
        db, workspace_id, current_user.id, listing_id
    )
    return ok(listing, request)


@router.get(
    "/mine",
    summary="查询当前工作区的上架条目及全部版本",
    response_model=ApiResponse[list[MarketMyListingItem]],
)
async def list_my_listings(
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    items = await market_scripts.list_my_listings(db, workspace_id, current_user.id)
    return ok(items, request)


@router.get(
    "/mine/by-source",
    summary="按源 Agent 或 Skill 查询当前工作区的上架条目",
    response_model=ApiResponse[MarketMyListingItem],
)
async def get_my_listing_by_source(
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    kind: Annotated[ListingKind, Query()],
    source_id: Annotated[int, Query(gt=0)],
    *, db: DatabaseSession,
):
    # 没有条目是正常情况（前端据此显示「申请上架」），data 返回 null，不报 404。
    item = await market_scripts.read_my_listing_by_source(
        db, workspace_id, current_user.id, kind, source_id
    )
    return ok(item, request)


# ---------- 平台管理员审核 ----------


@router.get(
    "/admin/versions",
    summary="平台管理员查询待审版本",
    response_model=ApiResponse[MarketReviewPage],
)
async def list_versions_for_review(
    request: Request,
    admin_user: PlatformAdmin,
    status: Annotated[VersionStatus, Query()] = "pending",
    limit: int = Query(default=20, ge=1, le=100),
    offset: int = Query(default=0, ge=0),
    *, db: DatabaseSession,
):
    page = await market_scripts.list_versions_for_review(db, status, limit, offset)
    return ok(page, request)


@router.post(
    "/admin/versions/{version_id}/approve",
    summary="平台管理员审核通过",
    response_model=ApiResponse[MarketVersionResponse],
)
async def approve_version(
    db: DatabaseSession,
    version_id: int,
    request: Request,
    admin_user: PlatformAdmin,
    payload: MarketApproveRequest | None = None,
):
    # 审核意见可不填，请求体也可以整个省略。
    comment = None
    if payload is not None:
        comment = payload.comment
    version = await market_actions.approve_version(db, admin_user.id, version_id, comment)
    return ok(version, request)


@router.post(
    "/admin/versions/{version_id}/reject",
    summary="平台管理员驳回",
    response_model=ApiResponse[MarketVersionResponse],
)
async def reject_version(
    version_id: int,
    payload: MarketReasonRequest,
    request: Request,
    admin_user: PlatformAdmin,
    *, db: DatabaseSession,
):
    version = await market_scripts.reject_version(
        db, admin_user.id, version_id, payload.reason
    )
    return ok(version, request)


@router.post(
    "/admin/listings/{listing_id}/remove",
    summary="平台管理员强制下架",
    response_model=ApiResponse[MarketListingResponse],
)
async def remove_listing(
    listing_id: int,
    payload: MarketReasonRequest,
    request: Request,
    admin_user: PlatformAdmin,
    *, db: DatabaseSession,
):
    listing = await market_scripts.remove_listing(
        db, admin_user.id, listing_id, payload.reason
    )
    return ok(listing, request)


# ---------- 浏览 ----------


@router.get(
    "/listings",
    summary="分页浏览条目：默认只有已上架的，按已安装筛选时含已下架的",
    response_model=ApiResponse[MarketBrowsePage],
)
async def list_listings(
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    kind: Annotated[ListingKind | None, Query()] = None,
    category: str | None = Query(default=None, max_length=32),
    keyword: str | None = Query(default=None, max_length=128),
    installed: bool | None = Query(default=None, description="按当前工作区是否有有效安装筛选"),
    has_update: bool | None = Query(default=None, description="按是否已安装且有新版本筛选"),
    is_official: bool | None = Query(default=None, description="按是否官方条目筛选"),
    limit: int = Query(default=20, ge=1, le=100),
    offset: int = Query(default=0, ge=0),
    *, db: DatabaseSession,
):
    page = await market_scripts.list_listings(
        db,
        workspace_id,
        current_user.id,
        {
            "kind": kind,
            "category": category,
            "keyword": keyword,
            "limit": limit,
            "offset": offset,
            "installed": installed,
            "has_update": has_update,
            "is_official": is_official,
        },
    )
    return ok(page, request)


@router.get(
    "/listings/{listing_id}",
    summary="查询条目详情和安装预览",
    response_model=ApiResponse[MarketListingDetailResponse],
)
async def get_listing_detail(
    db: DatabaseSession,
    listing_id: int,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
):
    detail = await market_actions.get_listing_detail(
        db, read,
        workspace_id,
        current_user.id,
        listing_id,
        is_platform_admin=current_user.is_platform_admin,
    )
    return ok(detail, request)


# ---------- 安装与升级 ----------


@router.get(
    "/installs/by-target",
    summary="查询当前工作区的 Agent 或 Skill 是否从市场安装",
    response_model=ApiResponse[MarketInstalledTargetResponse],
)
async def get_install_by_target(
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    kind: Annotated[ListingKind, Query()],
    target_id: Annotated[int, Query(gt=0)],
    *, db: DatabaseSession,
):
    # 不是从市场装来的是正常情况（前端据此显示「申请上架」），data 返回 null，不报 404。
    installed_from = await market_scripts.read_install_by_target(
        db, workspace_id, current_user.id, kind, target_id
    )
    return ok(installed_from, request)


@router.post(
    "/listings/{listing_id}/install",
    summary="安装条目到当前工作区",
    response_model=ApiResponse[MarketInstallResult],
)
async def install_listing(
    db: DatabaseSession,
    listing_id: int,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
):
    result = await market_actions.install_listing(db, workspace_id, current_user.id, listing_id)
    return ok(result, request)


@router.post(
    "/listings/{listing_id}/upgrade",
    summary="把已安装的条目升级到当前版本",
    response_model=ApiResponse[MarketInstallResult],
)
async def upgrade_listing(
    db: DatabaseSession,
    listing_id: int,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
):
    result = await market_actions.upgrade_listing(db, workspace_id, current_user.id, listing_id)
    return ok(result, request)
