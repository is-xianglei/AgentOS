from typing import Any

from fastapi import APIRouter, Request, Response, status

from api.deps import CurrentUser, DatabaseSession
from auth import service as auth_scripts
from auth.actions import TokenPair, issue_tokens, read_refresh_token
from auth.schemas import (
    AuthResponse,
    LoginRequest,
    RegisterRequest,
    SwitchWorkspaceRequest,
    TokenResponse,
)
from auth.service import SignedInUser
from core.config import settings
from core.errors import AgentException
from core.responses import ApiResponse, ok

router = APIRouter()


def _set_refresh_cookie(response: Response, tokens: TokenPair) -> None:
    """向浏览器写入持久、HttpOnly 的 Refresh Token Cookie。"""
    max_age = settings.jwt_refresh_token_expire_days * 24 * 60 * 60
    response.set_cookie(
        key=settings.jwt_refresh_cookie_name,
        value=tokens.refresh_token,
        max_age=max_age,
        expires=tokens.refresh_expires_at,
        path=settings.jwt_refresh_cookie_path,
        secure=settings.jwt_refresh_cookie_secure,
        httponly=True,
        samesite=settings.jwt_refresh_cookie_samesite,
    )


def _clear_refresh_cookie(response: Response) -> None:
    """清除 Refresh Token Cookie，参数必须与写入时一致。"""
    response.delete_cookie(
        key=settings.jwt_refresh_cookie_name,
        path=settings.jwt_refresh_cookie_path,
        secure=settings.jwt_refresh_cookie_secure,
        httponly=True,
        samesite=settings.jwt_refresh_cookie_samesite,
    )


async def _issue_for_account(
    db: DatabaseSession,
    response: Response,
    account: SignedInUser,
) -> TokenPair:
    tokens = issue_tokens(account.user, account.workspace_id)
    await auth_scripts.create_refresh_session(
        db,
        token=tokens.refresh_token,
        user_id=account.user.id,
        workspace_id=account.workspace_id,
        expires_at=tokens.refresh_expires_at,
    )
    _set_refresh_cookie(response, tokens)
    return tokens


async def _revoke_existing_cookie(db: DatabaseSession, request: Request) -> None:
    previous_token = request.cookies.get(settings.jwt_refresh_cookie_name)
    if previous_token:
        await auth_scripts.revoke_refresh_session(db, previous_token)


@router.post("/register", response_model=AuthResponse, status_code=status.HTTP_201_CREATED)
async def register(
    payload: RegisterRequest,
    response: Response,
    request: Request,
    *,
    db: DatabaseSession,
) -> AuthResponse:
    """用户注册，并通过 HttpOnly Cookie 下发 Refresh Token。"""
    account = await auth_scripts.register_account(db, payload)
    await _revoke_existing_cookie(db, request)
    tokens = await _issue_for_account(db, response, account)

    return AuthResponse(
        user=account.user,
        workspace_id=account.workspace_id,
        access_token=tokens.access_token,
    )


@router.post("/login", response_model=AuthResponse)
async def login(
    payload: LoginRequest,
    response: Response,
    request: Request,
    *,
    db: DatabaseSession,
) -> AuthResponse:
    """用户登录，并通过 HttpOnly Cookie 下发 Refresh Token。"""
    account = await auth_scripts.login_account(db, payload)
    await _revoke_existing_cookie(db, request)
    tokens = await _issue_for_account(db, response, account)

    return AuthResponse(
        user=account.user,
        workspace_id=account.workspace_id,
        access_token=tokens.access_token,
    )


@router.post("/refresh", response_model=TokenResponse)
async def refresh_token(
    request: Request,
    response: Response,
    *,
    db: DatabaseSession,
) -> TokenResponse:
    """从 Cookie 读取并轮换 Refresh Token，旧令牌立即失效。"""
    previous_token = request.cookies.get(settings.jwt_refresh_cookie_name)
    if not previous_token:
        raise AgentException.message("缺少 Refresh Token", status_code=401)

    claims = read_refresh_token(previous_token)
    account = await auth_scripts.refresh_account(db, claims.user_id, claims.workspace_id)
    tokens = issue_tokens(account.user, account.workspace_id)
    await auth_scripts.rotate_refresh_session(
        db,
        previous_token=previous_token,
        replacement_token=tokens.refresh_token,
        user_id=claims.user_id,
        previous_workspace_id=claims.workspace_id,
        workspace_id=account.workspace_id,
        expires_at=tokens.refresh_expires_at,
    )
    _set_refresh_cookie(response, tokens)

    return TokenResponse(access_token=tokens.access_token)


@router.post("/logout", response_model=ApiResponse[dict[str, str]])
async def logout(
    request: Request,
    response: Response,
    *,
    db: DatabaseSession,
) -> dict[str, Any]:
    """撤销当前 Refresh Token 会话并清除浏览器 Cookie。"""
    refresh_token = request.cookies.get(settings.jwt_refresh_cookie_name)
    if refresh_token:
        await auth_scripts.revoke_refresh_session(db, refresh_token)
    _clear_refresh_cookie(response)
    return ok({"message": "已退出登录"}, request)


@router.post("/switch-workspace", response_model=TokenResponse)
async def switch_workspace(
    payload: SwitchWorkspaceRequest,
    response: Response,
    request: Request,
    current_user: CurrentUser,
    *,
    db: DatabaseSession,
) -> TokenResponse:
    """切换工作区并重新生成 Token。"""
    account = await auth_scripts.switch_account_workspace(
        db, current_user.id, payload.workspace_id
    )
    await _revoke_existing_cookie(db, request)
    tokens = await _issue_for_account(db, response, account)

    return TokenResponse(access_token=tokens.access_token)
