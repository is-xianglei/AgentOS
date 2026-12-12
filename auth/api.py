from fastapi import APIRouter, status

from api.deps import CurrentUser, DatabaseSession
from auth import service as auth_scripts
from auth.actions import issue_tokens, read_refresh_token
from auth.schemas import (
    AuthResponse,
    LoginRequest,
    RefreshTokenRequest,
    RegisterRequest,
    SwitchWorkspaceRequest,
    TokenResponse,
)

router = APIRouter()


@router.post("/register", response_model=AuthResponse, status_code=status.HTTP_201_CREATED)
async def register(
    payload: RegisterRequest,
    *, db: DatabaseSession,
):
    """用户注册"""
    account = await auth_scripts.register_account(db, payload)
    tokens = issue_tokens(account.user, account.workspace_id)

    return AuthResponse(
        user=account.user,
        workspace_id=account.workspace_id,
        access_token=tokens.access_token,
        refresh_token=tokens.refresh_token,
    )


@router.post("/login", response_model=AuthResponse)
async def login(
    payload: LoginRequest,
    *, db: DatabaseSession,
):
    """用户登录"""
    account = await auth_scripts.login_account(db, payload)
    tokens = issue_tokens(account.user, account.workspace_id)

    return AuthResponse(
        user=account.user,
        workspace_id=account.workspace_id,
        access_token=tokens.access_token,
        refresh_token=tokens.refresh_token,
    )


@router.post("/refresh", response_model=TokenResponse)
async def refresh_token(
    payload: RefreshTokenRequest,
    *, db: DatabaseSession,
):
    """刷新 Access Token；Refresh Token 原样返回、不轮换。"""
    claims = read_refresh_token(payload.refresh_token)
    account = await auth_scripts.refresh_account(db, claims.user_id, claims.workspace_id)
    tokens = issue_tokens(account.user, account.workspace_id)

    return TokenResponse(
        access_token=tokens.access_token,
        refresh_token=payload.refresh_token,
    )


@router.post("/switch-workspace", response_model=TokenResponse)
async def switch_workspace(
    payload: SwitchWorkspaceRequest,
    current_user: CurrentUser,
    *, db: DatabaseSession,
):
    """切换工作区并重新生成 Token"""
    account = await auth_scripts.switch_account_workspace(
        db, current_user.id, payload.workspace_id
    )
    tokens = issue_tokens(account.user, account.workspace_id)

    return TokenResponse(
        access_token=tokens.access_token,
        refresh_token=tokens.refresh_token,
    )
