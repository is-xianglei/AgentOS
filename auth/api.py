from typing import Annotated

from fastapi import APIRouter, Depends, status
from sqlalchemy.ext.asyncio import AsyncSession

from api.deps import get_current_active_user, get_db
from auth.actions import issue_tokens, read_refresh_token
from auth.schemas import (
    AuthResponse,
    LoginRequest,
    RefreshTokenRequest,
    RegisterRequest,
    SwitchWorkspaceRequest,
    TokenResponse,
    UserInfo,
)
from auth.service import AuthService
from user.models import UserRecord

router = APIRouter()
DatabaseSession = Annotated[AsyncSession, Depends(get_db)]
CurrentUser = Annotated[UserRecord, Depends(get_current_active_user)]


@router.post("/register", response_model=AuthResponse, status_code=status.HTTP_201_CREATED)
async def register(
    payload: RegisterRequest,
    db: DatabaseSession,
):
    """用户注册"""
    account = await db.run_sync(
        lambda sync_db: AuthService(sync_db).register(
            email=payload.email,
            username=payload.username,
            password=payload.password,
            full_name=payload.full_name,
        )
    )
    tokens = issue_tokens(account.user, account.workspace_id)

    return AuthResponse(
        user=UserInfo.model_validate(account.user),
        workspace_id=account.workspace_id,
        access_token=tokens.access_token,
        refresh_token=tokens.refresh_token,
    )


@router.post("/login", response_model=AuthResponse)
async def login(
    payload: LoginRequest,
    db: DatabaseSession,
):
    """用户登录"""
    account = await db.run_sync(
        lambda sync_db: AuthService(sync_db).login(email=payload.email, password=payload.password)
    )
    tokens = issue_tokens(account.user, account.workspace_id)

    return AuthResponse(
        user=UserInfo.model_validate(account.user),
        workspace_id=account.workspace_id,
        access_token=tokens.access_token,
        refresh_token=tokens.refresh_token,
    )


@router.post("/refresh", response_model=TokenResponse)
async def refresh_token(
    payload: RefreshTokenRequest,
    db: DatabaseSession,
):
    """刷新 Access Token；Refresh Token 原样返回、不轮换。"""
    claims = read_refresh_token(payload.refresh_token)
    account = await db.run_sync(
        lambda sync_db: AuthService(sync_db).refresh_account(claims.user_id, claims.workspace_id)
    )
    tokens = issue_tokens(account.user, account.workspace_id)

    return TokenResponse(
        access_token=tokens.access_token,
        refresh_token=payload.refresh_token,
    )


@router.post("/switch-workspace", response_model=TokenResponse)
async def switch_workspace(
    payload: SwitchWorkspaceRequest,
    current_user: CurrentUser,
    db: DatabaseSession,
):
    """切换工作区并重新生成 Token"""
    account = await db.run_sync(
        lambda sync_db: AuthService(sync_db).switch_workspace(current_user.id, payload.workspace_id)
    )
    tokens = issue_tokens(account.user, account.workspace_id)

    return TokenResponse(
        access_token=tokens.access_token,
        refresh_token=tokens.refresh_token,
    )
