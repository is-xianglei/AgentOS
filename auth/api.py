from typing import Annotated

from fastapi import APIRouter, Depends, status
from sqlalchemy.ext.asyncio import AsyncSession

from api.deps import get_current_active_user, get_db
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
    result = await db.run_sync(
        lambda sync_db: AuthService(sync_db).register(
            email=payload.email,
            username=payload.username,
            password=payload.password,
            full_name=payload.full_name,
        )
    )

    return AuthResponse(
        user=UserInfo.model_validate(result["user"]),
        workspace_id=result.get("workspace_id"),
        access_token=result["access_token"],
        refresh_token=result["refresh_token"],
    )


@router.post("/login", response_model=AuthResponse)
async def login(
    payload: LoginRequest,
    db: DatabaseSession,
):
    """用户登录"""
    result = await db.run_sync(
        lambda sync_db: AuthService(sync_db).login(email=payload.email, password=payload.password)
    )

    return AuthResponse(
        user=UserInfo.model_validate(result["user"]),
        workspace_id=result.get("workspace_id"),
        access_token=result["access_token"],
        refresh_token=result["refresh_token"],
    )


@router.post("/refresh", response_model=TokenResponse)
async def refresh_token(
    payload: RefreshTokenRequest,
    db: DatabaseSession,
):
    """刷新 Access Token"""
    result = await db.run_sync(
        lambda sync_db: AuthService(sync_db).refresh_token(payload.refresh_token)
    )

    return TokenResponse(
        access_token=result["access_token"],
        refresh_token=result["refresh_token"],
    )


@router.post("/switch-workspace", response_model=TokenResponse)
async def switch_workspace(
    payload: SwitchWorkspaceRequest,
    current_user: CurrentUser,
    db: DatabaseSession,
):
    """切换工作区并重新生成 Token"""
    result = await db.run_sync(
        lambda sync_db: AuthService(sync_db).switch_workspace(current_user.id, payload.workspace_id)
    )

    return TokenResponse(
        access_token=result["access_token"],
        refresh_token=result["refresh_token"],
    )
