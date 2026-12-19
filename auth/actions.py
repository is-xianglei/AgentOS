"""认证的动作层：签发与校验 JWT。

令牌是认证边界的协议动作，不是数据操作，也不属于事务：调用方先在这里验签取出 claims，再查库；
查库得到用户与工作区后，再在这里签名。数据层（auth/service.py）因此不导入 jwt，
PyJWT 自带发 HTTP 的 PyJWKClient，不能进数据层的第三方白名单（R1）。
"""

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID, uuid4

import jwt

from auth.schemas import UserInfo
from core.config import settings
from core.errors import AgentException


@dataclass(frozen=True)
class TokenPair:
    """一次签发的 Access Token 与 Refresh Token。"""

    access_token: str
    refresh_token: str
    refresh_jti: str
    refresh_expires_at: datetime


@dataclass(frozen=True)
class RefreshClaims:
    """Refresh Token 续签时使用的身份与工作区。"""

    user_id: UUID
    workspace_id: UUID | None
    jti: str
    expires_at: datetime


def _decode(
    token: str,
    *,
    expired: str,
    invalid: str,
    status_code: int | None = None,
) -> dict[str, Any]:
    """验签并解码；过期与其他无效分别报给定文案。"""
    try:
        return jwt.decode(
            token,
            settings.jwt_secret_key,
            algorithms=[settings.jwt_algorithm],
        )
    except jwt.ExpiredSignatureError as exc:
        raise AgentException.message(expired, status_code=status_code) from exc
    except jwt.InvalidTokenError as exc:
        raise AgentException.message(invalid, status_code=status_code) from exc


def _read_user_id(
    payload: dict[str, Any],
    invalid: str,
    *,
    status_code: int | None = None,
) -> UUID:
    user_id = payload.get("sub")
    if not isinstance(user_id, str):
        raise AgentException.message(invalid, status_code=status_code)
    try:
        return UUID(user_id)
    except ValueError as exc:
        raise AgentException.message(invalid, status_code=status_code) from exc


def read_access_token(token: str) -> UUID:
    """校验 Access Token 的签名、有效期与类型，返回用户 ID；用户状态由调用方随后查库校验。"""
    payload = _decode(token, expired="Token 已过期", invalid="无效的 Token")
    if payload.get("type") != "access":
        raise AgentException.message("无效的 Token 类型")
    return _read_user_id(payload, "无效的 Token")


def access_token_workspace_id(token: str) -> UUID:
    """从 Access Token 取当前工作区；签名无效、过期或缺少工作区时返回 403。"""
    payload = _decode(
        token,
        expired="Token 无效或已过期",
        invalid="Token 无效或已过期",
        status_code=401,
    )
    workspace_id = payload.get("workspace_id")
    if not isinstance(workspace_id, str):
        raise AgentException.message("请先接受邀请并切换到工作区", status_code=403)
    try:
        return UUID(workspace_id)
    except ValueError as exc:
        raise AgentException.message("Token 工作区无效", status_code=401) from exc


def read_refresh_token(token: str) -> RefreshClaims:
    """校验 Refresh Token 的签名、有效期与类型，返回换发要用的 claims。"""
    payload = _decode(
        token,
        expired="Refresh Token 已过期",
        invalid="无效的 Refresh Token",
        status_code=401,
    )
    if payload.get("type") != "refresh":
        raise AgentException.message("无效的 Token 类型", status_code=401)
    jti = payload.get("jti")
    if not isinstance(jti, str):
        raise AgentException.message("无效的 Refresh Token", status_code=401)
    try:
        UUID(jti)
    except ValueError as exc:
        raise AgentException.message("无效的 Refresh Token", status_code=401) from exc
    expires_at_value = payload.get("exp")
    if not isinstance(expires_at_value, (int, float)):
        raise AgentException.message("无效的 Refresh Token", status_code=401)
    workspace_id = payload.get("workspace_id")
    claimed_workspace_id = None
    if workspace_id is not None:
        if not isinstance(workspace_id, str):
            raise AgentException.message("无效的 Refresh Token", status_code=401)
        try:
            claimed_workspace_id = UUID(workspace_id)
        except ValueError as exc:
            raise AgentException.message("无效的 Refresh Token", status_code=401) from exc
    try:
        expires_at = datetime.fromtimestamp(expires_at_value, UTC)
    except (OverflowError, OSError, ValueError) as exc:
        raise AgentException.message("无效的 Refresh Token", status_code=401) from exc
    return RefreshClaims(
        user_id=_read_user_id(payload, "无效的 Refresh Token", status_code=401),
        workspace_id=claimed_workspace_id,
        jti=jti,
        expires_at=expires_at,
    )


def _sign(payload: dict[str, Any]) -> str:
    return jwt.encode(payload, settings.jwt_secret_key, algorithm=settings.jwt_algorithm)


# 两种 claims 只差 workspace_id，刻意按分支各自写全，便于逐字段核对签发内容。
def issue_tokens(user: UserInfo, workspace_id: UUID | None) -> TokenPair:
    """签发一对 Token；workspace_id 为 None 只用于用户没有任何有效工作区的情况。

    后续请求以 workspace_id claim 作为当前工作区，调用方签发前须已确认成员身份。
    """
    now = datetime.now(UTC)
    access_expires = now + timedelta(
        minutes=settings.jwt_access_token_expire_minutes,
    )
    refresh_expires = now + timedelta(days=settings.jwt_refresh_token_expire_days)
    refresh_jti = str(uuid4())
    if workspace_id is None:
        access_payload = {
            "sub": str(user.id),
            "email": user.email,
            "username": user.username,
            "type": "access",
            "exp": access_expires,
            "iat": now,
        }
        refresh_payload = {
            "sub": str(user.id),
            "type": "refresh",
            "jti": refresh_jti,
            "exp": refresh_expires,
            "iat": now,
        }
    else:
        access_payload = {
            "sub": str(user.id),
            "email": user.email,
            "username": user.username,
            "workspace_id": str(workspace_id),
            "type": "access",
            "exp": access_expires,
            "iat": now,
        }
        refresh_payload = {
            "sub": str(user.id),
            "workspace_id": str(workspace_id),
            "type": "refresh",
            "jti": refresh_jti,
            "exp": refresh_expires,
            "iat": now,
        }
    return TokenPair(
        access_token=_sign(access_payload),
        refresh_token=_sign(refresh_payload),
        refresh_jti=refresh_jti,
        refresh_expires_at=refresh_expires,
    )
