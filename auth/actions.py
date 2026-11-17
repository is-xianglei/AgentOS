"""认证的动作层：签发与校验 JWT（docs/short-transaction-design.md §3.1）。

令牌是认证边界的协议动作，不是数据操作，也不属于事务：调用方先在这里验签取出 claims，再查库；
查库得到用户与工作区后，再在这里签名。数据层（auth/service.py）因此不导入 jwt，
PyJWT 自带发 HTTP 的 PyJWKClient，不能进数据层的第三方白名单（R1）。
"""

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

import jwt

from core.config import settings
from core.errors import AgentException
from user.models import UserRecord


@dataclass(frozen=True)
class TokenPair:
    """一次签发的 Access Token 与 Refresh Token。"""

    access_token: str
    refresh_token: str


@dataclass(frozen=True)
class RefreshClaims:
    """Refresh Token 里换发要用的 claims；workspace_id 为 None 表示升级前签发的、不带工作区的 Token。"""

    user_id: int
    workspace_id: int | None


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


def read_access_token(token: str) -> int:
    """校验 Access Token 的签名、有效期与类型，返回用户 ID；用户状态由调用方随后查库校验。"""
    payload = _decode(token, expired="Token 已过期", invalid="无效的 Token")
    if payload.get("type") != "access":
        raise AgentException.message("无效的 Token 类型")
    return int(payload.get("sub"))


def access_token_workspace_id(token: str) -> int:
    """从 Access Token 取当前工作区；签名无效、过期或缺少有效工作区一律 401。"""
    payload = _decode(
        token,
        expired="Token 无效或已过期",
        invalid="Token 无效或已过期",
        status_code=401,
    )
    # 用 type() 而非 isinstance，避免 JSON 里的 true/false 被当作工作区 ID 1/0。
    workspace_id = payload.get("workspace_id")
    if type(workspace_id) is not int:
        raise AgentException.message("Token 中缺少有效的工作区", status_code=401)
    return workspace_id


def read_refresh_token(token: str) -> RefreshClaims:
    """校验 Refresh Token 的签名、有效期与类型，返回换发要用的 claims。"""
    payload = _decode(token, expired="Refresh Token 已过期", invalid="无效的 Refresh Token")
    if payload.get("type") != "refresh":
        raise AgentException.message("无效的 Token 类型")
    workspace_id = payload.get("workspace_id")
    return RefreshClaims(
        user_id=int(payload.get("sub")),
        workspace_id=workspace_id if type(workspace_id) is int else None,
    )


def _sign(payload: dict[str, Any]) -> str:
    return jwt.encode(payload, settings.jwt_secret_key, algorithm=settings.jwt_algorithm)


# 两种 claims 只差 workspace_id，刻意按分支各自写全，便于逐字段核对签发内容。
def issue_tokens(user: UserRecord, workspace_id: int | None) -> TokenPair:
    """签发一对 Token；workspace_id 为 None 只用于用户没有任何有效工作区的情况。

    后续请求以 workspace_id claim 作为当前工作区，调用方签发前须已确认成员身份。
    """
    access_expires = datetime.now(UTC) + timedelta(
        minutes=settings.jwt_access_token_expire_minutes,
    )
    refresh_expires = datetime.now(UTC) + timedelta(days=settings.jwt_refresh_token_expire_days)
    if workspace_id is None:
        access_payload = {
            "sub": str(user.id),
            "email": user.email,
            "username": user.username,
            "type": "access",
            "exp": access_expires,
            "iat": datetime.now(UTC),
        }
        refresh_payload = {
            "sub": str(user.id),
            "type": "refresh",
            "exp": refresh_expires,
            "iat": datetime.now(UTC),
        }
    else:
        access_payload = {
            "sub": str(user.id),
            "email": user.email,
            "username": user.username,
            "workspace_id": workspace_id,
            "type": "access",
            "exp": access_expires,
            "iat": datetime.now(UTC),
        }
        refresh_payload = {
            "sub": str(user.id),
            "workspace_id": workspace_id,
            "type": "refresh",
            "exp": refresh_expires,
            "iat": datetime.now(UTC),
        }
    return TokenPair(access_token=_sign(access_payload), refresh_token=_sign(refresh_payload))
