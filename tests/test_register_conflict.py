"""注册撞上唯一索引的翻译：用户名、个人工作区名称与标识冲突是 409 中文业务错误，其他完整性错误原样抛出。

真实 PostgreSQL 上的顺序与并发冲突见 tests/test_http_uow_pg.py。
"""

from types import SimpleNamespace

import pytest
from sqlalchemy.exc import IntegrityError

from auth import service as auth_service_module
from auth.schemas import RegisterRequest
from core.errors import AgentException

# 测试专用假密码，不对应任何真实账号。
FAKE_PASSWORD = "fake-password-123"
PAYLOAD = RegisterRequest(email="alice@example.com", username="alice", password=FAKE_PASSWORD)


def _violation(constraint: str) -> IntegrityError:
    orig = SimpleNamespace(diag=SimpleNamespace(constraint_name=constraint))
    return IntegrityError("INSERT INTO ...", {}, orig)


def _register_raising(monkeypatch: pytest.MonkeyPatch, exc: IntegrityError) -> None:
    def register(self: object, **_: object) -> None:
        raise exc

    monkeypatch.setattr(auth_service_module.AuthService, "register", register)


@pytest.mark.parametrize(
    ("constraint", "message"),
    [
        ("ix_users_username", "用户名已被占用，请换一个用户名重新注册"),
        ("ix_workspaces_slug", "个人工作区标识已被占用（由用户名生成），请换一个用户名重新注册"),
        ("ix_workspaces_name", "个人工作区标识已被占用（由用户名生成），请换一个用户名重新注册"),
    ],
)
def test_identifier_conflicts_become_409(
    monkeypatch: pytest.MonkeyPatch, constraint: str, message: str
) -> None:
    violation = _violation(constraint)
    _register_raising(monkeypatch, violation)

    with pytest.raises(AgentException) as exc_info:
        auth_service_module.register_account(object(), PAYLOAD)

    error = exc_info.value
    assert (error.status_code, error.message, error.details) == (
        409,
        message,
        {"username": "alice"},
    )
    assert error.__cause__ is violation


def test_other_integrity_errors_are_not_translated(monkeypatch: pytest.MonkeyPatch) -> None:
    violation = _violation("ix_users_email")
    _register_raising(monkeypatch, violation)

    with pytest.raises(IntegrityError) as exc_info:
        auth_service_module.register_account(object(), PAYLOAD)

    assert exc_info.value is violation
