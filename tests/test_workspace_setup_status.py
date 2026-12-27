"""验证工作区首次配置状态的推导规则。"""

import asyncio
from types import SimpleNamespace
from uuid import UUID, uuid7

from sqlalchemy.ext.asyncio import AsyncSession

from model_service.schemas import WorkspaceModelSetupState
from model_service.service import ModelService


class SetupStatusRepository:
    def __init__(self, providers: list[object], roles: list[object]) -> None:
        self.providers = providers
        self.roles = roles

    async def list_providers(self, workspace_id: UUID) -> list[object]:
        return self.providers

    async def list_roles(self, workspace_id: UUID) -> list[object]:
        return self.roles


def read_setup_status(
    providers: list[object], roles: list[object],
) -> WorkspaceModelSetupState:
    service = ModelService(AsyncSession())
    service.repo = SetupStatusRepository(providers, roles)
    return asyncio.run(service.setup_status(uuid7()))


def test_setup_status_requires_an_active_chat_model_and_agent_assignment() -> None:
    status = read_setup_status([], [])

    assert not status.ready
    assert status.model_count == 0
    assert status.missing == ["active_chat_model", "default_chat_model"]


def test_setup_status_requires_agent_assignment_to_an_active_chat_model() -> None:
    provider_id = uuid7()
    provider = SimpleNamespace(
        provider_id=provider_id,
        is_active=True,
        provider_type="chat",
        last_test_status="success",
    )

    status = read_setup_status([provider], [])

    assert not status.ready
    assert status.model_count == 1
    assert status.missing == ["default_chat_model"]


def test_setup_status_requires_successful_connection_test() -> None:
    provider_id = uuid7()
    provider = SimpleNamespace(
        provider_id=provider_id,
        is_active=True,
        provider_type="chat",
        last_test_status="failed",
    )
    role = SimpleNamespace(role_key="agent", provider_id=provider_id)

    status = read_setup_status([provider], [role])

    assert not status.ready
    assert status.missing == ["verified_chat_model"]


def test_setup_status_is_ready_with_a_verified_agent_model() -> None:
    provider_id = uuid7()
    provider = SimpleNamespace(
        provider_id=provider_id,
        is_active=True,
        provider_type="chat",
        last_test_status="success",
    )
    role = SimpleNamespace(role_key="agent", provider_id=provider_id)

    status = read_setup_status([provider], [role])

    assert status.ready
    assert status.model_count == 1
    assert status.missing == []
