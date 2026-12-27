"""按当前用户的可见性解析会话绑定的应用版本。"""

from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession

from application.repository import ApplicationRepository


class ApplicationVersionService:
    def __init__(self, db: AsyncSession) -> None:
        self.repo = ApplicationRepository(db)

    async def session_version_numbers(
        self, workspace_id: UUID, user_id: UUID, version_ids: set[UUID]
    ) -> dict[UUID, str]:
        """批量解析会话关联的版本号，省略尚未设置版本号的草稿。"""
        return await self.repo.visible_version_numbers(workspace_id, user_id, version_ids)

    async def application_id_for_session_version(
        self, workspace_id: UUID, user_id: UUID, version_id: UUID, *, development: bool
    ) -> UUID | None:
        """按会话可见性解析应用，开发绑定只认开发者的草稿，运行绑定只认发布版。"""
        versions = await self.repo.list_visible_session_versions(
            workspace_id, user_id, version_id=version_id
        )
        expected_type = "draft" if development else "release"
        if not versions or versions[0].version_type != expected_type:
            return None
        return versions[0].application_id
