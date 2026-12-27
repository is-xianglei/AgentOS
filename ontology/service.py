"""本体建模域的数据层：本体、领域、版本树、草稿、导入导出；模块末尾是经网关执行的数据库操作。

运行态（实例、开关、映射数据源）属 ontology_runtime 域，本模块不在顶层导入它：运行态反过来要经
OntologyService 读发布快照。需要叠加运行态的读写放在 ontology/workspace.py 与 ontology/release.py。
"""

import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any
from uuid import UUID

from sqlalchemy import update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from authorization.catalog import Permission
from authorization.service import AuthorizationService
from core.errors import AgentException
from database.integrity import unique_conflicts, violated_constraint
from ontology import snapshot as snap
from ontology.errors import ontology_error
from ontology.models import (
    OntologyDomainRecord,
    OntologyRecord,
    OntologyTrialRunRecord,
    OntologyVersionRecord,
)
from ontology.repository import OntologyRepository
from ontology.schemas import (
    DomainDeleteResult,
    DraftCreateRequest,
    ExportOntologyInfo,
    ImportedVersion,
    OntologyCreateRequest,
    OntologyDeleteResult,
    OntologyDomainCreateRequest,
    OntologyDomainItem,
    OntologyDomainUpdateRequest,
    OntologyExportPackage,
    OntologyImportResult,
    OntologyListItem,
    OntologyPage,
    OntologyUpdateRequest,
    TrialRunItem,
    VersionDeleteResult,
    VersionNodeItem,
    VersionTree,
)
from user.service import UserService
from workspace.service import WorkspaceService

DEFAULT_ICON = "i-lucide-network"
DEFAULT_DOMAIN = "其他"
_LAYOUT_KEY = re.compile(r"^l[12]:")
_VERSION_MAJOR = re.compile(r"^v(\d+)$")



def utc_now() -> datetime:
    return datetime.now(UTC)


async def require_manager(db: AsyncSession, workspace_id: UUID, user_id: UUID, message: str) -> None:
    """非工作区管理员返回 403 ontology_permission_denied；放在脚本最前面，先于读本体与加锁。"""
    member = await WorkspaceService(db).require_active_membership(workspace_id, user_id)
    if not await AuthorizationService(db).allows_member(
        workspace_id, member.id, Permission.ONTOLOGY_MANAGE
    ):
        raise ontology_error("ontology_permission_denied", message)


def iso(value: datetime | None) -> str | None:
    return value.astimezone(UTC).isoformat().replace("+00:00", "Z") if value else None


def next_draft_number(parent_number: str, used: Sequence[str]) -> str:
    """v3 → v3.N：同一父版本下取最大序号 + 1，删除过的编号不复用。"""
    prefix = f"{parent_number}."
    taken = [
        int(tail)
        for tail in (item[len(prefix) :] for item in used if item.startswith(prefix))
        if tail.isdigit()
    ]
    return f"{parent_number}.{max(taken, default=0) + 1}"


def next_release_number(used: Sequence[str]) -> str:
    """发布编号为 v{所有发布的最大主版本号 + 1}；本体出生即有 v0 发布，之后的首个发布是 v1。"""
    majors = [int(match.group(1)) for item in used if (match := _VERSION_MAJOR.match(item))]
    return f"v{max(majors, default=0) + 1}"


def workspace_mode(version: OntologyVersionRecord) -> str:
    if version.node_kind == "release":
        return "release"
    if version.lifecycle_status == "trial_ready":
        return "trial"
    if version.lifecycle_status == "superseded":
        return "archived"
    return "draft"


def revision_of(version: OntologyVersionRecord) -> str:
    return snap.revision_token(version.revision, version.snapshot_hash)


def filter_layout(layout: Mapping[str, Any] | None) -> dict[str, Any]:
    return {key: value for key, value in (layout or {}).items() if _LAYOUT_KEY.match(str(key))}


def _domain_conflicts() -> dict[str, AgentException]:
    return {
        "uq_ontology_domains_active_workspace_name": ontology_error(
            "domain_name_conflict", details={"field": "name"}
        ),
        "uq_ontology_domains_active_workspace_code": ontology_error(
            "domain_code_conflict", details={"field": "code"}
        ),
    }


@dataclass(frozen=True)
class ReleaseRef:
    """当前发布的轻量引用，交给运行态域使用。"""

    ontology_id: UUID
    release_id: UUID
    version_number: str
    published_at: datetime | None
    ontology_name: str


@dataclass(frozen=True)
class SentinelRelease:
    """供后台定时检查使用的当前正式发布。"""

    ontology_id: UUID
    release_id: UUID
    sentinels: tuple[dict[str, Any], ...]


@dataclass(frozen=True)
class ReleaseContract:
    """应用固定的本体结构和当前正式投影，同一版本可共享快照。"""

    ontology_id: UUID
    release_id: UUID
    version_number: str
    snapshot: dict[str, Any]
    current_release_id: UUID | None
    current_snapshot: dict[str, Any] | None


class OntologyService:
    """本体、领域与版本节点的业务入口；工作区隔离由调用方传入的 workspace_id 保证。"""

    def __init__(self, db: AsyncSession):
        self.db = db
        self.repo = OntologyRepository(db)

    # -------------------------------------------------------------- 查找

    async def get_ontology(
        self, workspace_id: UUID, ontology_id: UUID, *, for_update: bool = False
    ) -> OntologyRecord:
        record = await self.repo.get(workspace_id, ontology_id, for_update=for_update)
        if record is None:
            raise ontology_error("ontology_not_found", details={"ontology_id": ontology_id})
        return record

    async def get_ontology_by_id(self, ontology_id: UUID, *, for_update: bool = False) -> OntologyRecord:
        """后台 Worker 用：不按工作区过滤。"""
        record = await self.repo.get_by_id(ontology_id, for_update=for_update)
        if record is None:
            raise ontology_error("ontology_not_found", details={"ontology_id": ontology_id})
        return record

    async def find_ontology_by_id(
        self, ontology_id: UUID, *, for_update: bool = False
    ) -> OntologyRecord | None:
        """后台事件需要区分本体已删除与版本变化时使用。"""
        return await self.repo.get_by_id(ontology_id, for_update=for_update)

    async def list_ontology_records(self, workspace_id: UUID) -> list[OntologyRecord]:
        """返回工作区内的本体记录，供本体运行态域组合网络读模型。"""
        return await self.repo.list_all(workspace_id)

    async def list_ontology_records_by_ids(
        self, ontology_ids: Sequence[UUID] | set[UUID]
    ) -> list[OntologyRecord]:
        """按 ID 批量读取本体记录，供本体运行态域内部编排。"""
        return await self.repo.list_by_ids(ontology_ids)

    async def find_ontology(
        self, workspace_id: UUID, ontology_id: UUID
    ) -> OntologyRecord | None:
        """查找工作区内本体，保留调用方区分缺失记录的能力。"""
        return await self.repo.get(workspace_id, ontology_id)

    async def domain_names(self, domain_ids: Sequence[UUID]) -> dict[UUID, str]:
        """按领域 ID 批量读取领域名，供本体运行态读模型组合使用。"""
        return await self.repo.domain_names(domain_ids)

    async def version_numbers(self, ontology_id: UUID) -> dict[UUID, str]:
        """返回本体版本 ID 到版本号的映射，供运行态日志展示版本标签。"""
        versions = await self.repo.list_versions_light(ontology_id)
        return {item.id: item.version_number for item in versions}

    async def get_version(
        self, ontology: OntologyRecord, version_id: UUID, *, for_update: bool = False
    ) -> OntologyVersionRecord:
        record = await self.repo.get_version(ontology.id, version_id, for_update=for_update)
        if record is None:
            raise ontology_error("version_not_found", details={"version_id": version_id})
        return record

    async def release_owners(
        self,
        workspace_id: UUID,
        *,
        release_ids: Sequence[UUID] | None = None,
        ontology_id: UUID | None = None,
        include_deleted: bool = False,
    ) -> dict[UUID, UUID]:
        """供跨域绑定验证和历史修订查询使用。"""
        if release_ids == []:
            return {}
        return await self.repo.release_owners(
            workspace_id, release_ids=release_ids, ontology_id=ontology_id, include_deleted=include_deleted
        )

    async def release_details(
        self,
        workspace_id: UUID,
        *,
        release_ids: Sequence[UUID] | None = None,
        ontology_id: UUID | None = None,
        include_deleted: bool = False,
    ) -> dict[UUID, ReleaseRef]:
        """按发布版 ID 返回所属本体和版本号。"""
        if release_ids == []:
            return {}
        rows = await self.repo.release_details(
            workspace_id,
            release_ids=release_ids,
            ontology_id=ontology_id,
            include_deleted=include_deleted,
        )
        return {
            release_id: ReleaseRef(
                ontology_id=owner_ontology_id,
                release_id=release_id,
                version_number=version_number,
                published_at=published_at,
                ontology_name=name,
            )
            for release_id, (owner_ontology_id, version_number, name, published_at) in rows.items()
        }

    async def release_contracts(
        self, workspace_id: UUID, release_ids: Sequence[UUID], *, lock: bool = False
    ) -> dict[UUID, ReleaseContract]:
        """按发布版 ID 查找工作区内的本体结构，未就绪的投影没有当前快照。"""
        if not release_ids:
            return {}
        rows = await self.repo.release_contracts(workspace_id, release_ids, lock=lock)
        return {
            pinned.id: ReleaseContract(
                ontology_id=pinned.ontology_id,
                release_id=pinned.id,
                version_number=pinned.version_number,
                snapshot=pinned.snapshot,
                current_release_id=current.id if current else None,
                current_snapshot=current.snapshot if current else None,
            )
            for pinned, current in rows
        }

    async def current_release(self, ontology: OntologyRecord) -> OntologyVersionRecord | None:
        if ontology.current_release_id is None:
            return None
        return await self.repo.get_version(ontology.id, ontology.current_release_id)

    async def current_sentinel_releases(self) -> tuple[SentinelRelease, ...]:
        """没有内置哨兵的发布也可能绑定动态哨兵，保留其发布 ID。"""
        releases = []
        for ontology_id, release_id, items in await self.repo.current_sentinel_definitions():
            definitions = tuple(item for item in items if isinstance(item, dict))
            releases.append(SentinelRelease(ontology_id, release_id, definitions))
        return tuple(releases)

    async def dataset_bindings(self, workspace_id: UUID, dataset_id: UUID) -> list[dict[str, Any]]:
        """引用该数据集的映射：工作区内可编辑草稿与当前发布的快照（docs/data-integration-design.html I8）。

        对象映射看 curated_dataset_id，关系映射看源、目标、边三个数据集；同一本体的同一映射只算一次。
        """
        bindings: dict[tuple[UUID, str], dict[str, Any]] = {}
        for ontology_id, ontology_name, raw in await self.repo.binding_snapshots(workspace_id):
            data = snap.normalize_snapshot(raw)
            for item in data["mappings"]:
                if snap.parse_snapshot_uuid(item.get("curated_dataset_id")) == dataset_id:
                    bindings.setdefault(
                        (ontology_id, str(item.get("id"))),
                        {
                            "ontology_id": ontology_id,
                            "ontology_name": ontology_name,
                            "mapping_id": str(item.get("id")),
                            "kind": "object",
                            "name": str(item.get("entity_class") or item.get("name") or ""),
                        },
                    )
            for item in data["link_mappings"]:
                ids = {
                    snap.parse_snapshot_uuid(item.get(key))
                    for key in ("src_dataset_id", "tgt_dataset_id", "edge_dataset_id")
                }
                if dataset_id in ids:
                    bindings.setdefault(
                        (ontology_id, str(item.get("id"))),
                        {
                            "ontology_id": ontology_id,
                            "ontology_name": ontology_name,
                            "mapping_id": str(item.get("id")),
                            "kind": "link",
                            "name": str(item.get("relation_type") or item.get("name") or ""),
                        },
                    )
        return list(bindings.values())

    async def require_release(
        self, ontology: OntologyRecord, release_id: UUID | None = None
    ) -> OntologyVersionRecord:
        """取当前发布；给了 release_id 时取该发布（只能是本体的发布节点）。"""
        if release_id is not None and release_id != ontology.current_release_id:
            version = await self.repo.get_version(ontology.id, release_id)
            if version is None or version.node_kind != "release":
                raise ontology_error("version_not_found", details={"version_id": release_id})
            return version
        release = await self.current_release(ontology)
        if release is None:
            raise ontology_error("current_release_missing")
        return release

    async def effective_version(self, ontology: OntologyRecord) -> OntologyVersionRecord | None:
        """当前发布，未发布时取最新草稿。"""
        return await self.current_release(ontology) or await self.repo.latest_draft(ontology.id)

    async def release_ref(self, ontology: OntologyRecord, release_id: UUID | None = None) -> ReleaseRef:
        release = await self.require_release(ontology, release_id)
        return ReleaseRef(
            ontology.id, release.id, release.version_number, release.published_at, ontology.name
        )

    async def user_names(self, user_ids: Sequence[UUID | None]) -> dict[UUID, str]:
        ids = sorted({item for item in user_ids if item is not None})
        if not ids:
            return {}
        users = await UserService(self.db).list_users_by_ids(ids)
        return {user.id: user.full_name or user.username for user in users}

    # -------------------------------------------------------------- 领域

    async def resolve_domain(
        self, workspace_id: UUID, name: str, actor_user_id: UUID | None
    ) -> OntologyDomainRecord:
        """新建、导入、改本体时按名称取领域，不存在就创建。

        取到的领域加共享锁到事务结束：并发删除领域会等本体提交后再数引用，不会删掉刚被引用的领域。
        """
        name = name.strip() or DEFAULT_DOMAIN
        domain = await self.repo.find_domain(workspace_id, name, for_share=True)
        if domain is not None:
            return domain
        # 并发新建同名领域时由部分唯一索引兜底；SAVEPOINT 里失败后改为读已存在的那条。
        try:
            async with self.db.begin_nested():
                return await self.repo.create_domain(workspace_id, name, actor_user_id)
        except IntegrityError as exc:
            if violated_constraint(exc) != "uq_ontology_domains_active_workspace_name":
                raise
            existing = await self.repo.find_domain(workspace_id, name, for_share=True)
            if existing is None:
                raise
            return existing

    async def resolve_domain_reference(
        self,
        workspace_id: UUID,
        *,
        domain_name: str | None,
        domain_id: UUID | None,
        actor_user_id: UUID | None,
    ) -> OntologyDomainRecord:
        """按 ID 绑定领域，按名称兼容旧客户端；ID 绑定时不自动创建。"""
        if domain_id is not None:
            domain = await self.repo.get_domain(workspace_id, domain_id, for_share=True)
            if domain is None:
                raise ontology_error("domain_not_found")
            if domain_name is not None and domain_name.strip() != domain.name:
                raise ontology_error(
                    "validation_failed",
                    "领域名称与领域 ID 指向的领域不一致",
                    {"field": "domain_id"},
                )
            return domain
        return await self.resolve_domain(workspace_id, domain_name or DEFAULT_DOMAIN, actor_user_id)

    async def domain_items(self, domains: Sequence[OntologyDomainRecord]) -> list[OntologyDomainItem]:
        names = await self.user_names([item.created_by_user_id for item in domains])
        counts = await self.repo.count_by_domains([item.id for item in domains])
        return [
            OntologyDomainItem(
                id=item.id,
                name=item.name,
                code=item.code,
                description=item.description,
                ontology_count=counts.get(item.id, 0),
                created_by=names.get(item.created_by_user_id, "")
                if item.created_by_user_id is not None
                else "",
                created_at=item.created_at,
                updated_at=item.updated_at,
            )
            for item in domains
        ]

    async def list_domains(self, workspace_id: UUID, search: str | None) -> list[OntologyDomainItem]:
        return await self.domain_items(
            await self.repo.list_domains(workspace_id, (search or "").strip() or None)
        )

    async def _require_domain(
        self, workspace_id: UUID, domain_id: UUID, *, for_update: bool = False
    ) -> OntologyDomainRecord:
        domain = await self.repo.get_domain(workspace_id, domain_id, for_update=for_update)
        if domain is None:
            raise ontology_error("domain_not_found")
        return domain

    async def create_domain(
        self, workspace_id: UUID, actor_user_id: UUID, payload: OntologyDomainCreateRequest
    ) -> OntologyDomainRecord:
        with unique_conflicts(_domain_conflicts()):
            async with self.db.begin_nested():
                return await self.repo.create_domain(
                    workspace_id,
                    payload.name,
                    actor_user_id,
                    description=payload.description,
                    code=payload.code,
                )

    async def update_domain(
        self, workspace_id: UUID, domain_id: UUID, payload: OntologyDomainUpdateRequest
    ) -> OntologyDomainRecord:
        """改名只改领域这一行：本体经 domain_id 引用，列表与详情读出时自然换成新名称。"""
        record = await self._require_domain(workspace_id, domain_id, for_update=True)
        with unique_conflicts(_domain_conflicts()):
            async with self.db.begin_nested():
                if payload.name is not None:
                    record.name = payload.name
                if "code" in payload.model_fields_set:
                    record.code = payload.code
                if payload.description is not None:
                    record.description = payload.description
                await self.db.flush()
                # ``updated_at`` 由数据库的 onupdate 生成。显式刷新，避免异步会话在
                # 组装响应时因访问过期属性触发隐式 IO。
                await self.db.refresh(record, attribute_names=["created_at", "updated_at"])
        return record

    async def delete_domain(self, workspace_id: UUID, domain_id: UUID) -> None:
        """软删除；仍有本体在用时拒绝。

        先拿行锁再数引用：正引用它的本体事务持有共享锁（resolve_domain），提交后这里才数得到。
        """
        record = await self._require_domain(workspace_id, domain_id, for_update=True)
        count = (await self.repo.count_by_domains([record.id])).get(record.id, 0)
        if count:
            raise ontology_error(
                "domain_in_use",
                f"领域「{record.name}」仍被 {count} 个本体使用，请先调整这些本体的领域",
                {"ontology_count": count},
            )
        record.is_deleted = True
        record.deleted_at = utc_now()
        await self.db.flush()

    # -------------------------------------------------------------- 本体

    async def list_items(self, records: Sequence[OntologyRecord]) -> list[OntologyListItem]:
        ids = [item.id for item in records]
        effective = await self.repo.effective_versions_light(ids)
        domains = await self.repo.domain_names([item.domain_id for item in records])
        names = await self.user_names([item.created_by_user_id for item in records])
        items: list[OntologyListItem] = []
        for record in records:
            version = effective.get(record.id)
            stats = dict(version.stats) if version is not None else {}
            release_number = (
                version.version_number
                if version is not None and version.id == record.current_release_id
                else None
            )
            items.append(
                OntologyListItem(
                    id=record.id,
                    name=record.name,
                    domain_id=record.domain_id,
                    domain=domains.get(record.domain_id, ""),
                    description=record.description,
                    icon=record.icon,
                    status=record.status,  # type: ignore[arg-type]
                    version=version.version_number if version is not None else "v0",
                    current_release_id=record.current_release_id,
                    current_release_version=release_number,
                    build_mode=record.build_mode,
                    entity_count=int(stats.get("object_types", 0)),
                    relation_count=int(stats.get("link_types", 0)),
                    action_count=int(stats.get("actions", 0)),
                    function_count=int(stats.get("functions", 0)),
                    sentinel_count=int(stats.get("sentinels", 0)),
                    projection_status=record.projection_status,
                    created_by=names.get(record.created_by_user_id, "")
                    if record.created_by_user_id is not None
                    else "",
                    created_at=record.created_at,
                    updated_at=record.updated_at,
                )
            )
        return items

    async def list_page(
        self,
        workspace_id: UUID,
        *,
        name: str | None,
        domain: str | None,
        page: int,
        page_size: int,
        description: str | None = None,
        keyword: str | None = None,
        domain_id: UUID | None = None,
    ) -> OntologyPage:
        if domain_id is not None and await self.repo.get_domain(workspace_id, domain_id) is None:
            return OntologyPage(items=[], total=0, page=page, page_size=page_size)
        if domain:
            found = await self.repo.find_domain(workspace_id, domain)
            if found is None or (domain_id is not None and found.id != domain_id):
                return OntologyPage(items=[], total=0, page=page, page_size=page_size)
            domain_id = found.id
        records, total = await self.repo.list_page(
            workspace_id,
            name=(name or "").strip() or None,
            description=(description or "").strip() or None,
            keyword=(keyword or "").strip() or None,
            domain_id=domain_id,
            offset=(page - 1) * page_size,
            limit=page_size,
        )
        return OntologyPage(
            items=await self.list_items(records), total=total, page=page, page_size=page_size
        )

    async def detail(self, workspace_id: UUID, ontology_id: UUID) -> OntologyListItem:
        return (await self.list_items([await self.get_ontology(workspace_id, ontology_id)]))[0]

    async def _insert_ontology(
        self,
        workspace_id: UUID,
        actor_user_id: UUID,
        *,
        name: str,
        domain: str | None,
        domain_id: UUID | None,
        description: str,
        icon: str | None,
        build_mode: str,
    ) -> OntologyRecord:
        if await self.repo.name_taken(workspace_id, name):
            raise ontology_error("ontology_name_conflict", f"本体名称「{name}」已存在")
        domain_record = await self.resolve_domain_reference(
            workspace_id,
            domain_name=domain,
            domain_id=domain_id,
            actor_user_id=actor_user_id,
        )
        record = OntologyRecord(
            workspace_id=workspace_id,
            domain_id=domain_record.id,
            name=name,
            description=description,
            icon=icon or DEFAULT_ICON,
            status="draft",
            build_mode=build_mode,
            projection_status="ready",
            created_by_user_id=actor_user_id,
        )
        try:
            async with self.db.begin_nested():
                self.db.add(record)
                await self.db.flush()
        except IntegrityError as exc:
            raise ontology_error("ontology_name_conflict", f"本体名称「{name}」已存在") from exc
        return record

    async def _insert_initial_release(
        self,
        ontology: OntologyRecord,
        actor_user_id: UUID,
        snapshot: Mapping[str, Any],
        layout: Mapping[str, Any] | None,
        label: str,
        description: str,
    ) -> OntologyVersionRecord:
        """本体一出生就有不可变的 v0 发布基线（同参考项目 create_initial_release）。

        新建是空结构，导入是导入包的结构；要改结构就从 v0 分出草稿。v0 没有实例、哨兵和映射，
        不激活运行态。
        """
        now = utc_now()
        normalized = snap.refresh_timestamps(snap.empty_snapshot(), snapshot, iso(now) or "")
        release = await self.repo.add_version(
            ontology_id=ontology.id,
            version_number="v0",
            version_label=label,
            description=description,
            node_kind="release",
            lifecycle_status="released",
            revision=0,
            snapshot=normalized,
            snapshot_hash=snap.snapshot_hash(normalized),
            stats=snap.snapshot_stats(normalized),
            canvas_layout=filter_layout(layout),
            published_at=now,
            created_by_user_id=actor_user_id,
        )
        release.base_release_id = release.id
        ontology.current_release_id = release.id
        ontology.status = "published"
        await self.db.flush()
        await self.db.refresh(ontology)
        return release

    async def create(
        self, workspace_id: UUID, actor_user_id: UUID, payload: OntologyCreateRequest
    ) -> OntologyRecord:
        record = await self._insert_ontology(
            workspace_id,
            actor_user_id,
            name=payload.name,
            domain=payload.domain,
            domain_id=payload.domain_id,
            description=payload.description.strip(),
            icon=payload.icon,
            build_mode=payload.build_mode,
        )
        await self._insert_initial_release(
            record,
            actor_user_id,
            snap.empty_snapshot(),
            None,
            "初始基线",
            "系统创建的完整空结构基线",
        )
        return record

    async def update(
        self,
        workspace_id: UUID,
        ontology_id: UUID,
        actor_user_id: UUID,
        payload: OntologyUpdateRequest,
    ) -> OntologyRecord:
        record = await self.get_ontology(workspace_id, ontology_id, for_update=True)
        fields = payload.model_dump(exclude_unset=True)
        if "name" in fields and fields["name"] is not None:
            name = fields["name"].strip()
            if not name:
                raise ontology_error("validation_failed", "本体名称不能为空")
            if await self.repo.name_taken(workspace_id, name, except_id=record.id):
                raise ontology_error("ontology_name_conflict", f"本体名称「{name}」已存在")
            record.name = name
        if fields.get("domain") or fields.get("domain_id") is not None:
            domain = await self.resolve_domain_reference(
                workspace_id,
                domain_name=fields.get("domain"),
                domain_id=fields.get("domain_id"),
                actor_user_id=actor_user_id,
            )
            record.domain_id = domain.id
        if "description" in fields and fields["description"] is not None:
            record.description = fields["description"]
        if "icon" in fields:
            record.icon = fields["icon"] or DEFAULT_ICON
        if fields.get("status") is not None:
            natural = "published" if record.current_release_id is not None else "draft"
            if fields["status"] not in {"archived", natural}:
                raise ontology_error(
                    "validation_failed",
                    "状态只能在归档与当前状态之间切换，发布要走版本治理",
                    {"allowed": ["archived", natural]},
                )
            record.status = fields["status"]
        try:
            async with self.db.begin_nested():
                await self.db.flush()
                # 数据库生成的更新时间可能使 ORM 属性失效，显式刷新避免异步响应组装
                # 触发隐式查询。
                await self.db.refresh(record, attribute_names=["created_at", "updated_at"])
        except IntegrityError as exc:
            raise ontology_error("ontology_name_conflict") from exc
        return record

    async def soft_delete(self, workspace_id: UUID, ontology_id: UUID) -> OntologyRecord:
        """本体和版本软删除；试跑投影物理删除。运行态由调用方经 ontology_runtime 清掉。"""
        record = await self.get_ontology(workspace_id, ontology_id, for_update=True)
        now = utc_now()
        for version in await self.repo.all_versions(record.id):
            await self.repo.delete_trial_projection(version.id)
        await self.db.execute(
            update(OntologyVersionRecord)
            .where(OntologyVersionRecord.ontology_id == record.id)
            .values(is_deleted=True, deleted_at=now)
        )
        record.current_release_id = None
        record.is_deleted = True
        record.deleted_at = now
        await self.db.flush()
        return record

    # -------------------------------------------------------------- 导入导出

    async def import_package(
        self, workspace_id: UUID, actor_user_id: UUID, package: Mapping[str, Any]
    ) -> tuple[OntologyRecord, OntologyVersionRecord]:
        errors: list[dict[str, str]] = []
        meta = package.get("ontology")
        if not isinstance(meta, Mapping):
            meta = {}
        structure = package.get("structure")
        if not isinstance(structure, Mapping):
            structure = {}
        if package.get("format") != "ontology-structure":
            errors.append(
                {
                    "code": "format_invalid",
                    "message": "不是本体结构导出文件（format 应为 ontology-structure）",
                }
            )
        if not isinstance(meta.get("name"), str) or not meta["name"].strip():
            errors.append({"code": "name_required", "message": "导出包缺少本体名称"})

        def collection(key: str) -> list[Any]:
            value = structure.get(key)
            return list(value) if isinstance(value, list) else []

        if not collection("object_types"):
            errors.append(
                {"code": "object_type_required", "message": "导入的本体至少需要一个对象类型"}
            )
        if errors:
            raise ontology_error(
                "ontology_import_validation_failed",
                f"导入文件中的本体结构未通过校验（{len(errors)} 个错误）",
                {"errors": errors},
            )
        raw = {
            "object_types": collection("object_types"),
            "link_types": collection("link_types"),
            "actions": collection("actions"),
            "functions": collection("functions"),
        }
        layout = (
            package.get("canvas_layout")
            if isinstance(package.get("canvas_layout"), Mapping)
            else None
        )
        rewritten, new_layout, _ = snap.regenerate_ids(raw, layout)
        structural = snap.validate_snapshot(rewritten)
        if structural:
            raise ontology_error(
                "ontology_import_validation_failed",
                f"导入文件中的本体结构未通过校验（{len(structural)} 个错误）",
                {"errors": [{"code": "structure_invalid", **item} for item in structural]},
            )
        base_name = str(meta["name"]).strip()[:120]
        name = base_name
        index = 2
        while await self.repo.name_taken(workspace_id, name):
            name = f"{base_name}（{index}）"
            index += 1
        record = await self._insert_ontology(
            workspace_id,
            actor_user_id,
            name=name,
            domain=str(meta.get("domain") or DEFAULT_DOMAIN)[:64],
            domain_id=None,
            description=str(meta.get("description") or ""),
            icon=str(meta["icon"])[:64] if meta.get("icon") else None,
            build_mode="import",
        )
        source_version = str(meta.get("source_version") or "").strip() or "未知"
        version = await self._insert_initial_release(
            record,
            actor_user_id,
            rewritten,
            new_layout,
            "本地导入基线",
            f"从本地 JSON 导入（源版本 {source_version}）",
        )
        return record, version

    async def export_package(
        self, workspace_id: UUID, ontology_id: UUID, *, version_id: UUID | None = None
    ) -> OntologyExportPackage:
        record = await self.get_ontology(workspace_id, ontology_id)
        if version_id is None:
            version = await self.effective_version(record)
        else:
            version = await self.get_version(record, version_id)
        snapshot = snap.normalize_snapshot(version.snapshot if version is not None else None)
        for collection in ("object_types", "link_types"):
            for element in snapshot[collection]:
                for prop in element.get("properties") or []:
                    if isinstance(prop, dict):
                        prop.pop("data_binding", None)
        names = await self.repo.domain_names([record.domain_id])
        domain = names.get(record.domain_id, "")
        return OntologyExportPackage(
            exported_at=utc_now(),
            ontology=ExportOntologyInfo(
                id=record.id,
                name=record.name,
                domain=domain,
                description=record.description,
                icon=record.icon or DEFAULT_ICON,
                source_version=version.version_number if version is not None else "v0",
                source_status=record.status,
            ),
            structure={
                key: snapshot[key] for key in ("object_types", "link_types", "actions", "functions")
            },
            canvas_layout=filter_layout(version.canvas_layout) if version is not None else None,
        )

    # -------------------------------------------------------------- 版本树与草稿

    def trial_item(self, trial: OntologyTrialRunRecord, names: Mapping[UUID, str]) -> TrialRunItem:
        return TrialRunItem(
            id=trial.id,
            version_id=trial.version_id,
            revision=trial.revision,
            snapshot_hash=trial.snapshot_hash,
            status=trial.status,
            base_release_id=trial.base_release_id,
            dataset_versions=list(trial.dataset_versions or []),
            result=dict(trial.result or {}),
            impact_hash=trial.impact_hash,
            created_by=names.get(trial.created_by_user_id, "")
            if trial.created_by_user_id is not None
            else "",
            created_at=trial.created_at,
            completed_at=trial.completed_at,
        )

    async def version_nodes(self, versions: Sequence[OntologyVersionRecord]) -> list[VersionNodeItem]:
        ids = [item.id for item in versions]
        semantic = await self.repo.semantic_meta(ids)
        trials = await self.repo.latest_trials(ids)
        names = await self.user_names(
            [item.created_by_user_id for item in versions]
            + [item.created_by_user_id for item in trials.values()]
        )
        nodes: list[VersionNodeItem] = []
        for version in versions:
            has_semantic, semantic_revision = semantic.get(version.id, (False, 0))
            trial = trials.get(version.id)
            nodes.append(
                VersionNodeItem(
                    id=version.id,
                    version_number=version.version_number,
                    version_label=version.version_label,
                    description=version.description,
                    parent_version_id=version.parent_version_id,
                    base_release_id=version.base_release_id,
                    promoted_from_id=version.promoted_from_id,
                    node_kind=version.node_kind,
                    lifecycle_status=version.lifecycle_status,
                    revision=version.revision,
                    snapshot_hash=version.snapshot_hash,
                    has_semantic_layer=has_semantic,
                    semantic_revision=semantic_revision,
                    created_by=names.get(version.created_by_user_id, "")
                    if version.created_by_user_id is not None
                    else "",
                    created_at=version.created_at,
                    published_at=version.published_at,
                    latest_trial=self.trial_item(trial, names) if trial is not None else None,
                )
            )
        return nodes

    async def version_tree(self, workspace_id: UUID, ontology_id: UUID) -> VersionTree:
        record = await self.get_ontology(workspace_id, ontology_id)
        versions = await self.repo.list_versions_light(record.id)
        current = next((item for item in versions if item.id == record.current_release_id), None)
        number = current.version_number if current is not None else None
        return VersionTree(
            current_release_id=record.current_release_id,
            current_release_number=number,
            current_release_version=number,
            versions=await self.version_nodes(versions),
        )

    async def create_draft(
        self,
        workspace_id: UUID,
        ontology_id: UUID,
        source_version_id: UUID,
        actor_user_id: UUID,
        payload: DraftCreateRequest,
    ) -> OntologyVersionRecord:
        # 锁本体行：同一本体并发分草稿时编号串行分配，唯一约束兜底。
        record = await self.get_ontology(workspace_id, ontology_id, for_update=True)
        source = await self.get_version(record, source_version_id)
        if payload.recovery_mode == "current_release_trial":
            base_release_id = self._recovery_base(record, source, payload)
        else:
            base_release_id = source.id if source.node_kind == "release" else source.base_release_id
        number = next_draft_number(source.version_number, await self.repo.used_version_numbers(record.id))
        draft = await self.repo.add_version(
            ontology_id=record.id,
            version_number=number,
            version_label=payload.version_label.strip(),
            description=payload.description.strip(),
            node_kind="draft",
            lifecycle_status="editing",
            parent_version_id=source.id,
            base_release_id=base_release_id,
            revision=1,
            snapshot=snap.normalize_snapshot(source.snapshot),
            snapshot_hash=source.snapshot_hash,
            stats=dict(source.stats or {}),
            canvas_layout=dict(source.canvas_layout or {}),
            semantic=dict(source.semantic) if source.semantic else None,
            created_by_user_id=actor_user_id,
        )
        await self.repo.touch(record.id)
        return draft

    @staticmethod
    def _recovery_base(
        record: OntologyRecord, source: OntologyVersionRecord, payload: DraftCreateRequest
    ) -> UUID | None:
        """从历史发布恢复：复制历史快照，但以当前发布作验证基线；客户端确认过的当前发布必须仍是当前发布。"""
        current_id = record.current_release_id
        if source.node_kind != "release" or source.id == current_id:
            raise ontology_error(
                "release_context_changed",
                "安全恢复只能选择非当前的历史发布版本",
                {"current_release_id": current_id},
            )
        expected = payload.expected_current_release_id
        if expected is None:
            raise ontology_error(
                "validation_failed",
                "创建恢复草稿前必须确认当前发布版本",
                {"current_release_id": current_id},
            )
        if expected != current_id:
            raise ontology_error(
                "release_context_changed",
                "当前发布版本已变化，请刷新版本树后重新确认恢复",
                {"expected_current_release_id": expected, "current_release_id": current_id},
            )
        return current_id

    async def delete_draft(
        self, workspace_id: UUID, ontology_id: UUID, version_id: UUID
    ) -> OntologyVersionRecord:
        record = await self.get_ontology(workspace_id, ontology_id, for_update=True)
        version = await self.get_version(record, version_id, for_update=True)
        if version.node_kind != "draft" or version.lifecycle_status not in {
            "editing",
            "trial_ready",
        }:
            raise ontology_error("version_not_deletable", "发布版与已发布的分支不可删除")
        if await self.repo.has_children(version.id):
            raise ontology_error("version_not_deletable", "该版本下还有分支，不能删除")
        if await self.repo.running_trial(version.id) is not None:
            raise ontology_error("version_not_deletable", "该草稿有运行中的试跑，不能删除")
        if len(await self.repo.list_versions_light(record.id)) <= 1:
            raise ontology_error("version_not_deletable", "本体至少保留一个版本")
        await self.repo.delete_trial_projection(version.id)
        version.is_deleted = True
        version.deleted_at = utc_now()
        await self.repo.touch(record.id)
        await self.db.flush()
        return version


# ====================================================================== 脚本


async def list_ontologies(
    db: AsyncSession,
    workspace_id: UUID,
    name: str | None,
    description: str | None,
    keyword: str | None,
    domain: str | None,
    domain_id: UUID | None,
    page: int,
    page_size: int,
) -> OntologyPage:
    return await OntologyService(db).list_page(
        workspace_id,
        name=name,
        description=description,
        keyword=keyword,
        domain=domain,
        domain_id=domain_id,
        page=page,
        page_size=page_size,
    )


async def read_ontology(db: AsyncSession, workspace_id: UUID, ontology_id: UUID) -> OntologyListItem:
    return await OntologyService(db).detail(workspace_id, ontology_id)


async def create_ontology(
    db: AsyncSession, workspace_id: UUID, actor_user_id: UUID, payload: OntologyCreateRequest
) -> OntologyListItem:
    service = OntologyService(db)
    record = await service.create(workspace_id, actor_user_id, payload)
    return (await service.list_items([record]))[0]


async def update_ontology(
    db: AsyncSession,
    workspace_id: UUID,
    ontology_id: UUID,
    actor_user_id: UUID,
    payload: OntologyUpdateRequest,
) -> OntologyListItem:
    service = OntologyService(db)
    record = await service.update(workspace_id, ontology_id, actor_user_id, payload)
    return (await service.list_items([record]))[0]


async def delete_ontology(db: AsyncSession, workspace_id: UUID, ontology_id: UUID) -> OntologyDeleteResult:
    """本体和版本软删除；运行态数据物理删除（长写事务）。Neo4j 投影由动作层在提交后删除。"""
    from ontology_runtime.service import OntologyRuntimeService

    record = await OntologyService(db).soft_delete(workspace_id, ontology_id)
    await OntologyRuntimeService(db).purge_ontology(record.id)
    return OntologyDeleteResult(deleted=True)


async def list_domains(db: AsyncSession, workspace_id: UUID, search: str | None) -> list[OntologyDomainItem]:
    return await OntologyService(db).list_domains(workspace_id, search)


async def create_domain(
    db: AsyncSession, workspace_id: UUID, actor_user_id: UUID, payload: OntologyDomainCreateRequest
) -> OntologyDomainItem:
    service = OntologyService(db)
    record = await service.create_domain(workspace_id, actor_user_id, payload)
    return (await service.domain_items([record]))[0]


async def update_domain(
    db: AsyncSession, workspace_id: UUID, domain_id: UUID, payload: OntologyDomainUpdateRequest
) -> OntologyDomainItem:
    service = OntologyService(db)
    record = await service.update_domain(workspace_id, domain_id, payload)
    return (await service.domain_items([record]))[0]


async def delete_domain(db: AsyncSession, workspace_id: UUID, domain_id: UUID) -> DomainDeleteResult:
    await OntologyService(db).delete_domain(workspace_id, domain_id)
    return DomainDeleteResult(deleted=True)


async def import_ontology(
    db: AsyncSession, workspace_id: UUID, actor_user_id: UUID, package: dict[str, Any]
) -> OntologyImportResult:
    service = OntologyService(db)
    record, version = await service.import_package(workspace_id, actor_user_id, package)
    stats = dict(version.stats or {})
    return OntologyImportResult(
        ontology=(await service.list_items([record]))[0],
        version=ImportedVersion(
            id=version.id,
            version_number=version.version_number,
            version_label=version.version_label,
        ),
        counts={
            key: int(stats.get(key, 0))
            for key in ("object_types", "link_types", "actions", "functions")
        },
    )


async def export_ontology(
    db: AsyncSession, workspace_id: UUID, ontology_id: UUID, *, version_id: UUID | None = None
) -> OntologyExportPackage:
    return await OntologyService(db).export_package(workspace_id, ontology_id, version_id=version_id)


async def read_version_tree(db: AsyncSession, workspace_id: UUID, ontology_id: UUID) -> VersionTree:
    return await OntologyService(db).version_tree(workspace_id, ontology_id)


async def create_draft(
    db: AsyncSession,
    workspace_id: UUID,
    ontology_id: UUID,
    source_version_id: UUID,
    actor_user_id: UUID,
    payload: DraftCreateRequest,
) -> VersionNodeItem:
    service = OntologyService(db)
    draft = await service.create_draft(
        workspace_id, ontology_id, source_version_id, actor_user_id, payload
    )
    return (await service.version_nodes([draft]))[0]


async def delete_draft(
    db: AsyncSession, workspace_id: UUID, ontology_id: UUID, version_id: UUID
) -> VersionDeleteResult:
    version = await OntologyService(db).delete_draft(workspace_id, ontology_id, version_id)
    return VersionDeleteResult(id=version.id, version_number=version.version_number)
