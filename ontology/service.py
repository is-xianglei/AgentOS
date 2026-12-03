"""本体建模域的数据层：本体、领域、版本树、草稿、导入导出；模块末尾是经网关执行的事务脚本。

运行态（实例、开关、映射数据源）属 ontology_runtime 域，本模块不在顶层导入它：运行态反过来要经
OntologyService 读发布快照。需要叠加运行态的读写放在 ontology/workspace.py 与 ontology/release.py。
"""

import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from sqlalchemy import update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from harness.app.uow_port import script_limits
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


# 审批裁决、认领历史实例、发布只给工作区所有者和管理员，同参考项目的 require_admin。
MANAGER_ROLES = frozenset({"owner", "admin"})


def utc_now() -> datetime:
    return datetime.now(UTC)


def require_manager(db: Session, workspace_id: int, user_id: int, message: str) -> None:
    """非工作区管理员返回 403 ontology_permission_denied；放在脚本最前面，先于读本体与加锁。"""
    member = WorkspaceService(db).require_active_membership(workspace_id, user_id)
    if member.role not in MANAGER_ROLES:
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


@dataclass(frozen=True)
class ReleaseRef:
    """当前发布的轻量引用，交给运行态域使用。"""

    ontology_id: int
    release_id: int
    version_number: str
    published_at: datetime | None


class OntologyService:
    """本体、领域与版本节点的业务入口；工作区隔离由调用方传入的 workspace_id 保证。"""

    def __init__(self, db: Session):
        self.db = db
        self.repo = OntologyRepository(db)

    # -------------------------------------------------------------- 查找

    def get_ontology(
        self, workspace_id: int, ontology_id: int, *, for_update: bool = False
    ) -> OntologyRecord:
        record = self.repo.get(workspace_id, ontology_id, for_update=for_update)
        if record is None:
            raise ontology_error("ontology_not_found", details={"ontology_id": ontology_id})
        return record

    def get_ontology_by_id(self, ontology_id: int, *, for_update: bool = False) -> OntologyRecord:
        """后台 Worker 用：不按工作区过滤。"""
        record = self.repo.get_by_id(ontology_id, for_update=for_update)
        if record is None:
            raise ontology_error("ontology_not_found", details={"ontology_id": ontology_id})
        return record

    def get_version(
        self, ontology: OntologyRecord, version_id: int, *, for_update: bool = False
    ) -> OntologyVersionRecord:
        record = self.repo.get_version(ontology.id, version_id, for_update=for_update)
        if record is None:
            raise ontology_error("version_not_found", details={"version_id": version_id})
        return record

    def current_release(self, ontology: OntologyRecord) -> OntologyVersionRecord | None:
        if ontology.current_release_id is None:
            return None
        return self.repo.get_version(ontology.id, ontology.current_release_id)

    def dataset_bindings(self, workspace_id: int, dataset_id: int) -> list[dict[str, Any]]:
        """引用该数据集的映射：工作区内可编辑草稿与当前发布的快照（docs/data-integration-design.html I8）。

        对象映射看 curated_dataset_id，关系映射看源、目标、边三个数据集；同一本体的同一映射只算一次。
        """
        bindings: dict[tuple[int, str], dict[str, Any]] = {}
        for ontology_id, ontology_name, raw in self.repo.binding_snapshots(workspace_id):
            data = snap.normalize_snapshot(raw)
            for item in data["mappings"]:
                if item.get("curated_dataset_id") == dataset_id:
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
                    item.get(key) for key in ("src_dataset_id", "tgt_dataset_id", "edge_dataset_id")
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

    def require_release(
        self, ontology: OntologyRecord, release_id: int | None = None
    ) -> OntologyVersionRecord:
        """取当前发布；给了 release_id 时取该发布（只能是本体的发布节点）。"""
        if release_id is not None and release_id != ontology.current_release_id:
            version = self.repo.get_version(ontology.id, release_id)
            if version is None or version.node_kind != "release":
                raise ontology_error("version_not_found", details={"version_id": release_id})
            return version
        release = self.current_release(ontology)
        if release is None:
            raise ontology_error("current_release_missing")
        return release

    def effective_version(self, ontology: OntologyRecord) -> OntologyVersionRecord | None:
        """当前发布，未发布时取最新草稿。"""
        return self.current_release(ontology) or self.repo.latest_draft(ontology.id)

    def release_ref(self, ontology: OntologyRecord, release_id: int | None = None) -> ReleaseRef:
        release = self.require_release(ontology, release_id)
        return ReleaseRef(ontology.id, release.id, release.version_number, release.published_at)

    def user_names(self, user_ids: Sequence[int | None]) -> dict[int, str]:
        ids = sorted({item for item in user_ids if item is not None})
        if not ids:
            return {}
        users = UserService(self.db).list_users_by_ids(ids)
        return {user.id: user.full_name or user.username for user in users}

    # -------------------------------------------------------------- 领域

    def resolve_domain(
        self, workspace_id: int, name: str, actor_user_id: int | None
    ) -> OntologyDomainRecord:
        """新建、导入、改本体时按名称取领域，不存在就创建。

        取到的领域加共享锁到事务结束：并发删除领域会等本体提交后再数引用，不会删掉刚被引用的领域。
        """
        name = name.strip() or DEFAULT_DOMAIN
        domain = self.repo.find_domain(workspace_id, name, for_share=True)
        if domain is not None:
            return domain
        # 并发新建同名领域时由部分唯一索引兜底；SAVEPOINT 里失败后改为读已存在的那条。
        try:
            with self.db.begin_nested():
                return self.repo.create_domain(workspace_id, name, actor_user_id)
        except IntegrityError:
            existing = self.repo.find_domain(workspace_id, name, for_share=True)
            if existing is None:
                raise
            return existing

    def domain_items(self, domains: Sequence[OntologyDomainRecord]) -> list[OntologyDomainItem]:
        names = self.user_names([item.created_by_user_id for item in domains])
        counts = self.repo.count_by_domains([item.id for item in domains])
        return [
            OntologyDomainItem(
                id=item.id,
                name=item.name,
                description=item.description,
                ontology_count=counts.get(item.id, 0),
                created_by=names.get(item.created_by_user_id or 0, ""),
                created_at=item.created_at,
                updated_at=item.updated_at,
            )
            for item in domains
        ]

    def list_domains(self, workspace_id: int, search: str | None) -> list[OntologyDomainItem]:
        return self.domain_items(
            self.repo.list_domains(workspace_id, (search or "").strip() or None)
        )

    def _require_domain(
        self, workspace_id: int, domain_id: int, *, for_update: bool = False
    ) -> OntologyDomainRecord:
        domain = self.repo.get_domain(workspace_id, domain_id, for_update=for_update)
        if domain is None:
            raise ontology_error("domain_not_found")
        return domain

    def _flush_domain(self, name: str) -> None:
        """同名由部分唯一索引兜底：先查重给出友好提示，并发撞名时在 SAVEPOINT 里转成同一个错误码。"""
        try:
            with self.db.begin_nested():
                self.db.flush()
        except IntegrityError as exc:
            raise ontology_error("domain_name_conflict", f"领域「{name}」已存在") from exc

    def create_domain(
        self, workspace_id: int, actor_user_id: int, payload: OntologyDomainCreateRequest
    ) -> OntologyDomainRecord:
        if self.repo.find_domain(workspace_id, payload.name) is not None:
            raise ontology_error("domain_name_conflict", f"领域「{payload.name}」已存在")
        record = OntologyDomainRecord(
            workspace_id=workspace_id,
            name=payload.name,
            description=payload.description,
            created_by_user_id=actor_user_id,
        )
        self.db.add(record)
        self._flush_domain(payload.name)
        return record

    def update_domain(
        self, workspace_id: int, domain_id: int, payload: OntologyDomainUpdateRequest
    ) -> OntologyDomainRecord:
        """改名只改领域这一行：本体经 domain_id 引用，列表与详情读出时自然换成新名称。"""
        record = self._require_domain(workspace_id, domain_id, for_update=True)
        if payload.name is not None and payload.name != record.name:
            existing = self.repo.find_domain(workspace_id, payload.name)
            if existing is not None and existing.id != record.id:
                raise ontology_error("domain_name_conflict", f"领域「{payload.name}」已存在")
            record.name = payload.name
        if payload.description is not None:
            record.description = payload.description
        self._flush_domain(record.name)
        return record

    def delete_domain(self, workspace_id: int, domain_id: int) -> None:
        """软删除；仍有本体在用时拒绝。

        先拿行锁再数引用：正引用它的本体事务持有共享锁（resolve_domain），提交后这里才数得到。
        """
        record = self._require_domain(workspace_id, domain_id, for_update=True)
        count = self.repo.count_by_domains([record.id]).get(record.id, 0)
        if count:
            raise ontology_error(
                "domain_in_use",
                f"领域「{record.name}」仍被 {count} 个本体使用，请先调整这些本体的领域",
                {"ontology_count": count},
            )
        record.is_deleted = True
        record.deleted_at = utc_now()
        self.db.flush()

    # -------------------------------------------------------------- 本体

    def list_items(self, records: Sequence[OntologyRecord]) -> list[OntologyListItem]:
        ids = [item.id for item in records]
        effective = self.repo.effective_versions_light(ids)
        domains = self.repo.domain_names([item.domain_id for item in records])
        names = self.user_names([item.created_by_user_id for item in records])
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
                    sentinel_count=int(stats.get("sentinels", 0)),
                    projection_status=record.projection_status,
                    created_by=names.get(record.created_by_user_id or 0, ""),
                    created_at=record.created_at,
                    updated_at=record.updated_at,
                )
            )
        return items

    def list_page(
        self,
        workspace_id: int,
        *,
        name: str | None,
        domain: str | None,
        page: int,
        page_size: int,
    ) -> OntologyPage:
        domain_id: int | None = None
        if domain:
            found = self.repo.find_domain(workspace_id, domain)
            if found is None:
                return OntologyPage(items=[], total=0, page=page, page_size=page_size)
            domain_id = found.id
        records, total = self.repo.list_page(
            workspace_id,
            name=(name or "").strip() or None,
            domain_id=domain_id,
            offset=(page - 1) * page_size,
            limit=page_size,
        )
        return OntologyPage(
            items=self.list_items(records), total=total, page=page, page_size=page_size
        )

    def detail(self, workspace_id: int, ontology_id: int) -> OntologyListItem:
        return self.list_items([self.get_ontology(workspace_id, ontology_id)])[0]

    def _insert_ontology(
        self,
        workspace_id: int,
        actor_user_id: int,
        *,
        name: str,
        domain: str,
        description: str,
        icon: str | None,
        build_mode: str,
    ) -> OntologyRecord:
        if self.repo.name_taken(workspace_id, name):
            raise ontology_error("ontology_name_conflict", f"本体名称「{name}」已存在")
        domain_record = self.resolve_domain(workspace_id, domain, actor_user_id)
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
            with self.db.begin_nested():
                self.db.add(record)
                self.db.flush()
        except IntegrityError as exc:
            raise ontology_error("ontology_name_conflict", f"本体名称「{name}」已存在") from exc
        return record

    def _insert_initial_release(
        self,
        ontology: OntologyRecord,
        actor_user_id: int,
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
        release = self.repo.add_version(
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
        self.db.flush()
        return release

    def create(
        self, workspace_id: int, actor_user_id: int, payload: OntologyCreateRequest
    ) -> OntologyRecord:
        record = self._insert_ontology(
            workspace_id,
            actor_user_id,
            name=payload.name,
            domain=payload.domain,
            description=payload.description.strip(),
            icon=payload.icon,
            build_mode=payload.build_mode,
        )
        self._insert_initial_release(
            record,
            actor_user_id,
            snap.empty_snapshot(),
            None,
            "初始基线",
            "系统创建的完整空结构基线",
        )
        return record

    def update(
        self,
        workspace_id: int,
        ontology_id: int,
        actor_user_id: int,
        payload: OntologyUpdateRequest,
    ) -> OntologyRecord:
        record = self.get_ontology(workspace_id, ontology_id, for_update=True)
        fields = payload.model_dump(exclude_unset=True)
        if "name" in fields and fields["name"] is not None:
            name = fields["name"].strip()
            if not name:
                raise ontology_error("validation_failed", "本体名称不能为空")
            if self.repo.name_taken(workspace_id, name, except_id=record.id):
                raise ontology_error("ontology_name_conflict", f"本体名称「{name}」已存在")
            record.name = name
        if fields.get("domain"):
            record.domain_id = self.resolve_domain(workspace_id, fields["domain"], actor_user_id).id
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
            with self.db.begin_nested():
                self.db.flush()
        except IntegrityError as exc:
            raise ontology_error("ontology_name_conflict") from exc
        return record

    def soft_delete(self, workspace_id: int, ontology_id: int) -> OntologyRecord:
        """本体和版本软删除；试跑投影物理删除。运行态由调用方经 ontology_runtime 清掉。"""
        record = self.get_ontology(workspace_id, ontology_id, for_update=True)
        now = utc_now()
        for version in self.repo.all_versions(record.id):
            self.repo.delete_trial_projection(version.id)
        self.db.execute(
            update(OntologyVersionRecord)
            .where(OntologyVersionRecord.ontology_id == record.id)
            .values(is_deleted=True, deleted_at=now)
        )
        record.current_release_id = None
        record.is_deleted = True
        record.deleted_at = now
        self.db.flush()
        return record

    # -------------------------------------------------------------- 导入导出

    def import_package(
        self, workspace_id: int, actor_user_id: int, package: Mapping[str, Any]
    ) -> tuple[OntologyRecord, OntologyVersionRecord]:
        errors: list[dict[str, str]] = []
        meta = package.get("ontology") if isinstance(package.get("ontology"), Mapping) else {}
        structure = (
            package.get("structure") if isinstance(package.get("structure"), Mapping) else {}
        )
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
        while self.repo.name_taken(workspace_id, name):
            name = f"{base_name}（{index}）"
            index += 1
        record = self._insert_ontology(
            workspace_id,
            actor_user_id,
            name=name,
            domain=str(meta.get("domain") or DEFAULT_DOMAIN)[:64],
            description=str(meta.get("description") or ""),
            icon=str(meta["icon"])[:64] if meta.get("icon") else None,
            build_mode="import",
        )
        source_version = str(meta.get("source_version") or "").strip() or "未知"
        version = self._insert_initial_release(
            record,
            actor_user_id,
            rewritten,
            new_layout,
            "本地导入基线",
            f"从本地 JSON 导入（源版本 {source_version}）",
        )
        return record, version

    def export_package(self, workspace_id: int, ontology_id: int) -> OntologyExportPackage:
        record = self.get_ontology(workspace_id, ontology_id)
        version = self.effective_version(record)
        snapshot = snap.normalize_snapshot(version.snapshot if version is not None else None)
        for collection in ("object_types", "link_types"):
            for element in snapshot[collection]:
                for prop in element.get("properties") or []:
                    if isinstance(prop, dict):
                        prop.pop("data_binding", None)
        domain = self.repo.domain_names([record.domain_id]).get(record.domain_id, "")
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

    def trial_item(self, trial: OntologyTrialRunRecord, names: Mapping[int, str]) -> TrialRunItem:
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
            created_by=names.get(trial.created_by_user_id or 0, ""),
            created_at=trial.created_at,
            completed_at=trial.completed_at,
        )

    def version_nodes(self, versions: Sequence[OntologyVersionRecord]) -> list[VersionNodeItem]:
        ids = [item.id for item in versions]
        semantic = self.repo.semantic_meta(ids)
        trials = self.repo.latest_trials(ids)
        names = self.user_names(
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
                    created_by=names.get(version.created_by_user_id or 0, ""),
                    created_at=version.created_at,
                    published_at=version.published_at,
                    latest_trial=self.trial_item(trial, names) if trial is not None else None,
                )
            )
        return nodes

    def version_tree(self, workspace_id: int, ontology_id: int) -> VersionTree:
        record = self.get_ontology(workspace_id, ontology_id)
        versions = self.repo.list_versions_light(record.id)
        current = next((item for item in versions if item.id == record.current_release_id), None)
        number = current.version_number if current is not None else None
        return VersionTree(
            current_release_id=record.current_release_id,
            current_release_number=number,
            current_release_version=number,
            versions=self.version_nodes(versions),
        )

    def create_draft(
        self,
        workspace_id: int,
        ontology_id: int,
        source_version_id: int,
        actor_user_id: int,
        payload: DraftCreateRequest,
    ) -> OntologyVersionRecord:
        # 锁本体行：同一本体并发分草稿时编号串行分配，唯一约束兜底。
        record = self.get_ontology(workspace_id, ontology_id, for_update=True)
        source = self.get_version(record, source_version_id)
        if payload.recovery_mode == "current_release_trial":
            base_release_id = self._recovery_base(record, source, payload)
        else:
            base_release_id = source.id if source.node_kind == "release" else source.base_release_id
        number = next_draft_number(source.version_number, self.repo.used_version_numbers(record.id))
        draft = self.repo.add_version(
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
        self.repo.touch(record.id)
        return draft

    @staticmethod
    def _recovery_base(
        record: OntologyRecord, source: OntologyVersionRecord, payload: DraftCreateRequest
    ) -> int | None:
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

    def delete_draft(
        self, workspace_id: int, ontology_id: int, version_id: int
    ) -> OntologyVersionRecord:
        record = self.get_ontology(workspace_id, ontology_id, for_update=True)
        version = self.get_version(record, version_id, for_update=True)
        if version.node_kind != "draft" or version.lifecycle_status not in {
            "editing",
            "trial_ready",
        }:
            raise ontology_error("version_not_deletable", "发布版与已发布的分支不可删除")
        if self.repo.has_children(version.id):
            raise ontology_error("version_not_deletable", "该版本下还有分支，不能删除")
        if self.repo.running_trial(version.id) is not None:
            raise ontology_error("version_not_deletable", "该草稿有运行中的试跑，不能删除")
        if len(self.repo.list_versions_light(record.id)) <= 1:
            raise ontology_error("version_not_deletable", "本体至少保留一个版本")
        self.repo.delete_trial_projection(version.id)
        version.is_deleted = True
        version.deleted_at = utc_now()
        self.repo.touch(record.id)
        self.db.flush()
        return version


# ====================================================================== 脚本


def list_ontologies(
    db: Session,
    workspace_id: int,
    name: str | None,
    domain: str | None,
    page: int,
    page_size: int,
) -> OntologyPage:
    return OntologyService(db).list_page(
        workspace_id, name=name, domain=domain, page=page, page_size=page_size
    )


def read_ontology(db: Session, workspace_id: int, ontology_id: int) -> OntologyListItem:
    return OntologyService(db).detail(workspace_id, ontology_id)


def create_ontology(
    db: Session, workspace_id: int, actor_user_id: int, payload: OntologyCreateRequest
) -> OntologyListItem:
    service = OntologyService(db)
    record = service.create(workspace_id, actor_user_id, payload)
    return service.list_items([record])[0]


def update_ontology(
    db: Session,
    workspace_id: int,
    ontology_id: int,
    actor_user_id: int,
    payload: OntologyUpdateRequest,
) -> OntologyListItem:
    service = OntologyService(db)
    record = service.update(workspace_id, ontology_id, actor_user_id, payload)
    return service.list_items([record])[0]


@script_limits(statement_seconds=120, transaction_seconds=300)
def delete_ontology(db: Session, workspace_id: int, ontology_id: int) -> OntologyDeleteResult:
    """本体和版本软删除；运行态数据物理删除（长写事务）。Neo4j 投影由动作层在提交后删除。"""
    from ontology_runtime.service import OntologyRuntimeService

    record = OntologyService(db).soft_delete(workspace_id, ontology_id)
    OntologyRuntimeService(db).purge_ontology(record.id)
    return OntologyDeleteResult(deleted=True)


def list_domains(db: Session, workspace_id: int, search: str | None) -> list[OntologyDomainItem]:
    return OntologyService(db).list_domains(workspace_id, search)


def create_domain(
    db: Session, workspace_id: int, actor_user_id: int, payload: OntologyDomainCreateRequest
) -> OntologyDomainItem:
    service = OntologyService(db)
    return service.domain_items([service.create_domain(workspace_id, actor_user_id, payload)])[0]


def update_domain(
    db: Session, workspace_id: int, domain_id: int, payload: OntologyDomainUpdateRequest
) -> OntologyDomainItem:
    service = OntologyService(db)
    return service.domain_items([service.update_domain(workspace_id, domain_id, payload)])[0]


def delete_domain(db: Session, workspace_id: int, domain_id: int) -> DomainDeleteResult:
    OntologyService(db).delete_domain(workspace_id, domain_id)
    return DomainDeleteResult(deleted=True)


def import_ontology(
    db: Session, workspace_id: int, actor_user_id: int, package: dict[str, Any]
) -> OntologyImportResult:
    service = OntologyService(db)
    record, version = service.import_package(workspace_id, actor_user_id, package)
    stats = dict(version.stats or {})
    return OntologyImportResult(
        ontology=service.list_items([record])[0],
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


def export_ontology(db: Session, workspace_id: int, ontology_id: int) -> OntologyExportPackage:
    return OntologyService(db).export_package(workspace_id, ontology_id)


def read_version_tree(db: Session, workspace_id: int, ontology_id: int) -> VersionTree:
    return OntologyService(db).version_tree(workspace_id, ontology_id)


def create_draft(
    db: Session,
    workspace_id: int,
    ontology_id: int,
    source_version_id: int,
    actor_user_id: int,
    payload: DraftCreateRequest,
) -> VersionNodeItem:
    service = OntologyService(db)
    draft = service.create_draft(
        workspace_id, ontology_id, source_version_id, actor_user_id, payload
    )
    return service.version_nodes([draft])[0]


def delete_draft(
    db: Session, workspace_id: int, ontology_id: int, version_id: int
) -> VersionDeleteResult:
    version = OntologyService(db).delete_draft(workspace_id, ontology_id, version_id)
    return VersionDeleteResult(id=version.id, version_number=version.version_number)
