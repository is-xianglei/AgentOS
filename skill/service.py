from dataclasses import dataclass
from typing import Any, Literal
from uuid import UUID

from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from authorization.catalog import Permission
from authorization.service import AuthorizationService
from core.errors import AgentException
from core.responses import PageResponse
from skill.bundle import (
    ENCODING_UTF8,
    SKILL_MD,
    SkillBundle,
    SkillMdParses,
    SkillMimes,
    compute_skill_hash,
    decode_file,
    normalize_relative_path,
)
from skill.models import SkillRecord
from skill.repository import SkillRepository
from skill.schemas import (
    SkillDetailResponse,
    SkillOwnerResponse,
    SkillResourceItem,
    SkillResponse,
)


@dataclass(frozen=True)
class SkillResource:
    """单个资源的读取结果;text 为 None 表示二进制,只给描述不内联。MIME 由动作层按路径推断。"""

    relative_path: str
    size: int
    text: str | None


@dataclass(frozen=True)
class SkillResourceFile:
    """附属文件清单的一项:相对路径、解码后的字节数与存储编码;MIME 由动作层按路径推断。"""

    relative_path: str
    size: int
    encoding: str


class _AnyContent:
    """update_bundle 的哨兵：覆盖不依据原内容（zip 整份替换），写回时不核对内容哈希。"""


ANY_CONTENT = _AnyContent()


@dataclass(frozen=True)
class SkillSource:
    """skill 的原文：名称、SKILL.md 原文与附属文件（编码后的存储形状），供动作层解析、导出与物化脚本。"""

    name: str
    content: str
    extra_files: dict[str, dict[str, str]]


@dataclass(frozen=True)
class SkillFieldsDraft:
    """JSON 更新合并出的 frontmatter 与沿用的附属文件，动作层据此拼 SKILL.md 并回解校验。

    base_hash 是合并所依据的内容哈希：写回时记录已不是这份内容（期间被别人改过）就报冲突，不覆盖。
    """

    frontmatter: dict[str, Any]
    extra_files: dict[str, dict[str, str]]
    base_hash: str | None


# 按快照安装 Skill 时的处理方式：create 新建，restore 恢复同名的软删记录，
# reuse 复用内容相同的同名记录，conflict 同名记录内容不同。
SkillInstallAction = Literal["create", "restore", "reuse", "conflict"]


@dataclass(frozen=True)
class SkillInstallDecision:
    """按快照安装 Skill 的判定结果。

    skill_id 是处理后对应的 Skill：恢复、复用、冲突时为同名记录的 ID；
    新建时预览阶段还没有 ID 所以为空，实际安装后为新记录的 ID。
    """

    name: str
    action: SkillInstallAction
    skill_id: UUID | None


class SkillService:
    """skill 写入、启停、读取与快照安装的数据库服务。

    SKILL.md 的 YAML 解析、zip 读写与脚本执行在动作层 skill/actions.py：上传与 JSON 写入收动作层解析好的
    SkillBundle，需要解析库里原文的（详情正文、按快照安装）收动作层算好的 SkillMdParses。
    """

    def __init__(self, db: AsyncSession) -> None:
        self.db = db
        self.repo = SkillRepository(db)

    async def require_write_access(self, workspace_id: UUID, actor_user_id: UUID) -> None:
        """写操作要求技能维护权限；上传在解析 zip 之前先过这一关。"""
        await AuthorizationService(self.db).require(
            workspace_id, actor_user_id, Permission.SKILL_WRITE
        )

    async def require_writable_skill(
        self,
        workspace_id: UUID,
        skill_id: UUID,
        actor_user_id: UUID,
    ) -> SkillRecord:
        """zip 覆盖的前置校验：写权限，再确认 skill 存在；通过后动作层才解析 zip。"""
        await self.require_write_access(workspace_id, actor_user_id)
        return await self._require_skill(workspace_id, skill_id)

    async def prepare_fields_create(
        self,
        workspace_id: UUID,
        actor_user_id: UUID,
        *,
        name: str,
        description: str,
        version: str | None,
        compatibility: str | None,
        metadata: dict[str, Any] | None,
    ) -> dict[str, Any]:
        """JSON 新建的前置：校验写权限，给出要拼进 SKILL.md 的 frontmatter（可选字段为 None 时不出现）。"""
        await self.require_write_access(workspace_id, actor_user_id)
        frontmatter: dict[str, Any] = {"name": name, "description": description}
        _merge_optional_fields(frontmatter, version, compatibility, metadata)
        return frontmatter

    async def prepare_fields_update(
        self,
        workspace_id: UUID,
        skill_id: UUID,
        actor_user_id: UUID,
        *,
        name: str | None,
        description: str,
        version: str | None,
        compatibility: str | None,
        metadata: dict[str, Any] | None,
    ) -> SkillFieldsDraft:
        """JSON 更新的前置：name 不可改；可选字段为 None 时保留原值，非托管 frontmatter 键与附属文件保留。"""
        await self.require_write_access(workspace_id, actor_user_id)
        record = await self._require_skill(workspace_id, skill_id)
        if name is not None and name != record.name:
            raise AgentException.message(
                f"skill 名称创建后不可修改: 当前为 {record.name},请求为 {name}",
                {"name": record.name, "requested_name": name},
                status_code=400,
            )
        frontmatter = dict(record.frontmatter)
        frontmatter.update(name=record.name, description=description)
        _merge_optional_fields(frontmatter, version, compatibility, metadata)
        return SkillFieldsDraft(
            frontmatter=frontmatter,
            extra_files=dict(record.extra_files),
            base_hash=record.skill_hash,
        )

    async def create_bundle(
        self,
        workspace_id: UUID,
        actor_user_id: UUID,
        bundle: SkillBundle,
    ) -> SkillRecord:
        """用动作层解析好的 bundle 新建 skill（zip 上传与 JSON 新建）；同名有效记录返回 409，同名软删记录原地复活。"""
        await self.require_write_access(workspace_id, actor_user_id)
        return await self._create(workspace_id, actor_user_id, bundle)

    async def update_bundle(
        self,
        workspace_id: UUID,
        skill_id: UUID,
        actor_user_id: UUID,
        bundle: SkillBundle,
        *,
        base_hash: str | None | _AnyContent,
    ) -> SkillRecord:
        """用动作层解析好的 bundle 覆盖指定 skill（zip 覆盖与 JSON 更新）；name 必须与记录一致，内容哈希不变时直接返回。

        base_hash 是 bundle 合并所依据的内容哈希（JSON 更新沿用了原有的 frontmatter 与附属文件）：加锁后记录已不是
        这份内容即报 409；zip 覆盖整份替换、不依据原内容，传 ANY_CONTENT。
        """
        record = await self.require_writable_skill(workspace_id, skill_id, actor_user_id)
        if not isinstance(base_hash, _AnyContent):
            locked = await self.repo.lock_by_name(workspace_id, record.name)
            if locked is None or locked.id != record.id or locked.skill_hash != base_hash:
                raise AgentException.message("Skill 已被修改，请刷新后重试", status_code=409)
        if bundle.name != record.name:
            raise AgentException.message(
                f"bundle 的 name 与目标 skill 不一致: 目标为 {record.name},bundle 为 {bundle.name}",
                {"name": record.name, "bundle_name": bundle.name},
                status_code=400,
            )
        return await self._update(workspace_id, actor_user_id, record, bundle)

    async def _create(
        self,
        workspace_id: UUID,
        actor_user_id: UUID,
        bundle: SkillBundle,
    ) -> SkillRecord:
        """新建 skill：同名有效记录报 409，同名软删记录由 save 原地复活。"""
        # lock_by_name 会读到已软删的行，便于复活时沿用原 ID。
        existing = await self.repo.lock_by_name(workspace_id, bundle.name)
        if existing is not None and not existing.is_deleted:
            raise _name_conflict(bundle.name)
        try:
            return await self._save_bundle(workspace_id, actor_user_id, bundle, existing)
        except IntegrityError as exc:
            # 并发新建同名:行锁锁不住尚不存在的行,后到者在唯一约束上失败。
            raise _name_conflict(bundle.name) from exc

    async def _update(
        self,
        workspace_id: UUID,
        actor_user_id: UUID,
        record: SkillRecord,
        bundle: SkillBundle,
    ) -> SkillRecord:
        """覆盖已有 skill；内容哈希不变时不写库，重复提交保持幂等。"""
        if record.skill_hash == bundle.skill_hash:
            return record
        return await self._save_bundle(workspace_id, actor_user_id, bundle, record)

    async def _save_bundle(
        self,
        workspace_id: UUID,
        actor_user_id: UUID,
        bundle: SkillBundle,
        record: SkillRecord | None,
    ) -> SkillRecord:
        # 提交由 由调用方提交事务
        return await self.repo.save(
            record,
            workspace_id=workspace_id,
            name=bundle.name,
            description=bundle.description,
            frontmatter=bundle.parsed.frontmatter,
            version=bundle.version,
            skill_hash=bundle.skill_hash,
            content=bundle.content,
            extra_files=bundle.extra_files,
            actor_user_id=actor_user_id,
        )

    async def set_enabled(
        self,
        workspace_id: UUID,
        skill_id: UUID,
        actor_user_id: UUID,
        enabled: bool,
    ) -> SkillRecord:
        """启用或禁用;agent 绑定保留,禁用期间由运行时过滤,重新启用后原绑定直接生效。"""
        await self.require_write_access(workspace_id, actor_user_id)
        record = await self._require_skill(workspace_id, skill_id)
        if record.is_enabled == enabled:
            return record
        return await self.repo.set_enabled(record, enabled)

    async def get_catalog(
        self,
        workspace_id: UUID,
        skill_ids: list[UUID] | None = None,
    ) -> str:
        """渲染供发现用的 catalog 文本,只列已启用 skill;每行 `- {name}: {description}`。"""
        records = await self.repo.list_enabled(workspace_id, skill_ids)
        if not records:
            return "(当前没有可用的 skill)"
        return "\n".join(f"- {r.name}: {r.description}" for r in records)

    async def list_skills(
        self,
        workspace_id: UUID,
        *,
        keyword: str | None,
        is_enabled: bool | None,
        limit: int,
        offset: int,
    ) -> PageResponse[SkillResponse]:
        """按关键词和启用状态查询管理列表。"""
        records, total = await self.repo.list_and_count(
            workspace_id,
            keyword=keyword,
            is_enabled=is_enabled,
            limit=limit,
            offset=offset,
        )
        return PageResponse[SkillResponse](
            items=[skill_response(record) for record in records],
            total=total,
            limit=limit,
            offset=offset,
        )

    async def get_source(self, workspace_id: UUID, skill_id: UUID) -> SkillSource:
        """取 skill 原文供动作层解析与导出；禁用的 skill 同样可取。"""
        record = await self._require_skill(workspace_id, skill_id)
        return SkillSource(
            name=record.name,
            content=record.content,
            extra_files=dict(record.extra_files),
        )

    async def get_detail(
        self,
        workspace_id: UUID,
        skill_id: UUID,
        parses: SkillMdParses,
        mimes: SkillMimes,
    ) -> SkillDetailResponse:
        """详情:元数据 + frontmatter + 附属文件清单 + 正文;禁用的 skill 同样可查看。

        正文取自动作层对 SKILL.md 原文的解析结果 parses,附属文件的 MIME 取自动作层推断好的 mimes。
        """
        record = await self._require_skill(workspace_id, skill_id)
        return SkillDetailResponse(
            id=record.id,
            workspace_id=record.workspace_id,
            name=record.name,
            description=record.description,
            version=record.version,
            scope=record.scope,
            is_enabled=record.is_enabled,
            owner=_skill_owner(record),
            created_at=record.created_at,
            updated_at=record.updated_at,
            frontmatter=record.frontmatter or {},
            resources=[
                SkillResourceItem(
                    relative_path=item.relative_path,
                    size=item.size,
                    mime=mimes.of(item.relative_path),
                    encoding=item.encoding,
                )
                for item in _resource_files(record.extra_files)
            ],
            body=parses.parse(record.content).body,
        )

    async def get_enabled_content(self, workspace_id: UUID, name: str) -> str:
        """取已启用 skill 的 SKILL.md 原文；正文由动作层解析剥离 frontmatter。"""
        skill = await self._require_enabled_skill(workspace_id, name)
        return skill.content

    async def list_resources(self, workspace_id: UUID, name: str) -> list[SkillResourceFile]:
        """运行时列出已启用 skill 的附属文件清单，不含 SKILL.md 本身。"""
        record = await self._require_enabled_skill(workspace_id, name)
        return _resource_files(record.extra_files)

    async def read_resource(
        self,
        workspace_id: UUID,
        name: str,
        relative_path: str,
    ) -> SkillResource:
        """读取单个资源;SKILL.md 返回原文,base64 存储的资源只返回描述。"""
        rel = normalize_relative_path(relative_path)
        record = await self._require_enabled_skill(workspace_id, name)
        # SKILL.md 不存放在 extra_files 中，单独返回含 frontmatter 的原文。
        if rel == SKILL_MD:
            text = record.content
            return SkillResource(
                relative_path=rel,
                size=len(text.encode("utf-8")),
                text=text,
            )
        entry = record.extra_files.get(rel)
        if entry is None:
            raise AgentException.message(f"资源不存在: {name}/{rel}", status_code=404)
        if entry["encoding"] == ENCODING_UTF8:
            text = entry["content"]
            return SkillResource(
                relative_path=rel,
                size=len(text.encode("utf-8")),
                text=text,
            )
        # 二进制资源不内联内容，只给出解码后的字节数。
        return SkillResource(
            relative_path=rel,
            size=len(decode_file(entry)),
            text=None,
        )

    async def get_script_source(
        self,
        workspace_id: UUID,
        name: str,
        relative_path: str,
    ) -> SkillSource:
        """执行脚本前读出已启用 skill 的内容；relative_path 已由动作层规范化并校验过扩展名。"""
        record = await self._require_enabled_skill(workspace_id, name)
        if relative_path not in record.extra_files:
            raise AgentException.message(f"脚本不存在: {name}/{relative_path}", status_code=404)
        return SkillSource(
            name=record.name,
            content=record.content,
            extra_files=dict(record.extra_files),
        )

    async def require_bindable_skill_ids(
        self,
        workspace_id: UUID,
        skill_ids: list[UUID],
    ) -> list[UUID]:
        """校验Skill均属于当前工作区且未删除，返回去重后的ID；允许绑定已禁用的Skill。"""
        normalized = list(dict.fromkeys(skill_ids))
        await self._require_records_by_ids(workspace_id, normalized)
        return normalized

    async def get_enabled_names_by_ids(
        self,
        workspace_id: UUID,
        skill_ids: list[UUID],
    ) -> tuple[str, ...]:
        """按绑定顺序返回已启用Skill的名称；禁用的被过滤，保证运行时可调用集合不含禁用Skill。"""
        normalized = list(dict.fromkeys(skill_ids))
        records = await self._require_records_by_ids(workspace_id, normalized)
        enabled = {record.id: record.name for record in records if record.is_enabled}
        return tuple(enabled[skill_id] for skill_id in normalized if skill_id in enabled)

    async def build_snapshot(self, workspace_id: UUID, skill_id: UUID) -> dict[str, Any]:
        """生成 Skill 快照，字段与 SkillBundle 一致；已禁用的也能生成，不含 ID 和启用状态。"""
        record = await self._require_skill(workspace_id, skill_id)
        extra_files: dict[str, dict[str, str]] = {}
        for relative_path, entry in record.extra_files.items():
            extra_files[relative_path] = dict(entry)
        return {
            "name": record.name,
            "content": record.content,
            "extra_files": extra_files,
            # 按内容现算，不依赖库里可能为空的 skill_hash 列。
            "skill_hash": compute_skill_hash(record.content, extra_files),
        }

    async def preview_install_from_snapshot(
        self,
        workspace_id: UUID,
        snapshot: dict[str, Any],
        parses: SkillMdParses,
    ) -> SkillInstallDecision:
        """判定按快照安装时会怎么处理；只读，不写库也不加锁，安装预览只调这个方法。

        parses 是动作层对快照 SKILL.md 原文的解析结果，下同。
        """
        bundle = _bundle_from_snapshot(snapshot, parses)
        existing = await self.repo.get_by_name_including_deleted(workspace_id, bundle.name)
        return _decide_install(bundle, existing)

    async def install_from_snapshot(
        self,
        workspace_id: UUID,
        actor_user_id: UUID,
        snapshot: dict[str, Any],
        parses: SkillMdParses,
    ) -> SkillInstallDecision:
        """按快照安装 Skill：新建或恢复时写库，复用时不写库，冲突时报 409。

        判定与预览用同一个 _decide_install，区别只是这里先加行锁再判定，
        防止判定之后、写库之前同名记录被并发请求改掉。
        """
        await self.require_write_access(workspace_id, actor_user_id)
        bundle = _bundle_from_snapshot(snapshot, parses)
        existing = await self.repo.lock_by_name(workspace_id, bundle.name)
        decision = _decide_install(bundle, existing)
        if decision.action == "conflict":
            raise AgentException.message(
                f"skill 名称已存在且内容不同: {bundle.name}",
                {"field": "name"},
                status_code=409,
                error_code="SKILL_NAME_CONFLICT",
            )
        if decision.action == "reuse":
            return decision

        # 新建和恢复都交给 _create：同名软删记录由 repo.save 原地复活，沿用原 ID。
        record = await self._create(workspace_id, actor_user_id, bundle)
        return SkillInstallDecision(name=record.name, action=decision.action, skill_id=record.id)

    async def overwrite_from_snapshot(
        self,
        workspace_id: UUID,
        skill_id: UUID,
        actor_user_id: UUID,
        snapshot: dict[str, Any],
        parses: SkillMdParses,
    ) -> SkillRecord:
        """用快照覆盖指定 Skill；名称必须与记录一致，内容哈希不变时不写库。"""
        await self.require_write_access(workspace_id, actor_user_id)
        record = await self._require_skill(workspace_id, skill_id)
        bundle = _bundle_from_snapshot(snapshot, parses)
        if bundle.name != record.name:
            raise AgentException.message(
                f"快照的 name 与目标 skill 不一致: 目标为 {record.name},快照为 {bundle.name}",
                {"name": record.name, "snapshot_name": bundle.name},
                status_code=400,
            )
        return await self._update(workspace_id, actor_user_id, record, bundle)

    async def filter_existing_ids(self, workspace_id: UUID, skill_ids: list[UUID]) -> set[UUID]:
        """返回其中仍存在（未软删除）的 Skill ID，已禁用的也算存在；不存在的不报错。"""
        records = await self.repo.list_by_ids(workspace_id, list(dict.fromkeys(skill_ids)))
        existing_ids: set[UUID] = set()
        for record in records:
            existing_ids.add(record.id)
        return existing_ids

    async def filter_existing_ids_across_workspaces(self, skill_ids: list[UUID]) -> set[UUID]:
        """不限工作区，返回其中仍存在（未软删除）的 Skill ID，已禁用的也算存在。

        供市场统计安装次数：安装记录分布在各个工作区，要一次批量确认装出来的 Skill 还在。
        """
        existing_ids = await self.repo.list_existing_ids(list(dict.fromkeys(skill_ids)))
        return set(existing_ids)

    async def delete_skill(
        self,
        workspace_id: UUID,
        skill_id: UUID,
        actor_user_id: UUID,
    ) -> bool:
        """软删除并清理市场安装关联和 agent 绑定;记录不存在或属于别的工作区时返回 False。"""
        await self.require_write_access(workspace_id, actor_user_id)
        record = await self.repo.get_by_id(workspace_id, skill_id)
        if record is None:
            raise AgentException.message(
                "Skill 不存在",
                status_code=404,
                error_code="SKILL_NOT_FOUND",
            )
        # 先请市场清除指向这个 Skill 的安装关联：同名新建会原地复活这一行并沿用原 ID，
        # 关联留着的话，复活后的 Skill 会被误认成从市场装来的。
        # 必须放在软删除之前：市场安装、升级是先锁安装记录、再锁 Skill 行，这里保持同样的顺序，
        # 两边并发时只会排队，不会互相等待形成死锁。
        # 局部导入：market.service 顶层导入了 skill.service，改顶层会成环。
        from market.service import MarketService

        await MarketService(self.db).forget_deleted_skill(workspace_id, record.id)
        await self.repo.soft_delete(record)
        # 局部导入：真实双向 Service 依赖，改顶层仍成环 agent.service -> skill.service，待依赖倒置任务处理。
        from agent.service import AgentDefinitionService

        await AgentDefinitionService(self.db).remove_skill_bindings(workspace_id, record.id)
        return True

    async def _require_records_by_ids(
        self,
        workspace_id: UUID,
        skill_ids: list[UUID],
    ) -> list[SkillRecord]:
        records = await self.repo.list_by_ids(workspace_id, skill_ids)
        existing_ids = {record.id for record in records}
        missing = [skill_id for skill_id in skill_ids if skill_id not in existing_ids]
        if missing:
            raise AgentException.message(
                "绑定的Skill不存在",
                {"skill_ids": missing},
                status_code=404,
            )
        return records

    async def _require_skill(self, workspace_id: UUID, skill_id: UUID) -> SkillRecord:
        """HTTP 管理入口:别的工作区的 ID 与不存在报同一条 404,不泄露存在性。"""
        record = await self.repo.get_by_id(workspace_id, skill_id)
        if record is None:
            raise AgentException.message(f"skill 不存在: {skill_id}", status_code=404)
        return record

    async def _require_enabled_skill(self, workspace_id: UUID, name: str) -> SkillRecord:
        """运行时入口:禁用与不存在对模型同样不可见,统一报同一条错误。"""
        record = await self.repo.get_by_name(workspace_id, name)
        if record is None or not record.is_enabled:
            raise AgentException.message(f"skill 不存在或已禁用: {name}", status_code=404)
        return record


def _merge_optional_fields(
    frontmatter: dict[str, Any],
    version: str | None,
    compatibility: str | None,
    metadata: dict[str, Any] | None,
) -> None:
    """只写入非 None 的可选字段:新建时即不出现该键,更新时即保留原值。"""
    optional = {"version": version, "compatibility": compatibility, "metadata": metadata}
    for key, value in optional.items():
        if value is not None:
            frontmatter[key] = value


def _name_conflict(name: str) -> AgentException:
    return AgentException.message(
        f"skill 名称已存在: {name}",
        {"field": "name"},
        status_code=409,
        error_code="SKILL_NAME_CONFLICT",
    )


def _bundle_from_snapshot(snapshot: dict[str, Any], parses: SkillMdParses) -> SkillBundle:
    """把 Skill 快照还原成 SkillBundle：走与上传相同的 SKILL.md 校验，并核对名称和哈希。"""
    bundle = SkillBundle.from_content(snapshot["content"], snapshot["extra_files"], parses)
    if bundle.name != snapshot["name"] or bundle.skill_hash != snapshot["skill_hash"]:
        raise AgentException.message(
            f"Skill 快照的名称或哈希与内容不一致: {snapshot['name']}",
            {"name": snapshot["name"]},
            status_code=400,
        )
    return bundle


def _decide_install(bundle: SkillBundle, existing: SkillRecord | None) -> SkillInstallDecision:
    """按同名记录的状态判定处理方式；预览和实际安装共用这一个函数，保证两者结果一致。"""
    if existing is None:
        return SkillInstallDecision(name=bundle.name, action="create", skill_id=None)
    if existing.is_deleted:
        return SkillInstallDecision(name=bundle.name, action="restore", skill_id=existing.id)
    if existing.skill_hash == bundle.skill_hash:
        return SkillInstallDecision(name=bundle.name, action="reuse", skill_id=existing.id)
    return SkillInstallDecision(name=bundle.name, action="conflict", skill_id=existing.id)


def _resource_files(extra_files: dict[str, dict[str, str]]) -> list[SkillResourceFile]:
    """按路径排序生成资源清单；size 为解码后的原始字节数。"""
    return [
        SkillResourceFile(
            relative_path=rel,
            size=len(decode_file(entry)),
            encoding=entry["encoding"],
        )
        for rel, entry in sorted(extra_files.items())
    ]


def _skill_owner(record: SkillRecord) -> SkillOwnerResponse | None:
    user = record.created_by_user
    if user is None:
        return None
    return SkillOwnerResponse(
        id=user.id,
        name=user.full_name or user.username,
        email=user.email,
        avatar_url=user.avatar_url,
    )


def skill_response(record: SkillRecord) -> SkillResponse:
    """将 Skill ORM 记录转换为包含负责人摘要的接口响应。"""
    return SkillResponse.model_validate(record).model_copy(update={"owner": _skill_owner(record)})


# ---------- 读取操作：Skill 系列工具经 ToolContext.read 执行 ----------


async def read_enabled_skill_content(db: AsyncSession, workspace_id: UUID, name: str) -> str:
    return await SkillService(db).get_enabled_content(workspace_id, name)


async def read_skill_resources(
    db: AsyncSession,
    workspace_id: UUID,
    name: str,
) -> list[SkillResourceFile]:
    return await SkillService(db).list_resources(workspace_id, name)


async def read_skill_resource(
    db: AsyncSession,
    workspace_id: UUID,
    name: str,
    relative_path: str,
) -> SkillResource:
    return await SkillService(db).read_resource(workspace_id, name, relative_path)


async def read_script_source(
    db: AsyncSession,
    workspace_id: UUID,
    name: str,
    relative_path: str,
) -> SkillSource:
    return await SkillService(db).get_script_source(workspace_id, name, relative_path)


# ---------- 数据库操作：HTTP 接口经 AsyncSession 直接执行，交回值对象 ----------
# 上传与 JSON 写入夹着动作层的解析（YAML、zip），拆成「读取操作前置校验 → 动作层解析 → 写入操作」，报错先后不变。


async def check_write_access(db: AsyncSession, workspace_id: UUID, actor_user_id: UUID) -> None:
    await SkillService(db).require_write_access(workspace_id, actor_user_id)


async def check_writable_skill(
    db: AsyncSession,
    workspace_id: UUID,
    skill_id: UUID,
    actor_user_id: UUID,
) -> None:
    await SkillService(db).require_writable_skill(workspace_id, skill_id, actor_user_id)


async def prepare_fields_create(
    db: AsyncSession,
    workspace_id: UUID,
    actor_user_id: UUID,
    fields: dict[str, Any],
) -> dict[str, Any]:
    """JSON 新建的前置：校验写权限，给出要拼进 SKILL.md 的 frontmatter。fields 不含正文。"""
    return await SkillService(db).prepare_fields_create(workspace_id, actor_user_id, **fields)


async def prepare_fields_update(
    db: AsyncSession,
    workspace_id: UUID,
    skill_id: UUID,
    actor_user_id: UUID,
    fields: dict[str, Any],
) -> SkillFieldsDraft:
    """JSON 更新的前置：合并出 frontmatter 并带上所依据的内容哈希。fields 不含正文。"""
    return await SkillService(db).prepare_fields_update(workspace_id, skill_id, actor_user_id, **fields)


async def create_skill(
    db: AsyncSession, workspace_id: UUID, actor_user_id: UUID, bundle: SkillBundle
) -> SkillResponse:
    record = await SkillService(db).create_bundle(workspace_id, actor_user_id, bundle)
    return skill_response(record)


async def update_skill(
    db: AsyncSession,
    workspace_id: UUID,
    skill_id: UUID,
    actor_user_id: UUID,
    bundle: SkillBundle,
    base_hash: str | None,
) -> SkillResponse:
    """JSON 更新的条件写回：记录仍是合并所依据的内容才写。"""
    record = await SkillService(db).update_bundle(
        workspace_id, skill_id, actor_user_id, bundle, base_hash=base_hash
    )
    return skill_response(record)


async def replace_skill(
    db: AsyncSession, workspace_id: UUID, skill_id: UUID, actor_user_id: UUID, bundle: SkillBundle
) -> SkillResponse:
    """zip 整份覆盖：不依据原内容。"""
    record = await SkillService(db).update_bundle(
        workspace_id, skill_id, actor_user_id, bundle, base_hash=ANY_CONTENT
    )
    return skill_response(record)


async def read_skill_source(db: AsyncSession, workspace_id: UUID, skill_id: UUID) -> SkillSource:
    return await SkillService(db).get_source(workspace_id, skill_id)


async def read_skill_detail(
    db: AsyncSession,
    workspace_id: UUID,
    skill_id: UUID,
    parses: SkillMdParses,
    mimes: SkillMimes,
) -> SkillDetailResponse:
    return await SkillService(db).get_detail(workspace_id, skill_id, parses, mimes)


async def list_skills(
    db: AsyncSession,
    workspace_id: UUID,
    *,
    keyword: str | None,
    is_enabled: bool | None,
    limit: int,
    offset: int,
) -> PageResponse[SkillResponse]:
    return await SkillService(db).list_skills(
        workspace_id,
        keyword=keyword,
        is_enabled=is_enabled,
        limit=limit,
        offset=offset,
    )


async def set_skill_enabled(
    db: AsyncSession, workspace_id: UUID, skill_id: UUID, actor_user_id: UUID, enabled: bool
) -> SkillResponse:
    record = await SkillService(db).set_enabled(workspace_id, skill_id, actor_user_id, enabled)
    return skill_response(record)


async def delete_skill(
    db: AsyncSession,
    workspace_id: UUID,
    skill_id: UUID,
    actor_user_id: UUID,
) -> bool:
    """软删除并清理市场安装关联和 agent 绑定；记录不存在时返回 False。"""
    return await SkillService(db).delete_skill(workspace_id, skill_id, actor_user_id)
