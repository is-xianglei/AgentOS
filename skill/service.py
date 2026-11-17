import asyncio
import os
import shutil
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal

from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from core.config import SKILL_EXEC_INTERPRETERS, settings
from core.errors import AgentException
from core.executor import ExecResult, Executor, get_executor
from skill.models import SkillRecord
from skill.parser import (
    ENCODING_UTF8,
    SKILL_MD,
    SkillBundle,
    build_skill_md,
    build_skill_zip,
    compute_skill_hash,
    decode_file,
    guess_mime,
    normalize_relative_path,
    parse_skill_md,
    parse_skill_zip,
)
from skill.repository import SkillRepository
from skill.schemas import SkillDetailResponse, SkillResourceItem, SkillValidateResult
from workspace.service import WorkspaceService

_WRITE_ROLES = {"owner", "admin"}


@dataclass(frozen=True)
class SkillResource:
    """单个资源的读取结果;text 为 None 表示二进制,只给描述不内联。"""

    relative_path: str
    mime: str
    size: int
    text: str | None


@dataclass(frozen=True)
class SkillArchive:
    """导出结果:name 用作下载文件名,data 为 zip 字节。"""

    name: str
    data: bytes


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
    skill_id: int | None


class SkillService:
    """skill 上传 / JSON 写入 / 启停 / 读取 / 导出 / 执行的业务编排层。"""

    def __init__(self, db: AsyncSession, executor: Executor | None = None) -> None:
        self.db = db
        self.repo = SkillRepository(db)
        self._executor = executor

    @property
    def executor(self) -> Executor:
        """首次执行脚本时才获取执行器；测试可通过构造参数注入替身。"""
        if self._executor is None:
            self._executor = get_executor()
        return self._executor

    async def create_from_bundle(
        self,
        workspace_id: int,
        actor_user_id: int,
        file_bytes: bytes,
    ) -> SkillRecord:
        """上传 zip 新建 skill;同名有效记录返回 409,同名软删记录原地复活。"""
        await self._require_write_access(workspace_id, actor_user_id)
        return await self._create(workspace_id, actor_user_id, parse_skill_zip(file_bytes))

    async def create_from_fields(
        self,
        workspace_id: int,
        actor_user_id: int,
        *,
        name: str,
        description: str,
        body: str,
        version: str | None,
        compatibility: str | None,
        metadata: dict[str, Any] | None,
    ) -> SkillRecord:
        """JSON 新建:服务端拼 SKILL.md;同名冲突规则与 zip 上传一致。"""
        await self._require_write_access(workspace_id, actor_user_id)
        frontmatter: dict[str, Any] = {"name": name, "description": description}
        _merge_optional_fields(frontmatter, version, compatibility, metadata)
        bundle = SkillBundle.from_content(build_skill_md(frontmatter, body))
        return await self._create(workspace_id, actor_user_id, bundle)

    async def update_from_fields(
        self,
        workspace_id: int,
        skill_id: int,
        actor_user_id: int,
        *,
        name: str | None,
        description: str,
        body: str,
        version: str | None,
        compatibility: str | None,
        metadata: dict[str, Any] | None,
    ) -> SkillRecord:
        """JSON 更新:name 不可改;可选字段为 None 时保留原值,非托管 frontmatter 键与附属文件保留。"""
        await self._require_write_access(workspace_id, actor_user_id)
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
        bundle = SkillBundle.from_content(build_skill_md(frontmatter, body), record.extra_files)
        return await self._update(workspace_id, actor_user_id, record, bundle)

    async def replace_bundle(
        self,
        workspace_id: int,
        skill_id: int,
        actor_user_id: int,
        file_bytes: bytes,
    ) -> SkillRecord:
        """用 zip 覆盖指定 skill;SKILL.md 的 name 必须与记录一致,内容哈希不变时直接返回。"""
        await self._require_write_access(workspace_id, actor_user_id)
        record = await self._require_skill(workspace_id, skill_id)
        bundle = parse_skill_zip(file_bytes)
        if bundle.name != record.name:
            raise AgentException.message(
                f"bundle 的 name 与目标 skill 不一致: 目标为 {record.name},bundle 为 {bundle.name}",
                {"name": record.name, "bundle_name": bundle.name},
                status_code=400,
            )
        return await self._update(workspace_id, actor_user_id, record, bundle)

    async def _create(
        self,
        workspace_id: int,
        actor_user_id: int,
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
        workspace_id: int,
        actor_user_id: int,
        record: SkillRecord,
        bundle: SkillBundle,
    ) -> SkillRecord:
        """覆盖已有 skill；内容哈希不变时不写库，重复提交保持幂等。"""
        if record.skill_hash == bundle.skill_hash:
            return record
        return await self._save_bundle(workspace_id, actor_user_id, bundle, record)

    async def _save_bundle(
        self,
        workspace_id: int,
        actor_user_id: int,
        bundle: SkillBundle,
        record: SkillRecord | None,
    ) -> SkillRecord:
        # 提交交给请求边界（get_db）统一处理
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

    async def validate(self, file_bytes: bytes) -> SkillValidateResult:
        """上传预检,不落库。"""
        try:
            bundle = parse_skill_zip(file_bytes)
        except AgentException as exc:
            return SkillValidateResult(ok=False, errors=[exc.message])
        return SkillValidateResult(ok=True, name=bundle.name, description=bundle.description)

    async def set_enabled(
        self,
        workspace_id: int,
        skill_id: int,
        actor_user_id: int,
        enabled: bool,
    ) -> SkillRecord:
        """启用或禁用;agent 绑定保留,禁用期间由运行时过滤,重新启用后原绑定直接生效。"""
        await self._require_write_access(workspace_id, actor_user_id)
        record = await self._require_skill(workspace_id, skill_id)
        if record.is_enabled == enabled:
            return record
        return await self.repo.set_enabled(record, enabled)

    async def get_catalog(
        self,
        workspace_id: int,
        skill_ids: list[int] | None = None,
    ) -> str:
        """渲染供发现用的 catalog 文本,只列已启用 skill;每行 `- {name}: {description}`。"""
        records = await self.repo.list_enabled(workspace_id, skill_ids)
        if not records:
            return "(当前没有可用的 skill)"
        return "\n".join(f"- {r.name}: {r.description}" for r in records)

    async def list_skills(self, workspace_id: int) -> list[SkillRecord]:
        """列表接口:全部未软删 skill(含禁用),按创建时间倒序。"""
        return await self.repo.list_all(workspace_id)

    async def get_detail(self, workspace_id: int, skill_id: int) -> SkillDetailResponse:
        """详情:元数据 + frontmatter + 附属文件清单 + 正文;禁用的 skill 同样可查看。"""
        record = await self._require_skill(workspace_id, skill_id)
        return SkillDetailResponse(
            id=record.id,
            workspace_id=record.workspace_id,
            name=record.name,
            description=record.description,
            version=record.version,
            scope=record.scope,
            is_enabled=record.is_enabled,
            created_at=record.created_at,
            updated_at=record.updated_at,
            frontmatter=record.frontmatter or {},
            resources=_resource_items(record.extra_files),
            body=parse_skill_md(record.content).body,
        )

    async def export_bundle(self, workspace_id: int, skill_id: int) -> SkillArchive:
        """导出 zip,结构与上传一致,可直接用于 zip 覆盖或删除后重新上传。"""
        record = await self._require_skill(workspace_id, skill_id)
        bundle = SkillBundle.from_content(record.content, record.extra_files)
        return SkillArchive(name=record.name, data=build_skill_zip(bundle))

    async def load_body(self, workspace_id: int, name: str) -> str:
        """取 SKILL.md 正文,剥离 frontmatter(避免把 YAML 头喂给模型)。"""
        record = await self._require_enabled_skill(workspace_id, name)
        return parse_skill_md(record.content).body

    async def list_resources(self, workspace_id: int, name: str) -> list[SkillResourceItem]:
        """运行时列出已启用 skill 的附属文件清单，不含 SKILL.md 本身。"""
        record = await self._require_enabled_skill(workspace_id, name)
        return _resource_items(record.extra_files)

    async def read_resource(
        self,
        workspace_id: int,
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
                mime=guess_mime(rel),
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
                mime=guess_mime(rel),
                size=len(text.encode("utf-8")),
                text=text,
            )
        # 二进制资源不内联内容，只给出解码后的字节数。
        return SkillResource(
            relative_path=rel,
            mime=guess_mime(rel),
            size=len(decode_file(entry)),
            text=None,
        )

    async def run_script(
        self,
        workspace_id: int,
        name: str,
        relative_path: str,
        args: list[str] | None = None,
        stdin_text: str | None = None,
    ) -> ExecResult:
        """把整个 bundle 物化到临时目录后执行 scripts/ 下脚本,cwd 为 skill 根。"""
        if not settings.skill_exec_enabled:
            raise AgentException.message(
                "skill 脚本执行已被禁用(AGENTOS_SKILL_EXEC_ENABLED=false)"
            )
        rel = normalize_relative_path(relative_path)
        if not rel.startswith("scripts/"):
            raise AgentException.message(f"脚本路径必须位于 scripts/ 下: {relative_path!r}")
        _, ext = os.path.splitext(rel)
        interpreter = SKILL_EXEC_INTERPRETERS.get(ext)
        if not interpreter:
            raise AgentException.message(f"脚本扩展名 {ext!r} 不在解释器白名单内,拒绝执行")
        record = await self._require_enabled_skill(workspace_id, name)
        if rel not in record.extra_files:
            raise AgentException.message(f"脚本不存在: {name}/{rel}", status_code=404)

        workdir = tempfile.mkdtemp(prefix="skillrun-")
        try:
            skill_root = await asyncio.to_thread(
                _materialize,
                Path(workdir).resolve(),
                record.name,
                record.content,
                record.extra_files,
            )
            argv = [*interpreter, str(skill_root / rel), *(args or [])]
            stdin_bytes = None
            if stdin_text is not None:
                stdin_bytes = stdin_text.encode("utf-8")
            # 最小 env 白名单:严禁下发 API Key、数据库连接串等敏感变量。
            env = {
                "PATH": os.environ.get("PATH", ""),
                "LANG": os.environ.get("LANG", "C.UTF-8"),
            }
            return await self.executor.run(
                workdir=str(skill_root),
                argv=argv,
                stdin=stdin_bytes,
                timeout=settings.skill_exec_timeout,
                env=env,
            )
        finally:
            shutil.rmtree(workdir, ignore_errors=True)

    async def require_bindable_skill_ids(
        self,
        workspace_id: int,
        skill_ids: list[int],
    ) -> list[int]:
        """校验Skill均属于当前工作区且未删除，返回去重后的ID；允许绑定已禁用的Skill。"""
        normalized = list(dict.fromkeys(skill_ids))
        await self._require_records_by_ids(workspace_id, normalized)
        return normalized

    async def get_enabled_names_by_ids(
        self,
        workspace_id: int,
        skill_ids: list[int],
    ) -> tuple[str, ...]:
        """按绑定顺序返回已启用Skill的名称；禁用的被过滤，保证运行时可调用集合不含禁用Skill。"""
        normalized = list(dict.fromkeys(skill_ids))
        records = await self._require_records_by_ids(workspace_id, normalized)
        enabled = {record.id: record.name for record in records if record.is_enabled}
        return tuple(enabled[skill_id] for skill_id in normalized if skill_id in enabled)

    async def build_snapshot(self, workspace_id: int, skill_id: int) -> dict[str, Any]:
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
        workspace_id: int,
        snapshot: dict[str, Any],
    ) -> SkillInstallDecision:
        """判定按快照安装时会怎么处理；只读，不写库也不加锁，安装预览只调这个方法。"""
        bundle = _bundle_from_snapshot(snapshot)
        existing = await self.repo.get_by_name_including_deleted(workspace_id, bundle.name)
        return _decide_install(bundle, existing)

    async def install_from_snapshot(
        self,
        workspace_id: int,
        actor_user_id: int,
        snapshot: dict[str, Any],
    ) -> SkillInstallDecision:
        """按快照安装 Skill：新建或恢复时写库，复用时不写库，冲突时报 409。

        判定与预览用同一个 _decide_install，区别只是这里先加行锁再判定，
        防止判定之后、写库之前同名记录被并发请求改掉。
        """
        await self._require_write_access(workspace_id, actor_user_id)
        bundle = _bundle_from_snapshot(snapshot)
        existing = await self.repo.lock_by_name(workspace_id, bundle.name)
        decision = _decide_install(bundle, existing)
        if decision.action == "conflict":
            raise AgentException.message(
                f"skill 名称已存在且内容不同: {bundle.name}",
                {"name": bundle.name},
                status_code=409,
            )
        if decision.action == "reuse":
            return decision

        # 新建和恢复都交给 _create：同名软删记录由 repo.save 原地复活，沿用原 ID。
        record = await self._create(workspace_id, actor_user_id, bundle)
        return SkillInstallDecision(name=record.name, action=decision.action, skill_id=record.id)

    async def overwrite_from_snapshot(
        self,
        workspace_id: int,
        skill_id: int,
        actor_user_id: int,
        snapshot: dict[str, Any],
    ) -> SkillRecord:
        """用快照覆盖指定 Skill；名称必须与记录一致，内容哈希不变时不写库。"""
        await self._require_write_access(workspace_id, actor_user_id)
        record = await self._require_skill(workspace_id, skill_id)
        bundle = _bundle_from_snapshot(snapshot)
        if bundle.name != record.name:
            raise AgentException.message(
                f"快照的 name 与目标 skill 不一致: 目标为 {record.name},快照为 {bundle.name}",
                {"name": record.name, "snapshot_name": bundle.name},
                status_code=400,
            )
        return await self._update(workspace_id, actor_user_id, record, bundle)

    async def filter_existing_ids(self, workspace_id: int, skill_ids: list[int]) -> set[int]:
        """返回其中仍存在（未软删除）的 Skill ID，已禁用的也算存在；不存在的不报错。"""
        records = await self.repo.list_by_ids(workspace_id, list(dict.fromkeys(skill_ids)))
        existing_ids: set[int] = set()
        for record in records:
            existing_ids.add(record.id)
        return existing_ids

    async def filter_existing_ids_across_workspaces(self, skill_ids: list[int]) -> set[int]:
        """不限工作区，返回其中仍存在（未软删除）的 Skill ID，已禁用的也算存在。

        供市场统计安装次数：安装记录分布在各个工作区，要一次批量确认装出来的 Skill 还在。
        """
        existing_ids = await self.repo.list_existing_ids(list(dict.fromkeys(skill_ids)))
        return set(existing_ids)

    async def delete_skill(
        self,
        workspace_id: int,
        skill_id: int,
        actor_user_id: int,
    ) -> bool:
        """软删除并清理市场安装关联和 agent 绑定;记录不存在或属于别的工作区时返回 False。"""
        await self._require_write_access(workspace_id, actor_user_id)
        record = await self.repo.get_by_id(workspace_id, skill_id)
        if record is None:
            return False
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
        workspace_id: int,
        skill_ids: list[int],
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

    async def _require_skill(self, workspace_id: int, skill_id: int) -> SkillRecord:
        """HTTP 管理入口:别的工作区的 ID 与不存在报同一条 404,不泄露存在性。"""
        record = await self.repo.get_by_id(workspace_id, skill_id)
        if record is None:
            raise AgentException.message(f"skill 不存在: {skill_id}", status_code=404)
        return record

    async def _require_enabled_skill(self, workspace_id: int, name: str) -> SkillRecord:
        """运行时入口:禁用与不存在对模型同样不可见,统一报同一条错误。"""
        record = await self.repo.get_by_name(workspace_id, name)
        if record is None or not record.is_enabled:
            raise AgentException.message(f"skill 不存在或已禁用: {name}", status_code=404)
        return record

    async def _require_write_access(self, workspace_id: int, actor_user_id: int) -> None:
        """写操作仅限工作区 owner 和 admin。"""
        await self.db.run_sync(
            lambda sync_db: WorkspaceService(sync_db).require_workspace_role(
                workspace_id,
                actor_user_id,
                _WRITE_ROLES,
            )
        )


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
        {"name": name},
        status_code=409,
    )


def _bundle_from_snapshot(snapshot: dict[str, Any]) -> SkillBundle:
    """把 Skill 快照还原成 SkillBundle：走与上传相同的 SKILL.md 校验，并核对名称和哈希。"""
    bundle = SkillBundle.from_content(snapshot["content"], snapshot["extra_files"])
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


def _resource_items(extra_files: dict[str, dict[str, str]]) -> list[SkillResourceItem]:
    """按路径排序生成资源清单；size 为解码后的原始字节数。"""
    return [
        SkillResourceItem(
            relative_path=rel,
            size=len(decode_file(entry)),
            mime=guess_mime(rel),
            encoding=entry["encoding"],
        )
        for rel, entry in sorted(extra_files.items())
    ]


def _materialize(
    workdir: Path,
    name: str,
    content: str,
    extra_files: dict[str, dict[str, str]],
) -> Path:
    """把 bundle 解码写入 workdir/{name}/,返回 skill 根;写盘前逐个校验路径不越出根目录。"""
    root = (workdir / normalize_relative_path(name)).resolve()
    if not root.is_relative_to(workdir):
        raise AgentException.message(f"skill 名称非法: {name!r}")
    files: dict[str, bytes] = {SKILL_MD: content.encode("utf-8")}
    for rel, entry in extra_files.items():
        files[rel] = decode_file(entry)
    for rel, data in files.items():
        dest = (root / normalize_relative_path(rel)).resolve()
        if not dest.is_relative_to(root):
            raise AgentException.message(f"资源路径越出 skill 根目录: {rel!r}")
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_bytes(data)
    return root
