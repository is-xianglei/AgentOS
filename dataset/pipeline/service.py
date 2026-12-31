"""数据流水线的数据层（docs/data-integration-design.html「D3 数据流水线」）。

只做库表与规则：沙箱执行、MinIO 暂存与 n8n 调用在 dataset/pipeline/actions.py。试运行、校验、发布这类夹着外部
I/O 的流程拆成「读取操作给上下文 → 动作层 I/O → 写入操作复核并落库」。报错原文照参考项目。
"""

import copy
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any
from uuid import UUID
from zoneinfo import ZoneInfo

from sqlalchemy.ext.asyncio import AsyncSession

from authorization.catalog import Permission
from authorization.service import AuthorizationService
from core.errors import AgentException
from dataset.models import (
    DatasetWriteLockRecord,
    PipelineRecord,
    PipelineRunRecord,
    PipelineScriptVersionRecord,
    PipelineVersionRecord,
)
from dataset.pipeline import contract
from dataset.pipeline.repository import PipelineRepository
from dataset.pipeline.schemas import (
    ArchiveResult,
    PipelineCreate,
    PipelineItem,
    PipelineOverview,
    PipelinePage,
    PipelineRunView,
    PipelineUpdate,
    PublishResult,
    ScriptVersionList,
    ScriptVersionView,
    TrendDay,
)
from dataset.repository import DatasetRepository
from dataset.rows import parse_primary_key
from dataset.schemas import MappingSource
from dataset.service import DatasetService, dataset_error, utc_now
from dataset.tasks.service import (
    archive_blocked_message,
    enable_blocked_message,
    pipeline_task_refs,
    task_counts,
)
from datasource import service as datasource_service

ENGINES = ("n8n", "python", "sql")
SCRIPT_VERSION_KEEP = 20
_SHANGHAI = ZoneInfo("Asia/Shanghai")
_ATTESTATION_KEYS = ("column_definitions_hash", "execution_hash", "dry_run_id", "output_checksum")
_RETIRED = (
    "系统自定义（canvas）与 route A/B/C 流水线已下线，无法试运行；请改用 n8n 流水线或 Python 脚本。"
)
_N8N_UNGOVERNED = "缺少数据管家治理记录，无法运行。请删除后在数据管家重新新建该流水线。"


@dataclass(frozen=True)
class PipelineContext:
    """动作层执行试运行、脚本、校验、发布所需的流水线快照。"""

    pipeline_id: UUID
    name: str
    engine: str
    status: str
    script: str
    definition: dict[str, Any]
    source_dataset_id: UUID | None
    definitions: tuple[dict[str, Any], ...]
    attestation: dict[str, Any] | None
    target_name: str
    target_exists: bool
    target_primary_key: tuple[str, ...]
    target_columns: tuple[str, ...]


class PipelineService:
    def __init__(self, db: AsyncSession):
        self.db = db
        self.repo = PipelineRepository(db)
        self.datasets = DatasetService(db)
        self.dataset_repo = DatasetRepository(db)

    # -------------------------------------------------------------- 查找与权限

    async def get(
        self, workspace_id: UUID, pipeline_id: UUID, *, for_update: bool = False
    ) -> PipelineRecord:
        record = await self.repo.get(workspace_id, pipeline_id, for_update=for_update)
        if record is None:
            raise dataset_error("pipeline_not_found", "流水线不存在", {"pipeline_id": pipeline_id})
        return record

    async def require_editor(
        self, workspace_id: UUID, user_id: UUID, record: PipelineRecord
    ) -> None:
        """照参考 pipeline_access_guard：所有者或管理员才能修改（P5）。"""
        if record.created_by_user_id == user_id or await self.datasets.is_manager(
            workspace_id, user_id
        ):
            return
        raise dataset_error("dataset_permission_denied", "仅流水线创建者或工作区管理员可以修改")

    async def views(self, records: Sequence[PipelineRecord]) -> list[PipelineItem]:
        ids = [item.id for item in records]
        targets = await self.dataset_repo.curated_by_pipeline(ids)
        counts = await task_counts(self.db, ids)
        latest_runs = await self.repo.latest_runs(ids)
        return [
            await self.view(item, targets.get(item.id, []), counts.get(item.id, 0), latest_runs)
            for item in records
        ]

    async def view(
        self,
        record: PipelineRecord,
        targets: Sequence[UUID] | None = None,
        task_count: int | None = None,
        latest_runs: Mapping[UUID, PipelineRunRecord] | None = None,
    ) -> PipelineItem:
        if targets is None:
            targets = (await self.dataset_repo.curated_by_pipeline([record.id])).get(record.id, [])
        if task_count is None:
            task_count = (await task_counts(self.db, [record.id])).get(record.id, 0)
        if latest_runs is None:
            latest_runs = await self.repo.latest_runs([record.id])
        latest = latest_runs.get(record.id)
        return PipelineItem(
            id=record.id,
            name=record.name,
            domain=record.domain or "通用",
            description=record.description or "",
            source_dataset_id=record.source_dataset_id,
            definition=dict(record.definition or {}),
            status=record.status or "draft",
            engine=record.engine,
            enabled=bool(record.enabled),
            column_definitions=[dict(item) for item in record.column_definitions or []],
            version=record.version or 1,
            target_curated_ids=sorted(targets),
            task_count=task_count,
            created_at=record.created_at,
            updated_at=record.updated_at,
            last_run_id=latest.id if latest is not None else None,
            last_run_status=latest.status if latest is not None else record.last_run_status,
            last_run_at=(latest.started_at or latest.created_at) if latest else record.last_run_at,
            last_run_error=latest.error_log if latest is not None else record.last_run_error,
        )

    # -------------------------------------------------------------- 列表

    async def mapping_sources(
        self, workspace_id: UUID, user_id: UUID, *, search: str, offset: int, limit: int
    ) -> tuple[list[MappingSource], int]:
        """读取可选流水线身份，不向对话提供脚本、连接参数或运行日志。"""
        await AuthorizationService(self.db).require(workspace_id, user_id, Permission.PIPELINE_READ)
        records, total = await self.repo.page(
            workspace_id, search=search, engine="", status="", enabled=None, offset=offset,
            limit=limit, summary_only=True,
        )
        items = [
            MappingSource(id=item.id, name=item.name, kind="pipeline", status=item.status)
            for item in records
        ]
        return items, total

    async def page(
        self,
        workspace_id: UUID,
        *,
        search: str,
        engine: str,
        status: str,
        enabled: bool | None,
        page: int,
        page_size: int,
        paginated: bool,
    ) -> PipelinePage | list[PipelineItem]:
        if not paginated:
            records, _ = await self.repo.page(
                workspace_id,
                search=search,
                engine=engine,
                status=status,
                enabled=enabled,
                offset=0,
                limit=100,
            )
            return await self.views(records)
        records, total = await self.repo.page(
            workspace_id,
            search=search,
            engine=engine,
            status=status,
            enabled=enabled,
            offset=(page - 1) * page_size,
            limit=page_size,
        )
        return PipelinePage(
            items=await self.views(records),
            total=total,
            page=page,
            page_size=page_size,
            overview=await self.overview(workspace_id),
        )

    async def overview(self, workspace_id: UUID) -> PipelineOverview:
        """全量口径，不受筛选影响；「今日」按上海时区（同参考）。"""
        active = await self.repo.active(workspace_id)
        ids = [item.id for item in active]
        latest_runs = await self.repo.latest_runs(ids)
        today = utc_now().astimezone(_SHANGHAI).date()
        start = datetime.combine(today - timedelta(days=6), datetime.min.time(), tzinfo=_SHANGHAI)
        days: dict[str, TrendDay] = {}
        for offset in range(6, -1, -1):
            day_key = (today - timedelta(days=offset)).isoformat()
            days[day_key] = TrendDay(date=day_key, runs=0, errors=0, success=0)
        for created_at, status in await self.repo.run_days(ids, start):
            day = days.get(created_at.astimezone(_SHANGHAI).date().isoformat())
            if day is None:
                continue
            day.runs += 1
            if status == "success":
                day.success += 1
            elif status == "failed":
                day.errors += 1
        latest_failed = 0
        for item in active:
            latest = latest_runs.get(item.id)
            if (latest.status if latest is not None else item.last_run_status) == "failed":
                latest_failed += 1
        return PipelineOverview(
            total=len(active),
            published=sum(1 for item in active if item.status == "published"),
            enabled=sum(1 for item in active if item.enabled),
            latest_failed=latest_failed,
            trend_7d=list(days.values()),
        )

    async def status_counts(self, workspace_id: UUID) -> dict[str, int]:
        counts: dict[str, int] = {}
        for item in await self.repo.active(workspace_id):
            counts[item.status] = counts.get(item.status, 0) + 1
        return counts

    # -------------------------------------------------------------- 新建、修改、归档、克隆、启停

    async def create(self, workspace_id: UUID, user_id: UUID, body: PipelineCreate) -> PipelineItem:
        definition = dict(body.definition or {})
        engine = str(definition.get("engine") or "")
        if engine not in ENGINES:
            raise dataset_error(
                "validation_failed",
                "仅支持创建 n8n、Python 脚本或 SQL 数据库流水线；"
                "系统自定义（canvas）流水线已下线。",
            )
        if engine == "sql" and definition.get("sql"):
            await self._validate_sql_definition(workspace_id, user_id, definition)
        if await self.repo.name_taken(workspace_id, body.name):
            raise dataset_error("validation_failed", "已存在同名 Pipeline，请更换名称。")
        record = await self.repo.add(
            PipelineRecord(
                workspace_id=workspace_id,
                name=body.name,
                domain=body.domain or "通用",
                description=body.description or "",
                engine=engine,
                status="draft",
                enabled=False,
                version=1,
                definition=definition,
                column_definitions=[],
                created_by_user_id=user_id,
            )
        )
        return await self.view(record, [])

    async def update(
        self, workspace_id: UUID, user_id: UUID, pipeline_id: UUID, body: PipelineUpdate
    ) -> PipelineItem:
        record = await self.get(workspace_id, pipeline_id, for_update=True)
        await self.require_editor(workspace_id, user_id, record)
        fields = set(body.model_fields_set)
        if record.engine == "n8n":
            blocked = sorted(fields - {"name", "description", "domain", "column_definitions"})
            if blocked:
                raise dataset_error(
                    "validation_failed",
                    f"该流水线由数据管家托管（n8n 引擎），字段 {', '.join(blocked)} 请在数据管家对话中修改。",
                )
        if record.status == "published":
            blocked = sorted(fields - {"name", "description"})
            if blocked:
                raise dataset_error(
                    "conflict",
                    "流水线已发布，名称与描述仍可修改，但编排、字段契约及数据源配置已封版。"
                    f"不可修改字段：{', '.join(blocked)}。",
                )
        if record.engine == "python" and "definition" in fields:
            raise dataset_error(
                "validation_failed",
                "该流水线是 Python 脚本流水线：脚本请在脚本编辑页修改并保存（保存会重新执行并校验输出格式）。",
            )
        if "column_definitions" in fields:
            errors = contract.validate_contract_structure(body.column_definitions or [])
            if errors:
                raise dataset_error(
                    "validation_failed",
                    f"字段契约结构非法：{'；'.join(errors)}。请回到「设置主键组」修正。",
                )
            record.column_definitions = contract.normalize_definitions(body.column_definitions)
        if "definition" in fields and body.definition is not None:
            new_definition = dict(body.definition)
            if record.engine == "sql":
                await self._validate_sql_definition(workspace_id, user_id, new_definition)
            record.definition = new_definition
        if "domain" in fields and body.domain is not None:
            record.domain = body.domain or "通用"
        if "description" in fields and body.description is not None:
            record.description = body.description
        if "name" in fields and body.name is not None:
            name = body.name.strip()
            if not name:
                raise dataset_error("validation_failed", "流水线名称不能为空")
            if await self.repo.name_taken(workspace_id, name, exclude_id=record.id):
                raise dataset_error("validation_failed", "已存在同名 Pipeline，请更换名称。")
            record.name = name
        self._expire_attestation(record)
        record.updated_at = utc_now()
        await self.db.flush()
        return await self.view(record)

    async def _validate_sql_definition(
        self, workspace_id: UUID, user_id: UUID, definition: dict[str, Any]
    ) -> None:
        sql = dict(definition.get("sql") or {})
        try:
            data_source_id = UUID(str(sql.get("data_source_id")))
        except (TypeError, ValueError) as exc:
            raise dataset_error("validation_failed", "数据库流水线必须选择有效的数据源") from exc
        if not str(sql.get("query") or "").strip():
            raise dataset_error("validation_failed", "数据库流水线 SQL 不能为空")
        provider = str(sql.get("provider") or "")
        try:
            source = await datasource_service.require_use(
                self.db, workspace_id, user_id, data_source_id
            )
        except AgentException as exc:
            raise dataset_error("validation_failed", exc.message) from exc
        if provider and provider != source.source_type:
            raise dataset_error("validation_failed", "所选数据库类型与数据源配置不一致")
        sql["provider"] = source.source_type
        sql["connection_version"] = source.connection_version
        definition["sql"] = sql

    def _expire_attestation(self, record: PipelineRecord) -> None:
        """契约或执行内容变了，旧校验凭证作废（P3）。"""
        attestation = record.validation_attestation
        if not attestation:
            return
        if attestation.get("column_definitions_hash") != contract.definitions_hash(
            record.column_definitions
        ):
            record.validation_attestation = None
            return
        # n8n 的执行内容以远端工作流版本为准（N2），发布时再核对，这里不比定义哈希。
        if record.engine != "n8n" and attestation.get("execution_hash") != contract.execution_hash(
            record.definition, record.source_dataset_id
        ):
            record.validation_attestation = None

    async def archive(self, workspace_id: UUID, user_id: UUID, pipeline_id: UUID) -> ArchiveResult:
        record = await self.get(workspace_id, pipeline_id, for_update=True)
        await self.require_editor(workspace_id, user_id, record)
        await self.ensure_unreferenced(record, "archive")
        record.status = "archived"
        record.enabled = False
        record.updated_at = utc_now()
        await self.db.flush()
        return ArchiveResult(status="archived", id=record.id)

    async def clone(
        self,
        workspace_id: UUID,
        user_id: UUID,
        pipeline_id: UUID,
        name: str | None = None,
        definition: dict[str, Any] | None = None,
    ) -> PipelineItem:
        """克隆为草稿；n8n 由动作层先在远端复制工作流，再传入新名称与新定义。"""
        source = await self.get(workspace_id, pipeline_id)
        await self.require_editor(workspace_id, user_id, source)
        if source.engine == "n8n" and definition is None:
            raise dataset_error(
                "conflict",
                "n8n 流水线缺少数据管家治理记录，无法克隆；请先在数据管家中修复该流水线。",
            )
        if source.engine not in ENGINES:
            raise dataset_error(
                "validation_failed",
                "仅支持克隆 n8n 流水线或 Python 脚本流水线；该流水线引擎已下线。",
            )
        name = name or await self.clone_name(workspace_id, source.name)
        record = await self.repo.add(
            PipelineRecord(
                workspace_id=workspace_id,
                name=name,
                domain=source.domain,
                description=source.description,
                engine=source.engine,
                status="draft",
                enabled=False,
                version=1,
                source_dataset_id=source.source_dataset_id,
                definition=copy.deepcopy(
                    definition if definition is not None else dict(source.definition or {})
                ),
                column_definitions=copy.deepcopy(list(source.column_definitions or [])),
                created_by_user_id=user_id,
            )
        )
        return await self.view(record, [])

    async def clone_name(self, workspace_id: UUID, base: str) -> str:
        for index in range(1, 100):
            suffix = "_复制" if index == 1 else f"_复制{index}"
            candidate = base[: 200 - len(suffix)] + suffix
            if not await self.repo.name_taken(workspace_id, candidate):
                return candidate
        raise dataset_error("validation_failed", "可用克隆名称已耗尽，请先整理历史副本。")

    async def set_enabled(
        self, workspace_id: UUID, user_id: UUID, pipeline_id: UUID, enabled: bool
    ) -> PipelineItem:
        record = await self.get(workspace_id, pipeline_id, for_update=True)
        await self.require_editor(workspace_id, user_id, record)
        if enabled and record.status != "published":
            raise dataset_error(
                "validation_failed", "只有已发布的流水线才能启用。请先在编辑向导中完成发布。"
            )
        if bool(record.enabled) == enabled:
            return await self.view(record)
        await self.ensure_unreferenced(record, "enable")
        record.enabled = enabled
        record.updated_at = utc_now()
        await self.db.flush()
        return await self.view(record)

    async def ensure_unreferenced(self, record: PipelineRecord, purpose: str) -> None:
        """被数据任务引用（不区分是否启用）时不能归档、不能切换启用状态（文案照参考）。"""
        refs = await pipeline_task_refs(self.db, record.id)
        if not refs:
            return
        if purpose == "archive":
            raise dataset_error("validation_failed", archive_blocked_message(refs))
        raise dataset_error("conflict", enable_blocked_message(record.name, refs))

    # -------------------------------------------------------------- 动作层上下文

    async def context(
        self, workspace_id: UUID, user_id: UUID | None, pipeline_id: UUID
    ) -> PipelineContext:
        """user_id 为 None 表示只读访问（如分页读试运行结果），否则要求所有者或管理员。"""
        record = await self.get(workspace_id, pipeline_id)
        if user_id is not None:
            await self.require_editor(workspace_id, user_id, record)
        target = await self._target(record)
        python = dict((record.definition or {}).get("python") or {})
        return PipelineContext(
            pipeline_id=record.id,
            name=record.name,
            engine=record.engine,
            status=record.status,
            script=str(python.get("script") or ""),
            definition=dict(record.definition or {}),
            source_dataset_id=record.source_dataset_id,
            definitions=tuple(contract.normalize_definitions(record.column_definitions)),
            attestation=dict(record.validation_attestation)
            if record.validation_attestation
            else None,
            target_name=target[0],
            target_exists=target[1],
            target_primary_key=target[2],
            target_columns=target[3],
        )

    async def _target(
        self, record: PipelineRecord
    ) -> tuple[str, bool, tuple[str, ...], tuple[str, ...]]:
        """产物数据集：已有则取其名称、主键与列，否则按参考命名「{流水线名} curated」。"""
        ids_by_pipeline = await self.dataset_repo.curated_by_pipeline([record.id])
        ids = ids_by_pipeline.get(record.id, [])
        dataset = await self.dataset_repo.get(None, ids[0]) if ids else None
        if dataset is None:
            return f"{record.name} curated", False, (), ()
        return (
            dataset.name,
            True,
            tuple(parse_primary_key(dataset.primary_key)),
            tuple(str(item["name"]) for item in dataset.columns or []),
        )

    async def record_attestation(
        self,
        workspace_id: UUID,
        user_id: UUID,
        pipeline_id: UUID,
        attestation: dict[str, Any] | None,
    ) -> None:
        record = await self.get(workspace_id, pipeline_id, for_update=True)
        await self.require_editor(workspace_id, user_id, record)
        if attestation and attestation.get("engine") == "sql":
            current_hash = contract.execution_hash(record.definition, record.source_dataset_id)
            if record.engine != "sql" or current_hash != attestation.get("execution_hash"):
                raise dataset_error("conflict", "校验期间 SQL 或数据源已变更，请重新试运行")
        record.validation_attestation = attestation

    async def invalidate_attestation(self, workspace_id: UUID, pipeline_id: UUID) -> None:
        record = await self.get(workspace_id, pipeline_id, for_update=True)
        record.validation_attestation = None

    async def publish(
        self,
        workspace_id: UUID,
        user_id: UUID,
        pipeline_id: UUID,
        enable: bool,
        expected: Mapping[str, Any],
        n8n_release: Mapping[str, Any] | None = None,
    ) -> PublishResult:
        """写发布：复核凭证没被并发改动，写版本快照；主键与资产湖不一致只警告（同参考）。"""
        record = await self.get(workspace_id, pipeline_id, for_update=True)
        await self.require_editor(workspace_id, user_id, record)
        if record.status == "published":
            raise dataset_error("validation_failed", "流水线已是已发布状态。")
        if dict(record.validation_attestation or {}) != dict(expected):
            raise dataset_error(
                "conflict", "流水线在发布校验期间发生变化，请重新校验字段定义后再发布。"
            )
        warnings: list[str] = []
        keys = ",".join(
            contract.primary_keys(contract.normalize_definitions(record.column_definitions))
        )
        curated_by_pipeline = await self.dataset_repo.curated_by_pipeline([record.id])
        for dataset_id in curated_by_pipeline.get(record.id, []):
            dataset = await self.dataset_repo.get(None, dataset_id)
            if dataset is not None and keys and dataset.primary_key and dataset.primary_key != keys:
                warnings.append(
                    f"契约主键（{keys}）与资产湖数据集「{dataset.name}」已固化的主键（{dataset.primary_key}）"
                    "不一致：下次「全量覆盖」运行将重写湖中声明并重建实例身份；增量/合并入库在对齐前会失败。"
                )
        if n8n_release:
            definition = dict(record.definition or {})
            definition["n8n"] = {**dict(definition.get("n8n") or {}), **dict(n8n_release)}
            record.definition = definition
        if await self.repo.has_published_version(record.id):
            record.version = (record.version or 1) + 1
        record.status = "published"
        record.enabled = enable
        record.updated_at = utc_now()
        await self.repo.add(
            PipelineVersionRecord(
                pipeline_id=record.id,
                version=record.version or 1,
                definition=copy.deepcopy(dict(record.definition or {})),
                column_definitions=copy.deepcopy(list(record.column_definitions or [])),
                created_by_user_id=user_id,
            )
        )
        return PublishResult(
            id=record.id,
            status="published",
            version=record.version or 1,
            enabled=bool(record.enabled),
            warnings=warnings or None,
        )

    # -------------------------------------------------------------- n8n 工作流互斥

    async def acquire_engine_lock(
        self, workspace_id: UUID, pipeline_id: UUID, owner: str, stale_seconds: int
    ) -> None:
        """同一 n8n 工作流的预览、发布、启停互斥：锁住流水线行后占用写锁表的 n8n:{workflow_id}。"""
        record = await self.get(workspace_id, pipeline_id, for_update=True)
        key = f"n8n:{n8n_workflow_id(record.definition or {}) or record.id}"
        now = utc_now()
        existing = await self.dataset_repo.lock(key)
        if existing is not None:
            if existing.acquired_at > now - timedelta(seconds=stale_seconds):
                raise dataset_error(
                    "conflict", "该 n8n 流水线正在执行预览、运行或切换状态，请稍后重试。"
                )
            existing.owner = owner
            existing.acquired_at = now
            return
        await self.dataset_repo.add(
            DatasetWriteLockRecord(lock_key=key, owner=owner, acquired_at=now)
        )

    async def release_engine_lock(self, workspace_id: UUID, pipeline_id: UUID, owner: str) -> None:
        record = await self.repo.get(workspace_id, pipeline_id)
        if record is not None:
            key = f"n8n:{n8n_workflow_id(record.definition or {}) or record.id}"
            await self.dataset_repo.release_lock(key, owner)

    # -------------------------------------------------------------- 运行记录

    @staticmethod
    def run_view(record: PipelineRunRecord) -> PipelineRunView:
        return PipelineRunView(
            id=record.id,
            status=record.status,
            stats=dict(record.stats or {}),
            error_log=record.error_log,
            started_at=record.started_at,
            finished_at=record.finished_at,
        )

    async def runs(
        self, workspace_id: UUID, pipeline_id: UUID, limit: int
    ) -> list[PipelineRunView]:
        if await self.repo.get(workspace_id, pipeline_id) is None:
            return []
        return [self.run_view(item) for item in await self.repo.runs(pipeline_id, limit)]

    async def run(self, workspace_id: UUID, run_id: UUID) -> PipelineRunView:
        record = await self.repo.run(workspace_id, run_id)
        if record is None:
            raise dataset_error("run_not_found", "运行记录不存在", {"run_id": run_id})
        return self.run_view(record)

    # -------------------------------------------------------------- 脚本

    async def save_script(
        self,
        workspace_id: UUID,
        user_id: UUID,
        pipeline_id: UUID,
        script: str,
        columns: Sequence[str],
        row_count: int,
        duration_ms: int,
    ) -> PipelineItem:
        """复验通过后保存：写 definition.python、作废校验凭证、冻结一个脚本版本并只留最近 20 版。"""
        record = await self.get(workspace_id, pipeline_id, for_update=True)
        await self.require_editor(workspace_id, user_id, record)
        if record.status == "published":
            raise dataset_error(
                "conflict", "流水线已发布，脚本已封版不可修改。如需变更，请新建流水线。"
            )
        definition = dict(record.definition or {})
        definition["python"] = {
            "script": script,
            "saved_at": utc_now().isoformat(),
            "output_columns": list(columns),
        }
        record.definition = definition
        record.validation_attestation = None
        record.updated_at = utc_now()
        await self.repo.add(
            PipelineScriptVersionRecord(
                pipeline_id=record.id,
                version_no=await self.repo.max_script_version_no(record.id) + 1,
                script=script,
                output_columns=list(columns),
                row_count=row_count,
                duration_ms=duration_ms,
                created_by_user_id=user_id,
            )
        )
        now = utc_now()
        for stale in (await self.repo.script_versions(record.id))[SCRIPT_VERSION_KEEP:]:
            stale.is_deleted = True
            stale.deleted_at = now
        await self.db.flush()
        return await self.view(record)

    async def script_versions(self, workspace_id: UUID, pipeline_id: UUID) -> ScriptVersionList:
        record = await self.get(workspace_id, pipeline_id)
        if record.engine != "python":
            raise dataset_error("validation_failed", "该流水线不是 Python 脚本流水线。")
        return ScriptVersionList(
            items=[
                ScriptVersionView(
                    id=item.id,
                    version_no=item.version_no,
                    script=item.script,
                    output_columns=list(item.output_columns or []),
                    row_count=item.row_count,
                    duration_ms=item.duration_ms,
                    created_at=item.created_at,
                )
                for item in await self.repo.script_versions(record.id)
            ]
        )


def require_runnable(context: PipelineContext, *, purpose: str) -> None:
    """试运行前的引擎检查；n8n 引擎在 D3b 接入数据管家治理记录。"""
    if context.engine == "python":
        if not context.script.strip():
            raise dataset_error(
                "validation_failed", f"该 Python 脚本流水线尚未保存脚本，无法{purpose}。"
            )
        return
    if context.engine == "n8n":
        if not n8n_workflow_id(context.definition):
            raise dataset_error("validation_failed", f"试运行失败：{_N8N_UNGOVERNED}")
        return
    if context.engine == "sql":
        sql = context.definition.get("sql") or {}
        if not sql.get("data_source_id") or not str(sql.get("query") or "").strip():
            raise dataset_error(
                "validation_failed", f"该数据库流水线缺少数据源或 SQL，无法{purpose}。"
            )
        return
    raise dataset_error("pipeline_retired", _RETIRED)


def publish_precheck(context: PipelineContext) -> None:
    """发布的同步检查（照参考 publish_pipeline_release 前三步）；凭证复核在动作层。"""
    if context.status == "published":
        raise dataset_error("validation_failed", "流水线已是已发布状态。")
    if context.engine == "python":
        if not context.script.strip():
            raise dataset_error(
                "validation_failed",
                "Pipeline 校验失败，无法发布: "
                "['Python 脚本流水线尚未保存脚本，请到脚本编辑页编写并保存脚本。']",
            )
    elif context.engine == "n8n":
        if not n8n_workflow_id(context.definition):
            raise dataset_error(
                "validation_failed",
                "Pipeline 校验失败，无法发布: "
                "['缺少数据管家治理记录，无法发布。请删除后在数据管家重新新建该流水线。']",
            )
    elif context.engine == "sql":
        sql = context.definition.get("sql") or {}
        if not sql.get("data_source_id") or not str(sql.get("query") or "").strip():
            raise dataset_error(
                "validation_failed",
                "Pipeline 校验失败，无法发布: ['数据库流水线必须配置数据源和只读 SQL。']",
            )
    else:
        raise dataset_error(
            "validation_failed",
            "Pipeline 校验失败，无法发布: ['系统自定义（canvas）与 route A/B/C 流水线已下线，"
            "无法校验或发布；请改用 n8n 流水线或 Python 脚本。']",
        )
    errors = contract.validate_contract_structure(list(context.definitions))
    if errors:
        raise dataset_error(
            "validation_failed",
            f"字段契约结构非法：{'；'.join(errors)}。请回到「设置主键组」修正。",
        )


def n8n_workflow_id(definition: Mapping[str, Any]) -> str:
    return str((definition.get("n8n") or {}).get("workflow_id") or "")


def attestation_complete(attestation: Mapping[str, Any] | None) -> bool:
    if not attestation:
        return False
    return all(attestation.get(key) for key in _ATTESTATION_KEYS)


# ====================================================================== 脚本


async def list_pipelines(
    db: AsyncSession,
    workspace_id: UUID,
    search: str,
    engine: str,
    status: str,
    enabled: bool | None,
    page: int,
    page_size: int,
    paginated: bool,
) -> PipelinePage | list[PipelineItem]:
    return await PipelineService(db).page(
        workspace_id,
        search=search,
        engine=engine,
        status=status,
        enabled=enabled,
        page=page,
        page_size=page_size,
        paginated=paginated,
    )


async def pipeline_name_taken(db: AsyncSession, workspace_id: UUID, name: str) -> bool:
    return await PipelineRepository(db).name_taken(workspace_id, name)


async def read_pipeline(db: AsyncSession, workspace_id: UUID, pipeline_id: UUID) -> PipelineItem:
    service = PipelineService(db)
    return await service.view(await service.get(workspace_id, pipeline_id))


async def create_pipeline(
    db: AsyncSession, workspace_id: UUID, user_id: UUID, body: PipelineCreate
) -> PipelineItem:
    return await PipelineService(db).create(workspace_id, user_id, body)


async def update_pipeline(
    db: AsyncSession, workspace_id: UUID, user_id: UUID, pipeline_id: UUID, body: PipelineUpdate
) -> PipelineItem:
    return await PipelineService(db).update(workspace_id, user_id, pipeline_id, body)


async def archive_pipeline(
    db: AsyncSession, workspace_id: UUID, user_id: UUID, pipeline_id: UUID
) -> ArchiveResult:
    return await PipelineService(db).archive(workspace_id, user_id, pipeline_id)


async def clone_pipeline(
    db: AsyncSession,
    workspace_id: UUID,
    user_id: UUID,
    pipeline_id: UUID,
    name: str | None = None,
    definition: dict[str, Any] | None = None,
) -> PipelineItem:
    return await PipelineService(db).clone(workspace_id, user_id, pipeline_id, name, definition)


async def next_clone_name(
    db: AsyncSession, workspace_id: UUID, user_id: UUID, pipeline_id: UUID
) -> str:
    service = PipelineService(db)
    source = await service.get(workspace_id, pipeline_id)
    await service.require_editor(workspace_id, user_id, source)
    return await service.clone_name(workspace_id, source.name)


async def acquire_engine_lock(
    db: AsyncSession, workspace_id: UUID, pipeline_id: UUID, owner: str, stale_seconds: int
) -> None:
    await PipelineService(db).acquire_engine_lock(workspace_id, pipeline_id, owner, stale_seconds)


async def release_engine_lock(
    db: AsyncSession, workspace_id: UUID, pipeline_id: UUID, owner: str
) -> None:
    await PipelineService(db).release_engine_lock(workspace_id, pipeline_id, owner)


async def set_pipeline_enabled(
    db: AsyncSession, workspace_id: UUID, user_id: UUID, pipeline_id: UUID, enabled: bool
) -> PipelineItem:
    return await PipelineService(db).set_enabled(workspace_id, user_id, pipeline_id, enabled)


async def read_pipeline_context(
    db: AsyncSession, workspace_id: UUID, user_id: UUID | None, pipeline_id: UUID
) -> PipelineContext:
    return await PipelineService(db).context(workspace_id, user_id, pipeline_id)


async def record_pipeline_attestation(
    db: AsyncSession,
    workspace_id: UUID,
    user_id: UUID,
    pipeline_id: UUID,
    attestation: dict[str, Any] | None,
) -> None:
    await PipelineService(db).record_attestation(workspace_id, user_id, pipeline_id, attestation)


async def invalidate_pipeline_attestation(
    db: AsyncSession, workspace_id: UUID, pipeline_id: UUID
) -> None:
    await PipelineService(db).invalidate_attestation(workspace_id, pipeline_id)


async def publish_pipeline(
    db: AsyncSession,
    workspace_id: UUID,
    user_id: UUID,
    pipeline_id: UUID,
    enable: bool,
    expected: dict[str, Any],
    n8n_release: dict[str, Any] | None = None,
) -> PublishResult:
    return await PipelineService(db).publish(
        workspace_id, user_id, pipeline_id, enable, expected, n8n_release
    )


async def list_pipeline_runs(
    db: AsyncSession, workspace_id: UUID, pipeline_id: UUID, limit: int
) -> list[PipelineRunView]:
    return await PipelineService(db).runs(workspace_id, pipeline_id, limit)


async def read_pipeline_run(db: AsyncSession, workspace_id: UUID, run_id: UUID) -> PipelineRunView:
    return await PipelineService(db).run(workspace_id, run_id)


async def save_pipeline_script(
    db: AsyncSession,
    workspace_id: UUID,
    user_id: UUID,
    pipeline_id: UUID,
    script: str,
    columns: list[str],
    row_count: int,
    duration_ms: int,
) -> PipelineItem:
    return await PipelineService(db).save_script(
        workspace_id, user_id, pipeline_id, script, columns, row_count, duration_ms
    )


async def list_script_versions(
    db: AsyncSession, workspace_id: UUID, pipeline_id: UUID
) -> ScriptVersionList:
    return await PipelineService(db).script_versions(workspace_id, pipeline_id)


async def pipeline_status_counts(db: AsyncSession, workspace_id: UUID) -> dict[str, int]:
    return await PipelineService(db).status_counts(workspace_id)


async def check_pipeline_unreferenced(
    db: AsyncSession, workspace_id: UUID, pipeline_id: UUID, purpose: str
) -> None:
    """动作层在改远端 n8n 状态之前先查任务引用，避免远端已改、本地被拒。"""
    service = PipelineService(db)
    await service.ensure_unreferenced(await service.get(workspace_id, pipeline_id), purpose)
