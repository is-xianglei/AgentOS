import logging
import math
import re
from dataclasses import dataclass, field, replace
from typing import Any, Literal
from uuid import NIL, UUID

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator
from sqlalchemy.ext.asyncio import AsyncSession

from harness.app.ports import ModelClient, ModelUsageContext
from harness.domain.prompts.memory_jobs import EXTRACTION_PROMPT_VERSION
from memory import policy
from memory.jobs.repository import MemoryJobRepository
from memory.models import MemoryItemRecord
from memory.repository import MemoryCatalogEntry, MemoryRepository
from memory.schemas import MemoryReference
from memory.scope import USER_SCOPE, MemoryScope
from memory.service import (
    MEMORY_BODY_MAX_BYTES,
    MEMORY_CATALOG_MAX_ITEMS,
    RenderedMemoryCatalog,
    read_memory_policy,
)
from session.models import SessionMessage, SessionRecord, SessionTurnRecord
from session.service import SessionService
from workspace.schemas import WorkspaceMemorySettings

# 英文句点后须有空白或已到文末，避免把小数、版本号和文件名截成两句。
_SENTENCE_END = re.compile(r"[。！？!?；;\r\n]|\.(?=\s|$)")
_MEMORY_KEY_PATTERN = re.compile(r"^[a-z0-9]+(?:[-_][a-z0-9]+)*$")
# 英文凭据模式与中文敏感表述并列维护；中文模式匹配“密码是/为/：值”这类口语化泄露。
_CREDENTIAL_PATTERNS = (
    re.compile(r"-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----", re.IGNORECASE),
    re.compile(r"\b(?:Bearer|Basic)\s+[A-Za-z0-9+/_.=-]{12,}", re.IGNORECASE),
    re.compile(r"\beyJ[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}\b"),
    re.compile(r"\b(?:sk|ghp|github_pat|xox[baprs])[-_][A-Za-z0-9_-]{12,}\b", re.IGNORECASE),
    re.compile(r"\bAKIA[0-9A-Z]{16}\b"),
    re.compile(
        r"\b(?:password|passwd|secret|token|api[_-]?key|cookie|session[_-]?id)\b"
        r"\s*(?:=|:)\s*[\"']?[A-Za-z0-9+/_.=-]{8,}",
        re.IGNORECASE,
    ),
    re.compile(r"\b(?:Cookie|Set-Cookie)\s*:\s*[^\r\n]{8,}", re.IGNORECASE),
    re.compile(
        r"(?:密码|口令|密钥|私钥|令牌|访问令牌|身份证号?|银行卡号?|手机验证码|验证码)"
        r"\s*(?:是|为|[:：=])\s*[\"'“”]?\S{4,}",
    ),
)

logger = logging.getLogger(__name__)


class ExtractedMemory(BaseModel):
    """Extractor 返回的一条严格 Memory 候选。"""

    model_config = ConfigDict(extra="forbid", strict=True, str_strip_whitespace=True)

    memory_key: str = Field(min_length=1, max_length=160)
    type: Literal["user", "feedback", "project", "reference"]
    name: str = Field(min_length=1, max_length=200)
    description: str = Field(min_length=1, max_length=500)
    body: str = Field(min_length=1)
    session_only: bool = Field(
        default=False,
        description="一次性要求、临时任务和开发进度仅保留在会话历史，不写入长期记忆",
    )
    preference_quote: str | None = Field(
        default=None,
        min_length=1,
        description="user 和 feedback 须逐字引用本轮同一条用户输入中的完整偏好或纠正",
    )
    source_message_ids: list[MemoryReference] = Field(min_length=1, max_length=10)
    supplements_existing: bool = Field(
        default=False,
        description="同一主题有明确兼容的补充时为 true，正文只写新增事实，不能同时推翻旧记忆",
    )
    supersedes_existing: bool = Field(
        default=False,
        description=(
            "仅当本条新事实明确推翻 Catalog 中同 memory_key 的旧事实时设为 true；"
            "对旧事实的补充、细化或不确定是否矛盾时必须保持 false。"
        ),
    )

    @field_validator("memory_key")
    @classmethod
    def validate_memory_key(cls, value: str) -> str:
        if not _MEMORY_KEY_PATTERN.fullmatch(value):
            raise ValueError("memory_key格式无效")
        return value

    @field_validator("name", "description")
    @classmethod
    def validate_single_line(cls, value: str) -> str:
        if "\n" in value or "\r" in value:
            raise ValueError("标题和摘要必须为单行文本")
        return value

    @field_validator("body")
    @classmethod
    def validate_body_bytes(cls, value: str) -> str:
        if len(value.encode("utf-8")) > MEMORY_BODY_MAX_BYTES:
            raise ValueError("Memory正文超过UTF-8字节限制")
        return value

    @field_validator("source_message_ids")
    @classmethod
    def validate_source_message_ids(cls, value: list[UUID]) -> list[UUID]:
        if len(value) != len(set(value)):
            raise ValueError("来源消息ID不能重复")
        return value


class MemoryExtractionResult(BaseModel):
    """Extractor 顶层严格输出。"""

    model_config = ConfigDict(extra="forbid", strict=True)

    # 通过 maxItems 向 LLM 声明与运行时校验一致的真实上限；不用 Field(max_length) 硬约束，
    # 因为它会把超量的正常模型输出判成非法结构，导致 Job 非重试直接 dead。
    memories: list[ExtractedMemory] = Field(
        default_factory=list,
        json_schema_extra={"maxItems": policy.EXTRACTOR_MAX_ITEMS},
    )

    @model_validator(mode="after")
    def validate_unique_keys(self) -> MemoryExtractionResult:
        keys = [(candidate.type == "user", candidate.memory_key) for candidate in self.memories]
        if len(keys) != len(set(keys)):
            raise ValueError("同一范围不能包含重复memory_key")
        # 超量候选截断到配置上限并保留告警，而不是判为 invalid_extractor_output。
        limit = policy.EXTRACTOR_MAX_ITEMS
        if len(self.memories) > limit:
            logger.warning(
                "提取候选数量超过配置上限，已截断多余候选",
                extra={"candidate_count": len(self.memories), "limit": limit},
            )
            self.memories = self.memories[:limit]
        return self


@dataclass(frozen=True)
class ExtractionMessage:
    """发给 Extractor 的脱敏消息投影。"""

    id: UUID
    role: str
    content: str | tuple[str, ...]
    turn_id: UUID
    truncated: bool = False

    @property
    def text(self) -> str:
        if isinstance(self.content, tuple):
            return "\n\n".join(self.content)
        return self.content

    def supports_quote(self, quote: str, turn_id: UUID) -> bool:
        """完整原话可以是独立的一句或多句，不能摘掉同句中的否定词或前置条件。"""
        if not quote or self.role != "user" or self.turn_id != turn_id:
            return False
        if not isinstance(self.content, tuple):
            return False
        pattern = rf"(?:^|{_SENTENCE_END.pattern})[ \t]*{re.escape(quote)}"
        if quote.endswith("."):
            pattern += r"(?=\s|$)"
        elif not _SENTENCE_END.fullmatch(quote[-1]):
            pattern += rf"[ \t]*(?=$|{_SENTENCE_END.pattern})"
        return any(re.search(pattern, text) for text in self.content)

    def to_dict(self, turn_id: UUID) -> dict[str, Any]:
        message: dict[str, Any] = {
            "id": str(self.id),
            "role": self.role,
            "current_turn": self.turn_id == turn_id,
            "truncated": self.truncated,
        }
        if isinstance(self.content, tuple):
            message["inputs"] = list(self.content)
        else:
            message["content"] = self.content
        return message


@dataclass(frozen=True)
class ExtractionSource:
    """提取输入的数据部分：Job 冻结的模型配置、来源轮次、脱敏消息窗口与 Catalog 快照，不含 ORM 对象。

    动作层按 job_model、provider_id 解析端点，写回时复用模型实际读取的证据和目录版本。
    """

    job_id: UUID
    space_id: UUID
    session_id: UUID
    turn_id: UUID
    user_id: UUID
    workspace_id: UUID
    job_model: str | None
    provider_id: UUID | None
    prompt_version: str
    catalog_version: int
    catalog_entries: tuple[MemoryCatalogEntry, ...]
    messages: tuple[ExtractionMessage, ...]
    local_scope: MemoryScope


@dataclass(frozen=True)
class PreparedMemoryExtraction:
    """事务外调用模型，客户端不随提取来源传入写事务。"""

    source: ExtractionSource
    model: str
    max_tokens: int
    client: ModelClient | None = field(default=None, repr=False, compare=False)
    usage: ModelUsageContext | None = field(default=None, repr=False, compare=False)


@dataclass(frozen=True)
class MemoryApplyResult:
    """一次提取 Apply 的非正文结果摘要。

    rejected_candidates 只保留 memory_key 和原因枚举等引用信息，
    供人工排查规则 6 的保守拒绝，禁止携带 Memory 正文或对话内容。
    """

    created_ids: tuple[UUID, ...]
    updated_ids: tuple[UUID, ...]
    unchanged_ids: tuple[UUID, ...]
    rejected_count: int
    catalog_version: int
    superseded_ids: tuple[UUID, ...] = ()
    rejected_candidates: tuple[dict[str, str], ...] = ()

    def to_payload(self) -> dict[str, Any]:
        return {
            "created_memory_ids": [str(memory_id) for memory_id in self.created_ids],
            "updated_memory_ids": [str(memory_id) for memory_id in self.updated_ids],
            "unchanged_memory_ids": [str(memory_id) for memory_id in self.unchanged_ids],
            "superseded_memory_ids": [str(memory_id) for memory_id in self.superseded_ids],
            "rejected_count": self.rejected_count,
            "rejected_candidates": [dict(entry) for entry in self.rejected_candidates],
            "catalog_version": self.catalog_version,
        }


class MemoryExtractionFailure(Exception):
    """带重试语义的提取失败。"""

    def __init__(self, code: str, message: str, *, retryable: bool) -> None:
        super().__init__(message)
        self.code = code
        self.retryable = retryable


class MemoryExtractionService:
    """读取提取来源，并应用严格校验后的候选；调用 Extractor 在动作层（memory/jobs/actions.py）。"""

    def __init__(self, db: AsyncSession):
        self.db = db
        self.job_repo = MemoryJobRepository(db)
        self.memory_repo = MemoryRepository(db)

    async def require_enabled(
        self, workspace_id: UUID, *, lock: bool = False,
    ) -> WorkspaceMemorySettings:
        """准备输入和写回时分别核对，已停用的任务直接结束，不再重试。"""
        options = await read_memory_policy(self.db, workspace_id, lock=lock)
        if options is None or not options.extraction_enabled:
            raise MemoryExtractionFailure(
                "extraction_disabled", "工作区已停用自动提取", retryable=False,
            )
        return options

    async def load_source(self, job_id: UUID, worker_id: str) -> ExtractionSource:
        """从原始消息和当前 Catalog 构建不含 ORM 对象的提取输入（模型端点由动作层补齐）。"""
        job = await self.job_repo.get_owned_lease(job_id, worker_id, for_update=False)
        if job is None:
            raise MemoryExtractionFailure("lease_lost", "Memory Job Lease无效", retryable=True)
        if job.job_type != "extract" or job.session_id is None or job.turn_id is None:
            raise MemoryExtractionFailure("invalid_job", "提取Job引用不完整", retryable=False)

        sessions = SessionService(self.db)
        session = await sessions.get(job.session_id)
        turn = await sessions.get_turn(job.turn_id)
        if session is None or turn is None:
            raise MemoryExtractionFailure("source_missing", "提取来源已不存在", retryable=False)
        await self.require_enabled(turn.workspace_id)
        projected = await self._read_window(sessions, session, turn)
        application_id = await sessions.application_id_for_turn(turn)
        local_scope = MemoryScope.for_turn(session.id, turn.context_id, application_id)
        catalog = await self.memory_repo.get_catalog_snapshot(
            turn.workspace_id,
            turn.user_id,
            limit=MEMORY_CATALOG_MAX_ITEMS + 1,
            local_scope=local_scope,
        )
        if catalog.space_id != job.space_id:
            raise MemoryExtractionFailure("space_scope_invalid", "Job目标空间无效", retryable=False)
        if len(catalog.entries) > MEMORY_CATALOG_MAX_ITEMS:
            raise MemoryExtractionFailure("catalog_full", "Memory Catalog已满", retryable=False)

        provider_id = job.payload.get("model_provider_id")
        return ExtractionSource(
            job_id=job.id,
            space_id=job.space_id,
            session_id=session.id,
            turn_id=turn.id,
            user_id=turn.user_id,
            workspace_id=turn.workspace_id,
            job_model=job.model,
            provider_id=UUID(provider_id) if provider_id else None,
            prompt_version=job.prompt_version or EXTRACTION_PROMPT_VERSION,
            catalog_version=catalog.catalog_version,
            catalog_entries=catalog.entries,
            messages=projected,
            local_scope=local_scope,
        )

    async def _read_window(
        self,
        sessions: SessionService,
        session: SessionRecord,
        turn: SessionTurnRecord,
    ) -> tuple[ExtractionMessage, ...]:
        """准备和写回共用同一套来源校验、投影和字符预算。"""
        completed_id = self._require_completed_message(session, turn)

        messages = await sessions.list_messages_for_extraction(
            session.id,
            context_id=turn.context_id,
            through_message_id=completed_id,
            required_message_ids=(turn.started_message_id, completed_id),
            limit=policy.EXTRACTOR_MAX_MESSAGES,
        )
        required_ids = {turn.started_message_id, completed_id}
        boundary_messages = {
            message.id: message for message in messages if message.id in required_ids
        }
        if not required_ids.issubset(boundary_messages):
            raise MemoryExtractionFailure(
                "source_boundary_missing",
                "提取窗口缺少当前轮次起止消息",
                retryable=False,
            )
        completed_sequence = boundary_messages[completed_id].sequence
        for message in messages:
            if message.session_id != session.id or message.sequence > completed_sequence:
                raise MemoryExtractionFailure(
                    "source_scope_invalid", "来源消息越界", retryable=False
                )
        # 起止消息必须属于当前轮次，且分别是用户请求和助手终答。
        if (
            any(message.turn_id != turn.id for message in boundary_messages.values())
            or boundary_messages[turn.started_message_id].role != "user"
            or boundary_messages[completed_id].role != "assistant"
        ):
            raise MemoryExtractionFailure(
                "source_turn_invalid", "轮次边界消息归属无效", retryable=False
            )

        user_ids = tuple(message.id for message in messages if message.role == "user")
        inputs = await sessions.extraction_user_inputs(session.id, turn.user_id, user_ids)
        projected = tuple(self._project_message(message, inputs) for message in messages)
        return self._limit_message_chars(projected, required_ids)

    async def apply(
        self,
        source: ExtractionSource,
        worker_id: str,
        result: MemoryExtractionResult,
    ) -> MemoryApplyResult:
        """重新校验 Lease 和来源后，在同一事务中幂等应用整批候选。"""
        job = await self.job_repo.require_owned_lease(source.job_id, worker_id)
        if job.job_type != "extract" or job.session_id is None or job.turn_id is None:
            raise MemoryExtractionFailure("invalid_job", "提取Job引用不完整", retryable=False)

        sessions = SessionService(self.db)
        session = await sessions.get(job.session_id)
        turn = await sessions.get_turn(job.turn_id)
        if session is None or turn is None:
            raise MemoryExtractionFailure("source_missing", "提取来源已不存在", retryable=False)
        if (
            source.space_id != job.space_id
            or source.session_id != session.id
            or source.turn_id != turn.id
            or source.user_id != turn.user_id
            or source.workspace_id != turn.workspace_id
        ):
            raise MemoryExtractionFailure(
                "source_scope_invalid", "提取任务与模型读取的来源不一致", retryable=False
            )
        projected = await self._read_window(sessions, session, turn)
        frozen_messages = {message.id: message for message in source.messages}
        messages_by_id = {
            message.id: message
            for message in projected
            if message.text.strip() and message == frozen_messages.get(message.id)
        }
        application_id = await sessions.application_id_for_turn(turn)
        local_scope = MemoryScope.for_turn(session.id, turn.context_id, application_id)

        accepted: list[ExtractedMemory] = []
        rejected_candidates: list[dict[str, str]] = []
        for candidate in result.memories:
            if candidate.session_only:
                rejected_candidates.append(
                    {"memory_key": candidate.memory_key, "reason": "session_only"}
                )
                continue
            if not set(candidate.source_message_ids).issubset(messages_by_id):
                rejected_candidates.append(
                    {"memory_key": candidate.memory_key, "reason": "source_out_of_scope"}
                )
                continue
            if local_scope == USER_SCOPE and candidate.type != "user":
                rejected_candidates.append(
                    {"memory_key": candidate.memory_key, "reason": "missing_local_scope"}
                )
                continue
            if candidate.type != "user" and local_scope != source.local_scope:
                rejected_candidates.append(
                    {"memory_key": candidate.memory_key, "reason": "scope_changed"}
                )
                continue
            if candidate.type in ("user", "feedback"):
                # 只引用一条实际发言，拒绝跨发言拼接、旧轮次与助手转述。
                quote = candidate.preference_quote
                evidence = messages_by_id[candidate.source_message_ids[0]]
                if (
                    turn.origin != "user"
                    or len(candidate.source_message_ids) != 1
                    or not quote
                    or not evidence.supports_quote(quote, turn.id)
                ):
                    rejected_candidates.append(
                        {"memory_key": candidate.memory_key, "reason": "missing_user_evidence"}
                    )
                    continue
            elif not any(
                messages_by_id[message_id].turn_id == turn.id
                for message_id in candidate.source_message_ids
            ):
                # 历史只能辅助核对，不能单凭旧记录把用户已删除的项目资料重新写入。
                rejected_candidates.append(
                    {"memory_key": candidate.memory_key, "reason": "missing_current_evidence"}
                )
                continue
            if self._contains_sensitive_candidate(candidate):
                rejected_candidates.append(
                    {"memory_key": candidate.memory_key, "reason": "sensitive_content"}
                )
                continue
            accepted.append(candidate)

        # 锁顺序固定为 Space→Item，与用户 CRUD 一致，避免交叉死锁。
        space = await self.memory_repo.get_space(
            turn.workspace_id,
            turn.user_id,
            for_update=True,
        )
        if space is None or space.id != job.space_id:
            raise MemoryExtractionFailure("space_scope_invalid", "Job目标空间无效", retryable=False)

        # 模型执行期间目录可能变化，持有空间锁后再按最新目录逐条预检。
        catalog = await self.memory_repo.get_catalog_snapshot(
            turn.workspace_id,
            turn.user_id,
            limit=MEMORY_CATALOG_MAX_ITEMS + 1,
            local_scope=None,
        )
        entries = {(entry.scope, entry.memory_key): entry for entry in catalog.entries}
        baseline = {(entry.scope, entry.memory_key): entry for entry in source.catalog_entries}
        # 再次确认已有事实只追加来源，不提升目录版本，也应阻止较早的任务反向覆盖。
        keys = {candidate.memory_key for candidate in accepted}
        newer_targets = await self.memory_repo.newer_extraction_targets(
            turn.workspace_id, turn.user_id, job, keys,
        )
        created_ids: list[UUID] = []
        updated_ids: list[UUID] = []
        unchanged_ids: list[UUID] = []
        superseded_ids: list[UUID] = []
        catalog_changed = False

        for candidate in accepted:
            scope = USER_SCOPE if candidate.type == "user" else local_scope
            if (scope, candidate.memory_key) in newer_targets:
                rejected_candidates.append(
                    {"memory_key": candidate.memory_key, "reason": "stale_item"}
                )
                continue
            item = await self.memory_repo.get_active_item_by_key(
                turn.workspace_id,
                turn.user_id,
                candidate.memory_key,
                scope=scope,
                for_update=True,
            )
            original = baseline.get((scope, candidate.memory_key))
            action = self._classify_candidate(item, original, candidate)
            if action in ("conflict", "stale_item"):
                rejected_candidates.append({"memory_key": candidate.memory_key, "reason": action})
                continue
            body = candidate.body
            if action == "update":
                assert item is not None
                # 正文等价时只刷新目录，避免归一化比较改变原始排版或大小写。
                body = item.body
            if action == "append":
                assert item is not None
                body = f"{item.body}\n\n{candidate.body}"
                if len(body.encode("utf-8")) > MEMORY_BODY_MAX_BYTES:
                    rejected_candidates.append(
                        {"memory_key": candidate.memory_key, "reason": "body_too_large"}
                    )
                    continue
                if self._contains_sensitive_text(body):
                    rejected_candidates.append(
                        {"memory_key": candidate.memory_key, "reason": "sensitive_content"}
                    )
                    continue
                action = "update"
            if action != "noop":
                # 新增和替代均从版本 1 开始。UUID 的文本等长，预检占位值不参与落库。
                memory_id, version = NIL, 1
                if action == "update":
                    assert item is not None
                    memory_id, version = item.id, item.version + 1
                proposed = entries.copy()
                proposed[scope, candidate.memory_key] = MemoryCatalogEntry(
                    id=memory_id,
                    version=version,
                    scope=scope,
                    memory_key=candidate.memory_key,
                    memory_type=candidate.type,
                    name=candidate.name,
                    description=candidate.description,
                )
                snapshot = replace(catalog, entries=tuple(proposed.values()))
                if RenderedMemoryCatalog.render(snapshot).over_budget:
                    rejected_candidates.append(
                        {"memory_key": candidate.memory_key, "reason": "catalog_full"}
                    )
                    continue
                entries = proposed

            if action == "create":
                item = await self.memory_repo.create_item(
                    turn.workspace_id,
                    turn.user_id,
                    space=space,
                    scope=scope,
                    memory_key=candidate.memory_key,
                    memory_type=candidate.type,
                    name=candidate.name,
                    description=candidate.description,
                    body=body,
                    source_kind="extracted",
                )
                revision = await self.memory_repo.create_revision(
                    turn.workspace_id,
                    turn.user_id,
                    space,
                    item,
                    actor_type="extractor",
                    actor_id=worker_id,
                    run_id=job.id,
                )
                created_ids.append(item.id)
                catalog_changed = True
            elif action == "supersede":
                # 规则 5：新事实明确推翻旧事实。active memory_key 存在部分唯一索引，
                # 必须先把旧项暂置 archived 释放唯一键，再创建新项并回填 superseded
                # 指向；三步同处一个数据库事务且沿用 Space→Item 锁顺序，外部不可见中间态。
                assert item is not None
                old_item = item
                await self.memory_repo.update_item_state(
                    turn.workspace_id,
                    turn.user_id,
                    space,
                    old_item,
                    status="archived",
                    superseded_by_id=None,
                )
                item = await self.memory_repo.create_item(
                    turn.workspace_id,
                    turn.user_id,
                    space=space,
                    scope=scope,
                    memory_key=candidate.memory_key,
                    memory_type=candidate.type,
                    name=candidate.name,
                    description=candidate.description,
                    body=body,
                    source_kind="extracted",
                )
                revision = await self.memory_repo.create_revision(
                    turn.workspace_id,
                    turn.user_id,
                    space,
                    item,
                    actor_type="extractor",
                    actor_id=worker_id,
                    run_id=job.id,
                )
                await self.memory_repo.update_item_state(
                    turn.workspace_id,
                    turn.user_id,
                    space,
                    old_item,
                    status="superseded",
                    superseded_by_id=item.id,
                )
                # 与 Dream 状态迁移一致，为旧项追加审计 Revision 记录推翻动作。
                await self.memory_repo.create_revision(
                    turn.workspace_id,
                    turn.user_id,
                    space,
                    old_item,
                    actor_type="extractor",
                    actor_id=worker_id,
                    run_id=job.id,
                )
                created_ids.append(item.id)
                superseded_ids.append(old_item.id)
                catalog_changed = True
            elif action == "update":
                assert item is not None
                item = await self.memory_repo.update_item(
                    turn.workspace_id,
                    turn.user_id,
                    space,
                    item,
                    memory_type=candidate.type,
                    name=candidate.name,
                    description=candidate.description,
                    body=body,
                )
                revision = await self.memory_repo.create_revision(
                    turn.workspace_id,
                    turn.user_id,
                    space,
                    item,
                    actor_type="extractor",
                    actor_id=worker_id,
                    run_id=job.id,
                )
                updated_ids.append(item.id)
                catalog_changed = True
            else:
                assert item is not None
                current_revision = await self.memory_repo.get_current_revision(
                    turn.workspace_id,
                    turn.user_id,
                    item,
                )
                if current_revision is None:
                    raise MemoryExtractionFailure(
                        "revision_missing",
                        "Memory当前修订不存在",
                        retryable=False,
                    )
                revision = current_revision
                unchanged_ids.append(item.id)

            # 每条来源消息记一条来源证据；重复投递时幂等跳过，摘录含敏感信息时不保存。
            for source_message_id in candidate.source_message_ids:
                evidence = messages_by_id[source_message_id]
                excerpt = evidence.text
                if candidate.type in ("user", "feedback") and candidate.preference_quote:
                    excerpt = candidate.preference_quote
                await self.memory_repo.create_source_if_absent(
                    turn.workspace_id,
                    turn.user_id,
                    space=space,
                    item=item,
                    revision=revision,
                    source_kind="extracted",
                    session_id=session.id,
                    turn_id=evidence.turn_id,
                    message_id=source_message_id,
                    source_excerpt=self._safe_source_excerpt(excerpt),
                )

        if catalog_changed:
            catalog_version = await self.memory_repo.increment_catalog_version(
                turn.workspace_id,
                turn.user_id,
                space,
            )
        else:
            catalog_version = space.catalog_version
        return MemoryApplyResult(
            created_ids=tuple(created_ids),
            updated_ids=tuple(updated_ids),
            unchanged_ids=tuple(unchanged_ids),
            rejected_count=len(rejected_candidates),
            catalog_version=catalog_version,
            superseded_ids=tuple(superseded_ids),
            rejected_candidates=tuple(rejected_candidates),
        )

    @staticmethod
    def _require_completed_message(
        session: SessionRecord,
        turn: SessionTurnRecord,
    ) -> UUID:
        """校验提取窗口对应的会话和轮次，取已完成轮次的终答消息 ID。"""
        if (
            turn.status != "completed"
            or turn.completed_message_id is None
            or turn.session_id != session.id
            or session.user_id != turn.user_id
            or session.workspace_id != turn.workspace_id
        ):
            raise MemoryExtractionFailure(
                "source_scope_invalid",
                "Job、会话和轮次归属不一致",
                retryable=False,
            )
        return turn.completed_message_id

    @staticmethod
    def _project_message(
        message: SessionMessage,
        inputs: dict[UUID, tuple[str, ...]],
    ) -> ExtractionMessage:
        """用户原文按提交边界分开，混入历史的通知、邮件和 Hook 不作用户证据。"""
        if message.turn_id is None:
            raise MemoryExtractionFailure("source_turn_invalid", "来源消息缺少轮次", retryable=False)
        if message.role == "user":
            texts = inputs.get(message.id, ())
            return ExtractionMessage(message.id, "user", texts, message.turn_id)
        if message.role == "assistant":
            text_parts: list[str] = []
            if isinstance(message.content, list):
                # 落库的 assistant 消息是中立块数组,判别键为 kind(harness/domain/messages.py)。
                for block in message.content:
                    if isinstance(block, dict) and block.get("kind") == "text":
                        text_parts.append(str(block.get("text", "")))
            elif isinstance(message.content, str):
                text_parts = [message.content]
            content = "\n".join(text_parts)
            return ExtractionMessage(message.id, "assistant", content, message.turn_id)
        if message.role == "tool" and isinstance(message.content, dict):
            tool_name = str(message.content.get("tool_name") or "unknown")[:120]
            status = "error" if bool(message.content.get("is_error", False)) else "success"
            output = MemoryExtractionService._collapse_text(
                str(message.content.get("output") or "")
            )
            summary = MemoryExtractionService._truncate_text(output, 500)
            return ExtractionMessage(
                message.id,
                "tool",
                f"tool={tool_name}; status={status}; summary={summary}",
                message.turn_id,
                truncated=len(output) > len(summary),
            )
        return ExtractionMessage(message.id, message.role, "", message.turn_id)

    @staticmethod
    def _limit_message_chars(
        messages: tuple[ExtractionMessage, ...],
        required_ids: set[UUID],
    ) -> tuple[ExtractionMessage, ...]:
        """按字符预算裁剪消息窗口，当前轮次的起止消息必定保留。"""
        limit = policy.EXTRACTOR_MAX_CHARS
        required = [message for message in messages if message.id in required_ids]
        optional = [message for message in messages if message.id not in required_ids]

        # 必选消息平分预算，超出部分从开头截断。
        required_budget = max(0, limit) // max(1, len(required))
        selected: dict[UUID, ExtractionMessage] = {}
        for message in required:
            if len(message.text) <= required_budget:
                selected[message.id] = message
                continue
            content: str | tuple[str, ...]
            if isinstance(message.content, tuple):
                # 仅保留预算内可见的原话，不把截断标记或分隔符算作引文的一部分。
                visible: list[str] = []
                remaining = required_budget
                for text in reversed(message.content):
                    if remaining <= 0:
                        break
                    if len(text) > remaining:
                        # 截掉句首可能把“不要使用中文”变成“使用中文”，只保留下一句起的原文。
                        offset = len(text) - remaining
                        boundary = _SENTENCE_END.search(text, offset - 1)
                        if boundary and boundary.end() < len(text):
                            visible.append(text[boundary.end():])
                        break
                    visible.append(text)
                    remaining -= len(text) + 2
                content = tuple(reversed(visible))
            else:
                content = message.content[-required_budget:] if required_budget else ""
            selected[message.id] = replace(message, content=content, truncated=True)
        used = sum(len(message.text) for message in selected.values())

        # 剩余预算从最近的消息往前补；放不下的整条跳过，继续尝试更早、更短的消息。
        for message in reversed(optional):
            remaining = limit - used
            if remaining <= 0:
                break
            if len(message.text) > remaining:
                continue
            selected[message.id] = message
            used += len(message.text)
        # 沿用会话域按 sequence 读取的消息顺序。
        return tuple(selected[message.id] for message in messages if message.id in selected)

    @staticmethod
    def _classify_candidate(
        item: MemoryItemRecord | None,
        original: MemoryCatalogEntry | None,
        candidate: ExtractedMemory,
    ) -> Literal["create", "noop", "update", "append", "supersede", "conflict", "stale_item"]:
        """按模型所见的同范围条目核验版本，其他主题的变化不影响本次写入。"""
        if original is None:
            if item is not None:
                return "stale_item"
            if candidate.supplements_existing or candidate.supersedes_existing:
                return "conflict"
            return "create"
        if item is None or (item.id, item.version) != (original.id, original.version):
            return "stale_item"
        if item.memory_type != candidate.type:
            return "conflict"
        if candidate.supplements_existing and candidate.supersedes_existing:
            return "conflict"

        current = " ".join(item.body.split())
        proposed = " ".join(candidate.body.split())
        if candidate.supplements_existing:
            # 按整段去重。“使用中文”和“不要使用中文”存在子串关系，但不能共用证据。
            existing = MemoryExtractionService._paragraphs(item.body)
            delta = MemoryExtractionService._paragraphs(candidate.body)
            if current == proposed or set(delta).issubset(existing):
                return "noop"
            if len(set(delta)) != len(delta):
                return "conflict"
            # 段间换行不参与匹配，避免跨段拼成一句，也无需逐对扫描所有段落。
            old_text = "\n".join(existing)
            new_text = "\n".join(delta)
            if any(part in old_text for part in delta) or any(
                part in new_text for part in existing
            ):
                return "conflict"
            return "append"
        if candidate.supersedes_existing and current != proposed:
            return "supersede"
        if current == proposed:
            if (item.name, item.description) == (candidate.name, candidate.description):
                return "noop"
            return "update"
        return "conflict"

    @staticmethod
    def _contains_sensitive_candidate(candidate: ExtractedMemory) -> bool:
        return MemoryExtractionService._contains_sensitive_text(
            f"{candidate.memory_key}\n{candidate.name}\n{candidate.description}\n{candidate.body}"
        )

    @staticmethod
    def _contains_sensitive_text(value: str) -> bool:
        """先匹配已知凭据格式，再检查 32 位以上的随机字符串是否像密钥。"""
        for pattern in _CREDENTIAL_PATTERNS:
            if pattern.search(value):
                return True
        for token in re.findall(r"[A-Za-z0-9+/=_-]{32,}", value):
            if MemoryExtractionService._looks_high_entropy_credential(token):
                return True
        return False

    @staticmethod
    def _looks_high_entropy_credential(value: str) -> bool:
        """同时含小写、大写、数字和符号，且香农熵不低于 4.2 bit/字符时视为密钥。"""
        character_classes = sum(
            (
                any(char.islower() for char in value),
                any(char.isupper() for char in value),
                any(char.isdigit() for char in value),
                any(char in "+/=_-" for char in value),
            )
        )
        if character_classes < 4:
            return False
        frequencies = {char: value.count(char) / len(value) for char in set(value)}
        entropy = -sum(probability * math.log2(probability) for probability in frequencies.values())
        return entropy >= 4.2

    @staticmethod
    def _safe_source_excerpt(value: str) -> str | None:
        collapsed = MemoryExtractionService._collapse_text(value)
        if not collapsed or MemoryExtractionService._contains_sensitive_text(collapsed):
            return None
        return MemoryExtractionService._truncate_text(collapsed, 500)

    @staticmethod
    def _collapse_text(value: str) -> str:
        return " ".join(value.split())

    @staticmethod
    def _truncate_text(value: str, max_chars: int) -> str:
        """超长时保留末尾内容，并在开头加截断标记，总长不超过 max_chars。"""
        if max_chars <= 0:
            return ""
        if len(value) <= max_chars:
            return value
        marker = "[前文已截断]"
        if max_chars <= len(marker):
            return value[-max_chars:]
        return marker + value[-(max_chars - len(marker)) :]

    @staticmethod
    def _paragraphs(value: str) -> list[str]:
        """忽略排版空白，保留路径、标识符及单位的大小写。"""
        paragraphs = re.split(r"\n\s*\n", value.strip())
        return [" ".join(text.split()) for text in paragraphs]
