"""官方预置同步进市场的数据层：把读完、校验完的预置写进市场条目与版本。

读取代码仓库里的预置目录（文件 I/O 与 YAML 解析）在动作层 market/actions.py，启动时先读完、校验完全部预置，
任何一处不合法都在写库之前失败；这里只做同步，上架展示字段要的 SKILL.md 解析结果由动作层一并传入。
同步是 market 域自己的业务，直接使用本域的 MarketRepository；跨域只调用 ToolCatalogService。
这里只 flush 不 commit，由启动流程提交或回滚。
"""

import logging
from dataclasses import dataclass
from typing import Any
from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession

from core.errors import AgentException
from market.models import MarketListingRecord
from market.repository import MarketRepository
from market.service import TOOL_DROP_MESSAGES, MarketService, compute_snapshot_hash
from skill.bundle import SkillBundle, SkillMdParses
from tools.service import ToolCatalogService

logger = logging.getLogger(__name__)

# 预置从代码中删除后，条目改为 removed 时写入的原因。
REMOVED_REASON = "官方预置已从代码中移除"


@dataclass
class OfficialPreset:
    """读取并校验过的一个官方预置。snapshot 的格式与社区条目的快照完全一致。"""

    kind: str
    key: str
    category: str
    snapshot: dict[str, Any]


@dataclass
class PresetSyncOutcome:
    """一个官方条目的同步结果。

    action：created 新建，updated 内容变化后新增了版本，restored 从 removed 恢复上架，
    unchanged 没有变化，removed 预置已从代码中删除。
    """

    kind: str
    official_key: str | None
    listing_id: UUID
    version_number: int | None
    action: str


def preset_error(where: str, message: str) -> AgentException:
    """预置不合法的错误：消息里指明是哪个预置，启动会因此失败。"""
    return AgentException.message(f"官方预置 {where} 不合法：{message}", {"preset": where})


def build_skill_snapshot(bundle: SkillBundle) -> dict[str, Any]:
    """Skill 快照，字段与 SkillService.build_snapshot 一致。"""
    extra_files: dict[str, dict[str, str]] = {}
    for relative_path, entry in bundle.extra_files.items():
        extra_files[relative_path] = dict(entry)
    return {
        "name": bundle.name,
        "content": bundle.content,
        "extra_files": extra_files,
        "skill_hash": bundle.skill_hash,
    }


async def check_preset_tools(
    presets: list[OfficialPreset],
    tool_catalog_service: ToolCatalogService,
) -> None:
    """Agent 预置的 tools 必须都能按自建 Agent 的档位绑定，口径与市场安装时的工具解析一致。"""
    for preset in presets:
        if preset.kind != "agent":
            continue
        resolution = await tool_catalog_service.resolve_tool_keys(
            preset.snapshot["agent"]["tool_keys"],
            profile="user_agent",
        )
        if not resolution.unavailable:
            continue
        problems: list[str] = []
        for tool_key, reason in resolution.unavailable.items():
            problems.append(f"{tool_key}（{TOOL_DROP_MESSAGES[reason]}）")
        raise preset_error(
            f"agents/{preset.key}",
            f"tools 字段引用了不可用的工具：{'、'.join(problems)}",
        )


# ---------- 同步进市场 ----------


async def sync_presets(
    db: AsyncSession,
    presets: list[OfficialPreset],
    parses: SkillMdParses,
) -> list[PresetSyncOutcome]:
    """把已读完、校验完的预置同步进市场，返回每个官方条目的同步结果。只 flush 不 commit。

    parses 是动作层对预置快照里全部 SKILL.md 原文的解析结果，上架新版本时取展示字段用。

    四种情况：代码里有、库里没有就新建；快照哈希不同就新增版本；哈希相同就不动，
    但之前因从代码中删除而 removed 的恢复上架；库里有、代码里已删除的改为 removed，
    已经安装出去的副本不受影响。读取与校验预置文件在动作层 market/actions.py。
    """
    # 2. 多个进程同时启动时，咨询锁让同步排队执行；后到的进程拿到锁时能看到先到者提交的结果。
    repo = MarketRepository(db)
    await repo.lock_official_sync()

    # 3. 工具要对照库里的工具目录校验，所以启动时排在内置工具目录同步之后。
    await check_preset_tools(presets, ToolCatalogService(db))

    # 4. 逐个同步代码里的预置。
    service = MarketService(db)
    outcomes: list[PresetSyncOutcome] = []
    synced_keys: set[tuple[str, str]] = set()
    for preset in presets:
        outcome = await _sync_preset(repo, service, preset, parses)
        outcomes.append(outcome)
        synced_keys.add((preset.kind, preset.key))

    # 5. 库里有、代码里已删除的官方条目改为 removed；已安装出去的副本不受影响。
    for listing in await repo.list_official_listings():
        if (listing.kind, listing.official_key) in synced_keys:
            continue
        if listing.status == "removed":
            continue
        listing.status = "removed"
        listing.status_reason = REMOVED_REASON
        listing = await repo.update(listing)
        outcomes.append(_outcome(listing, "removed"))

    for outcome in outcomes:
        if outcome.action == "unchanged":
            continue
        logger.info(
            "官方预置已同步",
            extra={
                "kind": outcome.kind,
                "official_key": outcome.official_key,
                "listing_id": outcome.listing_id,
                "version_number": outcome.version_number,
                "action": outcome.action,
            },
        )
    logger.info("官方预置同步完成", extra={"preset_count": len(presets)})
    return outcomes


async def _sync_preset(
    repo: MarketRepository,
    service: MarketService,
    preset: OfficialPreset,
    parses: SkillMdParses,
) -> PresetSyncOutcome:
    """同步一个预置：新建、新增版本、从 removed 恢复上架，或者不动。"""
    snapshot_hash = compute_snapshot_hash(preset.snapshot)
    # 已经持有同步咨询锁，这里仍加行锁，是 publish_version 的约定：调用方先锁住条目。
    listing = await repo.get_official_listing_for_update(preset.kind, preset.key)

    # 代码里有、库里没有：新建条目，再建版本 1 并上架。
    if listing is None:
        listing = await repo.create_listing(
            kind=preset.kind,
            status="unlisted",
            is_official=True,
            official_key=preset.key,
            publisher_workspace_id=None,
            source_agent_id=None,
            source_skill_id=None,
            created_by_user_id=None,
        )
        listing = await _publish_new_version(repo, service, listing, preset, snapshot_hash, parses)
        return _outcome(listing, "created")

    current_hash = None
    if listing.current_version_number is not None:
        current_hash = await repo.get_snapshot_hash(listing.id, listing.current_version_number)

    # 内容变了：新增一个版本并设为当前版本；之前被标为 removed 的也随之重新上架。
    if current_hash != snapshot_hash:
        listing = await _publish_new_version(repo, service, listing, preset, snapshot_hash, parses)
        return _outcome(listing, "updated")

    # 内容没变：不建新版本。之前从代码里删过、被标为 removed 的恢复上架。
    if listing.status == "removed":
        listing.status = "listed"
        listing.status_reason = None
        listing = await repo.update(listing)
        return _outcome(listing, "restored")
    return _outcome(listing, "unchanged")


async def _publish_new_version(
    repo: MarketRepository,
    service: MarketService,
    listing: MarketListingRecord,
    preset: OfficialPreset,
    snapshot_hash: str,
    parses: SkillMdParses,
) -> MarketListingRecord:
    """新增一个已通过的版本并设为当前版本。官方内容不经审核，提交人和审核人都为空。"""
    version_number = await repo.get_max_version_number(listing.id) + 1
    version = await repo.create_version(
        listing_id=listing.id,
        version_number=version_number,
        status="approved",
        category=preset.category,
        release_note=None,
        snapshot=preset.snapshot,
        snapshot_hash=snapshot_hash,
        submitted_by_user_id=None,
        reviewed_by_user_id=None,
        reviewed_at=None,
    )
    return await service.publish_version(listing, version, parses)


def _outcome(listing: MarketListingRecord, action: str) -> PresetSyncOutcome:
    return PresetSyncOutcome(
        kind=listing.kind,
        official_key=listing.official_key,
        listing_id=listing.id,
        version_number=listing.current_version_number,
        action=action,
    )
