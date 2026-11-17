"""market 域的动作层：官方预置的读取与同步，以及要解析 SKILL.md 的审核、详情、安装与升级（docs/short-transaction-design.md §3.1）。

官方预置的目录结构（目录名就是条目的 official_key）：
    presets/skills/<skill-name>/SKILL.md   加上其他资源文件；目录名必须等于 SKILL.md 里的 name
    presets/agents/<key>/AGENT.md          YAML frontmatter 加正文，正文就是系统提示词

先把全部预置读完、校验完再写库：预置内容是代码的一部分，任何一处不合法都直接抛错，让启动失败。
读文件与解析 YAML 在这里；写库是同步数据层 market/presets.py 的 sync_presets，
第 2 步过渡期在启动流程的事务里经 run_sync 调用（§18 第 2 步）。

审核通过、条目详情、安装与升级要用到快照里 SKILL.md 的解析结果：先经数据层取出要解析的原文，
在这里解析（失败的记下报错），再把解析结果交给数据层，报错先后与解析挪出之前一致。
"""

import io
import re
import zipfile
from pathlib import Path
from typing import Any

import yaml
from sqlalchemy.ext.asyncio import AsyncSession

from core.errors import AgentException
from market.models import MarketVersionRecord
from market.presets import (
    OfficialPreset,
    PresetSyncOutcome,
    build_skill_snapshot,
    preset_error,
    sync_presets,
)
from market.schemas import MarketInstallResult, MarketListingDetailResponse
from market.service import (
    MARKET_CATEGORIES,
    MarketService,
    check_credential_files,
    check_snapshot_size,
    snapshot_skill_texts,
)
from skill.actions import parse_skill_mds, parse_skill_zip
from skill.bundle import SKILL_MD, SkillBundle, SkillMdParses

# 预置内容的默认根目录；测试可以传入临时目录。
PRESETS_DIR = Path(__file__).parent / "presets"
AGENT_MD = "AGENT.md"

# 没写分类时使用的分类。
DEFAULT_CATEGORY = "other"
# official_key 列和 agents.name 列的长度上限。
OFFICIAL_KEY_MAX_LENGTH = 128
AGENT_NAME_MAX_LENGTH = 128

# AGENT.md 的写法与 SKILL.md 相同：首行为 ---，两个 --- 之间是 YAML，之后是正文。
_FRONTMATTER_RE = re.compile(r"^---\s*\n(.*?)\n---\s*\n?(.*)", re.DOTALL)


async def sync_official_presets(
    db: AsyncSession,
    root: Path = PRESETS_DIR,
) -> list[PresetSyncOutcome]:
    """读取并校验预置目录，再同步进市场，返回每个官方条目的同步结果。只 flush 不 commit。"""
    # 1. 先读完、校验完全部预置文件，任何一处不合法都在写库之前失败。
    presets = load_presets(root)
    texts = [text for preset in presets for text in snapshot_skill_texts(preset.snapshot)]
    parses = parse_skill_mds(texts)
    return await db.run_sync(lambda sync_db: sync_presets(sync_db, presets, parses))


# ---------- 审核、详情、安装与升级：先解析快照里的 SKILL.md，再交给数据层 ----------


async def approve_version(
    db: AsyncSession,
    reviewer_user_id: int,
    version_id: int,
    comment: str | None,
) -> MarketVersionRecord:
    """审核通过；上架展示字段要的 Skill frontmatter 由这里先行解析。"""
    texts = await db.run_sync(
        lambda sync_db: MarketService(sync_db).version_skill_texts(version_id)
    )
    parses = parse_skill_mds(texts)
    return await db.run_sync(
        lambda sync_db: MarketService(sync_db).approve_version(
            reviewer_user_id, version_id, comment, parses
        )
    )


async def get_listing_detail(
    db: AsyncSession,
    workspace_id: int,
    actor_user_id: int,
    listing_id: int,
    *,
    is_platform_admin: bool,
) -> MarketListingDetailResponse:
    """条目详情与安装或升级预览；预览要的 Skill 解析结果由这里先行算好。"""
    parses = await _current_skill_parses(db, listing_id)
    return await db.run_sync(
        lambda sync_db: MarketService(sync_db).get_listing_detail(
            workspace_id,
            actor_user_id,
            listing_id,
            is_platform_admin=is_platform_admin,
            parses=parses,
        )
    )


async def install_listing(
    db: AsyncSession,
    workspace_id: int,
    actor_user_id: int,
    listing_id: int,
) -> MarketInstallResult:
    """把条目的当前版本安装到当前工作区。"""
    parses = await _current_skill_parses(db, listing_id)
    return await db.run_sync(
        lambda sync_db: MarketService(sync_db).install_listing(
            workspace_id, actor_user_id, listing_id, parses
        )
    )


async def upgrade_listing(
    db: AsyncSession,
    workspace_id: int,
    actor_user_id: int,
    listing_id: int,
) -> MarketInstallResult:
    """把已安装的条目原地升级到当前版本。"""
    parses = await _current_skill_parses(db, listing_id)
    return await db.run_sync(
        lambda sync_db: MarketService(sync_db).upgrade_listing(
            workspace_id, actor_user_id, listing_id, parses
        )
    )


async def _current_skill_parses(db: AsyncSession, listing_id: int) -> SkillMdParses:
    """条目当前版本快照里全部 SKILL.md 的解析结果，失败的记下报错，由数据层在原位置抛出。"""
    texts = await db.run_sync(
        lambda sync_db: MarketService(sync_db).current_skill_texts(listing_id)
    )
    return parse_skill_mds(texts)


# ---------- 读取与校验（只读文件，不碰数据库） ----------


def load_presets(root: Path) -> list[OfficialPreset]:
    """读取并校验预置目录，先返回全部 Skill 预置，再返回全部 Agent 预置。"""
    if not root.is_dir():
        raise AgentException.message(f"官方预置根目录不存在：{root}")

    presets: list[OfficialPreset] = []
    # Agent 引用的 Skill 只能来自 presets/skills，内容直接取自这里，按名称索引。
    skill_bundles: dict[str, SkillBundle] = {}
    for skill_dir in _list_preset_dirs(root / "skills"):
        bundle, category = load_skill_preset(skill_dir)
        skill_bundles[bundle.name] = bundle
        snapshot = {"skill": build_skill_snapshot(bundle)}
        _check_snapshot(f"skills/{skill_dir.name}", snapshot)
        presets.append(
            OfficialPreset(kind="skill", key=skill_dir.name, category=category, snapshot=snapshot)
        )

    for agent_dir in _list_preset_dirs(root / "agents"):
        preset = load_agent_preset(agent_dir, skill_bundles)
        _check_snapshot(f"agents/{agent_dir.name}", preset.snapshot)
        presets.append(preset)
    return presets


def load_skill_preset(skill_dir: Path) -> tuple[SkillBundle, str]:
    """读取一个 Skill 预置，返回解析结果和分类。

    目录在内存里打成 zip 交给 skill 域的 parse_skill_zip，和用户上传走同一套解析和校验规则。
    分类取 SKILL.md frontmatter 的 metadata.market_category，不写时为 other。
    """
    where = f"skills/{skill_dir.name}"
    # parse_skill_zip 会把层级最浅的 SKILL.md 当作根，这里要求它直接放在预置目录下。
    if not (skill_dir / SKILL_MD).is_file():
        raise preset_error(where, "缺少 SKILL.md")
    try:
        bundle = parse_skill_zip(_zip_directory(skill_dir))
    except AgentException as exc:
        raise preset_error(where, exc.message) from exc
    if bundle.name != skill_dir.name:
        raise preset_error(
            where,
            f"目录名必须与 SKILL.md 里的 name 一致，当前 name 为 {bundle.name}",
        )

    category = DEFAULT_CATEGORY
    metadata = bundle.parsed.frontmatter.get("metadata")
    if metadata is not None and "market_category" in metadata:
        category = metadata["market_category"]
    if not isinstance(category, str) or category not in MARKET_CATEGORIES:
        raise preset_error(where, f"metadata.market_category 字段的分类未知：{category}")
    return bundle, category


def load_agent_preset(agent_dir: Path, skill_bundles: dict[str, SkillBundle]) -> OfficialPreset:
    """读取一个 Agent 预置。

    frontmatter 有 name、description、category、tools、skills，正文是系统提示词。
    快照的格式和排序规则与 AgentDefinitionService.build_snapshot 相同：tool_keys 按字母排序，
    skills 按名称排序。这样预置内容没变时哈希也不变，不会每次启动都生成一个新版本。
    """
    key = agent_dir.name
    where = f"agents/{key}"
    if len(key) > OFFICIAL_KEY_MAX_LENGTH:
        raise preset_error(where, f"目录名超过 {OFFICIAL_KEY_MAX_LENGTH} 个字符")
    agent_md = agent_dir / AGENT_MD
    if not agent_md.is_file():
        raise preset_error(where, "缺少 AGENT.md")
    try:
        text = agent_md.read_text(encoding="utf-8-sig")
    except UnicodeDecodeError as exc:
        raise preset_error(where, "AGENT.md 必须是 UTF-8 编码") from exc
    frontmatter, system_prompt = _parse_agent_md(where, text)

    name = frontmatter.get("name")
    if not isinstance(name, str) or not name.strip():
        raise preset_error(where, "name 字段缺失、为空或不是字符串")
    # 与创建 Agent 接口的校验一致：名称去掉首尾空白，长度不超过 agents.name 列。
    name = name.strip()
    if len(name) > AGENT_NAME_MAX_LENGTH:
        raise preset_error(where, f"name 字段超过 {AGENT_NAME_MAX_LENGTH} 个字符")

    description = frontmatter.get("description")
    if not isinstance(description, str) or not description.strip():
        raise preset_error(where, "description 字段缺失、为空或不是字符串")

    category = frontmatter.get("category", DEFAULT_CATEGORY)
    if not isinstance(category, str) or category not in MARKET_CATEGORIES:
        raise preset_error(where, f"category 字段的分类未知：{category}")

    if not system_prompt:
        raise preset_error(where, "AGENT.md 的正文为空，正文就是系统提示词")

    tool_keys = _read_name_list(where, frontmatter, "tools")
    skill_names = _read_name_list(where, frontmatter, "skills")

    skills: list[dict[str, Any]] = []
    for skill_name in sorted(set(skill_names)):
        bundle = skill_bundles.get(skill_name)
        if bundle is None:
            raise preset_error(
                where,
                f"skills 字段引用的 Skill 不在 presets/skills 里：{skill_name}",
            )
        # 每次都生成新的快照字典：官方 Skill 条目和这里内嵌的 Skill 是各自独立的快照。
        skills.append(build_skill_snapshot(bundle))

    snapshot = {
        "agent": {
            "name": name,
            "description": description,
            "system_prompt": system_prompt,
            "tool_keys": sorted(set(tool_keys)),
        },
        "skills": skills,
    }
    return OfficialPreset(kind="agent", key=key, category=category, snapshot=snapshot)


# ---------- 内部辅助 ----------


def _list_preset_dirs(parent: Path) -> list[Path]:
    """按名称列出 skills 或 agents 下的预置目录；目录不存在时视为没有预置，隐藏项和普通文件跳过。"""
    if not parent.is_dir():
        return []
    preset_dirs: list[Path] = []
    for entry in sorted(parent.iterdir()):
        if entry.name.startswith("."):
            continue
        if entry.is_dir():
            preset_dirs.append(entry)
    return preset_dirs


def _zip_directory(directory: Path) -> bytes:
    """把目录下的全部文件按相对路径打进内存里的 zip。"""
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        for path in sorted(directory.rglob("*")):
            if not path.is_file():
                continue
            archive.writestr(path.relative_to(directory).as_posix(), path.read_bytes())
    return buffer.getvalue()


def _check_snapshot(where: str, snapshot: dict[str, Any]) -> None:
    """快照大小和凭据文件按社区上架的同一套规则检查。"""
    try:
        check_snapshot_size(snapshot)
        check_credential_files(snapshot)
    except AgentException as exc:
        raise preset_error(where, exc.message) from exc


def _parse_agent_md(where: str, text: str) -> tuple[dict[str, Any], str]:
    """把 AGENT.md 拆成 frontmatter 和正文（去掉首尾空白）。"""
    match = _FRONTMATTER_RE.match(text)
    if match is None:
        raise preset_error(
            where,
            "AGENT.md 缺少 YAML frontmatter（首行须为 ---，且有第二个 --- 分隔）",
        )
    try:
        frontmatter = yaml.safe_load(match.group(1))
    except yaml.YAMLError as exc:
        raise preset_error(where, f"AGENT.md 的 frontmatter 不是合法的 YAML：{exc}") from exc
    if not isinstance(frontmatter, dict):
        raise preset_error(where, "AGENT.md 的 frontmatter 必须是 key: value 结构")
    return frontmatter, match.group(2).strip()


def _read_name_list(where: str, frontmatter: dict[str, Any], field_name: str) -> list[str]:
    """读取 tools、skills 这类字符串列表字段，不写时为空列表。"""
    value = frontmatter.get(field_name)
    if value is None:
        return []
    if not isinstance(value, list):
        raise preset_error(where, f"{field_name} 字段必须是列表")
    names: list[str] = []
    for item in value:
        if not isinstance(item, str) or not item.strip():
            raise preset_error(where, f"{field_name} 字段只能包含非空字符串")
        names.append(item.strip())
    return names
