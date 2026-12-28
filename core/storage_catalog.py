"""离线查阅存储字典。只匹配名称，不连接服务、不回显输入和业务数据。"""

import argparse
import re
import sys
from string import Formatter

from core.config import settings
from core.storage_names import (
    OBJECT_KEYS,
    ONTOLOGY_CACHE,
    REDIS_KEYS,
    RETENTION_LOCK,
    RUN_EVENTS,
    RUN_PROJECTION,
    TEAM_EVENTS,
    StorageName,
    redis_prefix,
)
from memory.policy import RETENTION_INTERVAL_SECONDS

_UUID = r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}"
_FIELDS = {
    "year": r"\d{4}",
    "month": r"\d{2}",
    "day": r"\d{2}",
    "digest": r"[0-9a-f]{64}",
    "generation": r"\d+",
    "purpose": r"preview|run",
    "kind": r"[a-z_]+",
    "workspace_id": _UUID,
    "session_id": _UUID,
    "command_id": _UUID,
    "input_id": _UUID,
    "pipeline_id": _UUID,
    "build_id": _UUID,
    "application_id": _UUID,
    "version_id": _UUID,
    "user_id": _UUID,
    "shard": r"[0-9a-f]{2}",
    "artifact_id": _UUID,
    "job_id": _UUID,
    "asset_id": _UUID,
    "run_id": _UUID,
}
_ONTOLOGY_QUERIES = {
    "list": "本体分页列表",
    "detail": "本体详情",
    "version_tree": "版本树",
    "overview": "运行总览",
    "runtime_summary": "指定日期范围的运行汇总",
    "catalog": "实例目录",
    "pending": "待审批动作列表",
    "network_overview": "工作区本体网络总览",
}


def _match(pattern: str, name: str) -> re.Match[str] | None:
    parts: list[str] = []
    for text, field, _, _ in Formatter().parse(pattern):
        parts.append(re.escape(text))
        if field:
            value = _FIELDS.get(field, r"[^:/]+")
            parts.append(f"(?P<{field}>{value})")
    return re.fullmatch("".join(parts), name)


def _redis_description(entry: StorageName, kind: str | None) -> str:
    text = entry.description
    if entry in (RUN_EVENTS, RUN_PROJECTION):
        return f"{text}执行结束后保留 {settings.run_stream_ttl_seconds} 秒。"
    if entry == TEAM_EVENTS:
        return f"{text}每次通知后保留 {settings.run_stream_ttl_seconds} 秒。"
    if entry == RETENTION_LOCK:
        return f"{text}清理间隔为 {RETENTION_INTERVAL_SECONDS} 秒。"
    if entry == ONTOLOGY_CACHE and kind in _ONTOLOGY_QUERIES:
        ttl = settings.ontology_cache_ttl_seconds
        if kind in ("overview", "runtime_summary"):
            ttl = settings.ontology_cache_overview_ttl_seconds
        elif kind in ("version_tree", "pending"):
            ttl = settings.ontology_cache_short_ttl_seconds
        return f"{text}本次查询：{_ONTOLOGY_QUERIES[kind]}，配置 TTL {ttl} 秒。"
    return text


def _matches_object(pattern: str, name: str) -> bool:
    """文件资产的日期有三级目录；查目录时只匹配完整路径段，不包含文件名。"""
    pattern = pattern.replace("{day}", "{year}/{month}/{day}")
    if name.endswith("/"):
        depth = name.count("/")
        segments = pattern.split("/")
        if depth >= len(segments):
            return False
        pattern = "/".join(segments[:depth]) + "/"
    return _match(pattern, name) is not None


def describe(name: str | None = None) -> list[str]:
    """查单个键、桶、目录或对象路径；不传名称则列出当前部署的全部模板。"""
    lines: list[str] = []
    prefix = redis_prefix()
    for entry in REDIS_KEYS:
        pattern = f"{prefix}:{entry.pattern}"
        if name is None:
            lines.append(f"{pattern}\n  {_redis_description(entry, None)}")
            continue
        match = _match(pattern, name)
        if match:
            kind = match.groupdict().get("kind")
            return [f"Redis · {pattern}\n  {_redis_description(entry, kind)}"]

    bucket = settings.minio_bucket
    if bucket and name in (None, bucket, f"{bucket}/"):
        lines.append(f"{bucket} · MinIO 业务桶，存放附件、导入原件、试运行结果、流水线文件和应用源码。")
        name = None
    for entry in OBJECT_KEYS:
        location = f"{bucket}/{entry.pattern}" if bucket else entry.pattern
        if name is None or _matches_object(entry.pattern, name) or _matches_object(location, name):
            lines.append(f"{location}\n  {entry.description}")
    return lines


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("name", nargs="?", help="Redis 键、MinIO 桶名、以 / 结尾的目录或对象键")
    args, extra = parser.parse_known_args()
    if extra:
        parser.error("只接受一个存储名称，含空格时请用引号括起。")
    lines = describe(args.name)
    if not lines:
        sys.stderr.write("未匹配到当前部署的存储名称，请核对命名空间、桶名或目录。\n")
        return 1
    sys.stdout.write("\n".join(lines) + "\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
