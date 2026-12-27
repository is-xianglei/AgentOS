"""Neo4j 图投影与 /graph 查询（D13，动作层）。

PostgreSQL 是权威数据，Neo4j 是可重建的投影：节点合并键 `<ontology_id>::<instance_key>`，标签固定为
OntologyInstance，关系类型固定为 ONTOLOGY_LINK（类型名放属性里，避免把用户输入拼进 Cypher）。
未配置 Neo4j 时投影跳过，/graph 接口返回 503 neo4j_unavailable。
"""

import json
import logging
import re
from typing import Any
from uuid import UUID

from pydantic import BaseModel, Field
from sqlalchemy.ext.asyncio import AsyncSession

from core.config import settings
from harness.app.ports import ModelResolver
from ontology.errors import ontology_error
from ontology_runtime.graph import service as graph_scripts

logger = logging.getLogger(__name__)

_WRITE_KEYWORDS = re.compile(
    r"\b(CREATE|MERGE|DELETE|DETACH|SET|REMOVE|DROP|LOAD\s+CSV|FOREACH|CALL\s+apoc|CALL\s+dbms|CALL\s+db\.create)\b",
    re.IGNORECASE,
)
_BATCH = 2000
_driver: Any = None


def configured() -> bool:
    return bool(settings.neo4j_uri and settings.neo4j_user and settings.neo4j_password)


def _get_driver() -> Any:
    global _driver
    if not settings.neo4j_uri or not settings.neo4j_user or not settings.neo4j_password:
        raise ontology_error("neo4j_unavailable", "没有配置 Neo4j（AGENTOS_NEO4J_URI 等）")
    if _driver is None:
        from neo4j import AsyncGraphDatabase

        _driver = AsyncGraphDatabase.driver(
            settings.neo4j_uri,
            auth=(settings.neo4j_user, settings.neo4j_password),
            connection_timeout=settings.neo4j_timeout_seconds,
        )
    return _driver


async def close_driver() -> None:
    global _driver
    driver, _driver = _driver, None
    if driver is not None:
        await driver.close()


async def _run(query: str, params: dict[str, Any], *, write: bool = False) -> list[dict[str, Any]]:
    from neo4j.exceptions import Neo4jError, ServiceUnavailable

    driver = _get_driver()
    try:
        async with driver.session() as session:

            async def work(tx: Any) -> list[dict[str, Any]]:
                result = await tx.run(query, params, timeout=settings.neo4j_timeout_seconds)
                return [record.data() async for record in result]

            if write:
                return await session.execute_write(work)
            return await session.execute_read(work)
    except ServiceUnavailable as exc:
        raise ontology_error("neo4j_unavailable") from exc
    except Neo4jError as exc:
        raise ontology_error("validation_failed", f"图查询失败：{exc.code}") from exc


async def drop_projection(ontology_id: UUID) -> None:
    if not configured():
        return
    try:
        await _run(
            "MATCH (n:OntologyInstance {ontology_id: $ontology_id}) DETACH DELETE n",
            {"ontology_id": str(ontology_id)},
            write=True,
        )
    except Exception:
        logger.warning("删除 Neo4j 投影失败，本体ID=%s", ontology_id, exc_info=True)


async def rebuild_projection(db: AsyncSession, ontology_id: UUID) -> str:
    """全量重建一个本体的投影，成功置 ready，失败置 failed；返回最终状态。"""
    if not configured():
        await graph_scripts.set_projection_status(db, ontology_id, "ready", None)
        return "ready"
    try:
        rows = await graph_scripts.read_projection_rows(db, ontology_id)
        await _run(
            "MATCH (n:OntologyInstance {ontology_id: $ontology_id}) DETACH DELETE n",
            {"ontology_id": str(ontology_id)},
            write=True,
        )
        nodes = list(rows.nodes)
        for start in range(0, len(nodes), _BATCH):
            await _run(
                "UNWIND $rows AS row "
                "MERGE (n:OntologyInstance {key: row.key}) "
                "SET n.ontology_id = $ontology_id, n.instance_key = row.instance_key, n.type_id = row.type_id, "
                "n.type_name = row.type_name, n.label = row.label, n.properties = row.properties",
                {"rows": nodes[start : start + _BATCH], "ontology_id": str(ontology_id)},
                write=True,
            )
        edges = list(rows.edges)
        for start in range(0, len(edges), _BATCH):
            await _run(
                "UNWIND $rows AS row "
                "MATCH (a:OntologyInstance {key: row.source}), (b:OntologyInstance {key: row.target}) "
                "MERGE (a)-[r:ONTOLOGY_LINK {link_key: row.link_key}]->(b) "
                "SET r.type_id = row.type_id, r.type_name = row.type_name, r.ontology_id = $ontology_id",
                {"rows": edges[start : start + _BATCH], "ontology_id": str(ontology_id)},
                write=True,
            )
    except Exception as exc:
        logger.exception("重建 Neo4j 投影失败，本体ID=%s", ontology_id)
        await graph_scripts.set_projection_status(
            db,
            ontology_id,
            "failed",
            f"{type(exc).__name__}: {exc}",
        )
        return "failed"
    await graph_scripts.set_projection_status(db, ontology_id, "ready", None)
    return "ready"


# ------------------------------------------------------------------ 查询（Neovis 兼容）


def _node(value: dict[str, Any]) -> dict[str, Any]:
    properties = value.get("properties")
    try:
        parsed = json.loads(properties) if isinstance(properties, str) else {}
    except ValueError:
        parsed = {}
    return {
        "id": value.get("key"),
        "label": value.get("label"),
        "group": value.get("type_name"),
        "properties": {
            "instance_key": value.get("instance_key"),
            "type_id": value.get("type_id"),
            **parsed,
        },
    }


def _graph(records: list[dict[str, Any]]) -> dict[str, Any]:
    nodes: dict[str, dict[str, Any]] = {}
    edges: dict[str, dict[str, Any]] = {}
    for record in records:
        for item in record.get("nodes") or []:
            if item and item.get("key"):
                nodes[item["key"]] = _node(item)
        for item in record.get("edges") or []:
            if item and item.get("link_key"):
                edges[item["link_key"]] = {
                    "id": item["link_key"],
                    "from": item.get("source"),
                    "to": item.get("target"),
                    "label": item.get("type_name"),
                    "properties": {"type_id": item.get("type_id")},
                }
    return {"nodes": list(nodes.values()), "edges": list(edges.values())}


_EDGE = "{link_key: r.link_key, type_id: r.type_id, type_name: r.type_name, source: startNode(r).key, target: endNode(r).key}"


async def _ready(
    db: AsyncSession, workspace_id: UUID, ontology_id: UUID, admin: UUID | None = None
) -> None:
    if not settings.neo4j_uri or not settings.neo4j_user or not settings.neo4j_password:
        raise ontology_error("neo4j_unavailable", "没有配置 Neo4j（AGENTOS_NEO4J_URI 等）")
    await graph_scripts.check_projection(db, workspace_id, ontology_id, admin)


async def graph(
    db: AsyncSession,
    workspace_id: UUID,
    ontology_id: UUID,
    limit: int,
    label_filter: str | None,
) -> dict[str, Any]:
    await _ready(db, workspace_id, ontology_id)
    records = await _run(
        "MATCH (n:OntologyInstance {ontology_id: $ontology_id}) "
        "WHERE $label IS NULL OR n.type_name = $label OR n.type_id = $label "
        "WITH n LIMIT $limit "
        "OPTIONAL MATCH (n)-[r:ONTOLOGY_LINK]-(m:OntologyInstance {ontology_id: $ontology_id}) "
        f"RETURN collect(DISTINCT n {{.*}}) + collect(DISTINCT m {{.*}}) AS nodes, collect(DISTINCT {_EDGE}) AS edges",
        {"ontology_id": str(ontology_id), "limit": limit, "label": label_filter},
    )
    return _graph(records)


async def neighbors(
    db: AsyncSession, workspace_id: UUID, ontology_id: UUID, node_id: str, depth: int
) -> dict[str, Any]:
    await _ready(db, workspace_id, ontology_id)
    key = node_id if "::" in node_id else f"{ontology_id}::{node_id}"
    records = await _run(
        f"MATCH p = (n:OntologyInstance {{key: $key}})-[:ONTOLOGY_LINK*1..{depth}]-(m:OntologyInstance) "
        "WHERE m.ontology_id = $ontology_id WITH p LIMIT 500 "
        "UNWIND relationships(p) AS r "
        f"RETURN collect(DISTINCT startNode(r) {{.*}}) + collect(DISTINCT endNode(r) {{.*}}) AS nodes, collect(DISTINCT {_EDGE}) AS edges",
        {"key": key, "ontology_id": str(ontology_id)},
    )
    return _graph(records)


async def shortest_path(
    db: AsyncSession, workspace_id: UUID, ontology_id: UUID, src: str, tgt: str
) -> dict[str, Any]:
    await _ready(db, workspace_id, ontology_id)
    records = await _run(
        "MATCH (a:OntologyInstance {key: $src}), (b:OntologyInstance {key: $tgt}) "
        "MATCH p = shortestPath((a)-[:ONTOLOGY_LINK*..15]-(b)) "
        "UNWIND relationships(p) AS r "
        f"RETURN collect(DISTINCT startNode(r) {{.*}}) + collect(DISTINCT endNode(r) {{.*}}) AS nodes, collect(DISTINCT {_EDGE}) AS edges",
        {
            "src": src if "::" in src else f"{ontology_id}::{src}",
            "tgt": tgt if "::" in tgt else f"{ontology_id}::{tgt}",
        },
    )
    return _graph(records)


async def degree(
    db: AsyncSession, workspace_id: UUID, ontology_id: UUID, node_id: str
) -> dict[str, int]:
    await _ready(db, workspace_id, ontology_id)
    records = await _run(
        "MATCH (n:OntologyInstance {key: $key}) "
        "RETURN COUNT { (n)<-[:ONTOLOGY_LINK]-() } AS in_degree, COUNT { (n)-[:ONTOLOGY_LINK]->() } AS out_degree",
        {"key": node_id if "::" in node_id else f"{ontology_id}::{node_id}"},
    )
    if not records:
        raise ontology_error("instance_not_found")
    incoming, outgoing = int(records[0]["in_degree"]), int(records[0]["out_degree"])
    return {"in": incoming, "out": outgoing, "total": incoming + outgoing}


async def top_nodes(
    db: AsyncSession, workspace_id: UUID, ontology_id: UUID, limit: int
) -> dict[str, Any]:
    await _ready(db, workspace_id, ontology_id)
    records = await _run(
        "MATCH (n:OntologyInstance {ontology_id: $ontology_id}) "
        "WITH n, COUNT { (n)-[:ONTOLOGY_LINK]-() } AS degree ORDER BY degree DESC LIMIT $limit "
        "RETURN n {.*} AS node, degree",
        {"ontology_id": str(ontology_id), "limit": limit},
    )
    return {"nodes": [{**_node(item["node"]), "degree": item["degree"]} for item in records]}


def validate_read_only(query: str) -> None:
    if _WRITE_KEYWORDS.search(query):
        raise ontology_error("validation_failed", "只允许只读 Cypher")
    if "$ontology_id" not in query:
        raise ontology_error("validation_failed", "Cypher 必须用 $ontology_id 过滤本体")


async def cypher(
    db: AsyncSession,
    workspace_id: UUID,
    ontology_id: UUID,
    user_id: UUID,
    query: str,
    params: dict[str, Any],
) -> dict[str, Any]:
    await _ready(db, workspace_id, ontology_id, admin=user_id)
    validate_read_only(query)
    records = await _run(query, {**params, "ontology_id": str(ontology_id)})
    return {"records": json.loads(json.dumps(records[:1000], default=str))}


class CypherDraft(BaseModel):
    cypher: str = Field(
        description="只读 Cypher，必须用 $ontology_id 过滤本体，节点标签 OntologyInstance，关系 ONTOLOGY_LINK"
    )


async def ask(
    db: AsyncSession,
    workspace_id: UUID,
    ontology_id: UUID,
    user_id: UUID,
    question: str,
    schema: dict[str, Any] | None,
    models: ModelResolver,
) -> dict[str, Any]:
    """动作层经 ModelResolver 调模型把问题翻成 Cypher，校验只读后执行。"""
    from harness.domain.context import Context
    from harness.domain.messages import UserMessage

    await _ready(db, workspace_id, ontology_id)
    resolved = await models.resolve(
        db, workspace_id, user_id, "subagent_fast"
    )
    instruction = (
        "你把用户的自然语言问题翻译成一条只读 Cypher。图模型：节点标签 OntologyInstance，属性 key、instance_key、"
        "type_id、type_name、label、properties（JSON 字符串）、ontology_id；关系类型 ONTOLOGY_LINK，属性 link_key、"
        "type_id、type_name。必须写 WHERE n.ontology_id = $ontology_id 一类的过滤，禁止任何写操作，结果最多 200 行，"
        "返回节点时用 n {.*}。"
    )
    payload = json.dumps({"question": question, "schema": schema or {}}, ensure_ascii=False)
    draft = await resolved.client.complete_structured(
        Context(
            instruction=instruction, messages=(UserMessage(text=payload),), output_type=CypherDraft
        ),
        resolved.settings.for_usage("ontology_query"),
    )
    validate_read_only(draft.cypher)
    records = await _run(draft.cypher, {"ontology_id": str(ontology_id)})
    nodes = [
        _node(value)
        for record in records
        for value in record.values()
        if isinstance(value, dict) and "key" in value
    ]
    return {
        "cypher": draft.cypher,
        "nodes": nodes,
        "edges": [],
        "records": json.loads(json.dumps(records[:200], default=str)),
    }


async def resync(
    db: AsyncSession, workspace_id: UUID, ontology_id: UUID, user_id: UUID
) -> dict[str, str]:
    if not settings.neo4j_uri or not settings.neo4j_user or not settings.neo4j_password:
        raise ontology_error("neo4j_unavailable", "没有配置 Neo4j（AGENTOS_NEO4J_URI 等）")
    await graph_scripts.begin_resync(db, workspace_id, ontology_id, user_id)
    return {"projection_status": await rebuild_projection(db, ontology_id)}
