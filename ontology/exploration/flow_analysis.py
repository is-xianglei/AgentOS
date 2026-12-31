"""从显式分支构造业务路径，质量门与图示共用相同的边和可达性判定。"""

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from ontology.exploration import canvas as canvas_ops


@dataclass(frozen=True)
class FlowEdge:
    """起止位置均从 1 开始，目标为空表示结束，无条件表示顺序主路径。"""

    source: int
    target: int | None
    condition: str = ""
    kind: str = ""


def _reachable(graph: dict[int, set[int]], start: int) -> set[int]:
    reached: set[int] = set()
    pending = [start]
    while pending:
        current = pending.pop()
        if current in reached:
            continue
        reached.add(current)
        pending.extend(graph.get(current, ()))
    return reached


def _graph_issues(edges: list[FlowEdge], labels: list[str]) -> list[str]:
    # 内部节点 0 代表唯一出口。沿反向边从出口出发，能区分有返回路径和无出口的环。
    forward: dict[int, set[int]] = {}
    reverse: dict[int, set[int]] = {}
    for edge in edges:
        target = edge.target if edge.target is not None else 0
        forward.setdefault(edge.source, set()).add(target)
        reverse.setdefault(target, set()).add(edge.source)
    reachable = _reachable(forward, 1)
    can_finish = _reachable(reverse, 0)
    isolated = []
    trapped = []
    for index, label in enumerate(labels, 1):
        if index not in reachable:
            isolated.append(label)
        elif index not in can_finish:
            trapped.append(label)
    issues = []
    if isolated:
        issues.append("以下步骤从起点不可达：" + "、".join(isolated))
    if trapped:
        issues.append("以下步骤没有通往结束节点的路径：" + "、".join(trapped))
    return issues


def analyze_flow(
    path: Mapping[str, Any], *, is_process: bool
) -> tuple[list[FlowEdge], list[str]]:
    """流程按 seq 或名称引用，场景按步骤位置引用。文本分支没有明确端点，不推断连线。"""
    if is_process:
        steps = canvas_ops.ordered_steps(path)
        labels = [str(step.get("seq") or step["name"]) for step in steps]
        positions = canvas_ops.process_step_index(path)
    else:
        count = len(path.get("steps") or [])
        positions = {index: index for index in range(1, count + 1)}
        labels = [str(index) for index in positions]

    branches: dict[int, list[FlowEdge]] = {}
    seen: set[tuple[int, str]] = set()
    issues = []
    for branch in path.get("branches") or []:
        if isinstance(branch, str):
            continue
        if not is_process and not labels and path.get("process_ref"):
            return [], ["场景存在独立分支，请先明确此场景的步骤"]
        start = branch.get("from_step")
        end = branch.get("to_step")
        if start is None or start == "":
            issues.append("分支缺少起始步骤，请补齐 from_step")
            continue
        source = positions.get(start)
        if source is None:
            issues.append(f"分支起点「{start}」无法唯一定位步骤，请核对 from_step")
            continue
        target = positions.get(end)
        if end is not None and target is None:
            issues.append(f"步骤「{start}」的分支目标「{end}」无法唯一定位，请核对 to_step")
            continue
        condition = str(branch.get("condition") or "").strip()
        if not condition:
            issues.append(f"步骤「{start}」的分支缺少条件")
            continue
        # 仅忽略排版空白和大小写，保留负号、比较符等可能改变条件语义的字符。
        key = source, "".join(condition.casefold().split())
        if key in seen:
            issues.append(f"步骤「{start}」存在重复分支条件「{condition}」")
            continue
        seen.add(key)
        kind = str(branch.get("kind") or "").strip()
        branches.setdefault(source, []).append(FlowEdge(source, target, condition, kind))
    if issues:
        return [], issues

    edges = []
    for source in range(1, len(labels) + 1):
        outgoing = branches.get(source, [])
        # 旧画布的单条分支是额外路径。声明多条分支时由它们穷举去向，不再补顺序边。
        if len(outgoing) < 2:
            target = source + 1 if source < len(labels) else None
            edges.append(FlowEdge(source, target))
        edges.extend(outgoing)
    if branches:
        issues = _graph_issues(edges, labels)
    return edges, issues


def flow_issues(path: Mapping[str, Any], *, is_process: bool) -> list[str]:
    """质量门无需为纯顺序路径构造图。"""
    if not path.get("branches"):
        return []
    _, issues = analyze_flow(path, is_process=is_process)
    return issues
