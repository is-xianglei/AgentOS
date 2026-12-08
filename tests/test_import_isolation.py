"""加载期循环导入回归测试。

三层防线：
1. 静态：AST 收集全部一方模块的模块级 import 做 Tarjan SCC，断言跨模块环数为 0（毫秒级）；
2. 哨兵：历史上作为首个导入必炸的 8 个模块 + 主要入口逐个起子进程 ``python -c "import X"``；
3. 全量：全部一方模块并行子进程探测，覆盖哨兵清单之外的新模块。

失败信息一律携带模块名与子进程 stderr 末行，不吞异常。
"""

from __future__ import annotations

import ast
import subprocess
import sys
from collections.abc import Callable, Mapping
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, replace
from functools import cache
from pathlib import Path

import pytest

PROJECT_ROOT = Path(__file__).resolve().parent.parent

# 非源码目录：测试自身、迁移脚本、文档与工具产物不参与探测。
_SKIP_TOP_DIRS = frozenset({"tests", "alembic", "docs"})
_SKIP_PATH_PARTS = frozenset({"__pycache__", "versions"})

# 修复前作为首个导入即炸的 8 个模块，加上主要入口；单独参数化便于失败时一眼定位。
FIRST_IMPORT_MODULES: tuple[str, ...] = (
    "session.repository",
    "session.service",
    "task.service",
    "team.service",
    "interaction.service",
    "runtime.subagent",
    "harness.app.compaction",
    "harness.app.subagent_catalog",
    "harness.domain.roles.assistant",
    "harness.domain.roles.subagent",
    "memory.jobs.extraction",
    "runtime.agent",
    "runtime.turn_config",
    "runtime.tool_execution",
    "runtime.lead_loop",
    "runtime.workflow",
    "harness.app.agent_service",
    "harness.adapters.tools.builtin_provider",
    "harness.adapters.tools.builtin.agent",
    "harness.adapters.reviewers.policy_reviewer",
    "harness.adapters.memory.builtin_provider",
    "database.registry",
    "api.router",
    "main",
)

_SUBPROCESS_TIMEOUT_SECONDS = 60
_PARALLEL_WORKERS = 8


def _first_party_module_files() -> dict[str, Path]:
    """枚举一方模块：顶层含 ``__init__.py`` 的包（递归）加 ``main``，``__init__`` 映射为包名。"""
    files: dict[str, Path] = {"main": PROJECT_ROOT / "main.py"}
    for pkg_dir in sorted(PROJECT_ROOT.iterdir()):
        if (
            not pkg_dir.is_dir()
            or pkg_dir.name in _SKIP_TOP_DIRS
            or pkg_dir.name.startswith(".")
            or not (pkg_dir / "__init__.py").exists()
        ):
            continue
        for path in sorted(pkg_dir.rglob("*.py")):
            relative = path.relative_to(PROJECT_ROOT)
            if _SKIP_PATH_PARTS & set(relative.parts):
                continue
            parts = list(relative.with_suffix("").parts)
            if parts[-1] == "__init__":
                parts.pop()
            files[".".join(parts)] = path
    return files


def _is_type_checking_guard(node: ast.If) -> bool:
    """识别 ``if TYPE_CHECKING:`` / ``if typing.TYPE_CHECKING:`` 守卫。"""
    test = node.test
    if isinstance(test, ast.Name):
        return test.id == "TYPE_CHECKING"
    return isinstance(test, ast.Attribute) and test.attr == "TYPE_CHECKING"


def _iter_load_time_imports(tree: ast.Module) -> list[ast.Import | ast.ImportFrom]:
    """只收集加载期会执行的 import：进入 if/try/with 与类体，跳过函数体与 TYPE_CHECKING 块。"""
    found: list[ast.Import | ast.ImportFrom] = []
    stack: list[ast.AST] = list(tree.body)
    while stack:
        node = stack.pop()
        if isinstance(node, (ast.Import, ast.ImportFrom)):
            found.append(node)
            continue
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.Lambda)):
            continue
        if isinstance(node, ast.If) and _is_type_checking_guard(node):
            stack.extend(node.orelse)
            continue
        stack.extend(ast.iter_child_nodes(node))
    return found


def _ancestors(module: str) -> set[str]:
    """``a.b.c`` -> ``{"a", "a.b"}``。"""
    parts = module.split(".")
    return {".".join(parts[:i]) for i in range(1, len(parts))}


def _imported_names(
    node: ast.Import | ast.ImportFrom,
    source_package: str,
    known: set[str],
) -> set[str]:
    """把一条 import 语句解析为绝对模块名：相对导入按所在包展开，第三方模块原样保留。"""
    if isinstance(node, ast.Import):
        return {alias.name for alias in node.names}
    base = node.module or ""
    if node.level:
        anchor = source_package.split(".")
        anchor = anchor[: len(anchor) - (node.level - 1)]
        base = ".".join([*anchor, base]) if base else ".".join(anchor)
    names: set[str] = set()
    for alias in node.names:
        candidate = f"{base}.{alias.name}" if base else alias.name
        names.add(candidate if candidate in known else base)
    return names


def _resolve_targets(
    node: ast.Import | ast.ImportFrom,
    source: str,
    source_package: str,
    known: set[str],
) -> set[str]:
    """把一条 import 语句解析为一方模块目标集合。

    目标的每一级祖先包都记为边（导入子模块必先执行祖先 ``__init__``），
    但 source 自身及其祖先不算：子模块回引父包时父包必已在 ``sys.modules``，
    这正是 plan/prompt 包内"自环"不构成加载期问题的原因。
    """
    raw = _imported_names(node, source_package, known)
    targets: set[str] = set()
    excluded = _ancestors(source) | {source}
    for name in raw:
        for candidate in {name, *_ancestors(name)}:
            if candidate in known and candidate not in excluded:
                targets.add(candidate)
    return targets


def _build_import_graph() -> dict[str, set[str]]:
    """构建一方模块的加载期导入图。"""
    files = _first_party_module_files()
    known = set(files)
    graph: dict[str, set[str]] = {}
    for module, path in files.items():
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        is_package = path.name == "__init__.py"
        source_package = module if is_package else module.rpartition(".")[0]
        edges: set[str] = set()
        for node in _iter_load_time_imports(tree):
            edges |= _resolve_targets(node, module, source_package, known)
        graph[module] = edges
    return graph


def _tarjan_scc(graph: dict[str, set[str]]) -> list[list[str]]:
    """迭代版 Tarjan，返回全部强连通分量。"""
    index_of: dict[str, int] = {}
    low: dict[str, int] = {}
    on_stack: set[str] = set()
    stack: list[str] = []
    components: list[list[str]] = []
    counter = 0

    for root, root_edges in graph.items():
        if root in index_of:
            continue
        work: list[tuple[str, list[str]]] = [(root, sorted(root_edges))]
        index_of[root] = low[root] = counter
        counter += 1
        stack.append(root)
        on_stack.add(root)
        while work:
            node, pending = work[-1]
            if pending:
                nxt = pending.pop()
                if nxt not in index_of:
                    index_of[nxt] = low[nxt] = counter
                    counter += 1
                    stack.append(nxt)
                    on_stack.add(nxt)
                    work.append((nxt, sorted(graph.get(nxt, set()))))
                elif nxt in on_stack:
                    low[node] = min(low[node], index_of[nxt])
                continue
            work.pop()
            if work:
                parent = work[-1][0]
                low[parent] = min(low[parent], low[node])
            if low[node] == index_of[node]:
                comp: list[str] = []
                while True:
                    member = stack.pop()
                    on_stack.discard(member)
                    comp.append(member)
                    if member == node:
                        break
                components.append(sorted(comp))
    return components


def _import_in_subprocess(module: str) -> tuple[str, int, str]:
    """在干净解释器中把 module 作为首个导入，返回 (模块名, 返回码, stderr 末行)。"""
    result = subprocess.run(
        [sys.executable, "-c", f"import {module}"],
        cwd=PROJECT_ROOT,
        capture_output=True,
        text=True,
        timeout=_SUBPROCESS_TIMEOUT_SECONDS,
        check=False,
    )
    lines = result.stderr.strip().splitlines()
    return module, result.returncode, lines[-1] if lines else ""


def test_no_module_level_import_cycles() -> None:
    """静态防线：一方模块的加载期导入图不得存在跨模块强连通分量。"""
    graph = _build_import_graph()
    assert len(graph) >= 100, f"模块枚举异常，仅发现 {len(graph)} 个一方模块"
    cycles = [comp for comp in _tarjan_scc(graph) if len(comp) > 1]
    detail = "\n".join(f"  - {' , '.join(comp)}" for comp in cycles)
    assert not cycles, f"发现 {len(cycles)} 个加载期循环导入分量:\n{detail}"


@pytest.mark.parametrize("module", FIRST_IMPORT_MODULES)
def test_module_imports_cleanly_as_first_import(module: str) -> None:
    """哨兵防线：历史踩坑模块与主要入口逐个作为首个导入必须成功。"""
    _, returncode, last_line = _import_in_subprocess(module)
    assert returncode == 0, (
        f"模块 {module} 作为首个导入失败（returncode={returncode}）: {last_line}"
    )


def test_all_first_party_modules_import_cleanly() -> None:
    """全量防线：全部一方模块并行子进程探测，覆盖哨兵清单之外的新模块。"""
    modules = sorted(_first_party_module_files())
    with ThreadPoolExecutor(max_workers=_PARALLEL_WORKERS) as pool:
        results = list(pool.map(_import_in_subprocess, modules))
    failures = [
        f"  - {module} (returncode={code}): {last_line}"
        for module, code, last_line in results
        if code != 0
    ]
    summary = f"{len(failures)}/{len(modules)} 个模块作为首个导入失败:"
    assert not failures, "\n".join([summary, *failures])


# 领域层（harness.domain）加载期允许触达的项目内模块：统一业务异常与纯值事件类型。
_DOMAIN_ALLOWED_FIRST_PARTY = frozenset({"core", "core.errors", "core.events"})
# 领域层加载期禁止导入的外部框架与 SDK（按顶层包名匹配）。
_DOMAIN_FORBIDDEN_THIRD_PARTY = frozenset({"sqlalchemy", "fastapi", "anthropic", "openai"})


def _domain_layer_violations(
    module: str,
    tree: ast.Module,
    is_package: bool,
    known: set[str],
) -> list[str]:
    """返回 harness.domain 下某模块违反分层规则的加载期导入名。

    禁止三类：harness.app / harness.adapters（含其余 harness 子包，领域层只认自身）、
    SQLAlchemy / FastAPI / 各家 SDK、core.errors 与 core.events 以外的项目内包。
    ``if TYPE_CHECKING:`` 块与函数体内的导入不在加载期执行，不计入。
    """
    source_package = module if is_package else module.rpartition(".")[0]
    first_party_tops = {name.split(".")[0] for name in known}
    violations: list[str] = []
    for node in _iter_load_time_imports(tree):
        for name in sorted(_imported_names(node, source_package, known)):
            top = name.split(".")[0]
            if top in _DOMAIN_FORBIDDEN_THIRD_PARTY:
                violations.append(name)
            elif top == "harness":
                if not (name == "harness" or name.startswith("harness.domain")):
                    violations.append(name)
            elif top in first_party_tops and name not in _DOMAIN_ALLOWED_FIRST_PARTY:
                violations.append(name)
    return violations


def test_domain_layer_imports_respect_layering() -> None:
    """分层防线：harness.domain 加载期只能依赖标准库、pydantic、core.errors 与 core.events。"""
    files = _first_party_module_files()
    known = set(files)
    domain_modules = sorted(
        m for m in files if m == "harness.domain" or m.startswith("harness.domain.")
    )
    expected_domain = {
        "harness.domain.messages",
        "harness.domain.context",
        "harness.domain.tool",
        "harness.domain.budget",
        "harness.domain.review",
        "harness.domain.memory",
        "harness.domain.prompts",
        "harness.domain.prompts.lead",
        "harness.domain.prompts.memory",
        "harness.domain.prompts.plan_mode",
        "harness.domain.prompts.subagents",
        "harness.domain.prompts.teammate",
        "harness.domain.prompts.compaction",
        "harness.domain.roles",
        "harness.domain.roles.assistant",
        "harness.domain.roles.subagent",
        "harness.domain.roles.teammate",
        "harness.domain.roles.compactor",
        "harness.domain.roles.reports",
        "harness.domain.roles.verification_trigger",
    }
    assert expected_domain <= set(domain_modules), (
        f"模块枚举未覆盖 harness 领域层，仅发现: {domain_modules}"
    )
    failures: list[str] = []
    for module in domain_modules:
        path = files[module]
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        bad = _domain_layer_violations(module, tree, path.name == "__init__.py", known)
        failures.extend(f"  - {module} 导入了 {name}" for name in bad)
    assert not failures, "领域层存在违反分层规则的加载期导入:\n" + "\n".join(failures)


@pytest.mark.parametrize(
    ("source", "expected"),
    [
        ("from harness.app import ports", ["harness.app.ports"]),
        ("import harness.adapters.models", ["harness.adapters.models"]),
        ("from sqlalchemy.orm import Mapped", ["sqlalchemy.orm"]),
        ("import fastapi", ["fastapi"]),
        ("from anthropic.types import ToolUseBlock", ["anthropic.types"]),
        ("import openai", ["openai"]),
        ("from session.service import SessionService", ["session.service"]),
        ("from core.config import settings", ["core.config"]),
        ("from ..app import ports", ["harness.app.ports"]),
        ("from core.errors import AgentException", []),
        ("from core.events import ToolInfo", []),
        ("from harness.domain.messages import ToolCall", []),
        ("from typing import Any\nimport pydantic", []),
        ("from typing import TYPE_CHECKING\nif TYPE_CHECKING:\n    import anthropic", []),
        ("def f():\n    import sqlalchemy", []),
    ],
)
def test_domain_layer_checker_reports_violations(source: str, expected: list[str]) -> None:
    """检查器自测：合成模块的违规导入必须被报出，允许项不得误报。"""
    known = set(_first_party_module_files())
    tree = ast.parse(source)

    assert _domain_layer_violations("harness.domain.sample", tree, False, known) == expected


# 应用层（harness.app）加载期禁止导入的外部框架与 SDK（按顶层包名匹配）。
_APP_FORBIDDEN_THIRD_PARTY = frozenset({"sqlalchemy", "fastapi", "anthropic", "openai"})


def _app_layer_violations(
    module: str,
    tree: ast.Module,
    is_package: bool,
    known: set[str],
) -> list[str]:
    """返回 harness.app 下某模块违反分层规则的加载期导入名。

    禁止两类：harness.adapters（应用层只认端口，不认实现）、SQLAlchemy / FastAPI / 各家 SDK。
    ``if TYPE_CHECKING:`` 块与函数体内的导入不在加载期执行，不计入。
    """
    source_package = module if is_package else module.rpartition(".")[0]
    violations: list[str] = []
    for node in _iter_load_time_imports(tree):
        for name in sorted(_imported_names(node, source_package, known)):
            forbidden_sdk = name.split(".")[0] in _APP_FORBIDDEN_THIRD_PARTY
            adapter = name == "harness.adapters" or name.startswith("harness.adapters.")
            if forbidden_sdk or adapter:
                violations.append(name)
    return violations


def test_app_layer_imports_respect_layering() -> None:
    """分层防线：harness.app 加载期不得导入 harness.adapters、SQLAlchemy、FastAPI 与各家 SDK。"""
    files = _first_party_module_files()
    known = set(files)
    app_modules = sorted(m for m in files if m == "harness.app" or m.startswith("harness.app."))
    expected_app = {
        "harness.app.ports",
        "harness.app.tool_set",
        "harness.app.memory_port",
        "harness.app.compaction",
        "harness.app.subagent_catalog",
        "harness.app.loop",
        "harness.app.agent_service",
        "harness.app.uow_port",
    }
    assert expected_app <= set(app_modules), (
        f"模块枚举未覆盖 harness 应用层，仅发现: {app_modules}"
    )
    failures: list[str] = []
    for module in app_modules:
        path = files[module]
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        bad = _app_layer_violations(module, tree, path.name == "__init__.py", known)
        failures.extend(f"  - {module} 导入了 {name}" for name in bad)
    assert not failures, "应用层存在违反分层规则的加载期导入:\n" + "\n".join(failures)


@pytest.mark.parametrize(
    ("source", "expected"),
    [
        (
            "from harness.adapters.models.factory import create_model_client",
            ["harness.adapters.models.factory"],
        ),
        ("from harness import adapters", ["harness.adapters"]),
        ("from ..adapters import models", ["harness.adapters.models"]),
        ("from sqlalchemy.ext.asyncio import AsyncSession", ["sqlalchemy.ext.asyncio"]),
        ("import fastapi", ["fastapi"]),
        ("import anthropic", ["anthropic"]),
        ("from openai.types.chat import ChatCompletionMessageParam", ["openai.types.chat"]),
        ("from harness.domain.messages import ToolCall", []),
        ("from core.config import settings", []),
        ("from session.service import SessionService", []),
        ("from typing import TYPE_CHECKING\nif TYPE_CHECKING:\n    import sqlalchemy", []),
        ("def f():\n    import anthropic", []),
    ],
)
def test_app_layer_checker_reports_violations(source: str, expected: list[str]) -> None:
    """检查器自测：合成模块的违规导入必须被报出，允许项不得误报。"""
    known = set(_first_party_module_files())
    tree = ast.parse(source)

    assert _app_layer_violations("harness.app.sample", tree, False, known) == expected


# 模型 SDK 顶层包名，以及唯一允许导入它们的生产代码包。
_MODEL_SDK_PACKAGES = frozenset({"anthropic", "openai"})
_MODEL_SDK_OWNER = "harness.adapters.models"


def _model_sdk_imports(tree: ast.Module) -> list[str]:
    """返回模块中任何位置导入 anthropic / openai SDK 的模块名。

    比分层检查更严：函数体与 ``if TYPE_CHECKING:`` 块内的导入同样计入，
    SDK 类型出现在适配层以外，意味着 provider wire 形状已越过中立协议。
    相对导入只能指向项目内模块，不计入。
    """
    found: list[str] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            names = [alias.name for alias in node.names]
        elif isinstance(node, ast.ImportFrom) and node.level == 0 and node.module:
            names = [node.module]
        else:
            continue
        found.extend(name for name in names if name.split(".")[0] in _MODEL_SDK_PACKAGES)
    return sorted(found)


def test_model_sdk_imported_only_by_model_adapters() -> None:
    """分层防线：除 harness.adapters.models 外，生产代码任何位置都不得导入 anthropic、openai。"""
    files = _first_party_module_files()
    owners = {m for m in files if m == _MODEL_SDK_OWNER or m.startswith(f"{_MODEL_SDK_OWNER}.")}
    assert "harness.adapters.models.anthropic_client" in owners, (
        f"模块枚举未覆盖模型适配器，仅发现: {sorted(owners)}"
    )
    failures: list[str] = []
    for module, path in sorted(files.items()):
        if module in owners:
            continue
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        failures.extend(f"  - {module} 导入了 {name}" for name in _model_sdk_imports(tree))
    assert not failures, "模型适配器以外的生产代码导入了模型 SDK:\n" + "\n".join(failures)


@pytest.mark.parametrize(
    ("source", "expected"),
    [
        ("import anthropic", ["anthropic"]),
        ("from openai import AsyncOpenAI", ["openai"]),
        ("from anthropic.types import MessageParam", ["anthropic.types"]),
        ("import json, openai.types", ["openai.types"]),
        ("def f():\n    import openai", ["openai"]),
        (
            "from typing import TYPE_CHECKING\nif TYPE_CHECKING:\n    from anthropic import X",
            ["anthropic"],
        ),
        ("from harness.adapters.models import anthropic_client", []),
        ("from .openai_client import OpenAIClient", []),
        ("import anthropic_compat", []),
    ],
)
def test_model_sdk_checker_reports_imports(source: str, expected: list[str]) -> None:
    """检查器自测：任何位置的 SDK 导入都必须被报出，项目内同名模块与相似包名不得误报。"""
    assert _model_sdk_imports(ast.parse(source)) == expected


# runtime 只经记忆端口使用记忆，memory 域的 Service、Repository 与 ORM 一律不直接导入。
_MEMORY_PACKAGE = "memory"
_RUNTIME_PACKAGE = "runtime"


def _memory_package_imports(tree: ast.Module, source_package: str, known: set[str]) -> list[str]:
    """返回模块中任何位置（含函数体与 ``if TYPE_CHECKING:`` 块）导入 memory 包的模块名。

    相对导入按所在包展开后再判断，避免以 ``from ..memory import x`` 的写法绕过检查。
    """
    found: list[str] = []
    for node in ast.walk(tree):
        if not isinstance(node, (ast.Import, ast.ImportFrom)):
            continue
        for name in sorted(_imported_names(node, source_package, known)):
            if name == _MEMORY_PACKAGE or name.startswith(f"{_MEMORY_PACKAGE}."):
                found.append(name)
    return found


def test_runtime_does_not_import_memory_package() -> None:
    """分层防线：runtime 包任何位置都不得导入 memory 包，记忆只经 MemoryProvider 端口接入。"""
    files = _first_party_module_files()
    known = set(files)
    runtime_modules = sorted(
        m for m in files if m == _RUNTIME_PACKAGE or m.startswith(f"{_RUNTIME_PACKAGE}.")
    )
    assert {"runtime.agent", "runtime.subagent"} <= set(runtime_modules), (
        f"模块枚举未覆盖 runtime 包，仅发现: {runtime_modules}"
    )
    failures: list[str] = []
    for module in runtime_modules:
        path = files[module]
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        source_package = module if path.name == "__init__.py" else module.rpartition(".")[0]
        failures.extend(
            f"  - {module} 导入了 {name}"
            for name in _memory_package_imports(tree, source_package, known)
        )
    assert not failures, "runtime 包直接导入了 memory 包:\n" + "\n".join(failures)


@pytest.mark.parametrize(
    ("source", "expected"),
    [
        ("from memory.recall.repository import X", ["memory.recall.repository"]),
        ("import memory.jobs.service", ["memory.jobs.service"]),
        ("from memory import models", ["memory.models"]),
        ("import memory", ["memory"]),
        ("def f():\n    from memory.jobs.service import MemoryJobRunner", ["memory.jobs.service"]),
        (
            "from typing import TYPE_CHECKING\nif TYPE_CHECKING:\n    from memory.models import X",
            ["memory.models"],
        ),
        ("from ..memory import service", ["memory.service"]),
        ("from harness.adapters.memory.builtin_provider import BuiltinMemoryProvider", []),
        ("from harness.domain.memory import TurnRef", []),
        ("import memory_profiler", []),
    ],
)
def test_memory_package_checker_reports_imports(source: str, expected: list[str]) -> None:
    """检查器自测：任何位置导入 memory 包都必须报出，harness 内同名子包与相似包名不得误报。"""
    known = set(_first_party_module_files())

    assert _memory_package_imports(ast.parse(source), "runtime", known) == expected


# runtime 与应用层只经各域 Service 读写别域数据，任何 Repository 模块都不得直接导入。
_REPOSITORY_GUARDED_PACKAGES = ("runtime", "harness.app")


def _is_repository_module(name: str) -> bool:
    """模块名最后一段是 repository，或以 _repository 结尾（如 team.subagent_run_repository）。"""
    last = name.rsplit(".", 1)[-1]
    return last == "repository" or last.endswith("_repository")


def _repository_imports(tree: ast.Module, source_package: str, known: set[str]) -> list[str]:
    """返回模块中任何位置（含函数体与 ``if TYPE_CHECKING:`` 块）导入的 Repository 模块名。

    相对导入按所在包展开；``from session import repository`` 这种按包导入子模块的写法同样报出。
    """
    found: list[str] = []
    for node in ast.walk(tree):
        if not isinstance(node, (ast.Import, ast.ImportFrom)):
            continue
        for name in sorted(_imported_names(node, source_package, known)):
            if _is_repository_module(name):
                found.append(name)
    return found


def test_runtime_and_app_do_not_import_repositories() -> None:
    """分层防线：runtime 与 harness.app 任何位置都不得导入 *.repository 模块，别域数据经 Service 访问。"""
    files = _first_party_module_files()
    known = set(files)
    guarded = sorted(
        module
        for module in files
        if any(
            module == package or module.startswith(f"{package}.")
            for package in _REPOSITORY_GUARDED_PACKAGES
        )
    )
    assert {"runtime.agent", "runtime.subagent", "harness.app.loop"} <= set(guarded), (
        f"模块枚举未覆盖 runtime 与应用层，仅发现: {guarded}"
    )
    failures: list[str] = []
    for module in guarded:
        path = files[module]
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        source_package = module if path.name == "__init__.py" else module.rpartition(".")[0]
        failures.extend(
            f"  - {module} 导入了 {name}"
            for name in _repository_imports(tree, source_package, known)
        )
    assert not failures, "runtime 或应用层直接导入了 Repository 模块:\n" + "\n".join(failures)


_TYPE_CHECKING_REPOSITORY_IMPORT = (
    "from typing import TYPE_CHECKING\nif TYPE_CHECKING:\n    from team.repository import X"
)


@pytest.mark.parametrize(
    ("source", "expected"),
    [
        ("from session.repository import SessionRepository", ["session.repository"]),
        (
            "from team.subagent_run_repository import SubAgentRunRepository",
            ["team.subagent_run_repository"],
        ),
        ("import tools.repository", ["tools.repository"]),
        ("from session import repository", ["session.repository"]),
        ("def f():\n    from memory.recall.repository import X", ["memory.recall.repository"]),
        (_TYPE_CHECKING_REPOSITORY_IMPORT, ["team.repository"]),
        ("from ..session import repository", ["session.repository"]),
        ("from session.service import SessionService", []),
        ("from tools.models import ToolCallRecord", []),
        ("import repository_utils", []),
    ],
)
def test_repository_checker_reports_imports(source: str, expected: list[str]) -> None:
    """检查器自测：各种写法导入 Repository 模块都必须报出，Service、ORM 与相似名不得误报。"""
    known = set(_first_party_module_files())

    assert _repository_imports(ast.parse(source), "runtime", known) == expected


# harness.app.loop 是三种循环共用的骨架，只认领域层与模型端口，不得触达 feature 包。
_LOOP_MODULE = "harness.app.loop"


def test_loop_module_does_not_import_feature_packages() -> None:
    """分层防线：循环骨架任何位置都不得导入 feature 包、adapters、SQLAlchemy、FastAPI 与 SDK。"""
    files = _first_party_module_files()
    known = set(files)
    path = files[_LOOP_MODULE]
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    allowed_tops = {"harness", "core"}
    first_party_tops = {name.split(".")[0] for name in known}
    failures: list[str] = []
    for node in ast.walk(tree):
        if not isinstance(node, (ast.Import, ast.ImportFrom)):
            continue
        for name in sorted(_imported_names(node, "harness.app", known)):
            top = name.split(".")[0]
            forbidden_sdk = top in _APP_FORBIDDEN_THIRD_PARTY
            adapter = name == "harness.adapters" or name.startswith("harness.adapters.")
            feature = top in first_party_tops and top not in allowed_tops
            if forbidden_sdk or adapter or feature:
                failures.append(name)
    assert not failures, f"{_LOOP_MODULE} 导入了不该依赖的模块: {failures}"


# 领域层不得读取进程状态：工作目录、当前时间与日期、临时目录、环境变量、随机数与 UUID。
# 这些值由应用层或运行时读取后作为参数传入，角色因此是纯函数，同样的输入总得到同样的 Context。
_PROCESS_STATE_CALLS = frozenset(
    {
        "pathlib.Path.cwd",
        "pathlib.Path.home",
        "os.getcwd",
        "os.getenv",
        "os.environ.get",
        "datetime.date.today",
        "datetime.datetime.now",
        "datetime.datetime.today",
        "datetime.datetime.utcnow",
        "time.time",
        "time.time_ns",
        "time.monotonic",
        "time.perf_counter",
        "tempfile.gettempdir",
        "uuid.uuid1",
        "uuid.uuid4",
        "random.random",
        "random.randint",
        "random.choice",
    }
)


def _import_aliases(tree: ast.Module) -> dict[str, str]:
    """本模块任何位置的 import 别名 → 完整名，如 ``Path`` → ``pathlib.Path``。"""
    aliases: dict[str, str] = {}
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                aliases[alias.asname or alias.name.split(".")[0]] = (
                    alias.name if alias.asname else alias.name.split(".")[0]
                )
        elif isinstance(node, ast.ImportFrom) and node.level == 0 and node.module:
            for alias in node.names:
                aliases[alias.asname or alias.name] = f"{node.module}.{alias.name}"
    return aliases


def _dotted_name(node: ast.expr) -> str | None:
    """把 ``a.b.c`` 形式的表达式还原为点分名，其余形式返回 None。"""
    parts: list[str] = []
    while isinstance(node, ast.Attribute):
        parts.append(node.attr)
        node = node.value
    if not isinstance(node, ast.Name):
        return None
    parts.append(node.id)
    return ".".join(reversed(parts))


def _process_state_calls(tree: ast.Module) -> list[str]:
    """返回模块中任何位置（含函数体）调用的进程状态读取函数，按 import 别名展开成完整名。"""
    aliases = _import_aliases(tree)
    found: list[str] = []
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call):
            continue
        name = _dotted_name(node.func)
        if name is None:
            continue
        head, _, rest = name.partition(".")
        resolved = aliases.get(head, head)
        full = f"{resolved}.{rest}" if rest else resolved
        if full in _PROCESS_STATE_CALLS:
            found.append(full)
    return sorted(found)


def test_domain_layer_does_not_read_process_state() -> None:
    """纯度防线：harness.domain 不得调用 Path.cwd()、date.today()、datetime.now() 等进程状态读取。"""
    files = _first_party_module_files()
    domain_modules = sorted(
        m for m in files if m == "harness.domain" or m.startswith("harness.domain.")
    )
    assert "harness.domain.roles.assistant" in domain_modules, (
        f"模块枚举未覆盖角色模块，仅发现: {domain_modules}"
    )
    failures: list[str] = []
    for module in domain_modules:
        path = files[module]
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        failures.extend(f"  - {module} 调用了 {name}()" for name in _process_state_calls(tree))
    assert not failures, "领域层读取了进程状态:\n" + "\n".join(failures)


@pytest.mark.parametrize(
    ("source", "expected"),
    [
        ("from pathlib import Path\nPath.cwd()", ["pathlib.Path.cwd"]),
        ("import pathlib\npathlib.Path.cwd()", ["pathlib.Path.cwd"]),
        ("from datetime import date\ndef f():\n    return date.today()", ["datetime.date.today"]),
        ("from datetime import datetime as dt\ndt.now()", ["datetime.datetime.now"]),
        ("import datetime\ndatetime.datetime.now()", ["datetime.datetime.now"]),
        ("import os\nos.getcwd()", ["os.getcwd"]),
        ("import os\nos.environ.get('X')", ["os.environ.get"]),
        ("import tempfile\ntempfile.gettempdir()", ["tempfile.gettempdir"]),
        ("from uuid import uuid4\nuuid4()", ["uuid.uuid4"]),
        ("import time\ntime.perf_counter()", ["time.perf_counter"]),
        ("from datetime import date\ndate(2026, 1, 1).isoformat()", []),
        ("from pathlib import Path\nPath('/tmp') / 'x'", []),
        ("def today():\n    return 1\ntoday()", []),
    ],
)
def test_process_state_checker_reports_calls(source: str, expected: list[str]) -> None:
    """检查器自测：直接调用与别名调用都必须报出，构造值和同名本地函数不得误报。"""
    assert _process_state_calls(ast.parse(source)) == expected


# 应用层入口 AgentService 只认端口：运行时、适配层、数据库、Web 框架、SDK 与 feature 包一律不碰，
# 具体运行时由装配方以工厂注入。项目内只允许 harness.app、harness.domain 与 core。
_AGENT_SERVICE_MODULE = "harness.app.agent_service"
_AGENT_SERVICE_FORBIDDEN_THIRD_PARTY = frozenset({"sqlalchemy", "fastapi", "anthropic", "openai"})


def _agent_service_violations(tree: ast.Module, known: set[str]) -> list[str]:
    """返回 AgentService 模块任何位置（含函数体与 ``if TYPE_CHECKING:`` 块）的违规导入。"""
    first_party_tops = {name.split(".")[0] for name in known}
    failures: list[str] = []
    for node in ast.walk(tree):
        if not isinstance(node, (ast.Import, ast.ImportFrom)):
            continue
        for name in sorted(_imported_names(node, "harness.app", known)):
            top = name.split(".")[0]
            forbidden_sdk = top in _AGENT_SERVICE_FORBIDDEN_THIRD_PARTY
            allowed = top == "core" or name.startswith(("harness.app", "harness.domain"))
            other_first_party = top in first_party_tops and not allowed
            if forbidden_sdk or other_first_party:
                failures.append(name)
    return failures


def test_agent_service_imports_only_ports() -> None:
    """分层防线：AgentService 不得导入 runtime、adapters、SQLAlchemy、FastAPI、SDK 与 feature 包。"""
    files = _first_party_module_files()
    known = set(files)
    path = files[_AGENT_SERVICE_MODULE]
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))

    failures = _agent_service_violations(tree, known)

    assert not failures, f"{_AGENT_SERVICE_MODULE} 导入了不该依赖的模块: {failures}"


@pytest.mark.parametrize(
    ("source", "expected"),
    [
        ("from runtime.agent import AgentRuntime", ["runtime.agent"]),
        ("def f():\n    from runtime.workflow import WorkflowRuntime", ["runtime.workflow"]),
        ("from harness.adapters.models.factory import x", ["harness.adapters.models.factory"]),
        ("from sqlalchemy.ext.asyncio import AsyncSession", ["sqlalchemy.ext.asyncio"]),
        ("import fastapi", ["fastapi"]),
        ("from session.service import SessionService", ["session.service"]),
        ("from harness import adapters", ["harness.adapters"]),
        (
            "from typing import TYPE_CHECKING\nif TYPE_CHECKING:\n    from runtime.execution import X",
            ["runtime.execution"],
        ),
        ("from harness.app.ports import ModelClient", []),
        ("from harness.domain.messages import ToolCall", []),
        ("from core.errors import AgentException", []),
        ("from typing import Protocol\nfrom uuid import UUID", []),
    ],
)
def test_agent_service_checker_reports_imports(source: str, expected: list[str]) -> None:
    """检查器自测：任何位置导入运行时、适配层、框架与 feature 包都必须报出，端口与领域层不得误报。"""
    known = set(_first_party_module_files())

    assert _agent_service_violations(ast.parse(source), known) == expected


# HTTP 路由经 AgentService 调用运行时，不再自己构造运行时或编排器。
_RUNTIME_ENTRY_MODULES = frozenset({"runtime.agent", "runtime.workflow", "runtime.orchestrator"})
_ROUTE_MODULES_WITHOUT_RUNTIME = ("session.api", "interaction.api")


def _runtime_entry_imports(tree: ast.Module, source_package: str, known: set[str]) -> list[str]:
    """返回模块中任何位置（含函数体与 ``if TYPE_CHECKING:`` 块）导入的运行时入口模块名。

    ``from runtime import agent`` 这种按包导入子模块的写法同样报出。
    """
    found: list[str] = []
    for node in ast.walk(tree):
        if not isinstance(node, (ast.Import, ast.ImportFrom)):
            continue
        for name in sorted(_imported_names(node, source_package, known)):
            if any(name == entry or name.startswith(f"{entry}.") for entry in _RUNTIME_ENTRY_MODULES):
                found.append(name)
    return found


def test_routes_do_not_import_runtime_entries() -> None:
    """分层防线：会话与交互路由不得导入 runtime.agent、runtime.workflow、runtime.orchestrator。"""
    files = _first_party_module_files()
    known = set(files)
    failures: list[str] = []
    for module in _ROUTE_MODULES_WITHOUT_RUNTIME:
        path = files[module]
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        source_package = module.rpartition(".")[0]
        failures.extend(
            f"  - {module} 导入了 {name}"
            for name in _runtime_entry_imports(tree, source_package, known)
        )
    assert not failures, "路由直接导入了运行时入口:\n" + "\n".join(failures)


@pytest.mark.parametrize(
    ("source", "expected"),
    [
        ("from runtime.agent import AgentRuntime", ["runtime.agent"]),
        ("from runtime import workflow", ["runtime.workflow"]),
        ("import runtime.orchestrator", ["runtime.orchestrator"]),
        ("def f():\n    from runtime.agent import AgentRuntime", ["runtime.agent"]),
        (
            "from typing import TYPE_CHECKING\nif TYPE_CHECKING:\n    from runtime.workflow import X",
            ["runtime.workflow"],
        ),
        ("from runtime.turn_follow import follow_execution", []),
        ("from runtime.execution import cancel_turn", []),
        ("from harness.app.agent_service import AgentService", []),
    ],
)
def test_runtime_entry_checker_reports_imports(source: str, expected: list[str]) -> None:
    """检查器自测：各种写法导入运行时入口都必须报出，SSE 跟随与应用层入口不得误报。"""
    known = set(_first_party_module_files())

    assert _runtime_entry_imports(ast.parse(source), "session", known) == expected


# 运行时的动作层不持有数据库会话（docs/short-transaction-design.md §16.1）：读写只经工作单元网关执行
# runtime.scripts 的事务脚本，任何位置都不构造 SessionService。runtime.scripts 是数据层（事务脚本，§3.1、§16.2），
# 按「Service 调 Service」直接组合各域 Service，不受此限。会话存储端口（SessionStore）与它的转发器已退役，
# 它们的名字也计入，防止以别的形状复活。
_SESSION_STORE_IMPLEMENTATIONS = frozenset({"SessionService", "DatabaseSessionStore"})


def _session_service_constructions(tree: ast.Module) -> int:
    """统计模块中任何位置（含函数体）以 ``X(...)`` 或 ``m.X(...)`` 构造会话存储数据库实现的次数。"""
    count = 0
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call):
            continue
        func = node.func
        direct = isinstance(func, ast.Name) and func.id in _SESSION_STORE_IMPLEMENTATIONS
        qualified = (
            isinstance(func, ast.Attribute) and func.attr in _SESSION_STORE_IMPLEMENTATIONS
        )
        if direct or qualified:
            count += 1
    return count


def test_runtime_never_constructs_session_service() -> None:
    """分层防线：runtime 的动作层任何位置都不构造 SessionService，读写只经工作单元网关执行事务脚本。"""
    files = _first_party_module_files()
    runtime_modules = sorted(
        m
        for m in files
        if (m == _RUNTIME_PACKAGE or m.startswith(f"{_RUNTIME_PACKAGE}."))
        and not (m == _SCRIPT_PACKAGE or m.startswith(f"{_SCRIPT_PACKAGE}."))
    )
    assert "runtime.agent" in runtime_modules, f"模块枚举未覆盖 runtime，仅发现: {runtime_modules}"
    failures: list[str] = []
    for module in runtime_modules:
        path = files[module]
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        if found := _session_service_constructions(tree):
            failures.append(f"  - {module} 构造会话服务 {found} 次")
    assert not failures, "runtime 的动作层构造了会话服务:\n" + "\n".join(failures)


@pytest.mark.parametrize(
    ("source", "expected"),
    [
        ("SessionService(db)", 1),
        ("def f(db):\n    return SessionService(db).get(1)", 1),
        ("import session.service as s\ns.SessionService(db)", 1),
        ("x = lambda db: SessionService(db)\ny = SessionService(db)", 2),
        ("from session.service import SessionService\nSessionService.get_required", 0),
        ("SessionServiceFactory(db)", 0),
        ("isinstance(x, SessionService)", 0),
        ("DatabaseSessionStore(db)", 1),
        ("import session.actions as a\na.DatabaseSessionStore(db)", 1),
        ("DatabaseSessionStore(db)\nSessionService(sync_db)", 2),
        ("isinstance(x, DatabaseSessionStore)", 0),
    ],
)
def test_session_service_construction_counter(source: str, expected: int) -> None:
    """检查器自测：直接构造、函数体与按模块属性构造都要计数，引用类本身与相似名不得误报。"""
    assert _session_service_constructions(ast.parse(source)) == expected


# 业务异常被领域层、应用层广泛导入，加载期不得依赖 Web 框架；HTTP 异常处理器在 core.error_handlers。
_ERRORS_MODULE = "core.errors"
_WEB_FRAMEWORK_PACKAGES = frozenset({"fastapi", "starlette"})


def _web_framework_load_time_imports(tree: ast.Module) -> list[str]:
    """返回模块加载期（不含函数体与 ``if TYPE_CHECKING:`` 块）导入的 FastAPI / Starlette 模块名。"""
    found: list[str] = []
    for node in _iter_load_time_imports(tree):
        if isinstance(node, ast.Import):
            names = [alias.name for alias in node.names]
        elif node.level == 0 and node.module:
            names = [node.module]
        else:
            continue
        found.extend(name for name in names if name.split(".")[0] in _WEB_FRAMEWORK_PACKAGES)
    return sorted(found)


def test_errors_module_does_not_load_web_framework() -> None:
    """分层防线：core.errors 加载期不得导入 FastAPI / Starlette，领域层经它不再间接加载 Web 框架。"""
    files = _first_party_module_files()
    path = files[_ERRORS_MODULE]
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))

    failures = _web_framework_load_time_imports(tree)

    assert not failures, f"{_ERRORS_MODULE} 加载期导入了 Web 框架: {failures}"


def test_domain_layer_does_not_load_web_framework_at_runtime() -> None:
    """运行期复核：子进程只导入领域层全部模块后，sys.modules 里不得出现 fastapi、starlette。"""
    files = _first_party_module_files()
    domain_modules = sorted(
        m for m in files if m == "harness.domain" or m.startswith("harness.domain.")
    )
    script = (
        "import importlib, sys\n"
        f"for name in {domain_modules!r}:\n"
        "    importlib.import_module(name)\n"
        "loaded = sorted(m for m in sys.modules if m.split('.')[0] in ('fastapi', 'starlette'))\n"
        "print(','.join(loaded))\n"
    )
    result = subprocess.run(
        [sys.executable, "-c", script],
        cwd=PROJECT_ROOT,
        capture_output=True,
        text=True,
        timeout=_SUBPROCESS_TIMEOUT_SECONDS,
        check=False,
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == "", f"导入领域层后加载了 Web 框架: {result.stdout.strip()}"


@pytest.mark.parametrize(
    ("source", "expected"),
    [
        ("from fastapi import Request", ["fastapi"]),
        ("import fastapi.responses", ["fastapi.responses"]),
        ("from starlette.requests import Request", ["starlette.requests"]),
        ("try:\n    from fastapi import Request\nexcept ImportError:\n    pass", ["fastapi"]),
        ("from typing import TYPE_CHECKING\nif TYPE_CHECKING:\n    from fastapi import Request", []),
        ("def f():\n    from fastapi import Request", []),
        ("import fastapi_utils", []),
        ("from core.events import RunEvent", []),
    ],
)
def test_web_framework_checker_reports_imports(source: str, expected: list[str]) -> None:
    """检查器自测：加载期导入 FastAPI / Starlette 必须报出，类型标注、函数体与相似包名不得误报。"""
    assert _web_framework_load_time_imports(ast.parse(source)) == expected


# 只有组装根（harness.bootstrap）实例化适配器：运行时、应用层、领域层任何位置都不得导入 harness.adapters。
_ADAPTER_FREE_PACKAGES = ("runtime", "harness.app", "harness.domain")


def _adapter_imports(tree: ast.Module, source_package: str, known: set[str]) -> list[str]:
    """返回模块中任何位置（含函数体与 ``if TYPE_CHECKING:`` 块）导入的 harness.adapters 模块名。

    相对导入按所在包展开，``from harness import adapters`` 这种按包导入子包的写法同样报出。
    """
    found: list[str] = []
    for node in ast.walk(tree):
        if not isinstance(node, (ast.Import, ast.ImportFrom)):
            continue
        for name in sorted(_imported_names(node, source_package, known)):
            if name == "harness.adapters" or name.startswith("harness.adapters."):
                found.append(name)
    return found


def test_runtime_app_and_domain_do_not_import_adapters() -> None:
    """分层防线：runtime、harness.app、harness.domain 任何位置都不得导入 harness.adapters，具体实现由组装根注入。"""
    files = _first_party_module_files()
    known = set(files)
    guarded = sorted(
        module
        for module in files
        if any(
            module == package or module.startswith(f"{package}.")
            for package in _ADAPTER_FREE_PACKAGES
        )
    )
    expected = {
        "runtime.agent",
        "runtime.subagent",
        "runtime.workflow",
        "runtime.turn_config",
        "runtime.lead_loop",
        "runtime.tool_execution",
        "harness.app.tool_set",
        "harness.domain.tool",
    }
    assert expected <= set(guarded), f"模块枚举未覆盖 runtime、应用层与领域层，仅发现: {guarded}"
    failures: list[str] = []
    for module in guarded:
        path = files[module]
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        source_package = module if path.name == "__init__.py" else module.rpartition(".")[0]
        failures.extend(
            f"  - {module} 导入了 {name}"
            for name in _adapter_imports(tree, source_package, known)
        )
    assert not failures, "runtime、应用层或领域层导入了适配层:\n" + "\n".join(failures)


_TYPE_CHECKING_ADAPTER_IMPORT = (
    "from typing import TYPE_CHECKING\n"
    "if TYPE_CHECKING:\n"
    "    from harness.adapters.models.resolver import DatabaseModelResolver"
)


@pytest.mark.parametrize(
    ("source", "expected"),
    [
        (
            "from harness.adapters.memory.builtin_provider import BuiltinMemoryProvider",
            ["harness.adapters.memory.builtin_provider"],
        ),
        ("import harness.adapters.tools.builtin_provider", ["harness.adapters.tools.builtin_provider"]),
        ("from harness import adapters", ["harness.adapters"]),
        ("from harness.adapters import models", ["harness.adapters.models"]),
        (
            "def f():\n    from harness.adapters.models.resolver import DatabaseModelResolver",
            ["harness.adapters.models.resolver"],
        ),
        (_TYPE_CHECKING_ADAPTER_IMPORT, ["harness.adapters.models.resolver"]),
        ("from ..adapters.reviewers import policy_reviewer", ["harness.adapters.reviewers.policy_reviewer"]),
        ("from harness.app.ports import ModelResolver", []),
        ("from harness.bootstrap import default_harness", []),
        ("import harness_adapters", []),
    ],
)
def test_adapter_import_checker_reports_imports(source: str, expected: list[str]) -> None:
    """检查器自测：任何位置、任何写法导入 harness.adapters 都必须报出，端口、组装根与相似名不得误报。"""
    known = set(_first_party_module_files())

    assert _adapter_imports(ast.parse(source), "harness.app", known) == expected


# Agent 工具经 ToolContext 注入的子代理启动器运行子代理，不得反向依赖运行时或自行打开数据库会话。
_AGENT_TOOL_MODULE = "harness.adapters.tools.builtin.agent"
_AGENT_TOOL_FORBIDDEN = ("runtime", "database.engine")


def _agent_tool_violations(tree: ast.Module, known: set[str]) -> list[str]:
    """返回模块中任何位置导入 runtime 包或 database.engine 的模块名。"""
    found: list[str] = []
    for node in ast.walk(tree):
        if not isinstance(node, (ast.Import, ast.ImportFrom)):
            continue
        for name in sorted(_imported_names(node, "harness.adapters.tools.builtin", known)):
            if any(name == item or name.startswith(f"{item}.") for item in _AGENT_TOOL_FORBIDDEN):
                found.append(name)
    return found


def test_agent_tool_does_not_import_runtime_or_engine() -> None:
    """依赖倒置防线：Agent 工具任何位置都不得导入 runtime 与 database.engine。"""
    files = _first_party_module_files()
    path = files[_AGENT_TOOL_MODULE]
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))

    failures = _agent_tool_violations(tree, set(files))

    assert not failures, f"{_AGENT_TOOL_MODULE} 导入了不该依赖的模块: {failures}"


@pytest.mark.parametrize(
    ("source", "expected"),
    [
        ("def f():\n    from runtime.subagent import SubAgentRunner", ["runtime.subagent"]),
        ("def f():\n    from database.engine import AsyncSessionLocal", ["database.engine"]),
        ("from runtime import subagent", ["runtime.subagent"]),
        ("import database.engine", ["database.engine"]),
        ("from harness.app.ports import SubAgentLauncher", []),
        ("from database.base import Base", []),
        ("import runtime_helpers", []),
    ],
)
def test_agent_tool_checker_reports_imports(source: str, expected: list[str]) -> None:
    """检查器自测：函数体与按包导入同样报出，端口、database 的其他模块与相似名不得误报。"""
    assert _agent_tool_violations(ast.parse(source), set(_first_party_module_files())) == expected


# 按名查策略只能查本回合的策略全集（TurnConfiguration.policies / 网关的 policies），不能再查进程级
# 工具集：MCP 这类按工作区解析的工具不在进程级工具集里，查它会被当成未知工具。platform_tools()
# 只留给只有工具名、没有回合的管理场景（工具目录同步、绑定校验、权限规则配置等）。
_PLATFORM_TOOLS_FREE_PACKAGES = ("runtime", "harness.adapters.reviewers")
_PLATFORM_TOOLS_FREE_MODULES = ("tools.actions",)
# 这些模块里只有指定的类受限：同模块的其他类（如 ToolCatalogService）属于管理场景。
_PLATFORM_TOOLS_FREE_CLASSES = {"tools.service": "ToolService"}


def _class_node(tree: ast.Module, name: str) -> ast.ClassDef | None:
    """取模块顶层的同名类定义，不存在时返回 None。"""
    for node in tree.body:
        if isinstance(node, ast.ClassDef) and node.name == name:
            return node
    return None


def _platform_tools_uses(tree: ast.Module, scope: ast.AST | None = None) -> list[int]:
    """返回 scope（缺省为整个模块）内引用 platform_tools 的行号，调用和取函数对象都算。

    按本模块的 import 别名展开后看最后一段，``tool_set.platform_tools``、``as`` 别名同样报出；
    import 语句本身不算，同模块的管理场景可以照常导入。
    """
    aliases = _import_aliases(tree)
    lines: list[int] = []
    for node in ast.walk(scope or tree):
        if isinstance(node, ast.Name) and not isinstance(node.ctx, ast.Load):
            continue
        if not isinstance(node, (ast.Name, ast.Attribute)):
            continue
        name = _dotted_name(node)
        if name is None:
            continue
        head, _, rest = name.partition(".")
        resolved = aliases.get(head, head)
        full = f"{resolved}.{rest}" if rest else resolved
        if full.rpartition(".")[2] == "platform_tools":
            lines.append(node.lineno)
    return sorted(lines)


def test_platform_tools_only_used_outside_turn_paths() -> None:
    """策略来源防线：runtime、工具执行与网关、ToolService 与审核员任何位置都不得引用 platform_tools()。"""
    files = _first_party_module_files()
    guarded = sorted(
        module
        for module in files
        if module in _PLATFORM_TOOLS_FREE_MODULES
        or any(
            module == package or module.startswith(f"{package}.")
            for package in _PLATFORM_TOOLS_FREE_PACKAGES
        )
    )
    expected = {
        "runtime.agent",
        "runtime.subagent",
        "runtime.turn_config",
        "runtime.tool_execution",
        "harness.adapters.reviewers.policy_reviewer",
        "tools.actions",
    }
    assert expected <= set(guarded), f"模块枚举未覆盖受限模块，仅发现: {guarded}"
    failures: list[str] = []
    for module in guarded:
        path = files[module]
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        failures.extend(
            f"  - {module}:{line} 引用了 platform_tools" for line in _platform_tools_uses(tree)
        )
    for module, class_name in _PLATFORM_TOOLS_FREE_CLASSES.items():
        path = files[module]
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        scope = _class_node(tree, class_name)
        assert scope is not None, f"{module} 里找不到受限的类 {class_name}"
        failures.extend(
            f"  - {module}.{class_name}:{line} 引用了 platform_tools"
            for line in _platform_tools_uses(tree, scope)
        )
    assert not failures, "回合路径按进程级工具集查了策略:\n" + "\n".join(failures)


_TOOL_SERVICE_SOURCE = (
    "from harness.app.tool_set import platform_tools\n"
    "class ToolCatalogService:\n"
    "    def sync(self):\n"
    "        return platform_tools().tools\n"
    "class ToolService:\n"
    "    def __init__(self):\n"
    "        self.policy_source = platform_tools()\n"
)


@pytest.mark.parametrize(
    ("source", "expected"),
    [
        ("from harness.app.tool_set import platform_tools\nplatform_tools()", [2]),
        (
            "from harness.app.tool_set import platform_tools\n"
            "def f():\n    return platform_tools().names",
            [3],
        ),
        ("from harness.app import tool_set\ntool_set.platform_tools()", [2]),
        ("import harness.app.tool_set\nharness.app.tool_set.platform_tools()", [2]),
        ("from harness.app.tool_set import platform_tools as pt\npt()", [2]),
        ("from harness.app.tool_set import platform_tools\nsource = platform_tools", [2]),
        ("from harness.app.tool_set import platform_tools", []),
        ("from harness.app.tool_set import ToolSet\nToolSet().policy_for('Read')", []),
        ("def platform_tools_count():\n    return 1\nplatform_tools_count()", []),
    ],
)
def test_platform_tools_checker_reports_uses(source: str, expected: list[int]) -> None:
    """检查器自测：直接调用、函数体、按模块属性与别名引用都必须报出，单纯导入与相似名不得误报。"""
    assert _platform_tools_uses(ast.parse(source)) == expected


def test_platform_tools_checker_limits_class_scope() -> None:
    """检查器自测：限定类时只报该类里的引用（含 __init__），同模块其他类的管理场景不报。"""
    tree = ast.parse(_TOOL_SERVICE_SOURCE)
    scope = _class_node(tree, "ToolService")

    assert scope is not None
    assert _platform_tools_uses(tree, scope) == [7]
    assert _class_node(tree, "Missing") is None


# M0 删掉了 permission.service 里按进程级工具集现算危险工具名单的函数，审批原因改按本回合的策略全集判断；
# 全仓（含测试与迁移脚本）不得再以标识符形式出现它，防止有人加回来。本文件是检查器自身，不在扫描范围内。
_REMOVED_IDENTIFIER = "dangerous" + "_tools"


def _removed_identifier_uses(tree: ast.Module, identifier: str) -> list[int]:
    """返回以标识符形式出现 identifier 的行号：名称、属性、导入名与别名、函数与类定义都算。

    只看语法树，注释、文档字符串与普通字符串不算。
    """
    lines: list[int] = []
    for node in ast.walk(tree):
        hit = False
        if isinstance(node, ast.Name):
            hit = node.id == identifier
        elif isinstance(node, ast.Attribute):
            hit = node.attr == identifier
        elif isinstance(node, ast.alias):
            hit = identifier in (node.name.rpartition(".")[2], node.asname)
        elif isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            hit = node.name == identifier
        if hit:
            lines.append(node.lineno)
    return sorted(lines)


def test_removed_approval_list_function_stays_removed() -> None:
    """删除防线：一方模块、迁移脚本与测试里都不得再出现已删除的危险工具名单函数。"""
    this_file = Path(__file__).resolve()
    paths = list(_first_party_module_files().values())
    for extra_dir in ("tests", "alembic"):
        paths.extend(
            path
            for path in sorted((PROJECT_ROOT / extra_dir).rglob("*.py"))
            if not _SKIP_PATH_PARTS & set(path.relative_to(PROJECT_ROOT).parts)
        )
    failures: list[str] = []
    for path in paths:
        if path.resolve() == this_file:
            continue
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        failures.extend(
            f"  - {path.relative_to(PROJECT_ROOT)}:{line}"
            for line in _removed_identifier_uses(tree, _REMOVED_IDENTIFIER)
        )
    assert not failures, f"已删除的 {_REMOVED_IDENTIFIER} 又出现了:\n" + "\n".join(failures)


@pytest.mark.parametrize(
    ("source", "expected"),
    [
        (f"def {_REMOVED_IDENTIFIER}():\n    return frozenset()", [1]),
        (f"from permission.service import {_REMOVED_IDENTIFIER}", [1]),
        (f"from permission.service import {_REMOVED_IDENTIFIER} as names", [1]),
        (f"import permission.service as s\ns.{_REMOVED_IDENTIFIER}()", [2]),
        (f"def f():\n    return name in {_REMOVED_IDENTIFIER}()", [2]),
        (f"{_REMOVED_IDENTIFIER} = frozenset()", [1]),
        (f"# {_REMOVED_IDENTIFIER} 已删除\nx = 1", []),
        (f"message = '{_REMOVED_IDENTIFIER}'", []),
        (f"def {_REMOVED_IDENTIFIER}_count():\n    return 0", []),
    ],
)
def test_removed_identifier_checker_reports_uses(source: str, expected: list[int]) -> None:
    """检查器自测：定义、导入、别名导入、属性调用与赋值都必须报出，注释、字符串与相似名不得误报。"""
    assert _removed_identifier_uses(ast.parse(source), _REMOVED_IDENTIFIER) == expected


# MCP SDK 顶层包名（mcp 与它的类型包 mcp_types），以及唯一允许导入它们的生产代码包。
# 实测 import mcp 会连带加载 starlette、uvicorn、httpx2，放进应用层或领域层会破坏分层。
_MCP_SDK_PACKAGES = frozenset({"mcp", "mcp_types"})
_MCP_SDK_OWNER = "harness.adapters.mcp"
# MCP 业务域包名；M1b 建包，包不存在时相关检查自然为空，建包后自动生效。
_MCP_SERVER_PACKAGE = "mcp_server"


def _mcp_sdk_imports(tree: ast.Module) -> list[str]:
    """返回模块中任何位置（含函数体与 ``if TYPE_CHECKING:`` 块）导入 mcp / mcp_types 的模块名。

    相对导入只能指向项目内模块（如 harness.domain.mcp），不计入；mcp_server 等相似包名不误报。
    """
    found: list[str] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            names = [alias.name for alias in node.names]
        elif isinstance(node, ast.ImportFrom) and node.level == 0 and node.module:
            names = [node.module]
        else:
            continue
        found.extend(name for name in names if name.split(".")[0] in _MCP_SDK_PACKAGES)
    return sorted(found)


def _package_imports(
    tree: ast.Module,
    source_package: str,
    known: set[str],
    package: str,
) -> list[str]:
    """返回模块中任何位置导入 package（含子模块）的模块名；相对导入按所在包展开后判断。"""
    found: list[str] = []
    for node in ast.walk(tree):
        if not isinstance(node, (ast.Import, ast.ImportFrom)):
            continue
        for name in sorted(_imported_names(node, source_package, known)):
            if name == package or name.startswith(f"{package}."):
                found.append(name)
    return found


def _modules_under(files: dict[str, Path], *packages: str) -> list[str]:
    return sorted(
        module
        for module in files
        if any(module == package or module.startswith(f"{package}.") for package in packages)
    )


def _scan(
    files: dict[str, Path],
    modules: list[str],
    check: Callable[[ast.Module, str], list[str]],
) -> list[str]:
    """对每个模块跑 check(语法树, 所在包)，返回「模块 导入了 名称」形式的违规清单。"""
    failures: list[str] = []
    for module in modules:
        path = files[module]
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        source_package = module if path.name == "__init__.py" else module.rpartition(".")[0]
        failures.extend(f"  - {module} 导入了 {name}" for name in check(tree, source_package))
    return failures


def _assert_mcp_server_enumerated(files: dict[str, Path]) -> list[str]:
    """mcp_server 包存在时必须被枚举到，防止检查因枚举遗漏而空转；不存在时返回空清单。"""
    modules = _modules_under(files, _MCP_SERVER_PACKAGE)
    if (PROJECT_ROOT / _MCP_SERVER_PACKAGE / "__init__.py").exists():
        assert _MCP_SERVER_PACKAGE in modules, f"模块枚举未覆盖 {_MCP_SERVER_PACKAGE} 包"
    return modules


def test_mcp_sdk_imported_only_by_mcp_adapters() -> None:
    """分层防线：除 harness.adapters.mcp 外，生产代码任何位置都不得导入 mcp、mcp_types。"""
    files = _first_party_module_files()
    owners = set(_modules_under(files, _MCP_SDK_OWNER))
    assert {"harness.adapters.mcp.provider", "harness.adapters.mcp.tool"} <= owners, (
        f"模块枚举未覆盖 MCP 适配器，仅发现: {sorted(owners)}"
    )
    others = sorted(module for module in files if module not in owners)
    failures = _scan(files, others, lambda tree, _package: _mcp_sdk_imports(tree))
    assert not failures, "MCP 适配器以外的生产代码导入了 MCP SDK:\n" + "\n".join(failures)


def test_sdk_owner_rules_do_not_overlap() -> None:
    """两条 SDK 规则互不冲突：MCP 适配器不导入模型 SDK，模型适配器不导入 MCP SDK。"""
    files = _first_party_module_files()
    mcp_owners = _modules_under(files, _MCP_SDK_OWNER)
    model_owners = _modules_under(files, _MODEL_SDK_OWNER)
    failures = _scan(files, mcp_owners, lambda tree, _package: _model_sdk_imports(tree))
    failures += _scan(files, model_owners, lambda tree, _package: _mcp_sdk_imports(tree))
    assert not failures, "SDK 适配器导入了另一类 SDK:\n" + "\n".join(failures)


@pytest.mark.parametrize(
    ("source", "expected"),
    [
        ("import mcp", ["mcp"]),
        ("from mcp import Client", ["mcp"]),
        ("from mcp.client.caching import CacheConfig", ["mcp.client.caching"]),
        ("import mcp_types as t", ["mcp_types"]),
        ("def f():\n    from mcp import Client", ["mcp"]),
        (
            "from typing import TYPE_CHECKING\nif TYPE_CHECKING:\n    from mcp_types import Tool",
            ["mcp_types"],
        ),
        ("from harness.domain.mcp import McpToolRef", []),
        ("from .mcp import provider", []),
        ("from mcp_server.service import McpServerService", []),
        ("import mcpx", []),
    ],
)
def test_mcp_sdk_checker_reports_imports(source: str, expected: list[str]) -> None:
    """检查器自测：任何位置导入 mcp / mcp_types 都必须报出，项目内同名模块与相似包名不得误报。"""
    assert _mcp_sdk_imports(ast.parse(source)) == expected


# ---- 会话沙箱（docs/sandbox-design.md 14.1 节） ----
# CubeSandbox SDK 只能在 cube 驱动里导入；工具模块不得在本机起进程（只有 host 驱动可以）。
_CUBE_SDK_PACKAGE = "cubesandbox"
_CUBE_SDK_OWNER = "harness.adapters.sandbox.cube"
_TOOL_PACKAGE = "harness.adapters.tools"
_PROCESS_MODULES = frozenset({"subprocess", "multiprocessing"})
_PROCESS_CALLS = frozenset({"create_subprocess_exec", "create_subprocess_shell"})


def _cube_sdk_imports(tree: ast.Module) -> list[str]:
    """任何位置（含函数体与 ``if TYPE_CHECKING:`` 块）导入 cubesandbox 的模块名；相对导入不计入。"""
    found: list[str] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            names = [alias.name for alias in node.names]
        elif isinstance(node, ast.ImportFrom) and node.level == 0 and node.module:
            names = [node.module]
        else:
            continue
        found.extend(name for name in names if name.split(".")[0] == _CUBE_SDK_PACKAGE)
    return sorted(found)


def _process_spawns(tree: ast.Module) -> list[str]:
    """导入进程模块、或调用 asyncio.create_subprocess_* 的地方；工具模块经 ctx.sandbox 执行命令。"""
    found: list[str] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            found.extend(
                alias.name for alias in node.names if alias.name.split(".")[0] in _PROCESS_MODULES
            )
        elif isinstance(node, ast.ImportFrom) and node.level == 0 and node.module:
            if node.module.split(".")[0] in _PROCESS_MODULES:
                found.append(node.module)
            elif node.module == "asyncio":
                found.extend(
                    f"asyncio.{alias.name}" for alias in node.names if alias.name in _PROCESS_CALLS
                )
        elif isinstance(node, ast.Attribute) and node.attr in _PROCESS_CALLS:
            found.append(node.attr)
    return sorted(found)


def test_cube_sdk_imported_only_by_cube_driver() -> None:
    """分层防线：除 harness.adapters.sandbox.cube 外，生产代码任何位置都不得导入 cubesandbox；cube 驱动确实导入了它。"""
    files = _first_party_module_files()
    owners = set(_modules_under(files, _CUBE_SDK_OWNER))
    assert "harness.adapters.sandbox.cube.driver" in owners, (
        f"模块枚举未覆盖 cube 驱动，仅发现: {sorted(owners)}"
    )
    driver = files["harness.adapters.sandbox.cube.driver"]
    assert _cube_sdk_imports(ast.parse(driver.read_text(encoding="utf-8"))), (
        "cube 驱动没有导入 cubesandbox，规则形同虚设"
    )
    others = sorted(module for module in files if module not in owners)
    failures = _scan(files, others, lambda tree, _package: _cube_sdk_imports(tree))
    assert not failures, "cube 驱动以外的生产代码导入了 CubeSandbox SDK:\n" + "\n".join(failures)


def test_tool_modules_do_not_spawn_processes() -> None:
    """工具模块不得在本机起进程：命令、文件与技能脚本一律经 ctx.sandbox 在会话沙箱里执行。"""
    files = _first_party_module_files()
    tools = _modules_under(files, _TOOL_PACKAGE)
    assert "harness.adapters.tools.builtin.bash" in tools, f"模块枚举未覆盖工具，仅发现: {tools}"
    failures = _scan(files, tools, lambda tree, _package: _process_spawns(tree))
    assert not failures, "工具模块在本机起进程:\n" + "\n".join(failures)


@pytest.mark.parametrize(
    ("source", "expected"),
    [
        ("import cubesandbox", ["cubesandbox"]),
        ("from cubesandbox import Sandbox", ["cubesandbox"]),
        ("def f():\n    from cubesandbox._exceptions import ApiError", ["cubesandbox._exceptions"]),
        ("from harness.adapters.sandbox.cube import driver", []),
        ("import cubesandbox_compat", []),
    ],
)
def test_cube_sdk_checker_reports_imports(source: str, expected: list[str]) -> None:
    assert _cube_sdk_imports(ast.parse(source)) == expected


@pytest.mark.parametrize(
    ("source", "expected"),
    [
        ("import subprocess", ["subprocess"]),
        ("from subprocess import run", ["subprocess"]),
        ("import asyncio\nasyncio.create_subprocess_exec('ls')", ["create_subprocess_exec"]),
        ("from asyncio import create_subprocess_shell", ["asyncio.create_subprocess_shell"]),
        ("import asyncio\nasyncio.sleep(1)", []),
    ],
)
def test_process_spawn_checker_reports_uses(source: str, expected: list[str]) -> None:
    assert _process_spawns(ast.parse(source)) == expected


def test_mcp_server_package_does_not_import_adapters_or_sdk() -> None:
    """分层防线：mcp_server 业务域任何位置都不得导入 harness.adapters 与 MCP SDK，网络 I/O 归适配层。

    包在 M1b 才建；不存在时没有模块可查，检查直接通过，建包后自动生效。
    """
    files = _first_party_module_files()
    known = set(files)
    modules = _assert_mcp_server_enumerated(files)

    def check(tree: ast.Module, source_package: str) -> list[str]:
        return [
            *_adapter_imports(tree, source_package, known),
            *_mcp_sdk_imports(tree),
        ]

    failures = _scan(files, modules, check)
    assert not failures, "mcp_server 包导入了适配层或 MCP SDK:\n" + "\n".join(failures)


@pytest.mark.parametrize(
    ("source", "expected"),
    [
        ("from harness.adapters.mcp.runtime import McpRuntime", ["harness.adapters.mcp.runtime"]),
        ("from harness import adapters", ["harness.adapters"]),
        ("def f():\n    import harness.adapters.mcp.http", ["harness.adapters.mcp.http"]),
        ("import mcp", ["mcp"]),
        ("from mcp_types import Tool", ["mcp_types"]),
        ("from harness.domain.mcp import McpServerConfig", []),
        ("from harness.app.mcp_port import McpServerSource", []),
    ],
)
def test_mcp_server_checker_reports_imports(source: str, expected: list[str]) -> None:
    """检查器自测：mcp_server 包里导入适配层或 SDK 的各种写法都必须报出，领域层与端口不得误报。"""
    known = set(_first_party_module_files())
    tree = ast.parse(source)

    found = [*_adapter_imports(tree, "mcp_server", known), *_mcp_sdk_imports(tree)]

    assert found == expected


# runtime 只经 ScopedToolProvider 端口拿 MCP 工具；应用层经端口访问 server 配置，领域层完全不认识它。
_MCP_SERVER_FREE_PACKAGES = ("runtime", "harness.app", "harness.domain")
_MCP_SERVER_SAMPLE_MODULES = frozenset({"mcp_server", "mcp_server.models", "mcp_server.service"})
_TYPE_CHECKING_MCP_SERVER_IMPORT = (
    "from typing import TYPE_CHECKING\nif TYPE_CHECKING:\n    from mcp_server.models import X"
)


def test_runtime_app_and_domain_do_not_import_mcp_server() -> None:
    """分层防线：runtime、harness.app、harness.domain 任何位置都不得导入 mcp_server 包。"""
    files = _first_party_module_files()
    known = set(files)
    guarded = _modules_under(files, *_MCP_SERVER_FREE_PACKAGES)
    expected = {"runtime.agent", "harness.app.mcp_port", "harness.domain.mcp"}
    assert expected <= set(guarded), f"模块枚举未覆盖 runtime、应用层与领域层，仅发现: {guarded}"

    def check(tree: ast.Module, source_package: str) -> list[str]:
        return _package_imports(tree, source_package, known, _MCP_SERVER_PACKAGE)

    failures = _scan(files, guarded, check)
    assert not failures, "runtime、应用层或领域层导入了 mcp_server 包:\n" + "\n".join(failures)


@pytest.mark.parametrize(
    ("source", "expected"),
    [
        ("from mcp_server.service import McpServerService", ["mcp_server.service"]),
        ("import mcp_server", ["mcp_server"]),
        ("from mcp_server import models", ["mcp_server.models"]),
        ("def f():\n    from mcp_server.service import X", ["mcp_server.service"]),
        (_TYPE_CHECKING_MCP_SERVER_IMPORT, ["mcp_server.models"]),
        ("from ..mcp_server import service", ["mcp_server.service"]),
        ("from harness.domain.mcp import McpServerConfig", []),
        ("import mcp", []),
        ("import mcp_server_utils", []),
    ],
)
def test_mcp_server_package_checker_reports_imports(source: str, expected: list[str]) -> None:
    """检查器自测：任何位置、任何写法导入 mcp_server 都必须报出，SDK 与相似包名不得误报。

    mcp_server 在 M1b 才建包，这里补上它的子模块名，使期望值在建包前后保持一致。
    """
    known = set(_first_party_module_files()) | _MCP_SERVER_SAMPLE_MODULES

    found = _package_imports(ast.parse(source), "runtime", known, _MCP_SERVER_PACKAGE)

    assert found == expected


# ---- 事务脚本的静态规则 R1～R8（docs/short-transaction-design.md §3.1、§3.2） ----
# 数据层：feature 包里除 api、actions 以外的模块，runtime.scripts，以及定义事务型工具的模块。
# 导入、调用一律按任何位置统计（含函数体与 ``if TYPE_CHECKING:`` 块）；R6、R8 作用于全仓。
# 第 1 步按现状计数建的白名单在 §18 第 10 步清零后删除：每条规则没有例外，违规一律为零。

_NON_FEATURE_PACKAGES = frozenset({"api", "core", "database", "harness", "hooks", "runtime"})
_ACTION_LAYER_MODULE_NAMES = frozenset({"api", "actions", "tools"})
_SCRIPT_PACKAGE = "runtime.scripts"
_TRANSACTIONAL_TOOL_BASE = "TransactionalTool"
_ORM_BASE = "database.base.Base"
_SYNC_SESSION_NAMES = frozenset({"sqlalchemy.orm.Session", "sqlalchemy.orm.session.Session"})


@dataclass(frozen=True)
class _Source:
    """一个待检查的模块：模块名、语法树与相对导入的锚点包。"""

    name: str
    tree: ast.Module
    package: str


@dataclass(frozen=True)
class _RuleContext:
    """规则共用的全仓信息：一方模块名、顶层包、事务型工具模块与 ORM 实体类名。"""

    known: frozenset[str]
    first_party_tops: frozenset[str]
    transactional_tools: frozenset[str]
    orm_entities: frozenset[str]


@cache
def _parsed_sources() -> dict[str, _Source]:
    """全部一方模块解析一次，各规则共用。"""
    sources: dict[str, _Source] = {}
    for module, path in _first_party_module_files().items():
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        package = module if path.name == "__init__.py" else module.rpartition(".")[0]
        sources[module] = _Source(module, tree, package)
    return sources


def _source(module: str, code: str, package: str | None = None) -> _Source:
    """检查器自测用的合成模块。"""
    return _Source(module, ast.parse(code), package or module.rpartition(".")[0])


def _under(name: str, prefix: str) -> bool:
    return name == prefix or name.startswith(f"{prefix}.")


def _import_targets(node: ast.Import | ast.ImportFrom, package: str) -> list[str]:
    """一条 import 导入的完整名：``from a.b import c`` 得 ``a.b.c``，相对导入按所在包展开。"""
    if isinstance(node, ast.Import):
        return [alias.name for alias in node.names]
    base = node.module or ""
    if node.level:
        anchor = package.split(".")
        anchor = anchor[: len(anchor) - (node.level - 1)]
        base = ".".join([*anchor, base]) if base else ".".join(anchor)
    return [f"{base}.{alias.name}" if base else alias.name for alias in node.names]


def _imports_anywhere(tree: ast.Module) -> list[ast.Import | ast.ImportFrom]:
    return [node for node in ast.walk(tree) if isinstance(node, (ast.Import, ast.ImportFrom))]


def _resolved_name(node: ast.expr, aliases: dict[str, str]) -> str | None:
    """把 ``x.y`` 形式的表达式按 import 别名展开成完整名。"""
    name = _dotted_name(node)
    if name is None:
        return None
    head, _, rest = name.partition(".")
    resolved = aliases.get(head, head)
    return f"{resolved}.{rest}" if rest else resolved


def _defines_transactional_tool(tree: ast.Module) -> bool:
    """模块里有继承 TransactionalTool 的类（§7.3 事务型工具），该模块属数据层。"""
    for node in ast.walk(tree):
        if isinstance(node, ast.ClassDef):
            for base in node.bases:
                name = _dotted_name(base)
                if name is not None and name.rsplit(".", 1)[-1] == _TRANSACTIONAL_TOOL_BASE:
                    return True
    return False


def _orm_entity_names(sources: Mapping[str, _Source]) -> frozenset[str]:
    """继承 database.base.Base（直接或经别的实体）的类名。"""
    bases: dict[str, set[str]] = {}
    for source in sources.values():
        aliases = _import_aliases(source.tree)
        for node in ast.walk(source.tree):
            if isinstance(node, ast.ClassDef):
                resolved = {_resolved_name(base, aliases) for base in node.bases}
                bases.setdefault(node.name, set()).update(name for name in resolved if name)
    entities = {name for name, parents in bases.items() if _ORM_BASE in parents}
    while True:
        grown = {
            name
            for name, parents in bases.items()
            if any(parent.rsplit(".", 1)[-1] in entities for parent in parents)
        }
        if grown <= entities:
            return frozenset(entities)
        entities |= grown


def _is_data_layer(module: str, ctx: _RuleContext) -> bool:
    """§3.1：feature 包除 api、actions 外的模块，runtime.scripts，定义事务型工具的模块。"""
    if _under(module, _SCRIPT_PACKAGE) or module in ctx.transactional_tools:
        return True
    top = module.split(".")[0]
    if top in _NON_FEATURE_PACKAGES or top == "main":
        return False
    return module.rsplit(".", 1)[-1] not in _ACTION_LAYER_MODULE_NAMES


@cache
def _rule_context() -> _RuleContext:
    sources = _parsed_sources()
    known = frozenset(sources)
    return _RuleContext(
        known=known,
        first_party_tops=frozenset(name.split(".")[0] for name in known),
        transactional_tools=frozenset(
            module for module, source in sources.items() if _defines_transactional_tool(source.tree)
        ),
        orm_entities=_orm_entity_names(sources),
    )


# R1：第三方只许 sqlalchemy（不含 ext.asyncio 与 util，后者的 await_only 是同步代码里 await 协程的逃生口）与 pydantic。
_R1_ALLOWED_THIRD_PARTY = frozenset({"sqlalchemy", "pydantic"})
_R1_FORBIDDEN_SQLALCHEMY = ("sqlalchemy.ext.asyncio", "sqlalchemy.util")


def _r1_third_party_imports(source: _Source, ctx: _RuleContext) -> list[str]:
    found: list[str] = []
    for node in _imports_anywhere(source.tree):
        if isinstance(node, ast.ImportFrom) and node.level:
            continue
        reported: set[str] = set()
        for name in _import_targets(node, source.package):
            top = name.split(".")[0]
            if top in ctx.first_party_tops or top in sys.stdlib_module_names:
                continue
            forbidden = [prefix for prefix in _R1_FORBIDDEN_SQLALCHEMY if _under(name, prefix)]
            if forbidden:
                reported.update(forbidden)
            elif top not in _R1_ALLOWED_THIRD_PARTY:
                reported.add(top)
        found.extend(sorted(reported))
    return found


# R2：标准库里的事件循环原语、线程、进程、网络、文件与动态导入；pathlib 只许纯路径。
# mimetypes 首次推断会读系统 MIME 文件（mimetypes.init），同属文件 I/O。
_R2_FORBIDDEN_STDLIB = frozenset(
    {
        "asyncio",
        "threading",
        "concurrent",
        "multiprocessing",
        "subprocess",
        "socket",
        "ssl",
        "select",
        "selectors",
        "http",
        "urllib",
        "smtplib",
        "ftplib",
        "signal",
        "shutil",
        "tempfile",
        "glob",
        "importlib",
        "mimetypes",
    }
)
_PURE_PATH_NAMES = frozenset({"PurePath", "PurePosixPath", "PureWindowsPath"})


def _r2_stdlib_imports(source: _Source, ctx: _RuleContext) -> list[str]:
    found: list[str] = []
    for node in _imports_anywhere(source.tree):
        if isinstance(node, ast.ImportFrom) and node.level:
            continue
        reported: set[str] = set()
        for name in _import_targets(node, source.package):
            top = name.split(".")[0]
            if top in ctx.first_party_tops:
                continue
            if top in _R2_FORBIDDEN_STDLIB:
                reported.add(top)
            elif top == "pathlib":
                pure = isinstance(node, ast.ImportFrom) and name.split(".")[-1] in _PURE_PATH_NAMES
                if not pure:
                    reported.add(name)
        found.extend(sorted(reported))
    return found


# R3：引擎与网关、运行时编排、Hook、真实 emit 与动作层（含沙箱驱动所在的适配层）；runtime.scripts 内部互引、
# 事务型工具模块之间互引除外。
_R3_FORBIDDEN_MODULES = (
    "database.engine",
    "database.uow",
    "hooks",
    "core.event_bus",
)


def _r3_project_imports(source: _Source, ctx: _RuleContext) -> list[str]:
    found: list[str] = []
    for node in _imports_anywhere(source.tree):
        reported: set[str] = set()
        for name in _import_targets(node, source.package):
            if name.split(".")[0] not in ctx.first_party_tops:
                continue
            reported.update(prefix for prefix in _R3_FORBIDDEN_MODULES if _under(name, prefix))
            among_scripts = _under(source.name, _SCRIPT_PACKAGE) and _under(name, _SCRIPT_PACKAGE)
            if _under(name, "runtime") and not among_scripts:
                reported.add("runtime")
            among_tools = source.name in ctx.transactional_tools and any(
                _under(name, tool) for tool in ctx.transactional_tools
            )
            if _under(name, "harness.adapters") and not among_tools:
                reported.add("harness.adapters")
            parts = name.split(".")
            if "actions" in parts[1:]:
                reported.add(".".join(parts[: parts.index("actions", 1) + 1]))
        found.extend(sorted(reported))
    return found


# R4：文件 I/O、阻塞等待、动态执行，另开会话或引擎，取连接、自行提交或结束事务（begin_nested 允许）。
_R4_BUILTIN_CALLS = frozenset({"open", "input", "print", "eval", "exec", "__import__"})
_R4_QUALIFIED_CALLS = frozenset({"io.open", "time.sleep", "os.system", "os.popen"})
_R4_SESSION_FACTORIES = frozenset(
    {
        "Session",
        "sessionmaker",
        "scoped_session",
        "create_engine",
        "AsyncSession",
        "async_sessionmaker",
        "create_async_engine",
    }
)
_R4_METHODS = frozenset({"get_bind", "connection", "commit", "rollback", "close", "begin"})


def _r4_forbidden_calls(source: _Source, ctx: _RuleContext) -> list[str]:
    aliases = _import_aliases(source.tree)
    found: list[str] = []
    for node in ast.walk(source.tree):
        if not isinstance(node, ast.Call):
            continue
        if isinstance(node.func, ast.Attribute) and node.func.attr in _R4_METHODS:
            found.append(f".{node.func.attr}()")
            continue
        name = _dotted_name(node.func)
        resolved = _resolved_name(node.func, aliases)
        if name is None or resolved is None:
            continue
        factory = resolved.rsplit(".", 1)[-1] in _R4_SESSION_FACTORIES
        if name in _R4_BUILTIN_CALLS and name not in aliases:
            found.append(f"{name}()")
        elif resolved in _R4_QUALIFIED_CALLS or (factory and _under(resolved, "sqlalchemy")):
            found.append(f"{resolved}()")
    return found


# R5：吞掉 run_sync 抛进脚本的取消，被取消的任务会继续发 SQL。
_R5_FORBIDDEN_CATCHES = frozenset({"BaseException", "CancelledError", "GeneratorExit"})


def _r5_cancellation_catches(source: _Source, ctx: _RuleContext) -> list[str]:
    found: list[str] = []
    for node in ast.walk(source.tree):
        if not isinstance(node, ast.ExceptHandler):
            continue
        if node.type is None:
            found.append("except:")
            continue
        caught = node.type.elts if isinstance(node.type, ast.Tuple) else [node.type]
        for expr in caught:
            name = _dotted_name(expr)
            if name is not None and name.rsplit(".", 1)[-1] in _R5_FORBIDDEN_CATCHES:
                found.append(f"except {name}")
    return found


# R6（全仓）：AsyncSession、会话工厂与引擎只在网关；database.engine 定义引擎，组装根把它交给网关。
_R6_OWNERS: dict[str, frozenset[str]] = {
    "sqlalchemy.ext.asyncio": frozenset({"database.uow", "database.engine"}),
    "database.engine": frozenset({"database.uow", "harness.bootstrap"}),
}


def _r6_async_database_imports(source: _Source, ctx: _RuleContext) -> list[str]:
    found: list[str] = []
    for node in _imports_anywhere(source.tree):
        reported = {
            target
            for name in _import_targets(node, source.package)
            for target, owners in _R6_OWNERS.items()
            if _under(name, target) and source.name not in owners
        }
        found.extend(sorted(reported))
    return found


def _r7_async_syntax(source: _Source, ctx: _RuleContext) -> list[str]:
    """R7：数据层把函数写回 async 是 I1 唯一的语法级缺口。"""
    found: list[str] = []
    for node in ast.walk(source.tree):
        if isinstance(node, ast.AsyncFunctionDef):
            found.append(f"async def {node.name}")
        elif isinstance(node, ast.Await):
            found.append("await")
        elif isinstance(node, ast.AsyncFor):
            found.append("async for")
        elif isinstance(node, ast.AsyncWith):
            found.append("async with")
        elif isinstance(node, ast.comprehension) and node.is_async:
            found.append("推导式 async for")
    return found


def _annotation_identifiers(node: ast.expr) -> set[str]:
    """注解里出现的标识符（含字符串注解里的），``list[SessionRecord] | None`` → {list, SessionRecord, None}。"""
    names: set[str] = set()
    for child in ast.walk(node):
        if isinstance(child, ast.Name):
            names.add(child.id)
        elif isinstance(child, ast.Attribute):
            names.add(child.attr)
        elif isinstance(child, ast.Constant) and isinstance(child.value, str):
            try:
                names |= _annotation_identifiers(ast.parse(child.value, mode="eval").body)
            except SyntaxError:
                continue
    return names


def _takes_sync_session(
    func: ast.FunctionDef | ast.AsyncFunctionDef, aliases: dict[str, str]
) -> bool:
    """第一个位置参数注解为同步 Session：事务脚本（含围栏函数）的形状。"""
    params = [*func.args.posonlyargs, *func.args.args]
    if not params or params[0].annotation is None:
        return False
    return _resolved_name(params[0].annotation, aliases) in _SYNC_SESSION_NAMES


def _returns_outcome(func: ast.FunctionDef | ast.AsyncFunctionDef) -> bool:
    returns = func.returns
    if not isinstance(returns, ast.Subscript):
        return False
    name = _dotted_name(returns.value)
    return name is not None and name.rsplit(".", 1)[-1] == "Outcome"


def _resolve_module_function(
    expr: ast.expr,
    module: str,
    aliases: dict[str, str],
    functions: Mapping[str, Mapping[str, ast.FunctionDef]],
) -> tuple[str, ast.FunctionDef] | None:
    """把调用实参解析成某个一方模块的模块级函数：同模块定义、按名导入或经模块属性引用。"""
    if isinstance(expr, ast.Name) and expr.id in functions.get(module, {}):
        return module, functions[module][expr.id]
    resolved = _resolved_name(expr, aliases)
    if resolved is None:
        return None
    owner, _, name = resolved.rpartition(".")
    func = functions.get(owner, {}).get(name)
    return None if func is None else (owner, func)


# 网关入口与脚本所在的实参位置：执行网关 write(fence, script, ...)、独立网关 write(script, ...)、read(script, ...)。
# 执行网关的第一个实参是围栏表达式，解析不到首参为同步 Session 的函数，两种 write 因此不会混淆。
_GATEWAY_SCRIPT_ARGS = {"write": (1, 0), "read": (0,)}


def _gateway_script_violations(
    sources: Mapping[str, _Source], orm_entities: frozenset[str]
) -> dict[str, list[str]]:
    """R8：交给网关的脚本返回注解里不得出现 ORM 实体；执行网关的写脚本必须返回 ``Outcome[...]``，
    独立网关的写脚本不得返回 ``Outcome[...]``（它没有事件出口与调度器提示口）。

    脚本按调用点识别：``x.write(fence, script, ...)`` 的第二个实参、``x.write(script, ...)`` 与
    ``x.read(script, ...)`` 的第一个实参，能静态解析到首参为同步 Session 的模块级函数。违规记在脚本所在的模块；
    解析不到的实参不计，由网关在运行时检查返回值。Service 方法不在此列：同一事务内 Service 之间传 ORM 是正常的内部编排。
    """
    functions = {
        module: {node.name: node for node in source.tree.body if isinstance(node, ast.FunctionDef)}
        for module, source in sources.items()
    }
    aliases = {module: _import_aliases(source.tree) for module, source in sources.items()}
    found: dict[str, set[str]] = {}
    for module, source in sources.items():
        for node in ast.walk(source.tree):
            if not (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)):
                continue
            positions = _GATEWAY_SCRIPT_ARGS.get(node.func.attr, ())
            script = None
            for position in positions:
                if len(node.args) <= position:
                    continue
                script = _resolve_module_function(
                    node.args[position], module, aliases[module], functions
                )
                if script is not None and _takes_sync_session(script[1], aliases[script[0]]):
                    break
                script = None
            if script is None:
                continue
            owner, func = script
            problems = found.setdefault(owner, set())
            if node.func.attr == "write":
                detached = position == 0
                if detached and _returns_outcome(func):
                    problems.add(f"独立网关的写脚本 {func.name} 不得返回 Outcome")
                elif not detached and not _returns_outcome(func):
                    problems.add(f"写脚本 {func.name} 未返回 Outcome")
            if func.returns is not None:
                leaked = _annotation_identifiers(func.returns) & orm_entities
                if leaked:
                    problems.add(f"脚本 {func.name} -> {', '.join(sorted(leaked))}")
    return {module: sorted(problems) for module, problems in found.items() if problems}


@cache
def _repo_gateway_script_violations() -> dict[str, list[str]]:
    return _gateway_script_violations(_parsed_sources(), _rule_context().orm_entities)


def _r8_gateway_scripts(source: _Source, ctx: _RuleContext) -> list[str]:
    return _repo_gateway_script_violations().get(source.name, [])


type _RuleCheck = Callable[[_Source, _RuleContext], list[str]]

# 规则编号 → (说明, 检查器, 是否作用于全仓)；R6、R8 作用于全仓，其余只检查数据层模块。
_TRANSACTION_RULES: dict[str, tuple[str, _RuleCheck, bool]] = {
    "R1": (
        "第三方只许 sqlalchemy（不含 ext.asyncio、util）与 pydantic",
        _r1_third_party_imports,
        False,
    ),
    "R2": ("不得导入事件循环、线程、进程、网络、文件与动态导入的标准库", _r2_stdlib_imports, False),
    "R3": (
        "不得导入引擎、网关、运行时、适配层、Hook、事件总线与动作层",
        _r3_project_imports,
        False,
    ),
    "R4": ("不得做文件 I/O、阻塞等待、另开会话、取连接或自行提交", _r4_forbidden_calls, False),
    "R5": (
        "不得捕获 BaseException、CancelledError、GeneratorExit 或裸 except",
        _r5_cancellation_catches,
        False,
    ),
    "R6": (
        "只有网关可以导入 sqlalchemy.ext.asyncio 与 database.engine",
        _r6_async_database_imports,
        True,
    ),
    "R7": ("数据层没有 async def、await、async for、async with", _r7_async_syntax, False),
    "R8": (
        "交给网关的脚本返回注解不含 ORM 实体，写脚本返回 Outcome",
        _r8_gateway_scripts,
        True,
    ),
}


def test_data_layer_scope_follows_design() -> None:
    """数据层范围按 §3.1 判定：feature 包的 Service、Repository、ORM 在内，路由、运行时与网关不在。"""
    ctx = _rule_context()
    data_layer = {module for module in ctx.known if _is_data_layer(module, ctx)}
    assert {
        "session.service",
        "session.repository",
        "session.models",
        "team.service",
        "task.repository",
    } <= data_layer
    assert not data_layer & {
        "session.api",
        "team.api",
        "runtime.agent",
        "runtime.execution",
        "database.uow",
        "database.engine",
        "harness.bootstrap",
        "harness.app.uow_port",
        "core.events",
        "main",
    }


@pytest.mark.parametrize("rule", sorted(_TRANSACTION_RULES))
def test_transaction_rules_have_no_violations(rule: str) -> None:
    """R1～R8 没有白名单：检查范围内任何模块都不得违反（R6 的例外是规则本身的定义，见 _R6_OWNERS）。"""
    title, check, everywhere = _TRANSACTION_RULES[rule]
    ctx = _rule_context()
    sources = _parsed_sources()
    scope = sorted(module for module in sources if everywhere or _is_data_layer(module, ctx))
    assert scope, f"{rule} 的检查范围为空"
    violations = [
        f"  - {module}: {found[:8]}"
        for module in scope
        if (found := check(sources[module], ctx))
    ]
    assert not violations, f"{rule}（{title}）有违规:\n" + "\n".join(violations)


@pytest.mark.parametrize(
    ("module", "expected"),
    [
        ("session.service", True),
        ("session.models", True),
        ("session.api", False),
        ("skill.actions", False),
        ("memory.recall.actions", False),
        ("runtime.scripts", True),
        ("runtime.scripts.turn", True),
        ("runtime.execution", False),
        ("harness.adapters.tools.builtin.ontology", True),
        ("harness.adapters.tools.builtin.team", False),
        ("harness.adapters.tools.builtin.bash", False),
        ("harness.app.loop", False),
        ("database.uow", False),
        ("main", False),
    ],
)
def test_data_layer_classifier(module: str, expected: bool) -> None:
    """检查器自测：定义事务型工具的模块按探测结果算数据层。"""
    tools = frozenset({"harness.adapters.tools.builtin.ontology"})
    ctx = replace(_rule_context(), transactional_tools=tools)

    assert _is_data_layer(module, ctx) is expected


@pytest.mark.parametrize(
    ("source", "expected"),
    [
        (
            "from harness.domain.tool import TransactionalTool\nclass T(TransactionalTool): ...",
            True,
        ),
        ("import harness.domain.tool as t\nclass T(t.TransactionalTool): ...", True),
        ("class T(PydanticTool): ...", False),
        ("TransactionalTool = 1", False),
    ],
)
def test_transactional_tool_detector(source: str, expected: bool) -> None:
    assert _defines_transactional_tool(ast.parse(source)) is expected


def test_orm_entity_detector_follows_base_inheritance() -> None:
    """检查器自测：直接或经别的实体继承 Base 的类算 ORM 实体；仓库里不带 Record 后缀的实体也要收进来。"""
    code = (
        "from database.base import Base\n"
        "class ARecord(Base): ...\n"
        "class AChild(ARecord): ...\n"
        "class Plain: ...\n"
    )
    assert _orm_entity_names({"a.models": _source("a.models", code)}) == {"ARecord", "AChild"}
    assert {"SessionRecord", "SessionMessage", "SessionSnapshot"} <= _rule_context().orm_entities


_TOOLS_CTX_MODULES = frozenset(
    {
        "harness.adapters.tools.builtin.write_plan",
        "harness.adapters.tools.builtin.ontology",
    }
)
_TYPE_CHECKING_ANTHROPIC = (
    "from typing import TYPE_CHECKING\nif TYPE_CHECKING:\n    import anthropic"
)
_TYPE_CHECKING_EVENT_BUS = (
    "from typing import TYPE_CHECKING\nif TYPE_CHECKING:\n    from core.event_bus import StreamBus"
)
_TYPE_CHECKING_ASYNC_SESSION = (
    "from typing import TYPE_CHECKING\n"
    "if TYPE_CHECKING:\n"
    "    from sqlalchemy.ext.asyncio import AsyncSession"
)
_TRY = "try:\n    pass\n"


_RULE_CHECKER_CASES: list[tuple[str, str, str, list[str]]] = [
    # R1 第三方导入
    ("R1", "session.service", "import httpx", ["httpx"]),
    ("R1", "session.service", "from redis.asyncio import Redis", ["redis"]),
    (
        "R1",
        "session.service",
        "from sqlalchemy.ext.asyncio import AsyncSession",
        ["sqlalchemy.ext.asyncio"],
    ),
    ("R1", "session.service", "from sqlalchemy.util import await_only", ["sqlalchemy.util"]),
    ("R1", "session.service", "from sqlalchemy import select, util", ["sqlalchemy.util"]),
    ("R1", "session.service", "def f():\n    import greenlet", ["greenlet"]),
    ("R1", "session.service", _TYPE_CHECKING_ANTHROPIC, ["anthropic"]),
    (
        "R1",
        "session.service",
        "from sqlalchemy.orm import Session\nfrom sqlalchemy.ext.mutable import M",
        [],
    ),
    (
        "R1",
        "session.service",
        "from pydantic import BaseModel\nimport json\nfrom datetime import UTC",
        [],
    ),
    ("R1", "session.service", "from session.models import SessionRecord\nfrom . import models", []),
    # R2 标准库
    ("R2", "session.service", "import asyncio", ["asyncio"]),
    ("R2", "session.service", "from concurrent.futures import ThreadPoolExecutor", ["concurrent"]),
    ("R2", "session.service", "import urllib.request", ["urllib"]),
    ("R2", "session.service", "def f():\n    import subprocess", ["subprocess"]),
    ("R2", "session.service", "from importlib import import_module", ["importlib"]),
    ("R2", "session.service", "import mimetypes", ["mimetypes"]),
    ("R2", "session.service", "from pathlib import Path, PurePath", ["pathlib.Path"]),
    ("R2", "session.service", "import pathlib", ["pathlib"]),
    ("R2", "session.service", "from pathlib import PurePosixPath\nimport json, re, logging", []),
    # R3 项目内导入
    ("R3", "session.service", "from database.engine import AsyncSessionLocal", ["database.engine"]),
    ("R3", "session.service", "from database import uow", ["database.uow"]),
    ("R3", "session.service", "from runtime.execution import cancel_turn", ["runtime"]),
    (
        "R3",
        "session.service",
        "from harness.adapters.models.factory import x",
        ["harness.adapters"],
    ),
    ("R3", "session.service", "import hooks.builtin", ["hooks"]),
    ("R3", "session.service", _TYPE_CHECKING_EVENT_BUS, ["core.event_bus"]),
    ("R3", "session.service", "from memory.actions import recall", ["memory.actions"]),
    ("R3", "runtime.scripts.turn", "from runtime.scripts.common import load", []),
    ("R3", "runtime.scripts.turn", "from runtime.team import TeamRuntime", ["runtime"]),
    (
        "R3",
        "harness.adapters.tools.builtin.ontology",
        "from harness.adapters.tools.builtin.write_plan import T",
        [],
    ),
    (
        "R3",
        "harness.adapters.tools.builtin.ontology",
        "from harness.adapters.tools.builtin.bash import B",
        ["harness.adapters"],
    ),
    ("R3", "session.service", "from session.repository import SessionRepository", []),
    (
        "R3",
        "session.service",
        "from core.events import RunEvent\nfrom core.wake import WakeHint",
        [],
    ),
    (
        "R3",
        "session.service",
        "from harness.app.uow_port import Outcome\nfrom core.config import s",
        [],
    ),
    # R4 调用
    ("R4", "session.service", "open('x')", ["open()"]),
    ("R4", "session.service", "def f():\n    print('x')", ["print()"]),
    ("R4", "session.service", "import time\ntime.sleep(1)", ["time.sleep()"]),
    ("R4", "session.service", "from time import sleep\nsleep(1)", ["time.sleep()"]),
    ("R4", "session.service", "import os\nos.system('ls')", ["os.system()"]),
    (
        "R4",
        "session.service",
        "eval('1')\nexec('x')\n__import__('os')",
        ["eval()", "exec()", "__import__()"],
    ),
    (
        "R4",
        "session.service",
        "from sqlalchemy.orm import Session\nSession(bind=e)",
        ["sqlalchemy.orm.Session()"],
    ),
    (
        "R4",
        "session.service",
        "from sqlalchemy import create_engine\ncreate_engine(u)",
        ["sqlalchemy.create_engine()"],
    ),
    (
        "R4",
        "session.service",
        "def f(db):\n    db.commit()\n    db.rollback()",
        [".commit()", ".rollback()"],
    ),
    ("R4", "session.service", "db.get_bind().connect()", [".get_bind()"]),
    (
        "R4",
        "session.service",
        "db.connection()\ndb.begin()\nconn.close()",
        [".connection()", ".begin()", ".close()"],
    ),
    ("R4", "session.service", "async def f(db):\n    await db.commit()", [".commit()"]),
    ("R4", "session.service", "db.begin_nested()\ndb.flush()\ndb.execute(stmt)", []),
    ("R4", "session.service", "from sqlalchemy.orm import Session\ndef f(db: Session): ...", []),
    ("R4", "session.service", "SessionService(db)\nlogger.info('x')", []),
    # R5 吞取消
    ("R5", "session.service", _TRY + "except:\n    pass", ["except:"]),
    ("R5", "session.service", _TRY + "except BaseException:\n    pass", ["except BaseException"]),
    (
        "R5",
        "session.service",
        "import asyncio\n" + _TRY + "except asyncio.CancelledError:\n    pass",
        ["except asyncio.CancelledError"],
    ),
    (
        "R5",
        "session.service",
        _TRY + "except (ValueError, GeneratorExit):\n    pass",
        ["except GeneratorExit"],
    ),
    ("R5", "session.service", _TRY + "except Exception:\n    pass", []),
    ("R5", "session.service", _TRY + "except (ValueError, KeyError):\n    pass", []),
    # R6 只有网关持有 AsyncSession 与引擎（全仓）
    (
        "R6",
        "session.service",
        "from sqlalchemy.ext.asyncio import AsyncSession",
        ["sqlalchemy.ext.asyncio"],
    ),
    ("R6", "runtime.agent", "from sqlalchemy.ext import asyncio", ["sqlalchemy.ext.asyncio"]),
    (
        "R6",
        "runtime.execution",
        "from database.engine import AsyncSessionLocal",
        ["database.engine"],
    ),
    ("R6", "main", "from database import engine", ["database.engine"]),
    ("R6", "harness.domain.tool", _TYPE_CHECKING_ASYNC_SESSION, ["sqlalchemy.ext.asyncio"]),
    (
        "R6",
        "database.uow",
        "from sqlalchemy.ext.asyncio import AsyncSession\nimport database.engine",
        [],
    ),
    ("R6", "database.engine", "from sqlalchemy.ext.asyncio import create_async_engine", []),
    ("R6", "harness.bootstrap", "from database.engine import AsyncSessionLocal", []),
    (
        "R6",
        "harness.bootstrap",
        "from sqlalchemy.ext.asyncio import AsyncSession",
        ["sqlalchemy.ext.asyncio"],
    ),
    ("R6", "session.service", "from sqlalchemy.orm import Session\nfrom database.uow import X", []),
    # R7 async 语法
    ("R7", "session.service", "async def f():\n    await g()", ["async def f", "await"]),
    (
        "R7",
        "session.service",
        "async def f():\n    async with x:\n        async for y in z:\n            pass",
        ["async def f", "async with", "async for"],
    ),
    (
        "R7",
        "session.service",
        "async def f():\n    return [x async for x in y]",
        ["async def f", "推导式 async for"],
    ),
    ("R7", "session.service", "def f(db):\n    return db.execute(stmt)", []),
]


@pytest.mark.parametrize(("rule", "module", "source", "expected"), _RULE_CHECKER_CASES)
def test_transaction_rule_checkers_report_violations(
    rule: str, module: str, source: str, expected: list[str]
) -> None:
    """检查器自测：每条规则的违规写法都必须报出，允许的写法不得误报。"""
    ctx = replace(_rule_context(), transactional_tools=_TOOLS_CTX_MODULES)
    check = _TRANSACTION_RULES[rule][1]

    assert sorted(check(_source(module, source), ctx)) == sorted(expected)


def test_gateway_script_checker() -> None:
    """检查器自测：只查交给网关的脚本；执行网关的写脚本必须返回 Outcome，独立网关的写脚本不得返回 Outcome，
    任何脚本的返回注解不得含 ORM 实体。

    Service 方法与没交给网关的函数返回实体不计；解析不到的实参、非网关的 write / read 不计。
    """
    service = (
        "from sqlalchemy.orm import Session\n"
        "from harness.app.uow_port import Outcome\n"
        "def good(db: Session) -> Outcome[View]: ...\n"
        "def bad(db: Session) -> int: ...\n"
        "def also_bad(db: Session) -> int: ...\n"
        "def leaks(db: Session) -> Outcome[list[SessionRecord]]: ...\n"
        "def reader(db: Session) -> View: ...\n"
        "def leaky_reader(db: Session) -> 'SessionMessage | None': ...\n"
        "def helper(db: Session) -> SessionRecord: ...\n"
        "def detached_ok(db: Session) -> int: ...\n"
        "def detached_outcome(db: Session) -> Outcome[int]: ...\n"
        "def detached_leaks(db: Session) -> SessionRecord: ...\n"
        "def not_a_script(x: int) -> SessionRecord: ...\n"
        "class SessionService:\n"
        "    def get(self) -> SessionRecord: ...\n"
    )
    actions = (
        "from demo.service import bad, good, leaks, leaky_reader, not_a_script, reader\n"
        "from demo.service import detached_leaks, detached_ok, detached_outcome\n"
        "from demo import service\n"
        "async def run(uow, detached, fence, stream, payload, file):\n"
        "    await uow.write(fence, good)\n"
        "    await uow.write(fence, bad)\n"
        "    await uow.write(None, service.also_bad)\n"
        "    await uow.write(None, leaks)\n"
        "    await uow.read(reader)\n"
        "    await uow.read(leaky_reader, 1)\n"
        "    await uow.read(not_a_script)\n"
        "    await uow.read(lambda db: db.get(SessionRecord, 1))\n"
        "    await detached.write(detached_ok, 1)\n"
        "    await detached.write(detached_outcome)\n"
        "    await detached.write(detached_leaks)\n"
        "    stream.write(fence, payload)\n"
        "    file.read()\n"
    )
    sources = {
        "demo.service": _source("demo.service", service),
        "demo.actions": _source("demo.actions", actions),
    }

    assert _gateway_script_violations(sources, _rule_context().orm_entities) == {
        "demo.service": [
            "写脚本 also_bad 未返回 Outcome",
            "写脚本 bad 未返回 Outcome",
            "独立网关的写脚本 detached_outcome 不得返回 Outcome",
            "脚本 detached_leaks -> SessionRecord",
            "脚本 leaks -> SessionRecord",
            "脚本 leaky_reader -> SessionMessage",
        ]
    }


# ---- run_sync 只在网关（docs/short-transaction-design.md §4、§18 第 10 步） ----
# 第 2 步数据层改同步后，async 调用方曾在原事务里 ``await db.run_sync(...)`` 过渡调用同步代码；第 10 步清零。
# 此后网关以外任何位置都不得出现 ``.run_sync(``：脚本只能经网关执行。
_RUN_SYNC_OWNER = "database.uow"


def _run_sync_calls(tree: ast.Module) -> int:
    """``.run_sync(`` 调用点个数，含函数体与 lambda 内。"""
    return sum(
        1
        for node in ast.walk(tree)
        if isinstance(node, ast.Call)
        and isinstance(node.func, ast.Attribute)
        and node.func.attr == "run_sync"
    )


def test_run_sync_only_in_gateway() -> None:
    """网关以外没有 ``.run_sync(`` 调用点：事务脚本只经工作单元网关执行。"""
    sources = _parsed_sources()
    assert _RUN_SYNC_OWNER in sources and _run_sync_calls(sources[_RUN_SYNC_OWNER].tree) > 0
    found = {
        module: count
        for module, source in sources.items()
        if module != _RUN_SYNC_OWNER and (count := _run_sync_calls(source.tree))
    }
    assert not found, f"网关以外出现了 run_sync 调用点: {found}"


@pytest.mark.parametrize(
    ("source", "expected"),
    [
        ("async def f(db):\n    return await db.run_sync(load, 1)", 1),
        ("async def f(db):\n    await db.run_sync(lambda s: S(s).get(1))", 1),
        ("async def f(self):\n    await self.db.run_sync(a)\n    await self.db.run_sync(b)", 2),
        ("x = [await db.run_sync(f) for f in fs]", 1),
        ("handler = db.run_sync", 0),
        ("from x import run_sync\nrun_sync(f)", 0),
        ("async def f(db):\n    await asyncio.to_thread(load)", 0),
    ],
)
def test_run_sync_call_counter(source: str, expected: int) -> None:
    assert _run_sync_calls(ast.parse(source)) == expected
