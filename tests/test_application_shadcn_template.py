"""从实际交付的模板源码包核对组件目录、技能规则和草稿保护范围。"""

import io
import re
import zipfile

import pytest

from application import actions
from application.context import template_ui_skill
from core.errors import AgentException
from skill.actions import parse_skill_zip

# 固定官方清单，防止源码与技能同时漏项。
_CATALOG = {
    "accordion", "alert", "alert-dialog", "aspect-ratio", "attachment", "avatar", "badge",
    "breadcrumb", "bubble", "button", "button-group", "calendar", "card", "carousel", "chart",
    "checkbox", "code-block", "collapsible", "combobox", "command", "context-menu", "data-table",
    "date-picker", "dialog", "direction", "drawer", "dropdown-menu", "empty", "field",
    "hover-card", "input", "input-group", "input-otp", "item", "kbd", "label", "marker",
    "menubar", "message", "message-scroller", "native-select", "navigation-menu", "pagination",
    "popover", "progress", "questionnaire", "radio-group", "resizable", "scroll-area", "select",
    "separator", "sheet", "sidebar", "skeleton", "slider", "spinner", "switch", "table", "tabs",
    "textarea", "toast", "toggle", "toggle-group", "tooltip", "trace", "typography",
}
_COMPOSITIONS = {"data-table", "date-picker", "typography"}
_MODULES = _CATALOG - _COMPOSITIONS
_EXAMPLES = _COMPOSITIONS | {"dashboard", "detail-sheet", "edit-form", "scroll-area"}
_ENTRY = "skills/shadcn/SKILL.md"


@pytest.fixture(scope="module")
def template() -> tuple[bytes, tuple[str, ...]]:
    manifest = actions.TEMPLATE_ROOT / "protected-files.txt"
    protected = tuple(manifest.read_text(encoding="utf-8").splitlines())
    return actions.template_source(), protected


def test_template_exposes_the_packaged_ui_catalog(template: tuple[bytes, tuple[str, ...]]) -> None:
    source, protected = template
    with zipfile.ZipFile(io.BytesIO(source)) as archive:
        paths = set(archive.namelist())
    assert len(_MODULES) == 63
    modules = {path for path in paths if path.startswith("src/components/ui/")}
    assert modules == {f"src/components/ui/{name}.tsx" for name in _MODULES}
    examples = {path for path in paths if path.startswith("skills/shadcn/examples/")}
    assert examples == {f"skills/shadcn/examples/{name}.tsx" for name in _EXAMPLES}
    assert set(protected) <= paths
    assert {path for path in paths if path.startswith("skills/shadcn/")} <= set(protected)
    assert {"src/index.css", "src/shadcn.css", "components.json"} <= set(protected)
    assert template_ui_skill(protected) == {
        "entry": _ENTRY,
        "components": sorted(_MODULES),
        "examples": sorted(_EXAMPLES),
    }


def test_packaged_skill_links_resources_and_covers_each_component_once(
    template: tuple[bytes, tuple[str, ...]],
) -> None:
    source, _ = template
    bundle = parse_skill_zip(source)
    assert bundle.name == "shadcn"
    links = re.findall(r"\]\((?!https?://)([^)]+)\)", bundle.parsed.body)
    assert set(links) == set(bundle.extra_files)

    documented = []
    for path, entry in bundle.extra_files.items():
        content = entry["content"]
        if path.startswith("rules/"):
            documented.extend(re.findall(r"^\| `([a-z-]+)` \|", content, re.MULTILINE))
        elif path.startswith("examples/"):
            assert content.strip(), path
            imports = re.findall(r"""from ["']@/components/ui/([^"']+)["']""", content)
            assert set(imports) <= {f"{name}.tsx" for name in _MODULES}, path
    assert sorted(documented) == sorted(_CATALOG)


def test_template_owns_page_and_component_scrolling(
    template: tuple[bytes, tuple[str, ...]],
) -> None:
    source, protected = template
    assert {"index.html", "src/main.tsx", "src/index.css"} <= set(protected)
    with zipfile.ZipFile(io.BytesIO(source)) as archive:
        entry = archive.read("src/main.tsx").decode()
        assert re.search(r"<ScrollArea\b[^>]*>\s*<App />\s*</ScrollArea>", entry)
        assert "application-scroll-viewport" in entry
        css = archive.read("src/index.css").decode()
        assert "overflow: clip" in css and "scrollbar-width: none" in css
        skill = archive.read(_ENTRY).decode()
        assert "禁止原生滚动条" in skill and "ScrollArea" in skill
        assert "viewportRef" in archive.read("skills/shadcn/examples/scroll-area.tsx").decode()
        for path in archive.namelist():
            if not path.endswith((".tsx", ".css")):
                continue
            text = archive.read(path).decode()
            assert not re.search(r"overflow-(?:[xy]-)?(?:auto|scroll)|no-scrollbar", text), path
            declaration = r"""overflow(?:-[xy]|[XY])?\s*:\s*["']?(?:scroll|auto)"""
            assert not re.search(declaration, text), path


def test_editable_styles_survive_restoring_protected_files(
    template: tuple[bytes, tuple[str, ...]],
) -> None:
    source, protected = template
    editable = actions.read_editable_source(source, protected)
    assert not set(protected).intersection(editable)
    editable["src/theme.css"] += b"\n:root { --radius: 1rem; }"
    editable["src/App.css"] = b".pane { overflow-y: auto; }"
    updated = actions.normalize_source(actions._archive(editable), source, list(protected))
    assert actions.read_editable_source(updated, protected) == editable
    with (
        zipfile.ZipFile(io.BytesIO(source)) as before,
        zipfile.ZipFile(io.BytesIO(updated)) as after,
    ):
        for path in protected:
            assert after.read(path) == before.read(path), path


@pytest.mark.parametrize(
    "path",
    [
        "index.html",
        "src/main.tsx",
        "src/index.css",
        "src/components/ui/scroll-area.tsx",
        "src/components/ui/button.tsx",
        _ENTRY,
        "skills/shadcn/rules/forms.md",
        "skills/shadcn/examples/date-picker.tsx",
    ],
)
def test_template_rejects_ui_overrides(template: tuple[bytes, tuple[str, ...]], path: str) -> None:
    source, protected = template
    upload = actions._archive({"package.json": b"{}", path: b"changed"})
    with pytest.raises(AgentException) as exc:
        actions.normalize_source(upload, source, list(protected))
    assert exc.value.error_code == "application_file_protected"
    assert exc.value.details["path"] == path
