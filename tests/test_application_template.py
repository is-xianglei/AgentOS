"""应用沙箱中的保护清单、源码恢复和静态预览打包。"""

import importlib.util
import os
import stat
from pathlib import Path
from types import ModuleType, SimpleNamespace
from uuid import uuid7
from zipfile import ZipFile, ZipInfo

import pytest

APPLICATION_ID = str(uuid7())
VERSION_ID = str(uuid7())
ROOT = Path(__file__).resolve().parents[1] / "deploy" / "cube-template"


@pytest.fixture
def helper(tmp_path: Path) -> ModuleType:
    spec = importlib.util.spec_from_file_location("application_helper", ROOT / "application.py")
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    module.WORKSPACE = tmp_path
    module.TEMPLATE = ROOT / "frontend-template"
    module.PROTECTED_FILES = ROOT / "protected-files.txt"
    module.pwd = SimpleNamespace(getpwnam=lambda _: SimpleNamespace(pw_uid=1000, pw_gid=1000))
    module.os = SimpleNamespace(chown=lambda *args: None, geteuid=lambda: 0)
    return module


def test_restore_application_protects_entry(helper: ModuleType, tmp_path: Path) -> None:
    owners = {}
    helper.os.chown = lambda path, uid, gid: owners.update({path: (uid, gid)})
    protected_files = {
        name: (helper.TEMPLATE / name).read_bytes()
        for name in helper.PROTECTED_FILES.read_text(encoding="utf-8").splitlines()
        if name.strip()
    }
    with ZipFile(tmp_path / "source.zip", "w") as archive:
        archive.writestr("package.json", "{}")
        archive.writestr("src/App.tsx", "example")
        for name, content in protected_files.items():
            archive.writestr(name, content)
    helper.prepare(APPLICATION_ID, VERSION_ID)
    project = tmp_path / "application"
    assert project.resolve() == tmp_path / APPLICATION_ID / VERSION_ID / "application_source"
    assert not (tmp_path / "source.zip").exists()
    for directory in (tmp_path, project, project / "src"):
        assert stat.S_IMODE(directory.stat().st_mode) == 0o1775
    for name, content in protected_files.items():
        assert (project / name).read_bytes() == content
        assert stat.S_IMODE((project / name).stat().st_mode) == 0o444
    assert any(path.name == "src" and owner == (0, 1000) for path, owner in owners.items())
    assert any(path.name == "main.tsx" and owner == (0, 0) for path, owner in owners.items())
    assert any(path.name == "App.tsx" and owner == (1000, 1000) for path, owner in owners.items())
    assert (project / "src/App.tsx").read_text() == "example"
    with pytest.raises(FileExistsError):
        helper.prepare(APPLICATION_ID, VERSION_ID)


@pytest.mark.parametrize("name", ["../x", "/absolute", "src/main.tsx", "src/link", "deno.json"])
def test_bad_source_never_publishes_directory(
    helper: ModuleType, tmp_path: Path, name: str
) -> None:
    with ZipFile(tmp_path / "source.zip", "w") as archive:
        archive.writestr("package.json", "{}")
        entry = ZipInfo(name)
        if name == "src/link":
            entry.external_attr = stat.S_IFLNK << 16
        archive.writestr(entry, "changed")
    with pytest.raises(ValueError):
        helper.prepare(APPLICATION_ID, VERSION_ID)
    assert not (tmp_path / "application").exists()


def test_preview_uses_dist_and_rejects_links(helper: ModuleType, tmp_path: Path) -> None:
    helper.os.geteuid = lambda: 1000
    dist = tmp_path / "application" / "dist"
    dist.mkdir(parents=True)
    (dist / "index.html").write_text("preview")
    (dist.parent / "package.json").write_text("{}")
    helper.pack()
    package = tmp_path / "preview.zip"
    with ZipFile(package) as archive:
        assert archive.namelist() == ["index.html"]
    original = package.read_bytes()
    assert (tmp_path / "application_dict" / "index.html").read_text() == "preview"
    dist.mkdir()
    os.symlink("../package.json", dist / "linked")
    with pytest.raises(ValueError):
        helper.pack()
    assert package.read_bytes() == original
