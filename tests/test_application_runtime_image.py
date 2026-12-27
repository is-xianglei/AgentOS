"""通用镜像上按工程基线初始化、装载历史 SDK 和打包预览。"""

import ast
import importlib.util
import os
import stat
import zipfile
from pathlib import Path
from types import ModuleType, SimpleNamespace
from unittest.mock import Mock
from uuid import uuid4

import pytest

from application import actions
from application.runtime_versions import RUNTIME_SDK_VERSIONS


@pytest.fixture
def sandbox(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> ModuleType:
    control = tmp_path / "agentos"
    control.mkdir(mode=0o755)
    script = control / "application.py"
    script.write_bytes((actions.TEMPLATE_ROOT / "application.py").read_bytes())
    script.chmod(0o600)
    ast.parse(script.read_text(), feature_version=(3, 8))
    spec = importlib.util.spec_from_file_location("application_runtime", script)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    module.WORKSPACE = tmp_path / "workspace"
    module.WORKSPACE.mkdir()
    # 测试进程只在临时目录里修改权限位，模拟 root 和 agent 的身份检查。
    module.ROOT_UID = os.geteuid()
    agent = SimpleNamespace(pw_uid=module.ROOT_UID + 1, pw_gid=os.getgid())
    monkeypatch.setattr(module.pwd, "getpwnam", lambda name: agent)
    monkeypatch.setattr(module.os, "chown", Mock())
    (control / "runtime-sdk.zip").write_bytes(actions.sdk_archive("1.1.0"))
    return module


@pytest.mark.parametrize("legacy", [True, False])
def test_prepare_and_pack_with_injected_baseline(
    sandbox: ModuleType, monkeypatch: pytest.MonkeyPatch, legacy: bool,
) -> None:
    if legacy:
        sdk_version = "1.1.0"
        protected = ["deno.json", "vite.config.ts", "src/main.tsx"]
        files = {name: b"old" for name in protected}
        files.update({"package.json": b"{}", "src/App.tsx": b"draft"})
        source = actions._archive(files)
    else:
        sdk_version = actions.template_manifest()["runtime_sdk_version"]
        (sandbox.CONTROL / "runtime-sdk.zip").write_bytes(actions.sdk_archive(sdk_version))
        protected = (actions.TEMPLATE_ROOT / "protected-files.txt").read_text().splitlines()
        source = actions.template_source()
    sandbox.PROTECTED_FILES.write_text("\n".join(protected))
    sandbox.PROTECTED_FILES.chmod(0o600)
    (sandbox.CONTROL / "source.zip").write_bytes(source)
    sandbox.prepare(str(uuid4()), str(uuid4()), sdk_version)

    project = sandbox.WORKSPACE / "application"
    assert (sandbox.CONTROL / "application-runtime-sdk" / sdk_version / "mod.ts").is_file()
    assert stat.S_IMODE((sandbox.CONTROL / "application.py").stat().st_mode) == 0o444
    assert stat.S_IMODE(sandbox.PROTECTED_FILES.stat().st_mode) == 0o444
    for name in protected:
        assert stat.S_IMODE((project / name).stat().st_mode) == 0o444
    assert stat.S_IMODE((project / "src/App.tsx").stat().st_mode) == 0o644
    if legacy:
        assert (project / "src/App.tsx").read_bytes() == b"draft"
        assert not (project / "src/components").exists()
    (project / "dist").mkdir()
    (project / "dist/index.html").write_text("preview")
    monkeypatch.setattr(sandbox.os, "geteuid", lambda: sandbox.ROOT_UID + 1)
    sandbox.pack()
    with zipfile.ZipFile(sandbox.WORKSPACE / "preview.zip") as archive:
        assert archive.read("index.html") == b"preview"


@pytest.mark.parametrize("manifest", [None, "", "a\na", "../outside", "missing.ts"])
def test_missing_or_invalid_protection_fails_closed(
    sandbox: ModuleType, manifest: str | None,
) -> None:
    (sandbox.CONTROL / "source.zip").write_bytes(actions._archive({"package.json": b"{}"}))
    if manifest is not None:
        sandbox.PROTECTED_FILES.write_text(manifest)
    with pytest.raises((ValueError, FileNotFoundError)):
        sandbox.prepare(str(uuid4()), str(uuid4()), "1.1.0")
    assert not os.path.lexists(sandbox.WORKSPACE / "application")


def test_missing_source_does_not_use_old_image_template(sandbox: ModuleType) -> None:
    old = sandbox.CONTROL / "frontend-template"
    old.mkdir()
    (old / "package.json").write_text("{}")
    sandbox.PROTECTED_FILES.write_text("package.json")
    with pytest.raises(FileNotFoundError, match="source.zip"):
        sandbox.prepare(str(uuid4()), str(uuid4()), "1.1.0")
    assert not os.path.lexists(sandbox.WORKSPACE / "application")


@pytest.mark.parametrize("sdk_version", ["1.0.1", "1.1.0", "1.2.0"])
def test_sdk_replaces_only_the_selected_version_and_can_retry(
    sandbox: ModuleType, sdk_version: str,
) -> None:
    root = sandbox.CONTROL / "application-runtime-sdk"
    installed = root / RUNTIME_SDK_VERSIONS[sdk_version]
    (sandbox.CONTROL / "runtime-sdk.zip").write_bytes(actions.sdk_archive(sdk_version))
    installed.mkdir(parents=True)
    old = "1.1.0" if sdk_version == "1.0.1" else "1.0.1"
    previous = actions.TEMPLATE_ROOT / "application-runtime-sdk" / old
    for file in previous.glob("*.ts"):
        (installed / file.name).write_bytes(file.read_bytes())
    (installed / "stale.ts").write_text("stale")
    (root / "1.0.0").mkdir()
    (root / "1.0.0/mod.ts").write_text("other version")
    for _ in range(2):
        sandbox.install_runtime(RUNTIME_SDK_VERSIONS[sdk_version])
        with zipfile.ZipFile(sandbox.CONTROL / "runtime-sdk.zip") as archive:
            assert {file.name for file in installed.iterdir()} == set(archive.namelist())
            for path in installed.iterdir():
                assert path.read_bytes() == archive.read(path.name)
                assert stat.S_IMODE(path.stat().st_mode) == 0o444
        assert (root / "1.0.0/mod.ts").read_text() == "other version"


def test_invalid_sdk_keeps_installed_files(sandbox: ModuleType) -> None:
    installed = sandbox.CONTROL / "application-runtime-sdk/1.1.0"
    installed.mkdir(parents=True)
    (installed / "mod.ts").write_text("original")
    files = {"mod.ts": b"changed", "../unexpected.ts": b"invalid"}
    (sandbox.CONTROL / "runtime-sdk.zip").write_bytes(actions._archive(files))
    with pytest.raises(ValueError, match="SDK 文件名无效"):
        sandbox.install_runtime("1.1.0")
    assert (installed / "mod.ts").read_text() == "original"


@pytest.mark.parametrize("link", [True, False])
def test_sdk_rejects_untrusted_install_directory(sandbox: ModuleType, link: bool) -> None:
    installed = sandbox.CONTROL / "application-runtime-sdk/1.1.0"
    installed.parent.mkdir()
    if link:
        installed.symlink_to(sandbox.WORKSPACE, target_is_directory=True)
    else:
        installed.mkdir()
        installed.chmod(0o777)
    (installed / "mod.ts").write_text("original")
    with pytest.raises(ValueError, match="安装目录不受保护"):
        sandbox.install_runtime("1.1.0")
    assert (installed / "mod.ts").read_text() == "original"
