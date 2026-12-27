"""检查新版预览模板与历史 SDK 的打包契约。"""

import io
import json
import re
import zipfile

from application.actions import TEMPLATE_ROOT, sdk_archive
from application.runtime_versions import SUPPORTED_RUNTIME_SDK_VERSIONS
from harness.domain.prompts.application import render_application_development
from skill.actions import load_builtin_skills


def test_deployment_template_references_supported_preview_sdk() -> None:
    manifest = json.loads((TEMPLATE_ROOT / "manifest.json").read_text())
    sdk_manifest = json.loads(
        (TEMPLATE_ROOT / "application-runtime-sdk/manifest.json").read_text()
    )
    version = manifest["runtime_sdk_version"]
    assert version in SUPPORTED_RUNTIME_SDK_VERSIONS
    assert sdk_manifest["version"] == version
    assert sdk_manifest["entrypoint"] == f"{version}/mod.ts"
    assert sdk_manifest["protocolVersion"] == 1

    template = TEMPLATE_ROOT / "frontend-template"
    deno_config = json.loads((template / "deno.json").read_text())
    alias = f"/opt/agentos/application-runtime-sdk/{version}/mod.ts"
    assert deno_config["imports"]["@agentos/application-runtime"] == f"file://{alias}"
    assert alias in (template / "vite.config.ts").read_text()
    assert "markApplicationPreviewRendered" in (template / "src/main.tsx").read_text()
    assert "data-agentos-preview-view=" in (template / "src/App.tsx").read_text()
    package = json.loads((template / "package.json").read_text())
    assert package["dependencies"]["@bokijonovm/cursorcrew"] == "0.1.2"
    assert "npm:@bokijonovm/cursorcrew@0.1.2" in (template / "deno.lock").read_text()

    with zipfile.ZipFile(io.BytesIO(sdk_archive(version))) as archive:
        assert "preview-animation.ts" in archive.namelist()
        assert f'identity.sdkVersion !== "{version}"' in archive.read("transport.ts").decode()
        assert not any(name.startswith("cursorcrew-") for name in archive.namelist())
        assert all(re.fullmatch(r"[A-Za-z0-9_-]+[.]ts", name) for name in archive.namelist())
    with zipfile.ZipFile(io.BytesIO(sdk_archive("1.0.0"))) as archive:
        assert "1.0.0" in SUPPORTED_RUNTIME_SDK_VERSIONS
        assert "mod.ts" in archive.namelist()
        assert "preview-animation.ts" not in archive.namelist()


def test_application_development_skill_teaches_incremental_region_contract() -> None:
    prompt = render_application_development({})
    assert "application-development" in prompt and "data-agentos-preview-" not in prompt
    skill, = load_builtin_skills(("application-development",))
    preview = skill.extra_files["rules/preview.md"]["content"]
    assert "data-agentos-preview-view" in preview
    assert "data-agentos-preview-id" in preview
    assert "data-agentos-preview-revision" in preview
    assert "保留 ID" in preview and "只递增受影响区域的版本" in preview
    assert "数据刷新保持版本不变" in preview
    for version in SUPPORTED_RUNTIME_SDK_VERSIONS:
        assert version in preview
