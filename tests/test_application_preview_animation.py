"""使用本地模板的 Vite、CursorCrew 和无头 Chrome 验证真实的浏览器布局。"""

import json
import re
import shutil
import subprocess
from pathlib import Path

import pytest

from application.actions import TEMPLATE_ROOT


@pytest.fixture(scope="module")
def preview_player(tmp_path_factory: pytest.TempPathFactory) -> tuple[str, Path]:
    frontend = TEMPLATE_ROOT / "frontend-template"
    node = shutil.which("node")
    if not node or not (frontend / "node_modules/@bokijonovm/cursorcrew").is_dir():
        pytest.skip("浏览器预览测试需要 Node 和已安装依赖的工程模板")
    chrome = shutil.which("google-chrome") or shutil.which("chromium")
    if not chrome:
        chrome = "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome"
    if not Path(chrome).is_file():
        pytest.skip("浏览器预览测试需要 Chrome 或 Chromium")

    path = tmp_path_factory.mktemp("preview")
    version = json.loads((TEMPLATE_ROOT / "manifest.json").read_text())["runtime_sdk_version"]
    entry = TEMPLATE_ROOT / "application-runtime-sdk" / version / "preview-animation.ts"
    build = """
        import {build} from "vite";
        import {resolve} from "node:path";
        const [, entry, outDir] = process.argv;
        const alias = {
          "@bokijonovm/cursorcrew": resolve("node_modules/@bokijonovm/cursorcrew/dist/index.js"),
        };
        const lib = {entry, name: "Preview", formats: ["iife"], fileName: () => "sdk.js"};
        await build({configFile: false, resolve: {alias}, build: {lib, outDir}});
    """
    command = [node, "--input-type=module", "-e", build, str(entry), str(path)]
    subprocess.run(command, cwd=frontend, check=True, timeout=30)
    page = path / "preview.html"
    shutil.copyfile(Path(__file__).parent / "fixtures/preview-animation.html", page)
    return chrome, page


@pytest.mark.parametrize("mode", ["follow", "manual", "reduced"])
def test_preview_follows_crew_only_until_user_takes_over(
    preview_player: tuple[str, Path], tmp_path: Path, mode: str,
) -> None:
    chrome, page = preview_player
    command = [
        chrome, "--headless", "--no-first-run", "--disable-background-networking",
        "--disable-sync", "--disable-extensions", f"--user-data-dir={tmp_path / 'profile'}",
        "--dump-dom", "--virtual-time-budget=20000", f"{page.as_uri()}#{mode}",
    ]
    output = subprocess.run(command, capture_output=True, text=True, timeout=30, check=True)
    match = re.search(r"<body>\s*(\{.*?\})\s*</body>", output.stdout)
    assert match, "播放器异常，未能在时限内完成"
    result = json.loads(match[1])
    assert result["clean"] and result["untouched"] and result["outer"] == 0
    if mode == "reduced":
        assert result["ids"] == [] and result["agents"] == result["top"] == 0
        return

    assert result["ids"] == ["orders"] and result["agents"] == 6
    assert result["steps"] > 3
    if mode == "manual":
        assert result["status"] == "cancelled" and result["top"] == 15
    else:
        assert result["status"] == "completed"
        assert result["visible"] and result["edgeLabel"]
        assert result["top"] == result["max"] > 800
        assert result["early"] < 320 and not result["reversed"]
