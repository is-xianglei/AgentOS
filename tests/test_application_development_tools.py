"""验证应用开发工具的源码路径保护与 ZIP 读取边界。"""

import io
import zipfile

import pytest

from core.errors import AgentException
from harness.adapters.tools.builtin.application_development import (
    _checked_path,
    _read_archive,
)


def source_zip(files: dict[str, bytes]) -> bytes:
    stream = io.BytesIO()
    with zipfile.ZipFile(stream, "w") as archive:
        for path, content in files.items():
            archive.writestr(path, content)
    return stream.getvalue()


@pytest.mark.parametrize(
    "path",
    ["deno.json", "deno.json/child.ts", "src/main.tsx", "src/main.tsx/child.ts", "src"],
)
def test_checked_path_rejects_protected_files_and_overlapping_paths(path: str) -> None:
    with pytest.raises(AgentException) as error:
        _checked_path(path, ("deno.json", "src/main.tsx"))

    assert error.value.status_code == 403
    assert error.value.error_code == "application_file_protected"


def test_checked_path_accepts_mutable_sibling() -> None:
    assert _checked_path("src/App.tsx", ("deno.json", "src/main.tsx")) == "src/App.tsx"


def test_read_archive_filters_pinned_protected_files() -> None:
    archive = source_zip(
        {
            "package.json": b"{}",
            "deno.json": b"{\"tasks\":{}}",
            "src/main.tsx": b"protected entrypoint",
            "src/App.tsx": b"export default function App() {}",
        }
    )

    assert _read_archive(archive, ("deno.json", "src/main.tsx")) == {
        "package.json": b"{}",
        "src/App.tsx": b"export default function App() {}",
    }


def test_read_archive_filters_protected_path_conflicts() -> None:
    archive = source_zip(
        {
            "package.json": b"{}",
            "src/main.tsx/child.ts": b"must not become an alternate protected entrypoint",
            "src/App.tsx": b"export default function App() {}",
        }
    )

    assert _read_archive(archive, ("src/main.tsx",)) == {
        "package.json": b"{}",
        "src/App.tsx": b"export default function App() {}",
    }
