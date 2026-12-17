"""应用构建错误输出的结构化解析测试。"""

import pytest

from application.build_diagnostics import ApplicationBuildDiagnostic, parse_build_diagnostics


def test_diagnostic_without_phase_can_be_restored_from_storage() -> None:
    diagnostics = parse_build_diagnostics(None, "build_failed", "", "")
    stored_diagnostic = diagnostics[0].model_dump(mode="json", exclude_none=True)

    assert "phase" not in stored_diagnostic
    assert ApplicationBuildDiagnostic.model_validate(stored_diagnostic) == diagnostics[0]


@pytest.mark.parametrize(
    ("output", "expected_line", "expected_column", "expected_code", "expected_message", "excerpt"),
    [
        (
            "TS2339 [ERROR]: Property 'missing' does not exist on type 'User'.\n"
            "  --> file:///workspace/application/src/App.tsx:12:17\n"
            "   |\n"
            "12 | user.missing\n"
            "   |      ^^^^^^^",
            12,
            17,
            "TS2339",
            "Property 'missing' does not exist on type 'User'.",
            "user.missing",
        ),
        (
            "src/App.tsx:8:3: error TS2322: Type 'string' is not assignable to type 'number'.",
            8,
            3,
            "TS2322",
            "Type 'string' is not assignable to type 'number'.",
            None,
        ),
    ],
)
def test_parse_typescript_diagnostics(
    output: str,
    expected_line: int,
    expected_column: int,
    expected_code: str,
    expected_message: str,
    excerpt: str | None,
) -> None:
    diagnostics = parse_build_diagnostics("checking", "check_failed", "", output)

    assert diagnostics == [
        ApplicationBuildDiagnostic(
            phase="checking",
            stream="stderr",
            message=expected_message,
            path="src/App.tsx",
            line=expected_line,
            column=expected_column,
            code=expected_code,
            excerpt=excerpt,
        ),
    ]


def test_parse_esbuild_diagnostic_from_stdout() -> None:
    output = (
        "✘ [ERROR] Could not resolve './missing'\n"
        "src/App.tsx:4:19:\n"
        "  4 │ import Missing from './missing'\n"
        "    ╵                   ~~~~~~~~~~~"
    )

    diagnostics = parse_build_diagnostics("building_frontend", "build_failed", output, "")

    assert diagnostics == [
        ApplicationBuildDiagnostic(
            phase="building_frontend",
            stream="stdout",
            message="Could not resolve './missing'",
            path="src/App.tsx",
            line=4,
            column=19,
            excerpt="import Missing from './missing'",
        ),
    ]


def test_parse_multiple_errors_and_deduplicate_repeated_output() -> None:
    output = (
        "error: TS2345: First error\n"
        "  --> /workspace/application/src/First.tsx:3:4\n"
        "error: TS2304: Second error\n"
        "  --> /workspace/application/src/Second.tsx:9:2\n"
    )

    diagnostics = parse_build_diagnostics("checking", "check_failed", "", output + output)

    assert len(diagnostics) == 2
    assert [item.path for item in diagnostics] == [
        "src/First.tsx",
        "src/Second.tsx",
    ]


def test_unrecognized_output_returns_bounded_fallback() -> None:
    diagnostics = parse_build_diagnostics(
        "installing_dependencies",
        "install_failed",
        "",
        "warning: retrying\nregistry connection reset",
    )

    assert diagnostics == [
        ApplicationBuildDiagnostic(
            phase="installing_dependencies",
            stream="stderr",
            message="warning: retrying\nregistry connection reset",
        ),
    ]


def test_empty_output_returns_error_code_as_fallback_message() -> None:
    diagnostics = parse_build_diagnostics("checking", "check_failed", "", "")

    assert diagnostics[0].message == "check_failed"


def test_terminal_deno_summary_uses_fallback_message() -> None:
    diagnostics = parse_build_diagnostics(
        "checking",
        "check_failed",
        "",
        "error: Type checking failed.\n",
        message="应用类型检查失败",
    )

    assert diagnostics[0].message == "应用类型检查失败"


def test_diagnostics_are_limited_to_twenty_entries() -> None:
    output = "\n".join(f"error: TS{2300 + index}: error {index}" for index in range(25))

    diagnostics = parse_build_diagnostics("checking", "check_failed", "", output)

    assert len(diagnostics) == 20


@pytest.mark.parametrize(
    ("code", "message"),
    [
        ("builtin:vite-transform", "Unexpected token"),
        ("UNRESOLVED_IMPORT", "Could not resolve './missing' in src/main.tsx"),
    ],
)
def test_parse_vite_8_rolldown_code_frames(code: str, message: str) -> None:
    output = (
        "✗ Build failed in 67ms\n"
        "error during build:\n"
        "  Build failed with 1 error:\n\n"
        f"  [{code}] {message}\n"
        "     ╭─[ src/main.tsx:1:18 ]\n"
        "     │\n"
        "   1 │ export const x = ;\n"
        "     │                  ┬\n"
        "  ───╯\n"
    )

    diagnostics = parse_build_diagnostics("building_frontend", "build_failed", "", output)

    assert diagnostics == [
        ApplicationBuildDiagnostic(
            phase="building_frontend",
            stream="stderr",
            message=message,
            path="src/main.tsx",
            line=1,
            column=18,
            code=code,
            excerpt="export const x = ;",
        ),
    ]


def test_parse_rollup_file_prefix() -> None:
    output = (
        'src/App.tsx (5:7): "missing" is not exported by "src/utils.ts".\n'
        'file: /workspace/application/src/App.tsx:5:7\n\n'
        '5: import missing from "./utils";\n'
        '          ^'
    )

    diagnostics = parse_build_diagnostics("building_frontend", "build_failed", "", output)

    assert diagnostics[0].path == "src/App.tsx"
    assert (diagnostics[0].line, diagnostics[0].column) == (5, 7)


@pytest.mark.parametrize(
    "location",
    [
        "/other/application/src/App.tsx:1:2",
        "/other/workspace/application/src/App.tsx:1:2",
        "file://host/workspace/application/src/App.tsx:1:2",
        "/workspace/application/../src/App.tsx:1:2",
        "file:///workspace/application/%2e%2e/src/App.tsx:1:2",
        "file:///workspace/application/node_modules/test/index.js:1:2",
        r"C:\workspace\application\src\App.tsx:1:2",
        "https://example.test/src/App.tsx:1:2",
        "src/App.tsx:1:1234567890",
    ],
)
def test_reject_paths_outside_application_and_overlong_locations(location: str) -> None:
    output = f"TS2304 [ERROR]: Cannot find name 'missing'.\n  at {location}\n"

    diagnostics = parse_build_diagnostics("checking", "check_failed", "", output)

    assert [(item.path, item.line, item.column) for item in diagnostics] == [(None, None, None)]


def test_malformed_file_url_does_not_discard_diagnostics() -> None:
    output = (
        "TS2304 [ERROR]: Cannot find name 'missing'.\n"
        "    at file://[invalid/workspace/application/src/main.ts:1:7\n"
        "TS2322 [ERROR]: Type mismatch.\n"
        "    at file:///workspace/application/src/main.ts:4:5\n"
    )

    diagnostics = parse_build_diagnostics("checking", "check_failed", "", output)

    assert [(item.code, item.message, item.path) for item in diagnostics] == [
        ("TS2304", "Cannot find name 'missing'.", None),
        ("TS2322", "Type mismatch.", "src/main.ts"),
    ]


def test_fallback_removes_control_sequences_and_redacts_credentials() -> None:
    output = (
        "\x1b[31mregistry connection refused\x00\x1b[0m\n"
        "https://user:private@example.test/packages?token=other-private\n"
        "\x1b]8;;https://secret.test\x07request failed\x1b]8;;\x07"
    )

    diagnostics = parse_build_diagnostics("installing_dependencies", "install_failed", "", output)

    assert diagnostics[0].message == (
        "registry connection refused\n"
        "https://[已隐藏]@example.test/packages?token=[已隐藏]\n"
        "request failed"
    )


def test_parse_deno_file_url_with_private_workspace_prefix() -> None:
    diagnostics = parse_build_diagnostics(
        "checking",
        "check_failed",
        "",
        "TS2322 [ERROR]: Type mismatch.\n"
        "    at file:///private/workspace/application/src/main.ts:1:7\n",
    )

    assert diagnostics[0].path == "src/main.ts"
    assert (diagnostics[0].line, diagnostics[0].column) == (1, 7)
