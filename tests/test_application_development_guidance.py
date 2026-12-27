"""开发、规划和独立验收按各自的工作区边界接收工程说明。"""

import re

import pytest

from application.definition import UICommandDefinition
from harness.domain.prompts.subagents import APPLICATION_VERIFICATION_HINT, VERIFICATION_PROMPT
from runtime.lead_context import lead_role
from session.models import APPLICATION_DEVELOPMENT_KIND, APPLICATION_RUNTIME_KIND
from skill.actions import load_builtin_skills
from skill.bundle import SkillBundle
from tests.test_execution_context_tools import _Turn


@pytest.fixture
def development_skill() -> SkillBundle:
    skill, = load_builtin_skills(("application-development",))
    return skill


@pytest.mark.parametrize(
    ("kind", "plan"),
    [
        (APPLICATION_DEVELOPMENT_KIND, None),
        (APPLICATION_DEVELOPMENT_KIND, ""),
        (APPLICATION_RUNTIME_KIND, None),
        (APPLICATION_RUNTIME_KIND, ""),
        (None, None),
        (None, ""),
    ],
)
def test_only_draft_context_points_to_platform_skill_and_template(
    monkeypatch: pytest.MonkeyPatch, kind: str | None, plan: str | None,
) -> None:
    turn = _Turn(monkeypatch)
    config = turn.configure(kind, None)
    role = lead_role(turn.session, config, skills_catalog="", memory=None, active_plan=plan)
    context = role.context((), config.tools_for_mode(plan is not None).to_specs())
    prompt = "\n".join(block.text for block in context.instruction)
    final = "\n".join(block.text for block in role.final_context(()).instruction)
    for detail in ("deno install", "deno task check", "connectApplicationRuntime"):
        assert detail not in prompt and detail not in final
    assert "application-development" not in final
    if kind != APPLICATION_DEVELOPMENT_KIND:
        assert "application-development" not in prompt and "ui_skill.examples" not in prompt
        return

    assert 'Skill(name="application-development")' in prompt and "SkillResource" in prompt
    assert "template_version" in prompt and "runtime_sdk_version" in prompt
    assert "ui_skill.examples" in prompt and "先用 Read" in prompt
    if plan is None:
        assert "自动准备依赖" in prompt and "本地挂载点" in prompt
        assert "不能修改保护文件" in prompt and "版本冲突" in prompt
        assert "无未保存改动" in prompt and "verification" in prompt
    else:
        assert "不更新编辑基线" in prompt and "application_save_draft" not in prompt


def test_development_skill_index_covers_all_resources(development_skill: SkillBundle) -> None:
    links = re.findall(r"\]\(([^)]+)\)", development_skill.parsed.body)
    assert set(links) == development_skill.extra_files.keys()
    assert "rules/verification.md" in links and "rules/ontology.md" in links


def test_filter_form_works_without_native_submission(development_skill: SkillBundle) -> None:
    forms = development_skill.extra_files["rules/forms.md"]["content"]
    assert "allow-forms" in forms and "preventDefault()" in forms
    assert "form-action 'none'" in forms
    example = development_skill.extra_files["examples/filter-form.tsx"]["content"]
    assert "<form" not in example and 'type="submit"' not in example
    assert 'role="form"' in example and 'type="button"' in example
    assert "onKeyDown" in example and "isComposing" in example


def test_development_skill_covers_dependency_and_build_failures(
    development_skill: SkillBundle,
) -> None:
    dependencies = development_skill.extra_files["rules/dependencies.md"]["content"]
    assert "自动准备依赖" in dependencies and "下次 Bash" in dependencies
    assert "package.json" in dependencies and "deno.lock" in dependencies
    assert "不要换用 npm install" in dependencies and "不另套 timeout" in dependencies
    assert "退出码" in dependencies and "deno install --frozen" in dependencies
    assert "deno task check" in dependencies and "deno task build" in dependencies


def test_development_skill_covers_first_load_and_clearing_filters(
    development_skill: SkillBundle,
) -> None:
    runtime = development_skill.extra_files["rules/runtime.md"]["content"]
    assert "connectApplicationRuntime" in runtime and "@agentos/application-runtime" in runtime
    assert "invalid_payload" in runtime and "filters: undefined" in runtime
    assert "首次加载" in runtime and "清空筛选" in runtime
    for example in ("examples/object-list.ts", "examples/aggregate.ts"):
        code = development_skill.extra_files[example]["content"]
        assert "if (Object.keys(filters).length > 0) query.filters = filters" in code


def test_page_command_example_matches_declared_schema(development_skill: SkillBundle) -> None:
    guide = development_skill.extra_files["rules/interaction.md"]["content"]
    declaration, = re.findall(r"```json\n(.*?)\n```", guide, re.DOTALL)
    command = UICommandDefinition.model_validate_json(declaration)
    example = development_skill.extra_files["examples/ui-command.ts"]["content"]
    assert command.name in example
    for view in command.input_schema["properties"]["view"]["enum"]:
        assert view in example


def test_application_verification_guidance_is_specific_to_saved_copy() -> None:
    assert "/workspace/application" not in VERIFICATION_PROMPT
    assert "/workspace/application" in APPLICATION_VERIFICATION_HINT
    assert "已保存草稿" in APPLICATION_VERIFICATION_HINT
    assert "源码只读" in APPLICATION_VERIFICATION_HINT
    assert "deno task check" in APPLICATION_VERIFICATION_HINT
    assert "deno task build" in APPLICATION_VERIFICATION_HINT
