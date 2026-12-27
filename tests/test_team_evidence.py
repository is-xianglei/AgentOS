"""团队验收只认原始交付中的独立判定，不从自然语言猜测审查结论。"""

from uuid import uuid4

import pytest
from pydantic import ValidationError

from harness.domain.collaboration import (
    AcceptanceDecision,
    Assignment,
    Collaboration,
    MemberDecision,
    TeamAcceptance,
    report_excerpt,
)
from harness.domain.prompts.team import (
    render_acceptance_request,
    render_assignment_task,
    render_team_assignment,
)
from harness.domain.team_evidence import has_code_patch

_PASS = '{"verdict":"passed","evidence":"空集合返回总数 0。"}'
_REWORK = '{"verdict":"needs_changes","evidence":"空集合返回 NaN。"}'
_UNCERTAIN = '{"verdict":"inconclusive","evidence":"缺少空集合测试记录。"}'
_REVIEWER = Assignment(
    agent_id=uuid4(), name="测试", role="质量", stage="review", status="succeeded",
    task="核对总数", acceptance="空集合总数为零", report="此前的摘要",
)
_STATE = Collaboration(team_name="研发", phase="integrating", note="", members=(_REVIEWER,))


@pytest.mark.parametrize("fields", [{}, {"answer_supported": "true"}, {"answer_supported": 1}])
def test_support_for_the_answer_requires_an_explicit_boolean(fields: dict[str, object]) -> None:
    with pytest.raises(ValidationError, match="answer_supported"):
        TeamAcceptance.model_validate({"decisions": [], **fields})


def test_acceptance_distinguishes_missing_deliveries_and_reviewed_builds() -> None:
    build_id = uuid4()
    reviewer = _REVIEWER.model_copy(update={"review_build_id": build_id})
    missing = Assignment(
        agent_id=uuid4(), name="研发", role="开发", status="failed", task="补充缺失字段",
    )
    state = _STATE.model_copy(update={"members": (missing, reviewer), "build_id": build_id})
    reports = {reviewer.assignment_id: _PASS}
    prompt = render_acceptance_request(state, reports, "已全部完成", "")
    assert "研发 未交付（failed）" in prompt and missing.task in prompt
    assert "交付编号 1" not in prompt
    assert f"交付编号 2（review，复核构建 {build_id}）" in prompt
    assert "候选答复：已全部完成" in prompt


@pytest.mark.parametrize(
    ("report", "summary", "passed"),
    [
        (_PASS, "审查通过。空集合返回总数 0。", True),
        (_REWORK, "需修复。空集合返回 NaN。", False),
        (_UNCERTAIN, "证据不足。缺少空集合测试记录。", False),
    ],
)
def test_review_requires_current_mailbox_receipt(
    report: str, summary: str, passed: bool,
) -> None:
    decision = MemberDecision(seat=1, decision="accepted", reason="已纳入结果")
    acceptance = TeamAcceptance(decisions=[decision], answer_supported=True)
    state = acceptance.apply(_STATE)
    reports = {_REVIEWER.assignment_id: report}
    assert acceptance.reviews_passed(state, reports) is passed
    assert not acceptance.reviews_passed(state, {"过期任务": _PASS})
    assert report_excerpt(report, review=True) == summary
    prompt = render_acceptance_request(state, reports, "答复", "")
    assert report in prompt and "review" in prompt
    assert _REVIEWER.report not in prompt


@pytest.mark.parametrize("decision", ["partial", "rejected"])
def test_adoption_must_confirm_the_review(decision: AcceptanceDecision) -> None:
    item = MemberDecision(seat=1, decision=decision, reason="缺少证据")
    acceptance = TeamAcceptance(decisions=[item], answer_supported=True)
    assert not acceptance.reviews_passed(acceptance.apply(_STATE), {_REVIEWER.assignment_id: _PASS})


@pytest.mark.parametrize(
    "report",
    [
        "审查通过，已核实。",
        "审查通过不了，需修改",
        '{"verdict":"passed","evidence":" "}',
        r'{"verdict":"passed","evidence":"\u0000"}',
        '{"evidence":"passed"}',
        '{"verdict":"passed","evidence":"可靠","extra":true}',
        '{"verdict":"needs_changes","verdict":"passed","evidence":"矛盾"}',
        '{"verdict":"unknown","evidence":"通过"}',
        f"```json\n{_PASS}\n```",
    ],
)
def test_invalid_review_is_not_inferred_from_text(report: str) -> None:
    item = MemberDecision(seat=1, decision="accepted", reason="已采纳")
    acceptance = TeamAcceptance(decisions=[item], answer_supported=True)
    receipts = {_REVIEWER.assignment_id: report}
    assert not acceptance.reviews_passed(acceptance.apply(_STATE), receipts)
    assert report_excerpt(report, review=True) == "未取得有效的审查结论。"


def test_each_reviewer_must_independently_confirm_the_result() -> None:
    other = _REVIEWER.model_copy(update={"assignment_id": str(uuid4()), "name": "复查"})
    state = _STATE.model_copy(update={"members": (_REVIEWER, other)})
    decisions = [
        MemberDecision(seat=2, decision="accepted", reason="已采纳"),
        MemberDecision(seat=1, decision="accepted", reason="已采纳"),
    ]
    acceptance = TeamAcceptance(decisions=decisions, answer_supported=True)
    state = acceptance.apply(state)
    receipts = {_REVIEWER.assignment_id: _PASS, other.assignment_id: _UNCERTAIN}
    assert not acceptance.reviews_passed(state, receipts)
    receipts[other.assignment_id] = _PASS
    assert acceptance.reviews_passed(state, receipts)


def test_reviewer_receives_same_contract_in_role_and_assignment() -> None:
    role = render_team_assignment("研发", _REVIEWER, read_only=True)
    task = render_assignment_task(_REVIEWER, patch=True)
    for text in (role, task):
        assert all(key in text for key in ("verdict", "evidence", "passed", "needs_changes"))
        assert "inconclusive" in text and "首行" not in text


@pytest.mark.parametrize(
    "report",
    [
        "```diff\n--- a/index.ts\n+++ b/index.ts\n@@ -1 +1 @@\n-old\n+new\n```",
        "说明\n```js\n42\n```\n```DIFF \t\r\n--- /dev/null\r\n+++ b/a\r\n+new\r\n```",
    ],
)
def test_patch_in_a_closed_diff_block(report: str) -> None:
    assert has_code_patch(report)


@pytest.mark.parametrize(
    "report",
    [
        None,
        "```diff\n--- a/a\n+++ b/a\n+new",
        "```diff\n--- a/a\n+++ b/a\n```\n```diff\n+new\n```",
        "```diff\n--- a/a\n+++ b/a\n+ \n```",
        "```text\n--- a/a\n+++ b/a\n+new\n```",
        "```diff\n+++ b/a\n--- a/a\n+new\n```",
    ],
)
def test_partial_or_unrelated_code_is_not_a_patch(report: str | None) -> None:
    assert not has_code_patch(report)
