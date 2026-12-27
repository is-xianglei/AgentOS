"""用平台实际装载的本体建模指南验证资源链接和四种出图示例。"""

import re

from ontology.exploration import diagrams
from ontology.exploration.tools import ShowDiagramInput
from skill.actions import load_builtin_skills


def test_modeling_skill_links_match_bundled_resources() -> None:
    skill, = load_builtin_skills(("ontology-modeling",))
    links = re.findall(r"\]\(([^)]+)\)", skill.parsed.body)
    assert set(links) == set(skill.extra_files) == {
        "references/modeling.md",
        "references/diagrams.md",
        "references/review.md",
    }
    for path in links:
        assert skill.extra_files[path]["content"].strip(), path


def test_diagram_examples_render_the_documented_business_cases() -> None:
    skill, = load_builtin_skills(("ontology-modeling",))
    guide = skill.extra_files["references/diagrams.md"]["content"]
    examples = re.findall(r"\|\s*`(\{[^`]+\})`\s*\|", guide)
    assert len(examples) == 4

    status = {
        "name": "status", "display_name": "状态", "type_hint": "enum",
        "enum": ["待审", "已批准"],
    }
    canvas = {
        "objects": [
            {
                "name": "claim", "display_name": "报销单", "attributes": [status],
                "relations": [{"target": "明细", "cardinality": "one-to-many"}],
            },
            {"name": "明细"},
        ],
        "behaviors": [
            {"name": "撤回", "object": "claim", "from_state": "已批准", "to_state": "待审"},
        ],
        "processes": [{
            "name": "报销审批",
            "steps": [{"seq": 1, "name": "填写"}, {"seq": 2, "name": "复核"}],
            "branches": [{"from_step": 2, "to_step": 1, "condition": "驳回"}],
        }],
        "scenarios": [{
            "name": "报销复核", "actors": ["申请人", "审核人"], "steps": ["核对明细"],
        }],
    }
    rendered = {}
    for example in examples:
        args = ShowDiagramInput.model_validate_json(example, extra="forbid")
        assert args.kind == "er" or args.name
        rendered[args.kind] = diagrams.render(canvas, args.kind, args.name)

    assert '"报销单" ||--o{ "明细"' in rendered["er"]
    assert 'S2 -->|"驳回"| S1' in rendered["flow"]
    fenced = re.findall(r"^```mermaid\n(.*?)\n```$", guide, re.MULTILINE | re.DOTALL)
    assert fenced == [rendered["flow"]]
    assert "s2 --> s1 : 撤回" in rendered["state"]
    assert "participant P1 as 申请人" in rendered["sequence"]
    assert "participant P2 as 审核人" in rendered["sequence"]
    assert "Note over P1: 核对明细" in rendered["sequence"]
