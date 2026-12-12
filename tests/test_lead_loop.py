import asyncio
from types import SimpleNamespace
from uuid import UUID

from harness.app.loop import LoopRound
from harness.domain.context import Context
from runtime.lead_loop import LeadLoopPolicy


def test_lead_load_context_resolves_execution_for_artifacts(monkeypatch) -> None:
    """主 Agent 构造上下文时应使用当前执行体的数据库和身份上下文读取附件。"""
    database = object()
    execution = SimpleNamespace(
        calls=SimpleNamespace(db=database),
        run=SimpleNamespace(workspace_id=7, user_id=11),
    )
    policy = object.__new__(LeadLoopPolicy)
    policy._execution = execution
    policy._configuration = SimpleNamespace(
        round_settings=lambda session: "model-settings",
        llm_attribution=lambda settings: ("openai", "model-name"),
    )
    policy._session = SimpleNamespace()
    policy._turn = SimpleNamespace(id=UUID("b3656d49-9df4-49e7-9a9b-02df191a415a"))
    policy._session_id = 1
    policy._role = SimpleNamespace(
        context=lambda messages, tools: Context(
            instruction=None,
            messages=messages,
            tools=tuple(tools),
        )
    )
    policy._tools = SimpleNamespace(to_specs=lambda: [])
    policy._rounds = 0
    policy._round_started = 0.0

    async def fake_load_messages(self) -> list[dict[str, str]]:
        return [{"role": "user", "content": "请读取附件"}]

    captured: dict[str, object] = {}

    async def fake_load_model_artifacts(
        db: object,
        messages: tuple[object, ...],
        *,
        workspace_id: int | None,
        user_id: int | None,
    ) -> tuple[object, ...]:
        captured.update(
            {
                "db": db,
                "messages": messages,
                "workspace_id": workspace_id,
                "user_id": user_id,
            }
        )
        return messages

    monkeypatch.setattr(LeadLoopPolicy, "_load_messages", fake_load_messages)
    monkeypatch.setattr("runtime.lead_loop.load_model_artifacts", fake_load_model_artifacts)

    request = asyncio.run(policy.load_context(LoopRound(index=0)))

    assert captured["db"] is database
    assert captured["workspace_id"] == 7
    assert captured["user_id"] == 11
    assert request.context.messages[0].text == "请读取附件"
