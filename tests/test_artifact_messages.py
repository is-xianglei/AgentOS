"""附件消息的中立协议测试。"""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from unittest.mock import AsyncMock
from uuid import UUID, uuid7

import pytest

from artifact.service import ArtifactView
from core.errors import AgentException
from harness.adapters.models.anthropic_client import AnthropicClient
from harness.adapters.models.openai_client import OpenAIClient
from harness.domain.messages import ArtifactReference, UserMessage
from runtime import artifact_context


def test_user_message_round_trips_text_and_artifact_reference_without_bytes() -> None:
    artifact = ArtifactReference(
        artifact_id=uuid7(),
        filename="report.png",
        content_type="image/png",
        data=b"private image bytes",
    )
    message = UserMessage(text="请看这张图片", artifacts=(artifact,))

    content = message.to_content()
    restored = UserMessage.from_content(content)

    assert content == [
        {"kind": "text", "text": "请看这张图片"},
        {
            "kind": "artifact",
            "artifact_id": str(artifact.artifact_id),
            "filename": "report.png",
            "content_type": "image/png",
        },
    ]
    assert restored.text == message.text
    assert restored.artifacts == (
        ArtifactReference(
            artifact_id=artifact.artifact_id,
            filename="report.png",
            content_type="image/png",
        ),
    )
    assert b"private image bytes" not in repr(content).encode()


def test_user_message_accepts_attachment_without_text() -> None:
    message = UserMessage(
        text="",
        artifacts=(
            ArtifactReference(
                artifact_id=uuid7(),
                filename="report.pdf",
                content_type="application/pdf",
            ),
        ),
    )

    restored = UserMessage.from_content(message.to_content())

    assert restored.text == ""
    assert len(restored.artifacts) == 1


def test_user_message_rejects_provider_wire_blocks() -> None:
    with pytest.raises(AgentException):
        UserMessage.from_content([{"type": "image", "source": {}}])


def test_provider_encoders_keep_text_and_image_order() -> None:
    artifact = ArtifactReference(
        artifact_id=uuid7(),
        filename="report.png",
        content_type="image/png",
        data=b"image-bytes",
    )
    messages = (UserMessage(text="请识别", artifacts=(artifact,)),)

    anthropic = AnthropicClient._encode_messages(messages)
    openai = OpenAIClient._encode_messages(messages)

    assert anthropic[0]["role"] == "user"
    assert anthropic[0]["content"][0]["text"] == "请识别"
    assert anthropic[0]["content"][2]["type"] == "image"
    assert anthropic[0]["content"][2]["source"]["data"] == "aW1hZ2UtYnl0ZXM="
    assert openai[0]["role"] == "user"
    assert openai[0]["content"][0] == {"type": "text", "text": "请识别"}
    assert openai[0]["content"][2]["type"] == "image_url"
    assert openai[0]["content"][2]["image_url"]["url"].endswith(
        "data:image/png;base64,aW1hZ2UtYnl0ZXM="
    )


@pytest.mark.anyio
async def test_model_artifacts_close_metadata_session_before_downloading_image(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    workspace_id, user_id = uuid7(), uuid7()
    view = ArtifactView(
        id=uuid7(),
        workspace_id=workspace_id,
        owner_user_id=user_id,
        filename="report.png",
        content_type="image/png",
        size=5,
        sha256="digest",
        object_key="report",
        created_at=datetime.now(UTC),
    )
    reference = ArtifactReference(view.id, view.filename, view.content_type)
    message = UserMessage(text="请识别", artifacts=(reference,))
    db = object()
    session_open = False

    @asynccontextmanager
    async def open_session() -> AsyncIterator[object]:
        nonlocal session_open
        session_open = True
        try:
            yield db
        finally:
            session_open = False

    async def read_metadata(
        service: artifact_context.ArtifactService,
        ids: list[UUID],
        workspace: UUID,
        user: UUID,
    ) -> tuple[ArtifactView, ...]:
        assert session_open
        assert service.db is db
        assert ids == [view.id]
        assert (workspace, user) == (workspace_id, user_id)
        return (view,)

    async def download(target: ArtifactView) -> bytes:
        assert not session_open
        assert target == view
        return b"image"

    monkeypatch.setattr(artifact_context, "AsyncSessionLocal", open_session)
    monkeypatch.setattr(artifact_context.ArtifactService, "require_message_references", read_metadata)
    download_image = AsyncMock(side_effect=download)
    monkeypatch.setattr(artifact_context.actions, "read_artifact_bytes", download_image)

    messages = await artifact_context.load_model_artifacts(
        (message, message),
        workspace_id=workspace_id,
        user_id=user_id,
    )

    assert len(messages) == 2
    for resolved in messages:
        assert isinstance(resolved, UserMessage)
        assert resolved.artifacts[0].data == b"image"
    assert reference.data is None
    download_image.assert_awaited_once_with(view)
