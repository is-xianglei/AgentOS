"""附件消息的中立协议测试。"""

import pytest

from core.errors import AgentException
from harness.adapters.models.anthropic_client import AnthropicClient
from harness.adapters.models.openai_client import OpenAIClient
from harness.domain.messages import ArtifactReference, UserMessage


def test_user_message_round_trips_text_and_artifact_reference_without_bytes() -> None:
    artifact = ArtifactReference(
        artifact_id="b3656d49-9df4-49e7-9a9b-02df191a415a",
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
            "artifact_id": artifact.artifact_id,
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
                artifact_id="b3656d49-9df4-49e7-9a9b-02df191a415a",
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
        artifact_id="b3656d49-9df4-49e7-9a9b-02df191a415a",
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
