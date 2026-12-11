"""附件解析与按需读取的纯单元测试。"""

import io

from artifact.reader import MarkItDownArtifactReader, ParsedArtifact


def test_parse_delegates_conversion_to_markitdown(monkeypatch) -> None:
    class FakeConverter:
        def convert_stream(self, stream: io.BytesIO, *, stream_info):
            assert stream.read() == b"document"
            assert stream_info.extension == ".docx"
            assert stream_info.filename == "report.docx"
            assert stream_info.mimetype == (
                "application/vnd.openxmlformats-officedocument.wordprocessingml.document"
            )

            class Result:
                markdown = "  parsed text  "

            return Result()

    monkeypatch.setattr("artifact.reader.MarkItDown", FakeConverter)
    parsed = MarkItDownArtifactReader().parse(
        b"document",
        filename="report.docx",
        content_type="application/vnd.openxmlformats-officedocument.wordprocessingml.document",
    )

    assert parsed.markdown == "parsed text"
    assert parsed.extension == "docx"


def test_plain_document_slice_uses_character_offsets() -> None:
    parsed = ParsedArtifact(markdown="abcdefghij", extension="pdf")

    content, total = MarkItDownArtifactReader.slice(
        parsed,
        offset=3,
        limit=4,
        sheet=None,
        slide=None,
    )

    assert content == "defg"
    assert total == 10


def test_excel_slice_selects_one_sheet() -> None:
    parsed = ParsedArtifact(
        markdown="## Summary\nfirst\n## Details\nsecond",
        extension="xls",
        sheets=("Summary", "Details"),
    )

    content, total = MarkItDownArtifactReader.slice(
        parsed,
        offset=0,
        limit=100,
        sheet="Details",
        slide=None,
    )

    assert content == "## Details\nsecond"
    assert total == len(content)


def test_presentation_slice_selects_one_slide() -> None:
    parsed = ParsedArtifact(
        markdown=(
            "<!-- Slide number: 1 -->\nfirst\n"
            "<!-- Slide number: 2 -->\nsecond"
        ),
        extension="pptx",
        slides=(1, 2),
    )

    content, total = MarkItDownArtifactReader.slice(
        parsed,
        offset=0,
        limit=100,
        sheet=None,
        slide=2,
    )

    assert content == "second"
    assert total == len(content)


def test_structured_document_without_selector_returns_directory_only() -> None:
    parsed = ParsedArtifact(
        markdown="## Summary\nfirst\n## Details\nsecond",
        extension="xlsx",
        sheets=("Summary", "Details"),
    )

    content, total = MarkItDownArtifactReader.slice(
        parsed,
        offset=0,
        limit=100,
        sheet=None,
        slide=None,
    )

    assert content == ""
    assert total == 0
