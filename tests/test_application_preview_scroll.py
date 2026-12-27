"""预览页面接入宿主滚动条时保留制品内容、SPA 基址和沙箱约束。"""

from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from api import deps
from application import preview, preview_api


@pytest.fixture
def client(monkeypatch: pytest.MonkeyPatch) -> TestClient:
    app = FastAPI()
    app.include_router(preview_api.router)
    app.dependency_overrides[deps.get_db] = object
    artifact = SimpleNamespace(entrypoint="index.html", published=False)
    monkeypatch.setattr(preview, "resolve_preview_ticket", AsyncMock(return_value=artifact))
    return TestClient(app)


@pytest.mark.parametrize("fallback", [True, False])
def test_only_iframe_html_includes_scroll_script(
    client: TestClient, monkeypatch: pytest.MonkeyPatch, fallback: bool
) -> None:
    html = b'<html><head></head><body><div id="root"></div></body></html>'
    file = preview.PreviewFile(html, "text/html", used_entrypoint_fallback=fallback)
    monkeypatch.setattr(preview, "read_preview_member", AsyncMock(return_value=file))
    url = "/preview/test/orders" if fallback else "/preview/test/index.html"
    response = client.get(url, headers={"Sec-Fetch-Dest": "iframe", "Accept": "text/html"})

    assert response.status_code == 200
    assert response.headers["referrer-policy"] == "no-referrer"
    assert response.content.count(b"agentos:preview-scroll-connect") == 1
    assert response.content.count(b"agentos:preview-selection-connect") == 1
    assert b'<div id="root"></div>' in response.content
    assert (b'<base href="/preview/test/">' in response.content) == fallback
    original = client.get(url).content
    assert b"agentos:preview-scroll-connect" not in original
    assert b"agentos:preview-selection-connect" not in original


@pytest.mark.parametrize("published", [False, True])
def test_form_events_allowed_but_native_submission_blocked(
    client: TestClient, monkeypatch: pytest.MonkeyPatch, published: bool,
) -> None:
    artifact = SimpleNamespace(entrypoint="index.html", published=published)
    monkeypatch.setattr(preview, "resolve_preview_ticket", AsyncMock(return_value=artifact))
    file = preview.PreviewFile(b"<form><button>Submit</button></form>", "text/html")
    monkeypatch.setattr(preview, "read_preview_member", AsyncMock(return_value=file))
    response = client.get("/preview/test/index.html", headers={"Sec-Fetch-Dest": "iframe"})
    assert response.status_code == 200
    assert response.headers["content-security-policy"] == (
        "sandbox allow-scripts allow-forms; form-action 'none'"
    )


def test_published_iframe_does_not_include_picker(
    client: TestClient, monkeypatch: pytest.MonkeyPatch,
) -> None:
    artifact = SimpleNamespace(entrypoint="index.html", published=True)
    monkeypatch.setattr(preview, "resolve_preview_ticket", AsyncMock(return_value=artifact))
    file = preview.PreviewFile(b"<html><body>Published</body></html>", "text/html")
    monkeypatch.setattr(preview, "read_preview_member", AsyncMock(return_value=file))
    response = client.get("/preview/test/index.html", headers={"Sec-Fetch-Dest": "iframe"})
    assert response.content.count(b"agentos:preview-scroll-connect") == 1
    assert b"agentos:preview-selection-connect" not in response.content


def test_assets_are_served_verbatim(client: TestClient, monkeypatch: pytest.MonkeyPatch) -> None:
    file = preview.PreviewFile(b'const end = "</body>"', "text/javascript")
    monkeypatch.setattr(preview, "read_preview_member", AsyncMock(return_value=file))
    response = client.get("/preview/test/app.js", headers={"Sec-Fetch-Dest": "iframe"})
    assert response.content == file.content
