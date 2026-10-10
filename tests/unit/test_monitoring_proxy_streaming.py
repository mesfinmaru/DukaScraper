"""Regression tests for the Grafana/Prometheus embedding proxy.

The proxy used to read every upstream response whole before answering. That is
correct for Grafana's dashboards but fatal for a server-sent event stream:
Prometheus' ``/api/v1/notifications/live`` never completes, so the buffered
read sat until the upstream timeout and then answered 502. The embedded
Prometheus page therefore showed a permanent error badge while its charts
loaded fine, and the browser retried the dead stream in a loop.

These tests pin the three things that made that fix work:

* event streams are handed through chunk-by-chunk instead of buffered;
* ordinary responses are still read whole (so framing headers stay sane);
* framing headers are still stripped and absolute ``Location`` headers still
  point back inside the proxy, or the iframe would be blocked or navigate to an
  unreachable in-network hostname.
"""

from __future__ import annotations

import httpx
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from app.api.routes import monitoring_proxy
from app.api.routes.monitoring_proxy import build_proxy_router, issue_embed_token


class _ChunkStream(httpx.AsyncByteStream):
    """Minimal async byte stream so a response can be iterated as it arrives."""

    def __init__(self, chunks: list[bytes]):
        self._chunks = chunks
        self.closed = False

    async def __aiter__(self):
        for chunk in self._chunks:
            yield chunk

    async def aclose(self) -> None:
        self.closed = True


class _StubClient:
    """Stand-in for ``httpx.AsyncClient`` that replays a canned upstream reply."""

    last: "_StubClient | None" = None

    def __init__(self, response: httpx.Response):
        self._response = response
        self.closed = False
        _StubClient.last = self

    def build_request(self, method, url, headers=None, content=None):
        return httpx.Request(method, url, headers=headers, content=content)

    async def send(self, request, stream: bool = False):
        return self._response

    async def aclose(self) -> None:
        self.closed = True


@pytest.fixture
def client(monkeypatch):
    """A TestClient that proxies through a stubbed upstream."""

    def _build(response: httpx.Response) -> TestClient:
        monkeypatch.setattr(
            monitoring_proxy.httpx,
            "AsyncClient",
            lambda *args, **kwargs: _StubClient(response),
        )
        app = FastAPI()
        app.include_router(build_proxy_router("prometheus"))
        return TestClient(app)

    return _build


def _auth() -> dict[str, str]:
    return {"params": {"token": issue_embed_token()}}


def test_event_stream_is_relayed_without_buffering(client):
    """The live-notification stream must answer 200 and stream, not 502."""
    stream = _ChunkStream([b"data: one\n\n", b"data: two\n\n"])
    upstream = httpx.Response(
        200,
        headers={"content-type": "text/event-stream", "cache-control": "no-cache"},
        stream=stream,
    )

    with client(upstream).stream(
        "GET", "/api/v1/notifications/live", **_auth()
    ) as response:
        assert response.status_code == 200
        assert response.headers["content-type"].startswith("text/event-stream")
        body = b"".join(response.iter_bytes())

    assert body == b"data: one\n\ndata: two\n\n"
    # Both the upstream response and its client are released with the stream.
    assert stream.closed is True
    assert _StubClient.last is not None and _StubClient.last.closed is True


def test_ordinary_response_is_still_read_whole(client):
    """Non-streaming replies keep the previous buffered behaviour."""
    upstream = httpx.Response(
        200,
        headers={"content-type": "application/json"},
        content=b'{"status":"success"}',
    )

    response = client(upstream).get("/api/v1/query", **_auth())

    assert response.status_code == 200
    assert response.content == b'{"status":"success"}'
    assert _StubClient.last is not None and _StubClient.last.closed is True


def test_redirect_location_is_rewritten_into_the_proxy(client):
    """An upstream redirect must not send the browser to grafana:3000."""
    upstream = httpx.Response(
        302,
        headers={"location": "http://prometheus:9090/prometheus/query?g0.expr=up"},
    )

    response = client(upstream).get("/graph", **_auth(), follow_redirects=False)

    assert response.status_code == 302
    assert response.headers["location"] == "/prometheus/query?g0.expr=up"


def test_framing_headers_are_stripped(client):
    """X-Frame-Options/CSP and stale lengths must not reach the iframe."""
    upstream = httpx.Response(
        200,
        headers={
            "content-type": "text/html",
            "x-frame-options": "deny",
            "content-security-policy": "frame-ancestors 'none'",
            "content-length": "999",
        },
        content=b"<html></html>",
    )

    response = client(upstream).get("/", **_auth())

    assert "x-frame-options" not in {k.lower() for k in response.headers}
    assert "content-security-policy" not in {k.lower() for k in response.headers}
    assert response.content == b"<html></html>"


def test_missing_embed_token_is_rejected(client):
    """The stream passthrough must not weaken the admin check."""
    upstream = httpx.Response(200, content=b"nope")

    response = client(upstream).get("/api/v1/query")

    assert response.status_code == 401
