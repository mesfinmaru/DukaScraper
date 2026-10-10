"""Unit tests: crawler outbound-connectivity preflight.

Covers the probe service, the /system/connectivity endpoint contract, and the
job-submission guard that refuses a crawl when the host has no uplink.
"""

from __future__ import annotations

import pytest
from fastapi import HTTPException
from fastapi.testclient import TestClient

from app.services import connectivity_service as conn


@pytest.fixture(autouse=True)
def _reset_cache():
    conn.reset_connectivity_cache()
    yield
    conn.reset_connectivity_cache()


class TestParseTarget:
    def test_plain_host_port(self):
        assert conn._parse_target("1.1.1.1:443") == ("1.1.1.1", 443)

    def test_scheme_and_path_are_stripped(self):
        assert conn._parse_target("tcp://dns.google:53/some/path") == ("dns.google", 53)

    def test_missing_port_is_rejected(self):
        assert conn._parse_target("1.1.1.1") is None

    def test_non_numeric_port_is_rejected(self):
        assert conn._parse_target("host:https") is None

    def test_blank_is_rejected(self):
        assert conn._parse_target("   ") is None


class TestProbe:
    async def test_all_targets_reachable_is_online(self, monkeypatch):
        async def _ok(host, port, timeout):
            return 12.6

        monkeypatch.setattr(conn, "_tcp_probe", _ok)
        result = await conn.check_outbound_connectivity(force=True)
        assert result.online is True
        assert result.latency_ms == 13
        assert result.checked_target == "1.1.1.1:443"

    async def test_all_targets_fail_is_offline(self, monkeypatch):
        async def _fail(host, port, timeout):
            return None

        monkeypatch.setattr(conn, "_tcp_probe", _fail)
        result = await conn.check_outbound_connectivity(force=True)
        assert result.online is False
        assert result.error and "No outbound internet" in result.error

    async def test_one_reachable_target_is_enough(self, monkeypatch):
        calls = {"n": 0}

        async def _sometimes(host, port, timeout):
            calls["n"] += 1
            return 5.0 if calls["n"] == 2 else None

        monkeypatch.setattr(conn, "_tcp_probe", _sometimes)
        result = await conn.check_outbound_connectivity(force=True)
        assert result.online is True
        assert result.checked_target == "8.8.8.8:443"

    async def test_cache_is_reused_and_force_bypasses_it(self, monkeypatch):
        calls = {"n": 0}

        async def _count(host, port, timeout):
            calls["n"] += 1
            return 3.0

        monkeypatch.setattr(conn, "_tcp_probe", _count)
        await conn.check_outbound_connectivity(force=True)
        first = calls["n"]
        assert first > 0

        await conn.check_outbound_connectivity()  # cached
        assert calls["n"] == first

        await conn.check_outbound_connectivity(force=True)  # bypass
        assert calls["n"] > first

    async def test_disabled_check_always_online(self, monkeypatch):
        monkeypatch.setattr(conn.settings, "CONNECTIVITY_CHECK_ENABLED", False)
        result = await conn.check_outbound_connectivity(force=True)
        assert result.online is True
        assert result.error is None

    async def test_no_targets_configured_fails_open(self, monkeypatch):
        monkeypatch.setattr(conn.settings, "CONNECTIVITY_PROBE_TARGETS", [])
        result = await conn.check_outbound_connectivity(force=True)
        assert result.online is True
        assert result.error and "target" in result.error.lower()


class TestEndpoint:
    def test_connectivity_route_returns_result(self, monkeypatch):
        from app.main import app
        from app.security import auth as security_auth

        async def _fake_user():
            return {
                "user_id": "USR1",
                "role": "admin",
                "is_active": True,
                "email_verified": True,
            }

        async def _offline(*, force: bool = False):
            return conn.ConnectivityResult(
                online=False,
                latency_ms=None,
                checked_target=None,
                checked_at=123,
                error="no uplink",
            )

        monkeypatch.setattr("app.api.routes.system.check_outbound_connectivity", _offline)
        app.dependency_overrides[security_auth.get_current_user] = _fake_user
        try:
            client = TestClient(app, raise_server_exceptions=False)
            response = client.get("/api/v1/system/connectivity")
        finally:
            app.dependency_overrides.pop(security_auth.get_current_user, None)

        assert response.status_code == 200
        body = response.json()
        assert body["online"] is False
        assert body["error"] == "no uplink"

    def test_connectivity_requires_auth(self):
        from app.main import app

        client = TestClient(app, raise_server_exceptions=False)
        response = client.get("/api/v1/system/connectivity")
        assert response.status_code == 401


class TestSubmissionGuard:
    async def test_guard_raises_503_when_offline(self, monkeypatch):
        from app.pipeline import main as pipeline_main

        async def _offline(*, force: bool = False):
            return conn.ConnectivityResult(
                online=False,
                latency_ms=None,
                checked_target=None,
                checked_at=0,
                error="no uplink",
            )

        monkeypatch.setattr(pipeline_main, "check_outbound_connectivity", _offline)
        with pytest.raises(HTTPException) as exc:
            await pipeline_main._require_outbound_internet()
        assert exc.value.status_code == 503
        assert "internet connection" in exc.value.detail.lower()

    async def test_guard_passes_when_online(self, monkeypatch):
        from app.pipeline import main as pipeline_main

        async def _online(*, force: bool = False):
            return conn.ConnectivityResult(
                online=True,
                latency_ms=4,
                checked_target="1.1.1.1:443",
                checked_at=0,
                error=None,
            )

        monkeypatch.setattr(pipeline_main, "check_outbound_connectivity", _online)
        await pipeline_main._require_outbound_internet()  # does not raise

    async def test_guard_skips_when_disabled(self, monkeypatch):
        from app.pipeline import main as pipeline_main

        monkeypatch.setattr(pipeline_main.settings, "CONNECTIVITY_CHECK_ENABLED", False)

        async def _boom(*, force: bool = False):  # pragma: no cover - must not run
            raise AssertionError("probe must not run when the check is disabled")

        monkeypatch.setattr(pipeline_main, "check_outbound_connectivity", _boom)
        await pipeline_main._require_outbound_internet()
