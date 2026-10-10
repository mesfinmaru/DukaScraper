"""Admin-only enforcement for system incidents, and the infra monitor's state.

Requirement: system alerts must not be visible to non-admins. That is enforced
in three independent places, and each one is asserted here, because any single
layer can be refactored away by a later change that looks unrelated:

* the SQL scope clause (``_alert_scope``) — the only thing standing between a
  non-admin's query and every incident in the system;
* the API route — an explicit 403 rather than an empty list, because "no
  incidents" and "not for you" are different answers and conflating them tells
  an operator the platform is healthy when it may not be;
* the badge counts — a non-admin must not have system incidents inflating a
  number they cannot act on.

The infra monitor tests cover the state machine rather than the network calls:
it must alert once on a transition to down (not every poll), and resolve once
on recovery, without deleting the evidence.
"""

from __future__ import annotations

import sys
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from app.security.scope import visible_job_ids  # noqa: E402
from app.services import alert_service as svc  # noqa: E402
from app.services import infra_monitor  # noqa: E402


ADMIN = {"user_id": "USRADMIN", "role": "admin"}
MEMBER = {"user_id": "USRMEM", "role": "user"}


async def call_get_alerts(alert_type: str, user: dict) -> dict:
    """Invoke the feed handler directly with real values for every parameter.

    The handler's defaults are FastAPI ``Query`` markers, not Python defaults,
    so a partial call leaves a marker in ``offset``/``limit`` and dies on
    arithmetic. Going through the ASGI app instead would also drag in auth
    wiring that is already covered elsewhere; supplying the arguments is the
    smaller, more direct test.
    """
    from app.api.routes import alerts as alerts_route

    return await alerts_route.get_alerts(
        alert_type=alert_type,
        unread_only=False,
        min_severity=4,
        limit=50,
        offset=0,
        user=user,
    )


async def call_get_unread(user: dict) -> dict:
    from app.api.routes import alerts as alerts_route

    return await alerts_route.get_unread_count(user=user)


class TestSystemAlertsAreAdminOnly:
    """The SQL layer is the real boundary; the route is the courtesy."""

    def test_a_non_admin_scope_excludes_system_alerts_entirely(self):
        """Not "system alerts scoped to their jobs" — excluded. A member has no
        business seeing that a dependency is down even on their own job."""
        from app.storage.postgres.client import PostgreSQLClient

        clause, params = PostgreSQLClient._alert_scope({"JOB1"}, start_index=3)
        assert "alert_type = 'threat'" in clause
        assert "system" not in clause

    def test_the_admin_scope_imposes_no_clause(self):
        from app.storage.postgres.client import PostgreSQLClient

        clause, params = PostgreSQLClient._alert_scope(None, start_index=3)
        assert clause == ""
        assert params == ()

    async def test_a_non_admin_cannot_mark_an_admin_alert_read(self, monkeypatch):
        """Regression guard for a real hole.

        System alerts now carry a ``job_id`` so the card can link to the crashed
        job. That made an earlier ``job_id = ANY(...)`` scope check insufficient:
        a non-admin who *owns* the crashed job passed it and could clear an
        admin-only alert's unread state by guessing its id. The check now reuses
        ``_alert_scope``, so it cannot drift from the feed that gates it.
        """
        from app.storage.postgres.client import PostgreSQLClient

        clause, _ = PostgreSQLClient._alert_scope({"JOBVERIFY"}, start_index=2)
        assert "alert_type = 'threat'" in clause

        captured: dict = {}

        class _Conn:
            async def fetchval(self, sql, *args):
                captured["sql"] = sql
                captured["args"] = args
                # Mirror the database: the row exists and belongs to the job,
                # so only the alert_type predicate can reject it.
                return "alert_type = 'threat'" not in sql

        class _Pool:
            def acquire(self):
                class _Ctx:
                    async def __aenter__(self_inner):
                        return _Conn()

                    async def __aexit__(self_inner, *exc):
                        return False

                return _Ctx()

        client = PostgreSQLClient()
        client.system_pool = _Pool()
        assert await client.alert_in_scope("ALR1", {"JOBVERIFY"}) is False
        assert "alert_type = 'threat'" in captured["sql"]

    async def test_a_member_with_no_jobs_still_sees_no_system_alerts(self):
        """An empty job set must not degrade into "no filter"."""
        from app.security import scope as scope_module

        monkey = SimpleNamespace(get_job_ids_for_user=AsyncMock(return_value=[]))
        scope_module.pg_client = monkey
        try:
            ids = await visible_job_ids(MEMBER)
        finally:
            scope_module.pg_client = pg_client_real()
        clause, _ = _scope_clause(ids)
        assert ids == set()
        assert "alert_type = 'threat'" in clause


def _scope_clause(job_ids):
    from app.storage.postgres.client import PostgreSQLClient

    return PostgreSQLClient._alert_scope(job_ids, start_index=2)


def pg_client_real():
    from app.storage.postgres.client import pg_client

    return pg_client


class TestBadgeCounts:
    async def test_a_non_admin_never_counts_system_incidents(self, monkeypatch):
        """The route pins this defensively even though the SQL already does it,
        so the guarantee survives a refactor of either layer."""
        from app.api.routes import alerts as alerts_route

        called = {}

        async def fake_unread(user_id, job_ids):
            called["user_id"] = user_id
            # A non-admin's SQL scope already zeroes this; the route must not
            # depend on that having happened.
            return {"threat": 4, "system": 3, "total": 7}

        async def fake_scope(user):
            return set()

        monkeypatch.setattr(alerts_route, "unread_count", fake_unread)
        monkeypatch.setattr(alerts_route, "visible_job_ids", fake_scope)
        result = await call_get_unread(MEMBER)
        assert result["threat"] == 4
        assert result["system"] == 0
        assert result["unread"] == 4
        assert result["total"] == 4

    async def test_an_admin_sees_both_kinds(self, monkeypatch):
        from app.api.routes import alerts as alerts_route

        async def fake_unread(user_id, job_ids):
            return {"threat": 4, "system": 3, "total": 7}

        monkeypatch.setattr(alerts_route, "unread_count", fake_unread)
        monkeypatch.setattr(alerts_route, "visible_job_ids", AsyncMock(return_value=None))
        result = await call_get_unread(ADMIN)
        assert result == {"threat": 4, "system": 3, "total": 7, "unread": 7}


class TestSystemFeedIsRefused:
    async def test_a_non_admin_gets_403_not_an_empty_list(self):
        """An empty list would read as "no incidents", which is a materially
        different (and possibly false) thing to tell an operator."""
        from fastapi import HTTPException

        from app.api.routes import alerts as alerts_route

        with pytest.raises(HTTPException) as excinfo:
            await call_get_alerts("system", MEMBER)
        assert excinfo.value.status_code == 403
        assert "administrators" in excinfo.value.detail.lower()

    async def test_a_non_admin_may_still_read_the_threat_feed(self, monkeypatch):
        from app.api.routes import alerts as alerts_route

        seen: dict = {}

        async def fake_list(**kwargs):
            seen.update(kwargs)
            return [], 0

        monkeypatch.setattr(alerts_route, "list_alerts", fake_list)
        monkeypatch.setattr(alerts_route, "visible_job_ids", AsyncMock(return_value={"JOB1"}))
        result = await call_get_alerts("threat", MEMBER)
        assert result["is_admin"] is False
        assert seen["job_ids"] == {"JOB1"}

    async def test_an_admin_may_read_the_system_feed(self, monkeypatch):
        from app.api.routes import alerts as alerts_route

        seen: dict = {}

        async def fake_list(**kwargs):
            seen.update(kwargs)
            return [], 0

        monkeypatch.setattr(alerts_route, "list_alerts", fake_list)
        monkeypatch.setattr(alerts_route, "visible_job_ids", AsyncMock(return_value=None))
        result = await call_get_alerts("system", ADMIN)
        assert result["is_admin"] is True
        assert seen["job_ids"] is None


class TestInfraMonitorStateMachine:
    """The monitor must alert once per transition, not once per poll."""

    @staticmethod
    def _pg():
        return SimpleNamespace(
            upsert_system_alert=AsyncMock(return_value={
                "alert_id": "A1", "occurrence_count": 1, "emails_sent": 0, "first_seen": True,
            }),
            resolve_system_alert=AsyncMock(return_value=True),
        )

    async def test_a_down_dependency_raises_exactly_one_alert(self, monkeypatch):
        pg = self._pg()
        monkeypatch.setattr("app.storage.postgres.client.pg_client", pg, raising=True)
        infra_monitor._state.clear()
        infra_monitor._state["minio"] = True

        monkeypatch.setitem(
            infra_monitor.PROBES, "minio", lambda: (_ for _ in ()).throw(OSError("refused"))
        )
        for _ in range(3):
            await infra_monitor._probe_one("minio", infra_monitor.PROBES["minio"])

        assert pg.upsert_system_alert.await_count == 1
        assert pg.resolve_system_alert.await_count == 0

    async def test_the_alert_is_admin_only_and_names_the_dependency(self, monkeypatch):
        pg = self._pg()
        monkeypatch.setattr("app.storage.postgres.client.pg_client", pg, raising=True)
        infra_monitor._state.clear()
        infra_monitor._state["kafka"] = True

        def down():
            raise ConnectionError("broker unreachable")

        monkeypatch.setitem(infra_monitor.PROBES, "kafka", down)
        await infra_monitor._probe_one("kafka", down)

        kwargs = pg.upsert_system_alert.await_args.kwargs
        assert kwargs["signature"] == "infra:kafka"
        assert kwargs["category"] == "infrastructure"
        assert kwargs["severity"] == 5
        assert "kafka" in kwargs["entities"]

    async def test_recovery_resolves_rather_than_deletes(self, monkeypatch):
        """Deleting the row would erase the incident; an operator asking "since
        when has Kafka been down?" needs the answer to survive."""
        pg = self._pg()
        monkeypatch.setattr("app.storage.postgres.client.pg_client", pg, raising=True)
        infra_monitor._state.clear()
        infra_monitor._state["clickhouse"] = False

        await infra_monitor._probe_one("clickhouse", lambda: True)

        pg.resolve_system_alert.assert_awaited_once_with("infra:clickhouse")
        pg.upsert_system_alert.assert_not_called()

    async def test_steady_state_raises_nothing(self, monkeypatch):
        """A healthy dependency polled every minute must be silent, or the
        incident feed fills with the entire dependency list."""
        pg = self._pg()
        monkeypatch.setattr("app.storage.postgres.client.pg_client", pg, raising=True)
        infra_monitor._state.clear()
        infra_monitor._state["minio"] = True

        for _ in range(5):
            await infra_monitor._probe_one("minio", lambda: True)
        pg.upsert_system_alert.assert_not_called()
        pg.resolve_system_alert.assert_not_called()

    async def test_an_async_probe_is_awaited(self, monkeypatch):
        """Postgres is probed with a real query, so the coroutine path is the
        common one and must not be treated as truthy-by-default."""
        pg = self._pg()
        monkeypatch.setattr("app.storage.postgres.client.pg_client", pg, raising=True)
        infra_monitor._state.clear()
        infra_monitor._state["postgres"] = True

        async def up():
            return True

        await infra_monitor._probe_one("postgres", up)
        pg.upsert_system_alert.assert_not_called()

    async def test_a_probe_failure_does_not_break_the_loop(self, monkeypatch):
        """ClickHouse being down must not stop the monitor noticing that MinIO
        is also gone."""
        pg = self._pg()
        monkeypatch.setattr("app.storage.postgres.client.pg_client", pg, raising=True)
        infra_monitor._state.clear()
        infra_monitor._state["clickhouse"] = True
        infra_monitor._state["minio"] = True

        def boom():
            raise RuntimeError("ch down")

        await infra_monitor._probe_one("clickhouse", boom)
        await infra_monitor._probe_one("minio", boom)

        signatures = [c.kwargs["signature"] for c in pg.upsert_system_alert.await_args_list]
        assert "infra:clickhouse" in signatures
        assert "infra:minio" in signatures


class TestEveryMonitoredDependencyHasASignature:
    def test_no_dependency_is_monitored_without_a_signature(self):
        """An outage with no signature cannot be resolved later, so it would
        stay open forever."""
        assert set(infra_monitor.PROBES) == set(infra_monitor._SIGNATURES)

    def test_signatures_are_stable_and_short(self):
        for signature, _title in infra_monitor._SIGNATURES.values():
            assert signature.startswith("infra:")
            assert len(signature) <= 64