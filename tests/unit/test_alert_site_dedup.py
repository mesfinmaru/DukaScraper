"""Threat alerts are one card per site, shared by every job that found it.

The behaviour pinned here came from two reported symptoms with one cause. The
administrator's feed showed the same finding twice — "one originally admin's and
another that sent by user" — because ``alerts`` was UNIQUE(item_id): the same
page crawled by an operator's job and by a user's job is two items, so it was
two identical cards and two emails. An operator reading a feed that repeats
itself stops reading it, which is the same outcome as having no alerts.

So a threat card is now keyed on the site:

* a **different item on the same URL** re-uses the card, counts the sighting and
  clears its read markers — it must surface as unread rather than as a second
  card, which is exactly what the requirement asked for;
* the **same item analysed again** only refreshes the row (Kafka redelivery, a
  queue retry, a second pass after a fallback label) — it must not re-open a card
  an operator has already triaged, and it must not email again;
* a card that is shared must stay visible to **every** job that raised it, which
  is what ``alert_jobs`` exists for: ``alerts.job_id`` can only name the newest
  sighting.

The SQL is asserted on its text where the behaviour is a property of the
statement (which arbiter it conflicts on, what it clears, what it maps). That is
the same approach ``test_alert_admin_only`` takes for ``_alert_scope``, and it
is deliberate: these are the parts a later refactor can silently drop while the
Python around them still looks correct.
"""

from __future__ import annotations

import sys
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from app.services import alert_service as svc  # noqa: E402
from app.storage.postgres.client import PostgreSQLClient  # noqa: E402


class _Conn:
    """Minimal asyncpg stand-in that records every statement it is given."""

    def __init__(self, row=None, value=None):
        self.statements: list[str] = []
        self.calls: list[tuple[str, tuple]] = []
        self._row = row
        self._value = value

    async def fetchrow(self, sql, *args):
        self.statements.append(sql)
        self.calls.append((sql, args))
        return self._row

    async def fetchval(self, sql, *args):
        self.statements.append(sql)
        self.calls.append((sql, args))
        return self._value

    async def execute(self, sql, *args):
        self.statements.append(sql)
        self.calls.append((sql, args))
        return None


class _Pool:
    def __init__(self, conn: _Conn):
        self._conn = conn

    def acquire(self):
        conn = self._conn

        class _Ctx:
            async def __aenter__(self_inner):
                return conn

            async def __aexit__(self_inner, *exc):
                return False

        return _Ctx()


def _client_with(conn: _Conn) -> PostgreSQLClient:
    client = PostgreSQLClient()
    client.system_pool = _Pool(conn)
    return client


def _upsert_row(**overrides) -> dict:
    row = {
        "alert_id": "ALR1",
        "created": False,
        "previous_severity": 5,
        "job_linked": False,
        "occurrence_count": 1,
    }
    row.update(overrides)
    return row


async def _run_upsert(row=None, **kwargs) -> tuple[_Conn, dict]:
    conn = _Conn(row=row if row is not None else _upsert_row())
    client = _client_with(conn)
    payload = {
        "job_id": "JOB1",
        "item_id": "ITEM1",
        "url": "https://example.com/leak",
        "title": "t",
        "category": "data_leak",
        "severity": 5,
    }
    payload.update(kwargs)
    result = await client.upsert_alert(**payload)
    return conn, result


class TestThreatCardIsKeyedOnTheSite:
    async def test_it_conflicts_on_the_url_not_the_item(self):
        """The whole fix: two items on one URL are one card."""
        conn, _ = await _run_upsert()
        sql = conn.statements[0]
        assert "ON CONFLICT (url) WHERE alert_type = 'threat'" in sql
        assert "ON CONFLICT (item_id)" not in sql

    async def test_a_second_sighting_by_another_item_is_counted(self):
        conn, _ = await _run_upsert()
        sql = conn.statements[0]
        assert "alerts.occurrence_count" in sql
        assert "alerts.item_id IS DISTINCT FROM EXCLUDED.item_id" in sql
        assert "last_occurrence_at" in sql

    async def test_the_new_count_comes_from_the_statement_not_a_readback(self):
        """Regression guard for a bug the live database caught.

        ``RETURNING`` yields the row after the update. Re-reading
        ``alerts.occurrence_count`` with a subquery in the same statement sees
        the pre-update snapshot instead, so every caller reported one sighting
        fewer than the row actually held.
        """
        conn, _ = await _run_upsert()
        sql = conn.statements[0]
        assert "RETURNING alert_id, (xmax = 0) AS created, occurrence_count" in sql
        assert "SELECT alerts.occurrence_count FROM alerts" not in sql
        assert "upserted.occurrence_count" in sql

    async def test_a_new_sighting_clears_the_read_markers(self):
        """\"Just show that as unread\" — an operator who triaged the earlier
        card has to see the site was found again."""
        conn, _ = await _run_upsert()
        sql = conn.statements[0]
        assert "DELETE FROM alert_reads" in sql
        # Only a genuine re-sighting clears them: a re-analysis of the *same*
        # item must not resurrect a card the operator already read.
        assert "p.item_id IS DISTINCT FROM $2" in sql

    async def test_every_raising_job_is_recorded(self):
        conn, _ = await _run_upsert()
        sql = conn.statements[0]
        assert "INSERT INTO alert_jobs" in sql
        assert "ON CONFLICT (alert_id, job_id) DO NOTHING" in sql

    async def test_it_is_a_single_statement(self):
        """One round trip, so the card cannot be left counted-but-unlinked or
        cleared-without-being-refreshed by a mid-sequence failure."""
        conn, _ = await _run_upsert()
        assert len(conn.statements) == 1

    async def test_a_missing_url_cannot_collapse_every_alert_onto_one_card(self):
        conn, _ = await _run_upsert(url="")
        _, args = conn.calls[0]
        assert args[2] == "item:ITEM1"

    async def test_the_result_carries_everything_the_caller_needs(self):
        row = _upsert_row(created=True, previous_severity=None, job_linked=True)
        _, result = await _run_upsert(row=row)
        assert result["alert_id"] == "ALR1"
        assert result["created"] is True
        assert result["job_linked"] is True


class TestNotificationDecision:
    """Which writes are worth an email, and to whom."""

    @staticmethod
    def _pg(row):
        return SimpleNamespace(upsert_alert=AsyncMock(return_value=row))

    async def test_the_first_sighting_notifies(self, monkeypatch):
        pg = self._pg(_upsert_row(created=True, previous_severity=None, job_linked=True))
        monkeypatch.setattr("app.storage.postgres.client.pg_client", pg, raising=True)
        alert = await svc.record_alert(
            job_id="JOB1", item_id="ITEM1", url="u", severity=5
        )
        assert alert.should_notify is True
        assert alert.escalated is True

    async def test_a_reanalysis_of_the_same_item_stays_silent(self, monkeypatch):
        pg = self._pg(_upsert_row(created=False, previous_severity=5, job_linked=False))
        monkeypatch.setattr("app.storage.postgres.client.pg_client", pg, raising=True)
        alert = await svc.record_alert(
            job_id="JOB1", item_id="ITEM1", url="u", severity=5
        )
        assert alert.should_notify is False

    async def test_another_job_finding_the_same_site_notifies_that_job(
        self, monkeypatch
    ):
        """Not an escalation — the card is reused and its severity is unchanged
        — but it is the first time this operator's crawl has produced it."""
        pg = self._pg(_upsert_row(created=False, previous_severity=5, job_linked=True,
                                  occurrence_count=2))
        monkeypatch.setattr("app.storage.postgres.client.pg_client", pg, raising=True)
        alert = await svc.record_alert(
            job_id="JOB2", item_id="ITEM2", url="u", severity=5
        )
        assert alert.escalated is False
        assert alert.should_notify is True
        assert alert.occurrence_count == 2

    async def test_an_escalation_still_notifies(self, monkeypatch):
        pg = self._pg(_upsert_row(created=False, previous_severity=4, job_linked=False))
        monkeypatch.setattr("app.storage.postgres.client.pg_client", pg, raising=True)
        alert = await svc.record_alert(
            job_id="JOB1", item_id="ITEM1", url="u", severity=5
        )
        assert alert.should_notify is True

    async def test_a_stubbed_database_row_does_not_invent_a_notification(
        self, monkeypatch
    ):
        """``job_linked`` absent means \"unknown\", and unknown must not email."""
        pg = self._pg({"alert_id": "ALR1", "created": False, "previous_severity": 5})
        monkeypatch.setattr("app.storage.postgres.client.pg_client", pg, raising=True)
        alert = await svc.record_alert(
            job_id="JOB1", item_id="ITEM1", url="u", severity=5
        )
        assert alert.first_for_job is False
        assert alert.should_notify is False


class TestSharedCardStaysVisibleToItsRaisers:
    def test_a_member_scope_is_built_from_the_raising_jobs(self):
        clause, params = PostgreSQLClient._alert_scope({"JOB1", "JOB2"}, start_index=2)
        assert "alert_jobs" in clause
        assert "aj.job_id = ANY($2::text[])" in clause
        # Still threat-only: the mapping must not become a back door to system
        # incidents, which are administrator-only.
        assert "a.alert_type = 'threat'" in clause
        assert "system" not in clause
        assert params == (["JOB1", "JOB2"],)

    def test_an_admin_scope_imposes_no_clause(self):
        clause, params = PostgreSQLClient._alert_scope(None, start_index=3)
        assert clause == ""
        assert params == ()

    def test_an_empty_job_set_matches_nothing_rather_than_everything(self):
        clause, params = PostgreSQLClient._alert_scope(set(), start_index=2)
        assert clause  # a real clause, not ""
        assert params == ([],)

    async def test_membership_is_checked_against_the_mapping(self):
        conn = _Conn(value=True)
        client = _client_with(conn)
        assert await client.alert_raised_by_job("ALR1", "JOB1") is True
        sql = conn.statements[0]
        assert "FROM alert_jobs" in sql
        # Legacy rows written before the mapping existed still answer.
        assert "alerts a" in sql
        assert conn.calls[0][1] == ("ALR1", "JOB1")


class TestExportFailuresGroupByCause:
    """The other half of the duplicate flood: system cards for failed exports.

    Export failures were the one incident kind keyed on their own summary, and
    that summary names the export ("Export EXP1791745915333 failed ..."), which
    is unique per failure. Every failed export therefore opened a fresh card:
    the live database held twelve identical "Export failed" rows, each x1, for
    one MinIO outage. The key is now the cause, with the volatile substrings
    scrubbed off it.
    """

    def test_the_export_id_is_not_part_of_the_key(self):
        first = svc.export_failure_signature(
            "S3Error: connection refused while writing EXP1791745915333"
        )
        second = svc.export_failure_signature(
            "S3Error: connection refused while writing EXP1791744684205"
        )
        assert first == second
        assert first.startswith("export_failed:exporter:")
        assert len(first) <= 64

    def test_a_different_cause_keeps_its_own_card(self):
        assert svc.export_failure_signature("S3Error: connection refused") != svc.export_failure_signature(
            "PermissionError: access denied"
        )

    def test_an_unreported_cause_still_groups(self):
        assert svc.export_failure_signature("") == svc.export_failure_signature()
        assert svc.export_failure_signature() == svc.export_failure_signature(
            svc.EXPORT_FAILURE_DETAIL
        )

    async def test_the_status_write_files_the_incident_under_the_cause(self, monkeypatch):
        """``update_export_status`` must hand over the cause, not the summary.

        Pinned at the call site because the defect lived here rather than in the
        upsert: the store grouped correctly on whatever key it was given, and
        this caller handed it one that was unique per failed export.
        """
        recorded: dict = {}

        async def fake_upsert(**kwargs):
            recorded.update(kwargs)
            return {
                "alert_id": "ALR1", "occurrence_count": 1,
                "emails_sent": 0, "first_seen": True,
            }

        monkeypatch.setattr(
            "app.storage.postgres.client.pg_client",
            SimpleNamespace(
                upsert_system_alert=AsyncMock(side_effect=fake_upsert),
                get_alert=AsyncMock(return_value=None),
                list_admin_emails=AsyncMock(return_value=[]),
                record_system_alert_email=AsyncMock(),
            ),
            raising=True,
        )
        conn = _Conn()
        client = _client_with(conn)
        await client.update_export_status(
            "EXP1791745915333", "failed", reason="S3Error: NoSuchBucket"
        )

        assert "UPDATE exports" in conn.statements[0]
        assert recorded["signature"] == svc.export_failure_signature("S3Error: NoSuchBucket")
        # The export is still named on the card even though it is not the key.
        assert "EXP1791745915333" in recorded["summary"]
        assert recorded["entities"] == ["EXP1791745915333"]


class TestMigrationIsIdempotentAndSelfHealing:
    """The schema step has to work on a database that already has duplicates."""

    async def test_schema_apply_creates_the_mapping_the_index_and_the_dedupe(self):
        conn = _Conn()
        client = _client_with(conn)
        await client._apply_duka_system_schema(conn)
        joined = "\n".join(conn.statements)

        assert "CREATE TABLE IF NOT EXISTS alert_jobs" in joined
        # The dedupe must run *before* the unique index or the index creation
        # fails outright on any database that already holds two cards per site.
        dedupe_at = joined.index("WINDOW w AS (PARTITION BY url")
        index_at = joined.index("CREATE UNIQUE INDEX IF NOT EXISTS uq_alerts_threat_url")
        assert dedupe_at < index_at
        # ...and it must carry jobs and read markers across before the duplicate
        # rows are deleted, or the FK cascade takes that history with them.
        assert "moved_jobs" in joined
        assert "moved_reads" in joined
        assert "ON CONFLICT (alert_id, user_id) DO NOTHING" in joined

        # The system-side duplicate flood is repaired by the same step, or the
        # fix would only help incidents raised after it: the legacy export
        # cards are re-pointed at the cause-keyed signature and the group's
        # occurrence counts are summed onto one survivor.
        assert "LIKE 'export_failed:%'" in joined
        assert "SUM(occurrence_count) OVER w" in joined


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(pytest.main([__file__, "-q"]))
