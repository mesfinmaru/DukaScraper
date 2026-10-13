"""Crash grouping: one card per failure signature, with a live occurrence count.

The bug this guards against is specific and was reported from both ends. The
old dedupe key was ``job-failed:{job_id}:{event_type}``, so a second crash of
the same job was silently discarded — the card froze at a single occurrence
forever, exactly when the operator most needed to see the repeat. The obvious
overcorrection (one card per occurrence) is worse: a crash loop fills the feed
with identical cards and the operator stops reading it.

These tests pin the behaviour that actually serves the operator: the same
failure collapses onto one card whose count climbs, and a *different* failure
gets its own card.

The signature tests matter more than they look. Grouping on the raw error
message is the tempting implementation and it is wrong: two instances of the
same bug differ in the job id, the URL and the memory address embedded in the
message, so raw-message keying produces a new card per occurrence — the exact
flood the grouping exists to prevent.
"""

from __future__ import annotations

import sys
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from app.services import alert_service as svc  # noqa: E402


class TestCrashSignature:
    """The key decides what "the same crash" means."""

    def test_identical_failures_share_a_signature(self):
        a = svc.crash_signature("worker_error", "deep", "TimeoutError: read timed out")
        b = svc.crash_signature("worker_error", "deep", "TimeoutError: read timed out")
        assert a == b

    def test_job_ids_do_not_create_new_cards(self):
        """The whole point: the same bug in job A and job B is one incident."""
        a = svc.crash_signature(
            "worker_error", "deep",
            "KeyError: 'https://site-a.example/p/12' during crawl of JOB0000000001",
        )
        b = svc.crash_signature(
            "worker_error", "deep",
            "KeyError: 'https://site-b.example/p/98765' during crawl of JOB0000000002",
        )
        assert a == b

    def test_memory_addresses_do_not_create_new_cards(self):
        a = svc.crash_signature("worker_error", "deep", "Segmentation fault at 0xdeadbeef")
        b = svc.crash_signature("worker_error", "deep", "Segmentation fault at 0x00c0ffee")
        assert a == b

    def test_timings_do_not_create_new_cards(self):
        a = svc.crash_signature("worker_error", "deep", "page budget exceeded (240s)")
        b = svc.crash_signature("worker_error", "deep", "page budget exceeded (91s)")
        assert a == b

    def test_uuids_do_not_create_new_cards(self):
        a = svc.crash_signature(
            "worker_error", "surface",
            "TimeoutError session 3f2504e0-4f89-41d3-9a0c-0305e82c3301 expired",
        )
        b = svc.crash_signature(
            "worker_error", "surface",
            "TimeoutError session 9c5a8e12-77bd-4f61-8e2a-1d4c6b8f0a33 expired",
        )
        assert a == b

    def test_different_exception_classes_stay_separate(self):
        a = svc.crash_signature("worker_error", "deep", "TimeoutError: read timed out")
        b = svc.crash_signature("worker_error", "deep", "ValueError: bad payload")
        assert a != b

    def test_different_workers_stay_separate(self):
        """A surface crash and a deep crash are different incidents even when
        the message is identical — the fixes are different too."""
        a = svc.crash_signature("worker_error", "deep", "TimeoutError")
        b = svc.crash_signature("worker_error", "surface", "TimeoutError")
        assert a != b

    def test_different_event_types_stay_separate(self):
        a = svc.crash_signature("worker_error", "deep", "boom")
        b = svc.crash_signature("watchdog_timeout", "deep", "boom")
        assert a != b

    def test_different_messages_stay_separate(self):
        a = svc.crash_signature("worker_error", "deep", "TimeoutError: read timed out")
        b = svc.crash_signature("worker_error", "deep", "TimeoutError: connect refused")
        assert a != b

    def test_empty_reason_does_not_raise(self):
        """A worker that died without a reason is still an alert, not a crash
        in the alerting path itself."""
        assert svc.crash_signature("worker_error", "deep", "")

    def test_signature_fits_the_storage_column(self):
        """It is stored as a key; an unbounded message must not overflow it."""
        assert len(svc.crash_signature("e", "w", "x" * 5000)) <= 64

    def test_a_long_event_type_still_leaves_room_for_the_digest(self):
        """Regression guard for a real failure: the column is 64 wide, and an
        unbounded prefix used to truncate the signature into something the
        database rejected outright."""
        signature = svc.crash_signature("a" * 80, "b" * 40, "KeyError: 'x'")
        assert len(signature) <= 64

    def test_long_prefixes_do_not_make_distinct_events_collide(self):
        """Two events sharing a truncated prefix must not share a card."""
        a = svc.crash_signature("e" * 70 + "AAA", "deep", "boom")
        b = svc.crash_signature("e" * 70 + "BBB", "deep", "boom")
        assert a != b


def _incident_row(alert_id="A1", **overrides) -> dict:
    row = {
        "alert_id": alert_id,
        "job_id": None,
        "item_id": "worker_error:deep:abc",
        "url": "",
        "title": "Crawl job crashed",
        "category": "job_failure",
        "severity": 5,
        "language": "",
        "summary": "deep failed: TimeoutError",
        "entities": [],
        "analysis_source": "system",
        "llm_model": "",
        "created_at": None,
        "occurrence_count": 1,
        "emails_sent": 0,
    }
    row.update(overrides)
    return row


def _pg(row) -> SimpleNamespace:
    return SimpleNamespace(
        get_alert=AsyncMock(return_value=row),
        list_admin_emails=AsyncMock(return_value=["admin@example.com"]),
        record_system_alert_email=AsyncMock(),
        # Used by record_system_incident; callers that assert on it replace it
        # with a row of their own.
        upsert_system_alert=AsyncMock(
            return_value={"alert_id": "A1", "occurrence_count": 1, "emails_sent": 0, "first_seen": True}
        ),
    )


def _enable_emails(monkeypatch) -> None:
    from app.common.config.settings import settings

    monkeypatch.setattr(settings, "ALERT_EMAILS_ENABLED", True)


def _install_pg(monkeypatch, row) -> SimpleNamespace:
    pg = _pg(row)
    monkeypatch.setattr("app.storage.postgres.client.pg_client", pg, raising=True)
    return pg


class TestRecordSystemIncident:
    """The upsert must increment on repeat and flag the first occurrence."""

    async def test_first_occurrence_is_flagged(self, monkeypatch):
        pg = SimpleNamespace(upsert_system_alert=AsyncMock(return_value={
            "alert_id": "A1", "occurrence_count": 1, "emails_sent": 0, "first_seen": True,
        }))
        monkeypatch.setattr("app.storage.postgres.client.pg_client", pg, raising=True)
        result = await svc.record_system_incident(
            event_type="infra_outage", title="PostgreSQL is unreachable",
            summary="connection refused", signature="infra:postgres",
        )
        assert result.first_seen is True
        assert result.occurrence_count == 1
        assert result.emails_sent == 0
        pg.upsert_system_alert.assert_awaited_once()

    async def test_repeat_increments_without_being_first_seen(self, monkeypatch):
        pg = SimpleNamespace(upsert_system_alert=AsyncMock(return_value={
            "alert_id": "A1", "occurrence_count": 12, "emails_sent": 1, "first_seen": False,
        }))
        monkeypatch.setattr("app.storage.postgres.client.pg_client", pg, raising=True)
        result = await svc.record_system_incident(
            event_type="infra_outage", title="PostgreSQL is unreachable",
            summary="connection refused", signature="infra:postgres",
        )
        assert result.first_seen is False
        assert result.occurrence_count == 12
        assert result.emails_sent == 1

    async def test_repeat_keeps_the_same_signature_so_the_card_is_reused(self, monkeypatch):
        pg = SimpleNamespace(upsert_system_alert=AsyncMock(
            return_value={"alert_id": "A1", "occurrence_count": 3, "emails_sent": 0, "first_seen": False}
        ))
        monkeypatch.setattr("app.storage.postgres.client.pg_client", pg, raising=True)
        await svc.record_system_incident(
            event_type="worker_error", title="Crawl job crashed",
            summary="x", signature="worker_error:deep:abc",
        )
        first_key = pg.upsert_system_alert.await_args.kwargs["signature"]
        await svc.record_system_incident(
            event_type="worker_error", title="Crawl job crashed",
            summary="y", signature="worker_error:deep:abc",
        )
        assert pg.upsert_system_alert.await_args.kwargs["signature"] == first_key

    async def test_missing_signature_falls_back_to_a_stable_digest(self, monkeypatch):
        """Callers that omit a signature must still group deterministically, or
        they would open a new card on every call."""
        pg = SimpleNamespace(upsert_system_alert=AsyncMock(
            return_value={"alert_id": "A1", "occurrence_count": 1, "emails_sent": 0, "first_seen": True}
        ))
        monkeypatch.setattr("app.storage.postgres.client.pg_client", pg, raising=True)
        await svc.record_system_incident(
            event_type="export_failed", title="Export failed", summary="MinIO unreachable",
        )
        first = pg.upsert_system_alert.await_args.kwargs["signature"]
        assert first and first.startswith("export_failed:")

        await svc.record_system_incident(
            event_type="export_failed", title="Export failed", summary="MinIO unreachable",
        )
        assert pg.upsert_system_alert.await_args.kwargs["signature"] == first


class TestRecordCrashAlert:
    async def test_derives_the_signature_from_the_failure_itself(self, monkeypatch):
        pg = SimpleNamespace(upsert_system_alert=AsyncMock(
            return_value={"alert_id": "A1", "occurrence_count": 1, "emails_sent": 0, "first_seen": True}
        ))
        monkeypatch.setattr("app.storage.postgres.client.pg_client", pg, raising=True)
        await svc.record_crash_alert(
            event_type="worker_error", worker_type="deep",
            reason="TimeoutError: read timed out", job_id="JOB1",
        )
        kwargs = pg.upsert_system_alert.await_args.kwargs
        assert kwargs["signature"] == svc.crash_signature(
            "worker_error", "deep", "TimeoutError: read timed out"
        )
        assert kwargs["job_id"] == "JOB1"

    async def test_the_job_id_is_not_part_of_the_key(self, monkeypatch):
        """Regression guard for the original bug: keying on job_id meant a
        second crash of the same job never raised a new alert."""
        pg = SimpleNamespace(upsert_system_alert=AsyncMock(
            return_value={"alert_id": "A1", "occurrence_count": 2, "emails_sent": 0, "first_seen": False}
        ))
        monkeypatch.setattr("app.storage.postgres.client.pg_client", pg, raising=True)
        keys = []
        for job in ("JOB1", "JOB1", "JOB2"):
            await svc.record_crash_alert(
                event_type="worker_error", worker_type="deep",
                reason="TimeoutError: read timed out", job_id=job,
            )
            keys.append(pg.upsert_system_alert.await_args.kwargs["signature"])
        assert keys[0] == keys[1] == keys[2]

    async def test_a_missing_reason_still_alerts(self, monkeypatch):
        """fail_job is called with whatever the worker had; an empty reason must
        not silently drop the incident."""
        pg = SimpleNamespace(upsert_system_alert=AsyncMock(
            return_value={"alert_id": "A1", "occurrence_count": 1, "emails_sent": 0, "first_seen": True}
        ))
        monkeypatch.setattr("app.storage.postgres.client.pg_client", pg, raising=True)
        result = await svc.record_crash_alert(
            event_type="worker_error", worker_type="deep", reason="", job_id="JOB1",
        )
        assert result is not None
        assert pg.upsert_system_alert.await_args.kwargs["summary"]


class TestEmailBackoffRule:
    """Pure function: when is another notification worth sending?"""

    def test_the_first_occurrence_always_notifies(self):
        assert svc.should_email_occurrence(1, 0) is True

    @pytest.mark.parametrize("count", [2, 3, 5, 9])
    def test_ordinary_repeats_do_not_notify(self, count):
        """One email when a crash starts, then silence until it grows by an
        order of magnitude. From zero emails sent, the next one is owed at x10."""
        assert svc.should_email_occurrence(count, 0) is False

    @pytest.mark.parametrize("count", [11, 50, 99])
    def test_repeats_do_not_notify_once_the_backoff_has_advanced(self, count):
        """After the x10 mail, anything short of x100 stays silent — otherwise a
        sustained loop still spams."""
        assert svc.should_email_occurrence(count, 1) is False

    @pytest.mark.parametrize("count", [10, 100, 150, 250, 1000])
    def test_a_jump_past_a_milestone_still_notifies(self, count):
        """A count that never landed exactly on 10 (9 -> 150 between two checks)
        must not silence the operator for the rest of the outage. Exact-milestone
        matching fails this, which is why the rule is a backoff, not a set."""
        assert svc.should_email_occurrence(count, 0) is True

    def test_backoff_advances_after_each_notification(self):
        """Once an alert has mailed at x10 it must not mail again at x11..x99,
        otherwise a fast loop still spams."""
        assert svc.should_email_occurrence(10, 0) is True
        assert svc.should_email_occurrence(11, 1) is False
        assert svc.should_email_occurrence(100, 1) is True

    def test_a_sustained_loop_stays_cheap(self):
        """Five hundred occurrences must not mean five hundred emails."""
        emails_sent = 0
        mails = 0
        for count in range(1, 501):
            if svc.should_email_occurrence(count, emails_sent):
                mails += 1
                emails_sent += 1
        assert mails <= 3

    def test_garbage_input_does_not_raise(self):
        assert svc.should_email_occurrence("many", None) is False


class TestSystemAlertEmail:
    @pytest.mark.parametrize("count", [2, 3, 5, 9])
    async def test_ordinary_repeats_do_not_email(self, monkeypatch, count):
        _enable_emails(monkeypatch)
        _install_pg(monkeypatch, _incident_row(occurrence_count=count))
        sent = AsyncMock()
        monkeypatch.setattr(svc, "send_alert_email", sent)
        assert await svc.notify_system_alert_email("A1", count, 0) == 0
        sent.assert_not_called()

    @pytest.mark.parametrize("count", [11, 50, 99])
    async def test_repeats_do_not_email_after_the_backoff_advanced(self, monkeypatch, count):
        _enable_emails(monkeypatch)
        _install_pg(monkeypatch, _incident_row(occurrence_count=count))
        sent = AsyncMock()
        monkeypatch.setattr(svc, "send_alert_email", sent)
        assert await svc.notify_system_alert_email("A1", count, 1) == 0
        sent.assert_not_called()

    @pytest.mark.parametrize("count", [10, 100, 150, 250, 1000])
    async def test_a_jump_past_a_milestone_still_notifies(self, monkeypatch, count):
        _enable_emails(monkeypatch)
        _install_pg(monkeypatch, _incident_row(occurrence_count=count))
        sent = AsyncMock()
        monkeypatch.setattr(svc, "send_alert_email", sent)
        assert await svc.notify_system_alert_email("A1", count, 0) == 1
        sent.assert_awaited_once()

    async def test_backoff_state_suppresses_a_repeat(self, monkeypatch):
        _enable_emails(monkeypatch)
        _install_pg(monkeypatch, _incident_row(occurrence_count=11))
        sent = AsyncMock()
        monkeypatch.setattr(svc, "send_alert_email", sent)
        assert await svc.notify_system_alert_email("A1", 11, 1) == 0
        sent.assert_not_called()

    async def test_a_successful_notification_is_recorded(self, monkeypatch):
        """The backoff state has to persist, or every cycle re-evaluates from
        zero and mails on every occurrence."""
        _enable_emails(monkeypatch)
        pg = _install_pg(monkeypatch, _incident_row(occurrence_count=1))
        monkeypatch.setattr(svc, "send_alert_email", AsyncMock())
        assert await svc.notify_system_alert_email("A1", 1, 0) == 1
        pg.record_system_alert_email.assert_awaited_once_with("A1")

    async def test_a_failed_notification_does_not_consume_a_step(self, monkeypatch):
        """A missing alert row must not burn the escalation slot that the next
        real outage needs."""
        _enable_emails(monkeypatch)
        pg = _install_pg(monkeypatch, None)
        assert await svc.notify_system_alert_email("A1", 1, 0) == 0
        pg.record_system_alert_email.assert_not_called()

    async def test_disabled_switch_is_a_no_op(self, monkeypatch):
        from app.common.config.settings import settings

        monkeypatch.setattr(settings, "ALERT_EMAILS_ENABLED", False)
        _install_pg(monkeypatch, _incident_row())
        sent = AsyncMock()
        monkeypatch.setattr(svc, "send_alert_email", sent)
        assert await svc.notify_system_alert_email("A1", 1, 0) == 0
        sent.assert_not_called()

    async def test_a_repeated_alert_says_so_in_the_subject(self, monkeypatch):
        _enable_emails(monkeypatch)
        _install_pg(monkeypatch, _incident_row(occurrence_count=10))
        captured: dict = {}
        monkeypatch.setattr(
            svc, "send_alert_email",
            AsyncMock(side_effect=lambda e, s, b: captured.update(subject=s)),
        )
        await svc.notify_system_alert_email("A1", 10, 0)
        assert "x10" in captured["subject"]

    async def test_one_bad_recipient_does_not_stop_the_others(self, monkeypatch):
        """A single bounced address must not swallow the incident."""
        _enable_emails(monkeypatch)
        row = _incident_row()
        pg = _install_pg(monkeypatch, row)
        pg.list_admin_emails = AsyncMock(return_value=["a@x.com", "b@x.com"])

        async def flaky(email, subject, body):
            if email == "a@x.com":
                raise RuntimeError("smtp down")

        monkeypatch.setattr(svc, "send_alert_email", AsyncMock(side_effect=flaky))
        assert await svc.notify_system_alert_email("A1", 1, 0) == 1


class TestThreatEmailRecipients:
    """Threat notifications reach the affected job's owner *and* the admins.

    These assertions used to pin the opposite rule (owner only, and the admin
    list never even looked up). That was the behaviour being corrected: an
    administrator's feed showed findings nobody had been mailed about, and a
    user whose crawl found a threat the administrator had already collected was
    told nothing. System incidents stay administrator-only, which
    ``TestSystemAlertEmail`` above still enforces.
    """

    @staticmethod
    def _threat_pg(owner_email, admins, severity=5, raised_by_job=True, job=None):
        return SimpleNamespace(
            get_alert=AsyncMock(return_value={
                "alert_id": "A1", "job_id": "JOB1", "item_id": "I1",
                "url": "u", "title": "Attack reported", "category": "cyber_threat",
                "severity": severity, "language": "am", "summary": "s",
                "entities": [], "analysis_source": "llm", "llm_model": "m",
                "created_at": None,
            }),
            get_job=AsyncMock(return_value=job if job is not None else {"user_id": "USR1"}),
            get_user=AsyncMock(return_value={"email": owner_email}),
            alert_raised_by_job=AsyncMock(return_value=raised_by_job),
            list_admin_emails=AsyncMock(return_value=admins),
        )

    @staticmethod
    def _capture(monkeypatch) -> list[str]:
        sent: list[str] = []
        monkeypatch.setattr(
            svc, "send_alert_email",
            AsyncMock(side_effect=lambda e, s, b: sent.append(e)),
        )
        return sent

    @pytest.mark.parametrize("severity", [4, 5])
    async def test_owner_and_admins_are_both_notified(self, monkeypatch, severity):
        _enable_emails(monkeypatch)
        pg = self._threat_pg("owner@example.com", ["admin@example.com"], severity)
        monkeypatch.setattr("app.storage.postgres.client.pg_client", pg, raising=True)
        sent = self._capture(monkeypatch)
        assert await svc.notify_alert_email("JOB1", "A1") == [
            "owner@example.com", "admin@example.com",
        ]
        assert sent == ["owner@example.com", "admin@example.com"]
        pg.list_admin_emails.assert_awaited()

    async def test_an_admin_owner_is_emailed_once(self, monkeypatch):
        """The common case — an administrator crawling their own job — is one
        person, so one email, however the address is cased."""
        _enable_emails(monkeypatch)
        pg = self._threat_pg(
            "Boss@example.com", ["boss@example.com", "other@example.com"]
        )
        monkeypatch.setattr("app.storage.postgres.client.pg_client", pg, raising=True)
        sent = self._capture(monkeypatch)
        await svc.notify_alert_email("JOB1", "A1")
        assert sent == ["Boss@example.com", "other@example.com"]

    async def test_a_job_with_no_owner_still_reaches_the_admins(self, monkeypatch):
        """A job that vanished must not silence its alert."""
        _enable_emails(monkeypatch)
        pg = self._threat_pg("", ["admin@example.com"])
        pg.get_job = AsyncMock(return_value=None)
        monkeypatch.setattr("app.storage.postgres.client.pg_client", pg, raising=True)
        assert await svc.notify_alert_email("JOB1", "A1") == ["admin@example.com"]

    async def test_one_bad_mailbox_does_not_stop_the_other_recipients(self, monkeypatch):
        _enable_emails(monkeypatch)
        pg = self._threat_pg("owner@example.com", ["admin@example.com"])
        monkeypatch.setattr("app.storage.postgres.client.pg_client", pg, raising=True)

        async def flaky(email, subject, body):
            if email == "owner@example.com":
                raise RuntimeError("owner mailbox unavailable")

        monkeypatch.setattr(svc, "send_alert_email", AsyncMock(side_effect=flaky))
        assert await svc.notify_alert_email("JOB1", "A1") == ["admin@example.com"]

    async def test_an_alert_with_no_recipients_sends_nothing(self, monkeypatch):
        _enable_emails(monkeypatch)
        pg = self._threat_pg("", [])
        monkeypatch.setattr("app.storage.postgres.client.pg_client", pg, raising=True)
        sent = self._capture(monkeypatch)
        assert await svc.notify_alert_email("JOB1", "A1") == []
        assert sent == []

    async def test_an_alert_this_job_did_not_raise_is_refused(self, monkeypatch):
        """Membership decides, not ``alerts.job_id``.

        A shared threat card names the newest raising job in ``job_id``, so
        checking that column would drop the email for a job that had already
        been overtaken by a concurrent crawl of the same site.
        """
        _enable_emails(monkeypatch)
        pg = self._threat_pg("owner@example.com", ["admin@example.com"], raised_by_job=False)
        monkeypatch.setattr("app.storage.postgres.client.pg_client", pg, raising=True)
        sent = self._capture(monkeypatch)
        assert await svc.notify_alert_email("JOB1", "A1") == []
        assert sent == []

    async def test_disabled_switch_is_a_no_op(self, monkeypatch):
        from app.common.config.settings import settings

        monkeypatch.setattr(settings, "ALERT_EMAILS_ENABLED", False)
        pg = self._threat_pg("owner@example.com", ["admin@example.com"])
        monkeypatch.setattr("app.storage.postgres.client.pg_client", pg, raising=True)
        sent = AsyncMock()
        monkeypatch.setattr(svc, "send_alert_email", sent)
        assert await svc.notify_alert_email("JOB1", "A1") == []
        sent.assert_not_called()


class TestAlertRecipients:
    """The recipient list itself: order, de-duplication, empty addresses."""

    def test_owner_first_then_admins(self):
        assert svc.alert_recipients("o@x.com", ["a@x.com", "b@x.com"]) == [
            "o@x.com", "a@x.com", "b@x.com",
        ]

    def test_duplicates_collapse_case_insensitively(self):
        assert svc.alert_recipients("OPS@x.com", ["ops@x.com", "ops@X.com"]) == [
            "OPS@x.com",
        ]

    def test_blank_addresses_are_dropped(self):
        assert svc.alert_recipients("  ", ["", "a@x.com"]) == ["a@x.com"]

    def test_no_recipients_is_an_empty_list(self):
        assert svc.alert_recipients("", []) == []