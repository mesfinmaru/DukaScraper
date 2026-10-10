"""Regression tests for what a crawl reports when the datatype is the whole story.

Two symptoms of the same blind spot showed up on live jobs:

* One topic search produced two identical discovery jobs (submitted a second
  apart, both ``search://dark/Hacking``) because the duplicate guard existed
  only on the URL crawl path, never on discovery.
* A dark/audio job that only ever reached an HTML page was marked failed. The
  settlement query reads "nothing completed" as "everything failed", so pages
  skipped on purpose by the datatype filter made the job red even though the
  crawl did exactly what it was asked to do.
"""

from contextlib import asynccontextmanager
from datetime import datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest

from app.storage.postgres.client import PostgreSQLClient


class _FakeConnection:
    """Enough of an asyncpg connection for the settlement code paths."""

    def __init__(self, rows, fetch_rows=()):
        self.rows = iter(rows)
        self.fetch_rows = list(fetch_rows)
        self.executed = []

    def transaction(self):
        return self

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        return False

    async def fetchrow(self, _query, _job_id):
        return next(self.rows)

    async def fetch(self, _query, _job_id):
        return self.fetch_rows

    async def execute(self, query, *params):
        self.executed.append((query, params))


@asynccontextmanager
async def _acquire(connection):
    yield connection


def _client(connection):
    client = PostgreSQLClient()
    client.system_pool = SimpleNamespace(acquire=lambda: _acquire(connection))
    client._publish_job_event = AsyncMock()
    return client


@pytest.mark.asyncio
async def test_datatype_filtered_only_job_settles_as_skipped():
    """A job that found nothing of the requested type is not a failure."""
    connection = _FakeConnection(
        [{"status": "skipped"}],
        fetch_rows=[{"details": "html not wanted for datatype 'audio'", "n": 1}],
    )
    client = _client(connection)

    result = await client.complete_job_task("JOB00000001")

    assert result == "skipped"
    client._publish_job_event.assert_awaited_once_with(
        event="job_status", job_id="JOB00000001", status="skipped"
    )
    assert len(connection.executed) == 1
    query, params = connection.executed[0]
    assert "datatype_no_match" in query
    assert params[1] == (
        "No audio content was found — the 1 page this crawl reached held html "
        "instead, and a crawl restricted to audio does not capture anything else"
    )


@pytest.mark.asyncio
async def test_datatype_filtered_job_with_a_real_failure_still_fails():
    """A filtered page never launders a genuine failure into a skip."""
    connection = _FakeConnection(
        [{"status": "failed"}],
        fetch_rows=[{"event_type": "datatype_filtered", "status": "skipped", "n": 1}],
    )
    client = _client(connection)

    result = await client.complete_job_task("JOB00000002")

    assert result == "failed"
    client._publish_job_event.assert_awaited_once_with(
        event="job_status", job_id="JOB00000002", status="failed"
    )
    # One statement records the failure *and* drops the previous summary, so a
    # job touched by late messages cannot pile up duplicate reason rows.
    query, params = connection.executed[0]
    assert "INSERT INTO crawl_log" in query
    assert "all_sites_failed" in query
    assert "DELETE FROM crawl_log" in query
    assert isinstance(params[1], str) and params[1]


@pytest.mark.asyncio
async def test_skipped_job_reports_a_note_and_not_a_failure(monkeypatch):
    """The detail endpoint explains a skipped job without calling it a failure."""
    from app.api.routes import jobs as jobs_route

    async def fake_get_job(job_id):
        return {
            "job_id": job_id,
            "user_id": "USR1",
            "url": "search://dark/Hacking",
            "language": "en",
            "datatype": "audio",
            "status": "skipped",
            "assignment_reason": "topic_discovery:dark",
            "created_at": datetime(2026, 10, 9, 11, 27, 11),
            "completed_at": datetime(2026, 10, 9, 11, 27, 31),
        }

    async def fake_note(_job_id):
        return "No audio content was found — the 1 page this crawl reached held html instead"

    async def fail_reason(_job_id):
        raise AssertionError("a skipped job must not be read as a failure")

    monkeypatch.setattr(jobs_route.pg_client, "get_job", fake_get_job)
    monkeypatch.setattr(jobs_route.pg_client, "get_job_status_note", fake_note)
    monkeypatch.setattr(jobs_route.pg_client, "get_job_failure_reason", fail_reason)
    monkeypatch.setattr(
        jobs_route.pg_client,
        "get_job_task_summary",
        AsyncMock(return_value={"queued": 0, "running": 0, "completed": 0, "failed": 0}),
    )

    detail = await jobs_route.get_job_status(
        "JOB1791545232004", user={"user_id": "USR1", "role": "user"}
    )

    assert detail["status"] == "skipped"
    assert detail["datatype"] == "audio"
    assert detail["failure_reason"] is None
    assert detail["status_note"].startswith("No audio content was found")


@pytest.mark.asyncio
async def test_duplicate_discovery_submission_reuses_the_active_job():
    """A second submit for a running topic must not queue the same seeds again."""
    from app.pipeline import main as pipeline

    active = {"job_id": "JOB00000009", "url": "search://dark/Hacking", "status": "running"}
    with (
        patch.object(pipeline, "_require_outbound_internet", AsyncMock()),
        patch.object(pipeline, "_require_kafka", AsyncMock()),
        patch.object(
            pipeline.pg_client, "ensure_user", AsyncMock(return_value={"user_id": "USR1"})
        ),
        patch.object(
            pipeline.pg_client, "get_active_job_for_url", AsyncMock(return_value=active)
        ),
        patch.object(pipeline.pg_client, "create_job", AsyncMock()) as create_job,
        patch.object(pipeline, "kafka_producer", SimpleNamespace(publish_search_request=AsyncMock())),
    ):
        result = await pipeline.submit_discovery_job(
            user_id="USR1", query="Hacking", network="dark", datatype="audio"
        )

    assert result["job_id"] == "JOB00000009"
    assert result["duplicate"] is True
    create_job.assert_not_awaited()


@pytest.mark.asyncio
async def test_discovery_guard_looks_up_the_url_it_creates():
    """No active job: the row is created under the same synthetic URL the guard used."""
    from app.pipeline import main as pipeline

    create_job_task = AsyncMock(
        return_value=(
            {"job_id": "JOB00000010", "url": "search://dark/Hacking"},
            "4a1c2f60-d1bb-4f9c-80ae-2e1d8ca82ad3",
        )
    )
    with (
        patch.object(pipeline, "_require_outbound_internet", AsyncMock()),
        patch.object(pipeline, "_require_kafka", AsyncMock()),
        patch.object(
            pipeline.pg_client, "ensure_user", AsyncMock(return_value={"user_id": "USR1"})
        ),
        patch.object(
            pipeline.pg_client, "get_active_job_for_url", AsyncMock(return_value=None)
        ) as lookup,
        patch.object(
            pipeline.pg_client,
            "create_job_with_task",
            create_job_task,
        ),
        patch.object(pipeline.pg_client, "update_job_status", AsyncMock()),
    ):
        result = await pipeline.submit_discovery_job(
            user_id="USR1", query="Hacking", network="dark", datatype="audio"
        )

    assert result["job_id"] == "JOB00000010"
    assert lookup.await_args.args[1] == "search://dark/Hacking"
    assert create_job_task.await_args.kwargs["url"] == "search://dark/Hacking"
    assert create_job_task.await_args.kwargs["worker_type"] == "discovery"
    assert create_job_task.await_args.kwargs["task_payload"]["query"] == "Hacking"
