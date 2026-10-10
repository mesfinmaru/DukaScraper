"""Regression tests for how a multi-site job settles, and how a retry is queued.

These cover two live defects seen on job ``JOB1791637596877`` (58 sites, language
English, datatype audio):

* 56 sites were skipped on purpose (55 held HTML in an audio-only crawl, 3 were
  language mismatches) and 2 were genuinely broken links. The job was reported
  as ``failed`` and the UI said "No content was stored — every crawled page
  failed or was skipped", hiding the 56 sites that behaved exactly as asked.
* The retry button reported "Resubmitted 2 site(s)" eight times and the two
  sites were never re-fetched: the messages were published *before* the job was
  moved back to ``running``, so the workers' "already finished" guard dropped
  them. The job's own site list then counted a timer from zero with no activity.
"""

from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from app.pipeline.schemas import CrawlRequest
from app.storage.postgres.client import (
    _SETTLE_STATUS_CASE,
    _SITE_OUTCOME_SQL,
    PostgreSQLClient,
)


class _FakeConnection:
    """Enough of an asyncpg connection for the settlement code paths."""

    def __init__(self, rows=(), fetch_rows=(), fetchval_result=None):
        self.rows = iter(rows)
        self.fetch_rows = list(fetch_rows)
        self.fetchval_result = fetchval_result
        self.queries = []
        self.executed = []

    def transaction(self):
        return self

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        return False

    async def fetchrow(self, query, *_params):
        self.queries.append(query)
        return next(self.rows)

    async def fetch(self, _query, *_params):
        if self.fetch_rows:
            return self.fetch_rows.pop(0)
        return []

    async def fetchval(self, _query, *_params):
        return self.fetchval_result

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


def test_partial_success_is_decided_by_the_sites_not_by_the_job():
    """A skipped site is an outcome, not a failure — and a failure is not a skip."""
    # The decision only counts real site rows; the job's own summary rows never
    # feed back in as if a site had succeeded or failed.
    assert "crawl_log.status = 'failed'" in _SETTLE_STATUS_CASE
    # A skipped site counts as "did not fail": that is what turns the live job
    # (55 filtered + 2 broken links) into needs_review instead of failed.
    assert "crawl_log.status IN ('completed', 'skipped')" in _SETTLE_STATUS_CASE
    assert "crawl_log.status IN ('completed', 'failed', 'skipped')" in _SITE_OUTCOME_SQL
    for synthetic in ("task_failed", "all_sites_failed", "some_sites_failed", "datatype_no_match"):
        assert synthetic in _SITE_OUTCOME_SQL
    assert "THEN 'needs_review'" in _SETTLE_STATUS_CASE
    assert "THEN 'skipped'" in _SETTLE_STATUS_CASE


@pytest.mark.asyncio
async def test_mixed_outcome_settles_as_needs_review_with_the_numbers():
    """A job where 2 of 7 sites failed reads as "needs review", with the split."""
    connection = _FakeConnection(
        rows=[{"status": "needs_review"}],
        fetch_rows=[
            [{"status": "skipped", "n": 5}, {"status": "failed", "n": 2}],
            [{"event_type": "http_404", "n": 2}],
        ],
        fetchval_result="audio",
    )
    client = _client(connection)

    result = await client.complete_job_task("JOB00000001")

    assert result == "needs_review"
    client._publish_job_event.assert_awaited_once_with(
        event="job_status", job_id="JOB00000001", status="needs_review"
    )
    assert len(connection.executed) == 1
    query, params = connection.executed[0]
    # The row written records a partial failure, not a total one.
    assert "'some_sites_failed', 'failed'" in query
    assert "'all_sites_failed'" not in query.split("INSERT")[1]
    assert params[1] == (
        "2 of 7 sites failed (http_404 ×2); 5 skipped — the requested "
        "audio content was not there"
    )


@pytest.mark.asyncio
async def test_summary_is_rewritten_not_appended():
    """Late messages settle the same job again; the reason must not pile up."""
    connection = _FakeConnection(
        rows=[{"status": "needs_review"}],
        fetch_rows=[
            [{"status": "skipped", "n": 1}, {"status": "failed", "n": 1}],
            [{"event_type": "http_404", "n": 1}],
        ],
        fetchval_result="all",
    )
    client = _client(connection)

    await client.complete_job_task("JOB00000001")

    query, _params = connection.executed[0]
    # One statement: drop whatever summary was there, then write the new one.
    assert "DELETE FROM crawl_log" in query
    assert "INSERT INTO crawl_log" in query


@pytest.mark.asyncio
async def test_default_wording_when_no_content_type_was_restricted():
    connection = _FakeConnection(
        rows=[{"status": "needs_review"}],
        fetch_rows=[
            [{"status": "completed", "n": 1}, {"status": "failed", "n": 1}],
            [{"event_type": "timeout", "n": 1}],
        ],
        fetchval_result="all",
    )
    client = _client(connection)

    await client.complete_job_task("JOB00000001")

    _query, params = connection.executed[0]
    assert params[1] == (
        "1 of 2 sites failed (timeout); 1 skipped — the requested content "
        "was not there"
    )


@pytest.mark.asyncio
async def test_reserve_job_tasks_reopens_a_finished_job():
    """Reserving retry work is what makes the job live again for the workers."""
    connection = _FakeConnection(rows=[{"status": "running"}])
    client = _client(connection)

    status = await client.reserve_job_tasks("JOB00000001", 2)

    assert status == "running"
    query = connection.queries[0]
    assert "active_tasks = active_tasks + $2" in query
    assert "THEN 'running'" in query
    assert "THEN NULL ELSE completed_at END" in query
    assert "status <> 'paused'" in query
    client._publish_job_event.assert_awaited_once_with(
        event="job_status", job_id="JOB00000001", status="running"
    )


@pytest.mark.asyncio
async def test_reserve_job_tasks_refuses_a_paused_job():
    connection = _FakeConnection(rows=[None])
    client = _client(connection)

    status = await client.reserve_job_tasks("JOB00000001", 2)

    assert status == ""
    client._publish_job_event.assert_not_awaited()


@pytest.mark.asyncio
async def test_release_job_tasks_never_goes_negative():
    connection = _FakeConnection()
    client = _client(connection)

    await client.release_job_tasks("JOB00000001", 3)

    query, params = connection.executed[0]
    assert "GREATEST(active_tasks - $2, 0)" in query
    assert params == ("JOB00000001", 3)


@pytest.mark.asyncio
async def test_resubmit_reserves_before_publishing(monkeypatch):
    """The job must be running before a consumer can see the message."""
    from app.pipeline import main as pipeline

    order = []
    published = []

    async def reserve(job_id, count):
        order.append(("reserve", job_id, count))
        return "running"

    async def release(job_id, count):
        order.append(("release", job_id, count))

    class Producer:
        async def send_and_wait(self, topic, value, key):
            request = CrawlRequest.model_validate_json(value)
            order.append(("publish", request.url))
            published.append(request)

    async def persist(**kwargs):
        order.append(("persist", len(order)))
        return kwargs["task_id"], True

    monkeypatch.setattr(pipeline, "_require_kafka", AsyncMock())
    monkeypatch.setattr(
        pipeline.pg_client,
        "get_job",
        AsyncMock(
            return_value={
                "job_id": "JOB00000011",
                "status": "failed",
                "language": "en",
                "datatype": "audio",
            }
        ),
    )
    monkeypatch.setattr(pipeline.pg_client, "reserve_job_tasks", reserve)
    monkeypatch.setattr(pipeline.pg_client, "release_job_tasks", release)
    monkeypatch.setattr(pipeline.pg_client, "create_durable_job_task", persist)
    monkeypatch.setattr(pipeline.pg_client, "allocate_item_id", AsyncMock(return_value="ITEM1"))
    monkeypatch.setattr(pipeline.pg_client, "mark_durable_job_task_dispatched", AsyncMock())
    monkeypatch.setattr(pipeline, "assign_worker_with_reason", lambda *_: ("surface", "default"))
    monkeypatch.setattr(
        pipeline, "kafka_producer", SimpleNamespace(ready=True, producer=Producer())
    )

    result = await pipeline.resubmit_job_sites(
        job_id="JOB00000011",
        urls=["https://example.com/a", "https://example.com/b"],
    )

    assert result["resubmitted"] == 2
    assert order == [
        ("reserve", "JOB00000011", 2),
        ("persist", 1),
        ("publish", "https://example.com/a"),
        ("persist", 3),
        ("publish", "https://example.com/b"),
    ]
    # A retry of an audio job stays an audio job.
    assert [r.datatype for r in published] == ["audio", "audio"]


@pytest.mark.asyncio
async def test_resubmit_gives_reserved_slots_back_when_publishing_fails(monkeypatch):
    from app.pipeline import main as pipeline

    released = []

    async def reserve(_job_id, _count):
        return "running"

    async def release(job_id, count):
        released.append((job_id, count))

    class Producer:
        async def send_and_wait(self, *_args, **_kwargs):
            raise RuntimeError("kafka down")

    async def persist(**kwargs):
        return kwargs["task_id"], True

    async def publish(_request):
        raise RuntimeError("kafka down")

    monkeypatch.setattr(pipeline, "_require_kafka", AsyncMock())
    monkeypatch.setattr(
        pipeline.pg_client,
        "get_job",
        AsyncMock(
            return_value={
                "job_id": "JOB00000012",
                "status": "failed",
                "language": "en",
                "datatype": "all",
            }
        ),
    )
    monkeypatch.setattr(pipeline.pg_client, "reserve_job_tasks", reserve)
    monkeypatch.setattr(pipeline.pg_client, "release_job_tasks", release)
    monkeypatch.setattr(pipeline.pg_client, "create_durable_job_task", persist)
    monkeypatch.setattr(pipeline.pg_client, "allocate_item_id", AsyncMock(return_value="ITEM1"))
    monkeypatch.setattr(pipeline.pg_client, "mark_durable_job_task_dispatched", AsyncMock())
    monkeypatch.setattr(pipeline, "assign_worker_with_reason", lambda *_: ("surface", "default"))
    monkeypatch.setattr(
        pipeline, "kafka_producer", SimpleNamespace(ready=True, producer=Producer())
    )

    from fastapi import HTTPException

    result = await pipeline.resubmit_job_sites(
        job_id="JOB00000012", urls=["https://example.com/a", "https://example.com/b"]
    )
    assert result["resubmitted"] == 2
    assert released == []
