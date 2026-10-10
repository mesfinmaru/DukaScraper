"""Regression tests for multi-site job task settlement."""

import json
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from app.storage.postgres.client import PostgreSQLClient
from app.services import job_task_queue


class _FakeConnection:
    def __init__(self, rows):
        self.rows = iter(rows)
        self.queries = []
        self.executed = []
        self.fetch_rows = []
        self.fetch_responses = []

    def transaction(self):
        return self

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        return False

    async def fetchrow(self, query, *params):
        self.queries.append(query)
        return next(self.rows)

    async def execute(self, query, *params):
        self.executed.append((query, params))

    async def fetch(self, query, *params):
        self.queries.append(query)
        if self.fetch_responses:
            return self.fetch_responses.pop(0)
        return self.fetch_rows

    async def fetchval(self, query, *params):
        self.queries.append(query)
        try:
            return next(self.rows)
        except StopIteration:
            return None


@pytest.mark.asyncio
async def test_failed_task_does_not_finish_job_while_tasks_remain(monkeypatch):
    client = PostgreSQLClient()
    connection = _FakeConnection([
        {"status": "running", "active_tasks": 2},
    ])
    pool = SimpleNamespace(
        acquire=lambda: _acquire(connection),
    )
    client.system_pool = pool
    client._publish_job_event = AsyncMock()

    result = await client.complete_job_task(
        "JOB00000001", failed=True, fail_reason="Site timeout"
    )

    assert result == "running"
    assert client._publish_job_event.await_count == 0
    assert len(connection.executed) == 1


@pytest.mark.asyncio
async def test_last_failed_task_finishes_job_and_preserves_failure_reason(monkeypatch):
    client = PostgreSQLClient()
    connection = _FakeConnection([
        {"status": "failed"},
    ])
    pool = SimpleNamespace(
        acquire=lambda: _acquire(connection),
    )
    client.system_pool = pool
    client._publish_job_event = AsyncMock()

    result = await client.complete_job_task(
        "JOB00000001", failed=True, fail_reason="Site timeout"
    )

    assert result == "failed"
    client._publish_job_event.assert_awaited_once_with(
        event="job_status", job_id="JOB00000001", status="failed"
    )
    assert len(connection.executed) == 1
    assert connection.executed[0][0].startswith("INSERT INTO crawl_log")
    assert connection.executed[0][1][1] == "Site timeout"


@pytest.mark.asyncio
async def test_last_failed_task_with_prior_success_needs_review():
    client = PostgreSQLClient()
    connection = _FakeConnection([{"status": "needs_review"}])
    client.system_pool = SimpleNamespace(acquire=lambda: _acquire(connection))
    client._publish_job_event = AsyncMock()

    result = await client.complete_job_task("JOB00000001", failed=True)

    assert result == "needs_review"
    assert "crawl_log.status = 'completed'" in connection.queries[0]
    client._publish_job_event.assert_awaited_once_with(
        event="job_status", job_id="JOB00000001", status="needs_review"
    )


@pytest.mark.asyncio
async def test_last_successful_task_with_prior_failure_needs_review():
    client = PostgreSQLClient()
    connection = _FakeConnection([{"status": "needs_review"}])
    client.system_pool = SimpleNamespace(acquire=lambda: _acquire(connection))
    client._publish_job_event = AsyncMock()

    result = await client.complete_job_task("JOB00000001")

    assert result == "needs_review"
    query = connection.queries[0]
    assert "crawl_log.status = 'completed'" in query
    assert "crawl_log.status = 'failed'" in query
    client._publish_job_event.assert_awaited_once_with(
        event="job_status", job_id="JOB00000001", status="needs_review"
    )


@pytest.mark.asyncio
async def test_durable_task_insert_increments_job_once(monkeypatch):
    task_id = "4a1c2f60-d1bb-4f9c-80ae-2e1d8ca82ad3"
    connection = _FakeConnection([{"task_id": task_id}])
    client = PostgreSQLClient()
    client.system_pool = SimpleNamespace(acquire=lambda: _acquire(connection))

    result = await client.create_durable_job_task(
        task_id=task_id,
        job_id="JOB00000001",
        topic="crawl.requests",
        worker_type="surface",
        payload={"job_id": "JOB00000001", "task_id": task_id},
    )

    assert result == (task_id, True)
    assert "ON CONFLICT DO NOTHING" in connection.queries[0]
    assert "active_tasks = active_tasks + $2" in connection.executed[0][0]
    assert connection.executed[0][1] == ("JOB00000001", 1)


@pytest.mark.asyncio
async def test_job_and_root_task_are_created_atomically():
    client = PostgreSQLClient()
    connection = _FakeConnection([{
        "job_id": "JOB00000001",
        "user_id": "USR00001",
        "url": "https://example.com",
        "language": "en",
        "status": "pending",
        "created_at": None,
        "assignment_reason": "default",
        "datatype": "all",
    }])
    client.system_pool = SimpleNamespace(acquire=lambda: _acquire(connection))
    client._publish_job_event = AsyncMock()

    job, task_id = await client.create_job_with_task(
        user_id="USR00001",
        url="https://example.com",
        language="en",
        assignment_reason="default",
        datatype="all",
        topic="crawl.requests",
        worker_type="surface",
        task_payload={"job_id": "", "task_id": None, "url": "https://example.com"},
    )

    assert job["job_id"] == "JOB00000001"
    assert len(connection.executed) == 1
    assert "INSERT INTO job_tasks" in connection.executed[0][0]
    stored_payload = json.loads(connection.executed[0][1][4])
    assert stored_payload["job_id"] == "JOB00000001"
    assert stored_payload["task_id"] == task_id
    assert connection.executed[0][1][1] == "JOB00000001"


@pytest.mark.asyncio
async def test_durable_task_claim_uses_owner_and_expiring_lease():
    task_id = "4a1c2f60-d1bb-4f9c-80ae-2e1d8ca82ad3"
    connection = _FakeConnection([{"task_id": task_id, "job_id": "JOB00000001"}])
    client = PostgreSQLClient()
    client.system_pool = SimpleNamespace(acquire=lambda: _acquire(connection))

    lease = await client.claim_durable_job_task(task_id, "surface", 900)

    assert lease
    assert "worker_type = $2" in connection.queries[0]
    assert "lease_until < NOW()" in connection.queries[0]
    assert "lease_token = $3::uuid" in connection.queries[0]
    assert connection.executed[0][1] == ("JOB00000001",)


@pytest.mark.asyncio
async def test_stale_lease_cannot_settle_a_reclaimed_task():
    task_id = "4a1c2f60-d1bb-4f9c-80ae-2e1d8ca82ad3"
    connection = _FakeConnection([None])
    client = PostgreSQLClient()
    client.system_pool = SimpleNamespace(acquire=lambda: _acquire(connection))
    client._publish_job_event = AsyncMock()

    result = await client.complete_job_task(
        "JOB00000001",
        task_id=task_id,
        lease_token="b893c246-51b6-465b-9411-b0b41cece73d",
    )

    assert result == ""
    assert len(connection.queries) == 1
    assert "lease_token = $4::uuid" in connection.queries[0]
    assert connection.executed == []


@pytest.mark.asyncio
async def test_duplicate_child_task_reuses_row_without_counting_twice():
    generated_id = "4a1c2f60-d1bb-4f9c-80ae-2e1d8ca82ad3"
    existing_id = "fa1c2f60-d1bb-4f9c-80ae-2e1d8ca82ad3"
    connection = _FakeConnection([None, {"task_id": existing_id}])
    client = PostgreSQLClient()
    client.system_pool = SimpleNamespace(acquire=lambda: _acquire(connection))

    result = await client.create_durable_job_task(
        task_id=generated_id,
        job_id="JOB00000001",
        topic="crawl.requests",
        worker_type="surface",
        payload={"job_id": "JOB00000001"},
        dedupe_key="child:parent:topic:https://example.com/child",
    )

    assert result == (existing_id, False)
    assert "dedupe_key" in connection.queries[1]
    assert connection.executed == []


@pytest.mark.asyncio
async def test_dispatch_scan_requeues_expired_worker_leases():
    connection = _FakeConnection([])
    connection.fetch_rows = [
        {
            "task_id": "4a1c2f60-d1bb-4f9c-80ae-2e1d8ca82ad3",
            "job_id": "JOB00000001",
            "topic": "crawl.requests",
            "worker_type": "surface",
            "payload": {"job_id": "JOB00000001"},
        }
    ]
    connection.fetch_responses = [[], connection.fetch_rows]
    client = PostgreSQLClient()
    client.system_pool = SimpleNamespace(acquire=lambda: _acquire(connection))

    tasks = await client.list_durable_job_tasks_to_dispatch(limit=25, resend_after_seconds=30)

    assert tasks == connection.fetch_rows
    assert "lease_until < NOW()" in connection.executed[0][0]
    assert "state = 'pending'" in connection.executed[0][0]
    assert "state = 'pending'" in connection.queries[1]


@pytest.mark.asyncio
async def test_dispatch_scan_settles_tasks_over_attempt_limit():
    task_id = "4a1c2f60-d1bb-4f9c-80ae-2e1d8ca82ad3"
    connection = _FakeConnection([
        {"task_id": task_id, "job_id": "JOB00000001"},
        {"job_id": "JOB00000001"},
        {"status": "failed"},
    ])
    connection.fetch_responses = [[{"task_id": task_id, "job_id": "JOB00000001"}], []]
    client = PostgreSQLClient()
    client.system_pool = SimpleNamespace(acquire=lambda: _acquire(connection))
    client._publish_job_event = AsyncMock()

    tasks = await client.list_durable_job_tasks_to_dispatch(
        limit=25, resend_after_seconds=30, max_attempts=5
    )

    assert tasks == []
    assert any("state = $3" in query and "lease_token = $4::uuid" in query for query in connection.queries)
    assert any("active_tasks = GREATEST(active_tasks - 1, 0)" in query for query in connection.queries)
    client._publish_job_event.assert_awaited_once_with(
        event="job_status", job_id="JOB00000001", status="failed"
    )


@pytest.mark.asyncio
async def test_watchdog_respects_live_durable_tasks():
    connection = _FakeConnection([])
    connection.fetch_rows = []
    client = PostgreSQLClient()
    client.system_pool = SimpleNamespace(acquire=lambda: _acquire(connection))

    jobs = await client.get_stale_running_jobs(1800)

    assert jobs == []
    query = connection.queries[0]
    assert "GREATEST(" in query
    assert "last_activity_at" in query
    assert "NOT EXISTS" in query
    assert "t.state IN ('pending', 'queued')" in query
    assert "t.lease_until >= NOW()" in query


@pytest.mark.asyncio
async def test_cancel_job_removes_job_and_related_rows():
    client = PostgreSQLClient()
    connection = _FakeConnection([{"job_id": "JOB00000001"}, "JOB00000001"])
    client.system_pool = SimpleNamespace(acquire=lambda: _acquire(connection))
    client._publish_job_event = AsyncMock()

    result = await client.cancel_job("JOB00000001")

    assert result == "JOB00000001"
    assert any("DELETE FROM job_tasks" in q[0] for q in connection.executed)
    assert any("DELETE FROM jobs" in q for q in connection.queries)


@pytest.mark.asyncio
async def test_cancel_job_is_idempotent_when_job_row_is_missing():
    client = PostgreSQLClient()
    connection = _FakeConnection([None, None])
    client.system_pool = SimpleNamespace(acquire=lambda: _acquire(connection))
    client._publish_job_event = AsyncMock()

    result = await client.cancel_job("JOB00000099")

    assert result == "JOB00000099"
    assert client._publish_job_event.await_count == 1


@pytest.mark.asyncio
async def test_enqueue_persists_before_publish(monkeypatch):
    from app.pipeline.schemas import SearchRequest

    order = []

    async def persist(**kwargs):
        order.append("postgres")
        return kwargs["task_id"], True

    async def dispatched(_task_id):
        order.append("dispatched")

    class Producer:
        async def send_and_wait(self, *_args, **_kwargs):
            order.append("kafka")

    monkeypatch.setattr(job_task_queue.pg_client, "create_durable_job_task", persist)
    monkeypatch.setattr(job_task_queue.pg_client, "mark_durable_job_task_dispatched", dispatched)

    task_id = await job_task_queue.enqueue_job_task(
        Producer(),
        "search.requests",
        SearchRequest(job_id="JOB1", query="amharic audio"),
    )

    assert task_id
    assert order == ["postgres", "kafka", "dispatched"]


@pytest.mark.asyncio
async def test_kafka_failure_keeps_task_in_outbox(monkeypatch):
    from app.pipeline.schemas import SearchRequest

    persisted = []
    marked = []

    async def persist(**kwargs):
        persisted.append(kwargs)
        return kwargs["task_id"], True

    async def dispatched(task_id):
        marked.append(task_id)

    class Producer:
        async def send_and_wait(self, *_args, **_kwargs):
            raise ConnectionError("broker down")

    monkeypatch.setattr(job_task_queue.pg_client, "create_durable_job_task", persist)
    monkeypatch.setattr(job_task_queue.pg_client, "mark_durable_job_task_dispatched", dispatched)

    task_id = await job_task_queue.enqueue_job_task(
        Producer(),
        "search.requests",
        SearchRequest(job_id="JOB1", query="amharic audio"),
    )

    assert len(persisted) == 1
    assert persisted[0]["task_id"] == task_id
    assert marked == []


@asynccontextmanager
async def _acquire(connection):
    yield connection
