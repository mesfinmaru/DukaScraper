"""Durable PostgreSQL outbox for asynchronous job work.

Every task is stored before Kafka publication. Kafka is the fast transport;
PostgreSQL remains the source of truth and republishes unclaimed work after a
worker or broker restart.
"""

from __future__ import annotations

import asyncio
import json
import logging
from typing import Any
from uuid import uuid4

from app.common.config.settings import settings
from app.common.job_events import publish_job_stage
from app.storage.postgres.client import pg_client

logger = logging.getLogger(__name__)
_dispatcher_task: asyncio.Task | None = None


async def enqueue_job_task(
    producer: Any | None,
    topic: str,
    request: Any,
    *,
    worker_type: str | None = None,
    increment_active_tasks: bool = True,
    dedupe_key: str | None = None,
) -> str:
    """Persist a task before attempting immediate Kafka publication.

    A Kafka error does not discard the job: the dispatcher retries the row
    from PostgreSQL when the broker is reachable again.
    """
    from app.pipeline.schemas import CrawlRequest
    task_id = getattr(request, "task_id", None) or str(uuid4())
    request.task_id = task_id
    if isinstance(request, CrawlRequest) and not request.item_id:
        request.item_id = await pg_client.allocate_item_id()

    job_id = request.job_id
    assigned_worker = worker_type or getattr(request, "worker_type", None)
    if not assigned_worker:
        assigned_worker = "discovery" if topic == settings.search_request_topic else "transcribe"

    payload = json.loads(request.model_dump_json())
    if dedupe_key is None:
        parent_task_id = getattr(request, "parent_task_id", None)
        request_url = getattr(request, "url", None)
        if parent_task_id and request_url:
            # The worker type belongs in the key. A page discovered by the crawl
            # gets a `surface` task first; when it turns out to be a challenge the
            # surface worker escalates the SAME url to `deep`, and without the
            # worker in the key that escalation collided with the task it was
            # derived from — the deep task was rejected (see the fallback lookup
            # in create_durable_job_task) and the page was dropped. Measured on a
            # depth-1 crawl of scrapingcourse.com, that silently lost
            # `/cloudflare-challenge` and `/antibot-challenge`.
            dedupe_key = f"child:{job_id}:{topic}:{assigned_worker}:{request_url}"
        elif hasattr(request, "item_id") and getattr(request, "item_id", None):
            dedupe_key = f"item:{assigned_worker}:{getattr(request, 'item_id')}"

    task_id, created = await pg_client.create_durable_job_task(
        task_id=task_id,
        job_id=job_id,
        topic=topic,
        worker_type=assigned_worker,
        payload=payload,
        dedupe_key=dedupe_key,
        increment_active_tasks=increment_active_tasks,
    )
    request.task_id = task_id
    if not created:
        return task_id

    await publish_job_stage(
        job_id=job_id,
        stage="queued",
        state="active",
        detail="Task is durably queued and will resume when a worker is available.",
        url=getattr(request, "url", None),
        item_id=getattr(request, "item_id", None),
    )

    if producer is not None:
        try:
            await producer.send_and_wait(
                topic,
                value=request.model_dump_json().encode("utf-8"),
                key=job_id.encode("utf-8"),
            )
            await pg_client.mark_durable_job_task_dispatched(task_id)
        except Exception as exc:
            logger.warning(
                "Task %s for job %s remains in the durable outbox after Kafka publish failed: %s",
                task_id,
                job_id,
                exc,
            )
    return task_id


async def _dispatch_loop() -> None:
    from app.pipeline.producer.kafka_producer import kafka_producer

    interval = max(1, int(settings.JOB_TASK_DISPATCH_INTERVAL_SECONDS))
    logger.info("Durable job-task dispatcher started (interval=%ds)", interval)
    while True:
        try:
            rows = await pg_client.list_durable_job_tasks_to_dispatch(
                limit=100,
                resend_after_seconds=settings.JOB_TASK_RESEND_AFTER_SECONDS,
                max_attempts=settings.JOB_TASK_MAX_ATTEMPTS,
            )
            if rows:
                await kafka_producer.ensure_started()
                producer = kafka_producer.producer
                for row in rows:
                    try:
                        lease_token = None
                        if row["worker_type"] == "outbox":
                            lease_token = await pg_client.claim_durable_job_task(
                                row["task_id"], "outbox", settings.JOB_TASK_LEASE_SECONDS
                            )
                            if not lease_token:
                                continue
                        payload = row["payload"]
                        if isinstance(payload, str):
                            payload = json.loads(payload)
                        await producer.send_and_wait(
                            row["topic"],
                            value=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
                            key=row["job_id"].encode("utf-8"),
                        )
                        if lease_token:
                            await pg_client.complete_job_task(
                                row["job_id"],
                                task_id=row["task_id"],
                                lease_token=lease_token,
                            )
                        else:
                            await pg_client.mark_durable_job_task_dispatched(row["task_id"])
                    except Exception as exc:
                        logger.warning(
                            "Could not dispatch durable task %s; it will be retried: %s",
                            row["task_id"],
                            exc,
                        )
                        break
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.warning("Durable task recovery scan failed; retrying: %s", exc)
        await asyncio.sleep(interval)


def start_job_task_dispatcher() -> None:
    global _dispatcher_task
    if _dispatcher_task is None or _dispatcher_task.done():
        _dispatcher_task = asyncio.create_task(_dispatch_loop())


def stop_job_task_dispatcher() -> None:
    global _dispatcher_task
    if _dispatcher_task is not None and not _dispatcher_task.done():
        _dispatcher_task.cancel()
    _dispatcher_task = None
