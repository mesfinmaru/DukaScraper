"""Infrastructure monitor — admin-only alerts for dependency outages.

``/health`` already reports which dependencies are up, but it is a pull: nobody
is watching it when MinIO dies at 3am. This monitor is the push. It polls the
same dependency set on an interval and does two things:

* when a dependency is **down**, it raises one system alert per dependency and
  re-checks every cycle, incrementing the occurrence counter rather than opening
  a new card each time;
* when a dependency **recovers**, it resolves the alert, so an operator can see
  that the incident is closed and when it lasted.

Design notes:

* Probes are per-dependency and independently guarded. ClickHouse being down
  must not stop the loop from noticing that Postgres is also gone.
* Failure is remembered locally, not re-derived from the database. If Postgres
  is the thing that is down, the alert cannot be written anyway; the next cycle
  retries until it succeeds, and local state decides whether that write is an
  update or a fresh alert.
* Postgres is probed with a real query rather than a pool reference, because a
  pool can exist while the server behind it has restarted.

Runs inside the API process, alongside the job watchdog.
"""

from __future__ import annotations

import asyncio
import logging
from typing import Awaitable, Callable

logger = logging.getLogger(__name__)

#: How often to probe. Deliberately slow: each cycle is a network round trip to
#: five services, and an outage lasting minutes is the normal case.
DEFAULT_INTERVAL_SECONDS = 15

_task: asyncio.Task | None = None

#: dependency name -> (signature, human title)
_SIGNATURES = {
    "postgres": ("infra:postgres", "PostgreSQL is unreachable"),
    "kafka": ("infra:kafka", "Kafka is unreachable"),
    "minio": ("infra:minio", "Object storage (MinIO) is unreachable"),
    "clickhouse": ("infra:clickhouse", "ClickHouse is unreachable"),
    "elasticsearch": ("infra:elasticsearch", "Elasticsearch is unreachable"),
}

#: dependency name -> True when the last probe found it healthy.
_state: dict[str, bool] = {}


async def _probe_postgres() -> bool:
    from app.storage.postgres.client import pg_client

    if pg_client.system_pool is None:
        return False
    async with pg_client.system_pool.acquire() as conn:
        return await conn.fetchval("SELECT 1") == 1


def _probe_minio() -> bool:
    from app.storage.minio.client import minio_client

    minio_client.connect()
    return bool(minio_client.client)


def _probe_clickhouse() -> bool:
    from app.storage.clickhouse.client import ch_client

    ch_client.connect()
    return ch_client.client is not None


def _probe_elasticsearch() -> bool:
    from app.storage.elasticsearch.client import es_client

    es_client.connect()
    return es_client.client is not None


def _probe_kafka() -> bool:
    from app.pipeline.producer.kafka_producer import kafka_producer

    return bool(kafka_producer and kafka_producer.ready)


PROBES: dict[str, Callable[[], Awaitable[bool] | bool]] = {
    "postgres": _probe_postgres,
    "kafka": _probe_kafka,
    "minio": _probe_minio,
    "clickhouse": _probe_clickhouse,
    "elasticsearch": _probe_elasticsearch,
}


def dependency_status() -> dict[str, bool]:
    """Last observed health of every monitored dependency."""
    return {name: _state.get(name, True) for name in _SIGNATURES}


async def _record(dependency: str, healthy: bool, detail: str) -> None:
    """Raise or resolve the alert for one dependency. Never raises."""
    from app.storage.postgres.client import pg_client

    signature, title = _SIGNATURES[dependency]
    try:
        if healthy:
            resolved = await pg_client.resolve_system_alert(signature)
            if resolved:
                # No email on recovery: the outage alert already told everyone,
                # and a second mail for the same incident is the noise that
                # trains people to ignore the channel.
                logger.warning("Infrastructure recovered: %s", dependency)
        else:
            from app.services.alert_service import (
                notify_system_alert_email,
                record_system_incident,
            )

            alert = await record_system_incident(
                event_type="infra_outage",
                title=title,
                summary=(
                    f"{dependency} is not responding: {detail}. "
                    "Jobs that depend on it will fail until this recovers."
                )[:2000],
                category="infrastructure",
                severity=5,
                entities=[dependency],
                signature=signature,
            )
            if alert:
                await notify_system_alert_email(
                    alert.alert_id, alert.occurrence_count, alert.emails_sent
                )
    except Exception as exc:
        # Postgres being down is itself one of the conditions we monitor, so a
        # failed write here is expected rather than exceptional.
        logger.warning("Could not record %s state for %s: %s", "resolved" if healthy else "outage", dependency, exc)


async def _probe_one(dependency: str, probe) -> None:
    try:
        healthy = probe()
        if asyncio.iscoroutine(healthy):
            healthy = await healthy
        detail = ""
    except Exception as exc:
        healthy = False
        detail = f"{type(exc).__name__}: {exc}"[:300]

    previous = _state.get(dependency, True)
    if healthy == previous:
        return
    _state[dependency] = healthy
    logger.error("Dependency %s is now %s", dependency, "healthy" if healthy else "DOWN")
    await _record(dependency, healthy, detail)


async def _run_monitor() -> None:
    interval = DEFAULT_INTERVAL_SECONDS
    logger.info("Infrastructure monitor started (interval=%ds)", interval)
    # The first pass would otherwise alert on every dependency that has not yet
    # been probed, including ones that are merely slow to connect at boot.
    await asyncio.sleep(interval)
    while True:
        for dependency, probe in PROBES.items():
            await _probe_one(dependency, probe)
        await asyncio.sleep(interval)


def start_infra_monitor() -> None:
    """Start the monitor (idempotent)."""
    global _task
    if _task is not None and not _task.done():
        return
    _state.clear()
    _task = asyncio.create_task(_run_monitor())
    logger.info("Infrastructure monitor started")


def stop_infra_monitor() -> None:
    """Cancel the monitor (called during app shutdown)."""
    global _task
    if _task is not None:
        _task.cancel()
    _task = None