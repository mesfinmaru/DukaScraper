"""Core crawl pipeline orchestration helpers.

This module keeps the job dispatch sequence in one place:
PostgreSQL job row -> Kafka CrawlRequest event.

NOTE: source_type has been REMOVED from job submission. Classification now
happens post-parsing via the llm-worker hosted intelligence pipeline (Groq),
not at job creation time. Worker assignment is now handled by the multi-signal
WorkerAssignmentEngine (app.common.constants.worker_assignment) instead of manual
selection - it inspects domain whitelists, WAF/CDN protection, Ethiopian domain
intelligence, URL path/query heuristics, and .onion/.i2p detection.
"""

from __future__ import annotations

import json
from typing import Any

from fastapi import HTTPException

from app.common.config.settings import settings
from app.common.constants.worker_assignment import assign_worker_with_reason
from app.common.logger.logger import logger
from app.pipeline.producer.kafka_producer import kafka_producer
from app.pipeline.schemas import CrawlRequest, SearchRequest
from app.pipeline.topics import topics
from app.services.connectivity_service import check_outbound_connectivity
from app.services.job_task_queue import enqueue_job_task
from app.storage.postgres.client import pg_client

#: Networks a discovery request may target. "all" is not a network with its own
#: engines - it searches surface, deep and dark concurrently and merges the
#: seeds (see ``TopicDiscoveryService._discover_all_networks``).
DISCOVERY_NETWORKS = ("surface", "deep", "dark", "all")


async def _require_outbound_internet() -> None:
    """Reject a crawl with a retryable 503 when the host has no internet.

    Without an uplink the job would still be persisted and published to Kafka,
    then spin in ``running`` until the watchdog failed it ~30 minutes later.
    This preflight turns that silent stall into an immediate, actionable
    message. The probe result is cached, so a batch pays the cost at most once
    per TTL. When ``CONNECTIVITY_CHECK_ENABLED`` is false the check is skipped.
    """
    if not settings.CONNECTIVITY_CHECK_ENABLED:
        return
    result = await check_outbound_connectivity()
    if not result.online:
        logger.warning("Crawl rejected: %s", result.error)
        raise HTTPException(
            status_code=503,
            detail=(
                "No internet connection detected on the crawler. "
                "Connect to the internet and start the crawl again."
            ),
        )


async def _require_kafka() -> None:
    """Connect the Kafka producer on demand, or fail with a retryable 503.

    The API frequently boots before the broker is listening, so a failed
    startup attempt must not disable job submission for the lifetime of the
    container. We retry the connection here (a background task retries in
    parallel) instead of rejecting every submission until a restart.
    """
    if kafka_producer is None:
        raise HTTPException(
            status_code=503,
            detail="Kafka is unavailable; retry after the messaging service is ready",
        )
    try:
        await kafka_producer.ensure_started()
    except Exception as exc:
        logger.warning("Kafka unavailable for job submission: %s", exc)
        raise HTTPException(
            status_code=503,
            detail="Kafka is unavailable; retry after the messaging service is ready",
        ) from exc


async def submit_discovery_job(
    *,
    user_id: str,
    query: str,
    network: str = "surface",
    language: str = "en",
    datatype: str = "all",
    max_results: int | None = None,
    max_depth: int = 5,
    recursive_config: dict[str, Any] | None = None,
    engines: list[str] | None = None,
    job_params: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Create a job row and publish a SearchRequest for the discovery-worker.

    This is the topic-based counterpart of :func:`submit_crawl_job`: instead of
    a seed URL the job starts from a query, and the discovery-worker resolves
    it into plain CrawlRequests. The job row's ``url`` is the synthetic marker
    ``search://<network>/<query>`` so it is obvious in the UI that the seeds
    came from discovery rather than a hand-entered URL.

    ``network`` chooses which engine list is queried; it is NOT a worker
    choice - emitted seeds are still routed by the WorkerAssignmentEngine.
    """
    network = (network or "surface").lower()
    if network not in DISCOVERY_NETWORKS:
        raise HTTPException(
            status_code=400,
            detail=f"network must be one of {DISCOVERY_NETWORKS}",
        )
    query = (query or "").strip()
    if not query:
        raise HTTPException(status_code=400, detail="query must not be empty")

    await _require_outbound_internet()
    from app.storage.postgres.client import _normalize_user_id

    normalized_user_id = _normalize_user_id(user_id)
    existing_user = await pg_client.ensure_user(normalized_user_id)
    actual_user_id = existing_user["user_id"]

    job_url = f"search://{network}/{query}"

    # --- Duplicate-job guard ---
    # The same guarantee crawl submissions get: a double click (or a resent
    # request) must not fan the same query out twice. The seeds one discovery
    # job produces look exactly like a second job's, so this has to be settled
    # before the row exists rather than after the duplicate has been queued.
    try:
        active = await pg_client.get_active_job_for_url(actual_user_id, job_url)
        if active:
            logger.info(
                "Duplicate discovery suppressed for %s — active job %s already exists",
                job_url, active["job_id"],
            )
            return {
                "message": "This topic is already being discovered — returning the active job",
                "job_id": active["job_id"],
                "network": network,
                "query": query,
                "max_results": (
                    max_results
                    if max_results is not None
                    else settings.SEARCH_DEFAULT_MAX_RESULTS
                ),
                "duplicate": True,
                "kafka_topic": topics.SEARCH_REQUESTS,
            }
    except HTTPException:
        raise
    except Exception as guard_err:
        logger.warning("Duplicate discovery guard failed (non-fatal): %s", guard_err)

    search_request = SearchRequest(
        job_id="",
        query=query,
        network=network,
        language=language,
        datatype=datatype,
        max_results=max_results if max_results is not None else settings.SEARCH_DEFAULT_MAX_RESULTS,
        engines=engines,
        max_depth=max_depth,
        recursive_config=dict(recursive_config or {"enable_extraction": True}),
        job_params=job_params or {},
    )
    job_row, task_id = await pg_client.create_job_with_task(
        user_id=actual_user_id,
        url=job_url,
        language=language,
        assignment_reason=f"topic_discovery:{network}",
        datatype=datatype,
        topic=topics.SEARCH_REQUESTS,
        worker_type="discovery",
        task_payload=json.loads(search_request.model_dump_json()),
    )
    search_request = search_request.model_copy(
        update={"job_id": job_row["job_id"], "task_id": task_id}
    )

    await pg_client.update_job_status(job_row["job_id"], "running")

    logger.info(
        "Submitted discovery job %s — network=%s query=%r (datatype=%s, max_results=%s)",
        job_row["job_id"], network, query, datatype, search_request.max_results,
    )
    return {
        "message": "Topic discovery job submitted successfully",
        "job_id": job_row["job_id"],
        "network": network,
        "query": query,
        "max_results": search_request.max_results,
        "kafka_topic": topics.SEARCH_REQUESTS,
    }


async def submit_crawl_job(
    *,
    user_id: str,
    url: str,
    language: str = "am",
    datatype: str = "all",
    worker_override: str | None = None,
    max_depth: int = 5,
    recursive_config: dict[str, Any] | None = None,
    job_params: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Create the job row and publish the matching Kafka request.

    Worker assignment is fully deterministic (rules engine), not manual:
      1. Dark web (.onion/.i2p) -> DARK
      2. Known WAF/CDN-protected domains -> DEEP
      3. Global auth/JS-heavy platform whitelist -> DEEP
      4. Ethiopian gov/telecom domains -> DEEP
      5. URL path heuristics (login/admin/checkout/sso/etc.) -> DEEP
      6. Query param heuristics (oauth/sso/token/etc.) -> DEEP
      7. Ethiopian curated SURFACE-safe domains (news/academic) -> SURFACE
      8. Default fallback -> SURFACE

    An explicit `worker_override` still takes priority over all rules, but is
    optional and no longer required for correct routing.
    """

    await _require_outbound_internet()
    from app.storage.postgres.client import _normalize_user_id
    worker_type, assignment_reason = assign_worker_with_reason(url, worker_override)

    # --- Force DEEP worker when auto_signup or credentials are requested ---
    # These features require browser automation (Patchright) which only the
    # deep worker provides.  Surface and dark workers are HTTP-only.
    _job_params = job_params or {}
    if (
        _job_params.get("auto_signup")
        or _job_params.get("allow_login")
        or _job_params.get("allow_signup")
        or _job_params.get("credentials")
    ):
        if worker_type != "deep":
            logger.info(
                "Routing %s to deep worker (auto_signup=%s, credentials=%s) — "
                "overriding assignment from %s",
                url, _job_params.get("auto_signup"), bool(_job_params.get("credentials")),
                worker_type,
            )
            worker_type = "deep"
            assignment_reason = "auto_signup_or_credentials"

    normalized_user_id = _normalize_user_id(user_id)
    existing_user = await pg_client.ensure_user(normalized_user_id)
    actual_user_id = existing_user["user_id"]

    # --- Duplicate-job guard ---
    # A URL that is already queued/running for this user is NOT re-submitted;
    # the existing job is returned instead so repeated "Start crawl" clicks
    # never spawn duplicate crawls of the same URL.
    try:
        active = await pg_client.get_active_job_for_url(actual_user_id, url)
        if active:
            logger.info(
                "Duplicate submission suppressed for %s — active job %s already exists",
                url, active["job_id"],
            )
            return {
                "message": "This URL is already being crawled — returning the active job",
                "job_id": active["job_id"],
                "assigned_worker": worker_type,
                "assignment_reason": "duplicate_active_job",
                "max_depth": max_depth,
                "duplicate": True,
                "kafka_topic": topics.CRAWL_REQUESTS,
            }
    except HTTPException:
        raise
    except Exception as guard_err:
        logger.warning("Duplicate-job guard failed (non-fatal): %s", guard_err)

    # Inject seed_url into recursive_config so recursive_crawl_service
    # can restrict links to the same domain as the original seed.
    effective_config = dict(recursive_config or {})
    effective_config.setdefault("seed_url", url)
    effective_config.setdefault("same_domain_only", True)

    job_event = CrawlRequest(
        job_id="",
        url=url,
        worker_type=worker_type,
        language=language,
        datatype=datatype,
        depth=0,
        max_depth=max_depth,
        parent_url=None,
        recursive_config=effective_config,
        job_params=job_params or {},
        item_id=await pg_client.allocate_item_id(),
    )
    job_row, task_id = await pg_client.create_job_with_task(
        user_id=actual_user_id,
        url=url,
        language=language,
        assignment_reason=assignment_reason,
        datatype=datatype,
        topic=topics.CRAWL_REQUESTS,
        worker_type=worker_type,
        task_payload=json.loads(job_event.model_dump_json()),
    )
    job_event = job_event.model_copy(
        update={"job_id": job_row["job_id"], "task_id": task_id}
    )

    await pg_client.update_job_status(job_row["job_id"], "running")

    logger.info(
        "Submitted crawl job %s for %s -> %s worker (reason=%s, datatype=%s, max_depth=%s)",
        job_row["job_id"],
        url,
        worker_type,
        assignment_reason,
        datatype,
        max_depth,
    )
    return {
        "message": "Scraping job submitted successfully",
        "job_id": job_row["job_id"],
        "assigned_worker": worker_type,
        "assignment_reason": assignment_reason,
        "max_depth": max_depth,
        "kafka_topic": topics.CRAWL_REQUESTS,
    }


async def resubmit_job_sites(
    *,
    job_id: str,
    urls: list[str],
    max_depth: int = 5,
) -> dict[str, Any]:
    """Re-crawl specific sites *inside* an existing job.

    Used by the Job Detail page's failed-sites retry: instead of spawning a
    brand-new job per failed URL, the failed URLs are re-published as ordinary
    CrawlRequests carrying the SAME ``job_id``. The sites re-appear in the
    job's own site-progress feed (workers emit ``site_started`` for them), the
    failed count drops back to zero, and any new failure is counted fresh.

    Task accounting keeps the job lifecycle consistent: the resubmitted sites
    become new outstanding tasks, so the job cannot be reported complete while
    they are still in flight, and a terminal job is moved back to ``running``.
    """
    if not urls:
        raise HTTPException(status_code=400, detail="No URLs to resubmit")

    job = await pg_client.get_job(job_id)
    if not job:
        raise HTTPException(status_code=404, detail="Job not found")

    language = job.get("language") or "am"
    # Retry the sites as the job they belong to: a re-crawled page must be held
    # to the same content type, otherwise a retry inside an audio job would
    # silently start capturing HTML.
    datatype = job.get("datatype") or "all"

    # Reserve the work BEFORE publishing it. A consumer can pick a message up
    # within milliseconds, and a worker that sees a still-terminal job treats
    # the site as already finished and drops it — which is why a retry could
    # report "2 sites requeued" while the job's site list never moved. Making
    # the job ``running`` with these sites outstanding first closes that window.
    reopened = await pg_client.reserve_job_tasks(job_id, len(urls))
    if not reopened:
        raise HTTPException(
            status_code=409,
            detail="This job cannot be reopened for a retry right now (it may be paused).",
        )

    published = 0
    producer = kafka_producer.producer if kafka_producer.ready else None
    for url in urls:
        try:
            worker_type, _reason = assign_worker_with_reason(url, None)
            request = CrawlRequest(
                job_id=job_id,
                url=url,
                worker_type=worker_type,
                language=language,
                datatype=datatype,
                depth=0,
                max_depth=max_depth,
                parent_url=None,
                recursive_config={"seed_url": url, "same_domain_only": True},
                job_params={},
            )
            await enqueue_job_task(
                producer,
                topics.CRAWL_REQUESTS,
                request,
                increment_active_tasks=False,
            )
            published += 1
        except HTTPException:
            raise
        except Exception as exc:
            logger.error("Resubmit failed for %s in job %s: %s", url, job_id, exc)

    if published == 0:
        # Nothing went out — hand the reserved slots straight back, or the job
        # would wait forever on work that will never arrive.
        await pg_client.release_job_tasks(job_id, len(urls))
        raise HTTPException(
            status_code=503,
            detail="Message broker unavailable — the sites were not requeued. Please retry in a moment.",
        )

    if published < len(urls):
        await pg_client.release_job_tasks(job_id, len(urls) - published)
        logger.warning(
            "Only %d of %d site(s) were requeued into job %s — released the rest",
            published, len(urls), job_id,
        )

    logger.info(
        "Resubmitted %d site(s) into job %s (language=%s, max_depth=%s)",
        published, job_id, language, max_depth,
    )
    return {
        "message": f"Resubmitted {published} site(s) into job {job_id}",
        "job_id": job_id,
        "resubmitted": published,
        "urls": list(urls),
        "kafka_topic": topics.CRAWL_REQUESTS,
    }
