"""
Dark Worker — Tor SOCKS5 proxy crawl pipeline.

Consumes crawl requests from Kafka, fetches pages through the Tor network
via a persistent ``httpx.AsyncClient`` with connection pooling, validates
the response, extracts recursive links, and publishes structured
``CrawlResult`` messages back to Kafka (``crawl.raw``).

Key improvements over a naive implementation:
  - **Persistent Tor HTTP client** — reuses the same ``httpx.AsyncClient``
    across requests so Tor circuits and SOCKS5 connections are kept alive.
    Creating a new client per request through Tor is extremely slow.
  - **Response size protection** — ``MAX_RESPONSE_BYTES`` prevents OOM
    from unexpectedly large payloads.
  - **URL validation** — ``is_valid_http_url`` and ``is_onion_url`` guards
    from ``app.common.utils.url_utils``.
  - **Configurable timeouts** — every timeout, retry, and concurrency
    parameter can be overridden via environment variables.
  - **Politeness / validation** — respects ``robots.txt`` via
    ``PolitenessService`` and validates page quality via
    ``PageValidationService``.
"""

import asyncio
import io
import json
import logging
import os
import re
import signal
import sys
import time

import httpx
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from minio import Minio
from pydantic import ValidationError

# --- Path Setup ---
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "../../")))

# --- Environment-aware settings ---
APP_ENV = os.getenv("APP_ENV")
if APP_ENV == "wsl":
    from app.common.config import wsl_settings  # noqa

from app.common.config.settings import settings
from app.common.job_events import (
    install_job_log_relay,
    publish_job_stage,
)
from app.common.logger.logger import setup_logging as _setup_worker_logging
from app.common.utils.url_utils import is_onion_url, is_valid_http_url
from app.pipeline.schemas import CrawlRequest, CrawlResult
from app.services.dead_letter_service import publish_crawl_dead_letter
from app.services.content_ingestion_service import ContentIngestionService, ContentKind
from app.services.job_task_queue import enqueue_job_task
from app.services.page_validation_service import PageValidationService
from app.services.politeness_service import PolitenessService
from app.services.raw_object_store import RawObjectStore
from app.services.recursive_crawl_service import extract_and_queue_children
from app.services.tor_http_client import build_tor_http_client
from app.storage.clickhouse.client import ch_client
from app.storage.postgres.client import pg_client
from workers.common import (
    HttpPageInteraction,
    bind_durable_task_lease,
    complete_job_task_from_message,
    claim_durable_task_from_message,
    enrich_http_page,
    fail_job_from_message,
    handoff_durable_task,
    start_durable_task_heartbeat,
    stop_durable_task_heartbeat,
    unbind_durable_task_lease,
    wait_while_paused as _wait_while_paused,
)
from workers.health import HealthServer
from workers.metrics import WorkerMetrics

# --- Escalation ---
MAX_RETRY_COUNT = 3  # Circuit-breaker on escalation loops

# HTML patterns indicating anti-bot challenges that httpx can't solve
CHALLENGE_PATTERNS = [
    r'checking\s+your\s+browser',
    r'verify\s+you\s+are\s+human',
    # JS-gate shells that hand out no content until the browser runs their
    # script. Measured live on
    # exploitivzcm5dawzhe6c32bbylyggbjvh5dyvsvb5lkuz5ptmunkmqd.onion: the site
    # answers every request with a 13 KB /challenge/?return=/ shell titled
    # "Verify Humanity" (15 characters of text). httpx fetched the shell, no
    # pattern matched, and the gate was stored as if it were the page — the job
    # then failed with "insufficient_content" while the real content was one
    # browser render away.
    r'verify\s+human(?:ity)?',
    r'human\s+verification',
    r'prove\s+you.{0,12}human',
    r'attention\s+required',
    r'just\s+a\s+moment',
    r'cf-challenge|challenge-platform',
    r'hcaptcha|recaptcha|turnstile',
    r'perimeterx|px-captcha|datadome|akamai.*bot',
]
_CHALLENGE_RE = re.compile('|'.join(CHALLENGE_PATTERNS), re.IGNORECASE)

# HTTP status codes that warrant escalation to browser-based deep worker
ESCALATION_STATUS_CODES = {401, 403, 407, 429, 451}

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------
if APP_ENV == "docker":
    _setup_worker_logging(level=logging.INFO, json_output=True)
else:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    )
logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Kafka configuration
# ---------------------------------------------------------------------------
KAFKA_BOOTSTRAP_SERVERS: str = settings.KAFKA_BOOTSTRAP_SERVERS
CONSUME_TOPIC: str = settings.crawl_request_topic
PRODUCE_TOPIC: str = settings.crawl_raw_topic
WORKER_TYPE: str = "dark"
RAW_STORE = RawObjectStore()

# ---------------------------------------------------------------------------
# Tor proxy
# ---------------------------------------------------------------------------
# Supports both ``socks5h://`` (preferred – resolves .onion through Tor)
# and the legacy ``socks5://`` scheme.
TOR_PROXY_URL: str = os.getenv("TOR_SOCKS5_PROXY", settings.tor_proxy_url)

# ---------------------------------------------------------------------------
# MinIO
# ---------------------------------------------------------------------------
BUCKET_NAME: str = settings.MINIO_RAW_BUCKET

minio_client = Minio(
    settings.MINIO_ENDPOINT,
    access_key=settings.MINIO_ROOT_USER,
    secret_key=settings.MINIO_ROOT_PASSWORD,
    secure=settings.MINIO_SECURE,
)

# --- Concurrency ---
MAX_CONCURRENT_TASKS: int = settings.DARK_MAX_CONCURRENT_TASKS
semaphore = asyncio.Semaphore(MAX_CONCURRENT_TASKS)

# --- Fetch settings ---
FETCH_RETRIES: int = settings.DARK_FETCH_RETRIES
MAX_RESPONSE_BYTES: int = settings.DARK_MAX_RESPONSE_BYTES
CONNECT_TIMEOUT: float = settings.DARK_CONNECT_TIMEOUT
READ_TIMEOUT: float = settings.DARK_READ_TIMEOUT
WRITE_TIMEOUT: float = settings.DARK_WRITE_TIMEOUT
POOL_TIMEOUT: float = settings.DARK_POOL_TIMEOUT

# --- Default HTTP headers ---
DEFAULT_HEADERS: dict[str, str] = settings.DARK_DEFAULT_HEADERS


# =========================================================================
# Persistent Tor HTTP Client
# =========================================================================

def _build_tor_http_client() -> httpx.AsyncClient:
    """Create a long-lived ``httpx.AsyncClient`` routed through Tor.

    Thin wrapper over the shared ``build_tor_http_client`` so the dark crawl
    worker and dark-network topic discovery use one implementation. The client
    is meant to be reused across all requests so that SOCKS5 connections and
    Tor circuits are kept alive.  A *new* client must be created if the Tor
    proxy restarts.
    """
    return build_tor_http_client(
        proxy_url=TOR_PROXY_URL,
        max_connections=MAX_CONCURRENT_TASKS,
        connect_timeout=CONNECT_TIMEOUT,
        read_timeout=READ_TIMEOUT,
        write_timeout=WRITE_TIMEOUT,
        pool_timeout=POOL_TIMEOUT,
        headers=DEFAULT_HEADERS,
        verify=False,  # Tor exit nodes may present untrusted certs
    )


# =========================================================================
# Fetch with retry, response-size protection, and decode
# =========================================================================

async def fetch_url(
    client: httpx.AsyncClient,
    url: str,
) -> tuple[str, int, str]:
    """Fetch *url* through the Tor proxy with retries.

    Returns ``(html, status_code, final_url)``.
    """
    html = ""
    status_code = 599
    final_url = url

    logger.info(
        "TOR FETCH START — url=%s proxy=%s is_onion=%s",
        url,
        TOR_PROXY_URL,
        is_onion_url(url),
    )

    if not is_valid_http_url(url):
        logger.error("Invalid HTTP/HTTPS URL: %s", url)
        return "", 599, url

    total_attempts = FETCH_RETRIES + 1

    for attempt in range(1, total_attempts + 1):
        logger.info("Tor fetch attempt %d/%d for %s", attempt, total_attempts, url)

        try:
            response = await client.get(url)
            status_code = response.status_code
            final_url = str(response.url)

            raw_bytes = response.content

            # --- Response size protection ---
            if len(raw_bytes) > MAX_RESPONSE_BYTES:
                logger.warning(
                    "Response too large: %d bytes (max %d). Skipping body for %s",
                    len(raw_bytes),
                    MAX_RESPONSE_BYTES,
                    url,
                )
                return "", status_code, final_url

            # --- Decode ---
            encoding = response.encoding or "utf-8"
            try:
                html = raw_bytes.decode(encoding, errors="replace")
            except (LookupError, UnicodeError):
                html = raw_bytes.decode("utf-8", errors="replace")

            if not html:
                logger.warning("Empty response body for %s", url)
                if attempt < total_attempts:
                    await asyncio.sleep(2)
                    continue
                return "", status_code, final_url

            logger.info(
                "Tor fetch OK — status=%d final_url=%s bytes=%d chars=%d",
                status_code,
                final_url,
                len(raw_bytes),
                len(html),
            )
            return html, status_code, final_url

        except httpx.ProxyError as exc:
            logger.error("Tor proxy error (attempt %d/%d) url=%s: %s", attempt, total_attempts, url, exc)
        except httpx.ConnectError as exc:
            logger.error("Tor connection error (attempt %d/%d) url=%s: %s", attempt, total_attempts, url, exc)
        except httpx.TimeoutException as exc:
            logger.error("Tor timeout (attempt %d/%d) url=%s: %s", attempt, total_attempts, url, exc)
        except httpx.RequestError as exc:
            logger.error("Tor request error (attempt %d/%d) url=%s: %s", attempt, total_attempts, url, exc)
        except Exception as exc:
            logger.error(
                "Unexpected Tor error (attempt %d/%d) url=%s: %s",
                attempt,
                total_attempts,
                url,
                exc,
                exc_info=True,
            )

        if attempt < total_attempts:
            await asyncio.sleep(3)

    logger.error("Tor fetch FAILED after %d attempts — url=%s status=%d", total_attempts, url, status_code)
    return html, status_code, final_url


# =========================================================================
# Recursive link extraction (thin wrapper for this worker's topics)
# =========================================================================

async def _extract_and_queue_children(
    producer: AIOKafkaProducer,
    request: CrawlRequest,
    html: str,
    pagination_urls: list[str] | None = None,
) -> tuple[list[str], int, int]:
    """Thin wrapper around the shared recursive_crawl_service."""
    if not html:
        return [], 0, 0

    try:
        return await extract_and_queue_children(
            producer=producer,
            request=request,
            html=html,
            consume_topic=CONSUME_TOPIC,
            redis_url=settings.REDIS_URL,
            pagination_urls=pagination_urls,
        )
    except Exception as exc:
        logger.error("Recursive crawling failed for %s: %s", request.url, exc, exc_info=True)
        return [], 0, 0


# =========================================================================
# Escalation: dark -> deep (for anti-bot challenges)
# =========================================================================

async def escalate_to_deep(
    producer: AIOKafkaProducer,
    request: CrawlRequest,
    reason: str,
) -> bool:
    """Requeue a job to the DEEP worker when httpx can't handle the page.

    The deep worker automatically detects .onion/.i2p URLs and creates
    a Tor-proxied browser context — so the Tor routing is preserved.

    Returns True when the message was requeued; False when the escalation
    budget was exhausted (the caller must close the site out itself).
    """
    if request.retry_count >= MAX_RETRY_COUNT:
        logger.warning(
            "[%s] Exceeded max escalation retries (%d); giving up on %s",
            request.job_id, MAX_RETRY_COUNT, request.url,
        )
        return False

    escalated = request.model_copy(
        update={
            "task_id": None,
            "parent_task_id": request.task_id,
            "worker_type": "deep",
            "retry_count": request.retry_count + 1,
            "escalation_reason": reason,
        },
    )
    await enqueue_job_task(producer, CONSUME_TOPIC, escalated, worker_type="deep")
    logger.warning(
        "[%s] Escalated %s to DEEP worker (reason=%s, retry=%d)",
        request.job_id, request.url, reason, escalated.retry_count,
    )
    return True


def _detect_challenge(html: str, status_code: int) -> str | None:
    """Check if response indicates an anti-bot challenge.

    Returns a reason string if escalation is warranted, else None.
    """
    if status_code in ESCALATION_STATUS_CODES:
        return f"http_{status_code}"
    if html and _CHALLENGE_RE.search(html):
        return "anti_bot_challenge_detected"
    return None


# =========================================================================
# MinIO upload (sync in thread)
# =========================================================================

def _upload_to_minio_sync(job_id: str, payload_bytes: bytes) -> bool:
    try:
        if not minio_client.bucket_exists(BUCKET_NAME):
            minio_client.make_bucket(BUCKET_NAME)
        filename = f"{WORKER_TYPE}_raw_{job_id}.json"
        minio_client.put_object(
            bucket_name=BUCKET_NAME,
            object_name=filename,
            data=io.BytesIO(payload_bytes),
            length=len(payload_bytes),
            content_type="application/json",
        )
        logger.info("Saved %s to MinIO bucket '%s'", filename, BUCKET_NAME)
        return True
    except Exception as exc:
        logger.error("MinIO upload failed for %s: %s", job_id, exc, exc_info=True)
        return False


async def save_to_minio(job_id: str, payload_bytes: bytes) -> bool:
    return await asyncio.to_thread(_upload_to_minio_sync, job_id, payload_bytes)


# =========================================================================
# Request processing
# =========================================================================

async def process_request(
    producer: AIOKafkaProducer,
    http_client: httpx.AsyncClient,
    message_value: bytes,
) -> None:
    """Process a single crawl request routed through the Tor SOCKS5 proxy."""
    try:
        data = json.loads(message_value)
        request = CrawlRequest(**data)
    except ValidationError as exc:
        logger.error("Invalid message schema: %s", exc)
        return
    except json.JSONDecodeError:
        logger.error("Malformed JSON in Kafka message: %s", message_value[:200])
        return

    if request.worker_type != WORKER_TYPE:
        logger.debug("Skipping job %s — worker_type='%s' != '%s'",
                     request.job_id, request.worker_type, WORKER_TYPE)
        return

    # --- Pause gate ---
    # Wait rather than skip: discarding the message would lose this page.
    await _wait_while_paused(request.job_id)

    # --- Dedup: skip jobs already completed (prevents re-processing on worker restart)
    try:
        existing_job = await pg_client.get_job(request.job_id)
        if existing_job and existing_job["status"] in ("completed", "failed", "skipped"):
            logger.info(
                "Skipping already-%s job %s for %s (depth=%d) — no re-fetch",
                existing_job["status"], request.job_id, request.url, request.depth,
            )
            return
    except Exception as dedup_err:
        logger.debug("Job status check failed (non-fatal): %s", dedup_err)

    item_id = request.item_id or await pg_client.allocate_item_id()
    request.item_id = item_id
    await publish_job_stage(
        job_id=request.job_id, url=request.url, stage="site_started", state="active",
    )
    logger.info(
        "Processing dark job %s [%s] depth=%d/%d url=%s item=%s",
        request.job_id,
        request.language,
        request.depth,
        request.max_depth,
        request.url,
        item_id,
    )

    # --- Politeness (robots.txt) ---
    politeness = PolitenessService(settings.REDIS_URL, DEFAULT_HEADERS["User-Agent"])
    try:
        if not await politeness.allowed(request.url):
            # One robots-disallowed page must not flip the whole job to
            # 'skipped' — the outstanding-task counter owns the final status.
            await pg_client.record_crawl_log(
                request.job_id, item_id, request.url, WORKER_TYPE,
                "robots_disallowed", "skipped", request.retry_count,
            )
            await publish_job_stage(
                job_id=request.job_id, url=request.url, stage="site_finished",
                state="failed", detail="Blocked by robots.txt",
            )
            return
        await politeness.wait_for_turn(request.url)
    finally:
        await politeness.close()

    # --- Multi-format content: PDF / DOCX / audio are not HTML ---
    # Uses the same shared classification and the same persistent Tor client as
    # the HTML path, so dark behaves identically to surface/deep.
    content_kind = ContentIngestionService.classify_url(request.url)
    if content_kind is not ContentKind.HTML:
        await _process_non_html_content(
            producer, request, item_id, content_kind, http_client=http_client
        )
        return

    # --- Fetch through Tor ---
    await publish_job_stage(
        job_id=request.job_id, url=request.url, stage="fetching", state="active",
    )
    start_time = time.perf_counter()
    try:
        html, status_code, final_url = await fetch_url(http_client, request.url)
        await publish_job_stage(
            job_id=request.job_id, url=request.url, stage="fetching", state="passed",
            detail=f"HTTP {status_code}",
        )
    except Exception as exc:
        logger.warning("Request error for %s via Tor: %s", request.url, exc)
        html, status_code, final_url = "", 599, request.url
        await publish_job_stage(
            job_id=request.job_id, url=request.url, stage="fetching", state="failed",
            detail="Fetch error",
        )

    latency_ms = int((time.perf_counter() - start_time) * 1000)

    # Per-attempt performance metric (mirrors surface worker; non-fatal —
    # ClickHouse outages must never break the crawl pipeline).
    try:
        ch_client.write_crawler_performance(
            job_id=request.job_id,
            item_id=item_id,
            worker=WORKER_TYPE,
            status_code=status_code,
            latency_ms=latency_ms,
            proxy_ip=TOR_PROXY_URL,
            retry_count=request.retry_count,
            payload_size_bytes=len(html.encode("utf-8")),
        )
    except Exception as perf_err:
        logger.warning("Unable to write crawler performance metric for %s: %s", request.job_id, perf_err)

    # --- Anti-bot detection + escalation to deep worker ---
    # Before page validation, check if the response indicates a challenge
    # that httpx can't solve. Escalate to deep worker (browser-based)
    # which will auto-detect .onion and create a Tor-proxied browser.
    challenge_reason = _detect_challenge(html, status_code)
    if challenge_reason:
        logger.warning(
            "[%s] Anti-bot challenge detected (%s) — escalating to DEEP worker",
            request.job_id, challenge_reason,
        )
        await pg_client.record_crawl_log(
            request.job_id, item_id, final_url, WORKER_TYPE,
            challenge_reason, "escalated", request.retry_count,
        )
        await publish_job_stage(
            job_id=request.job_id, url=request.url, stage="challenge_detected",
            state="active", detail=challenge_reason,
        )
        if await escalate_to_deep(producer, request, challenge_reason):
            return
        # Budget exhausted — close the site out instead of leaving it spinning.
        await publish_job_stage(
            job_id=request.job_id, url=request.url, stage="site_finished",
            state="failed", detail=f"Escalation exhausted: {challenge_reason}",
        )
        return

    # --- Page validation ---
    validation = PageValidationService.validate(final_url, html, status_code, request.language)
    datatype = getattr(request, "datatype", "all")
    language_matches = validation.status != "language_mismatch"
    if ContentIngestionService.should_skip_html_language_mismatch(
        language_matches, datatype
    ):
        await pg_client.record_crawl_log(
            request.job_id, item_id, final_url, WORKER_TYPE,
            validation.reason, "skipped", request.retry_count,
            details=f"detected={validation.language}; requested={request.language}",
        )
        await publish_job_stage(
            job_id=request.job_id, url=request.url, stage="site_finished",
            state="passed", detail=f"skipped: {validation.reason}",
        )
        logger.info(
            "[%s] Skipping language mismatch for %s (detected=%s, requested=%s)",
            request.job_id, request.url, validation.language, request.language,
        )
        return
    if not language_matches:
        logger.info(
            "[%s] Traversing %s-language HTML as a %s discovery page",
            request.job_id, validation.language, datatype,
        )
    if validation.status == "failed":
        # Also escalate hard failures to deep worker (browser may handle it)
        logger.warning(
            "[%s] Page validation failed (%s) — escalating to DEEP worker",
            request.job_id, validation.reason,
        )
        await pg_client.record_crawl_log(
            request.job_id, item_id, final_url, WORKER_TYPE,
            validation.reason, "escalated", request.retry_count,
        )
        if await escalate_to_deep(producer, request, validation.reason):
            return
        await publish_job_stage(
            job_id=request.job_id, url=request.url, stage="site_finished",
            state="failed", detail=f"Escalation exhausted: {validation.reason}",
        )
        return
    if validation.status == "needs_review":
        # Only escalate actual anti-bot challenges — not insufficient content
        # on .onion sites (httpx already fetched it, browser can't help)
        if validation.reason == "insufficient_content" and _CHALLENGE_RE.search(html or ""):
            # Thin text AND a challenge marker: this is a JS gate shell, not a
            # content page. Measured on the .onion target above — the shell is
            # 13 KB with 15 characters of text, so httpx can only return the
            # gate, while the browser worker can run the challenge script and
            # reach the real page. Storing the shell produced a failed job and
            # no content; escalating is the only path that can succeed.
            logger.warning(
                "[%s] Thin page with a challenge marker (%s) — escalating to "
                "DEEP worker instead of storing the gate",
                request.job_id, validation.reason,
            )
            await pg_client.record_crawl_log(
                request.job_id, item_id, final_url, WORKER_TYPE,
                "anti_bot_challenge_detected", "escalated", request.retry_count,
            )
            if await escalate_to_deep(
                producer, request, "anti_bot_challenge_detected"
            ):
                return
            await publish_job_stage(
                job_id=request.job_id, url=request.url, stage="site_finished",
                state="failed", detail="Escalation exhausted: anti_bot_challenge_detected",
            )
            return
        if validation.reason == "insufficient_content":
            logger.info(
                "[%s] Page has insufficient extracted text (%s) — proceeding with raw HTML",
                request.job_id, validation.reason,
            )
            # Fall through to process the content as-is
        else:
            # Actual challenge page — escalate to deep worker (browser-based)
            logger.warning(
                "[%s] Page needs review (%s) — escalating to DEEP worker",
                request.job_id, validation.reason,
            )
            await pg_client.record_crawl_log(
                request.job_id, item_id, final_url, WORKER_TYPE,
                validation.reason, "escalated", request.retry_count,
            )
            if await escalate_to_deep(producer, request, validation.reason):
                return
            await publish_job_stage(
                job_id=request.job_id, url=request.url, stage="site_finished",
                state="failed", detail=f"Escalation exhausted: {validation.reason}",
            )
            return

    # --- Page interaction: frames, tables, pagination ---
    # Same treatment as the surface worker, deliberately budgeted smaller: every
    # frame costs a separate round trip over Tor. Same-site frames are inlined
    # (so their text/links/tables stop being invisible) and pagination URLs are
    # re-admitted to the child queue instead of being dropped as non-content.
    interaction = HttpPageInteraction(html=html)
    _datatype = getattr(request, "datatype", "all")
    if (
        html
        and settings.PAGE_INTERACTION_ENABLED
        and ContentIngestionService.accepts_datatype(ContentKind.HTML, _datatype)
    ):
        try:
            interaction = await enrich_http_page(
                http_client,
                final_url or request.url,
                html,
                headers=DEFAULT_HEADERS,
                timeout=READ_TIMEOUT,
                max_frames=min(2, int(settings.HTTP_FRAME_MAX_FETCHES)),
                max_depth=1,
            )
            html = interaction.html
        except Exception as interaction_err:
            logger.debug(
                "[%s] Interaction pass failed (non-fatal): %s",
                request.job_id, interaction_err,
            )

    # --- Recursive link extraction ---
    extracted_links, queued_count, skipped_count = [], 0, 0
    if html:
        extracted_links, queued_count, skipped_count = await _extract_and_queue_children(
            producer, request, html, interaction.pagination_urls,
        )

    # --- Datatype enforcement ---
    # Only traverse ordinary pages for links when a specific type was asked for;
    # never store the page itself as an article.
    datatype = getattr(request, "datatype", "all")
    if not ContentIngestionService.accepts_datatype(ContentKind.HTML, datatype):
        await pg_client.record_crawl_log(
            request.job_id, item_id, final_url, WORKER_TYPE,
            "datatype_filtered", "skipped", request.retry_count,
            details=f"html not wanted for datatype '{datatype}'",
        )
        await publish_job_stage(
            job_id=request.job_id, url=request.url, stage="site_finished",
            state="passed", detail=f"skipped: not {datatype}",
        )
        logger.info(
            "[%s] Not capturing %s (html) — datatype=%s",
            request.job_id, request.url, datatype,
        )
        return

    # --- Build CrawlResult ---
    result = CrawlResult(
        job_id=request.job_id,
        task_id=request.task_id,
        item_id=item_id,
        url=final_url,
        worker=WORKER_TYPE,
        language=validation.language,
        html=html,
        status_code=status_code,
        network="dark",
        depth=request.depth,
        extracted_links=extracted_links,
        child_tasks_queued=queued_count,
        duplicate_links_skipped=skipped_count,
        was_escalated=request.retry_count > 0,
        escalation_reason=request.escalation_reason,
        structured_tables=interaction.structured_tables,
        frames_scraped=interaction.frames_scraped,
        pagination={
            "kind": interaction.pagination.get("kind", "none"),
            "page_param": interaction.pagination.get("page_param"),
            "next_urls": interaction.pagination_urls,
            "count": len(interaction.pagination_urls),
        } if interaction.pagination else {},
        search_forms=interaction.search_forms,
    )

    payload_bytes = result.model_dump_json().encode("utf-8")

    # --- MinIO (best-effort) ---
    minio_ok = await save_to_minio(request.job_id, payload_bytes)
    if not minio_ok:
        logger.warning("MinIO upload failed for %s — continuing to Kafka.", request.job_id)

    # --- Kafka output ---
    result.task_id = request.task_id
    await handoff_durable_task(
        producer, task_id=request.task_id, topic=PRODUCE_TOPIC,
        worker_type="parser", message=result,
    )

    # --- DB bookkeeping ---
    await pg_client.record_crawl_log(
        request.job_id, item_id, final_url, WORKER_TYPE,
        validation.reason, validation.status, request.retry_count,
    )
    await publish_job_stage(
        job_id=request.job_id, url=request.url, stage="parsing", state="passed",
    )
    await publish_job_stage(
        job_id=request.job_id, url=request.url, stage="site_finished",
        state="passed", detail=f"Queued {queued_count} child links",
    )

    logger.info(
        "Dark job completed — job=%s status=%d latency=%dms "
        "extracted=%d queued=%d dedup_skipped=%d",
        request.job_id,
        status_code,
        latency_ms,
        len(extracted_links),
        queued_count,
        skipped_count,
    )


# =========================================================================
# Non-HTML content (PDF / DOCX / audio)
# =========================================================================

async def _process_non_html_content(
    producer: AIOKafkaProducer,
    request: CrawlRequest,
    item_id: str,
    kind: ContentKind,
    *,
    http_client: httpx.AsyncClient,
) -> None:
    """Handle PDF/DOCX/audio through Tor, bypassing the HTML path entirely.

    PDF/DOCX are fetched and converted by the shared ContentIngestionService
    using the persistent Tor client; audio is handed off to the transcribe-
    worker so it never blocks the dark crawl loop.
    """
    datatype = getattr(request, "datatype", "all")
    if not ContentIngestionService.accepts_datatype(kind, datatype):
        await pg_client.record_crawl_log(
            request.job_id, item_id, request.url, WORKER_TYPE,
            "datatype_filtered", "skipped", request.retry_count,
            details=f"{kind.value} not wanted for datatype '{datatype}'",
        )
        await publish_job_stage(
            job_id=request.job_id, url=request.url, stage="site_finished",
            state="passed", detail=f"skipped: not {datatype}",
        )
        logger.info(
            "[%s] Skipping %s (%s) — datatype=%s",
            request.job_id, request.url, kind.value, datatype,
        )
        return

    await publish_job_stage(
        job_id=request.job_id, url=request.url, stage="fetching", state="active",
        detail=f"non_html:{kind.value}",
    )

    if kind is ContentKind.AUDIO:
        handed_off = await ContentIngestionService.hand_off_audio(
            producer,
            job_id=request.job_id,
            item_id=item_id,
            url=request.url,
            language=request.language,
            worker_type=WORKER_TYPE,
            network="dark",
        )
        await pg_client.record_crawl_log(
            request.job_id, item_id, request.url, WORKER_TYPE,
            "audio_handoff", "passed" if handed_off else "failed", request.retry_count,
        )
        await publish_job_stage(
            job_id=request.job_id, url=request.url, stage="site_finished",
            state="passed" if handed_off else "failed",
            detail="audio handed off for transcription",
        )
        return

    try:
        ingestion = await ContentIngestionService.fetch_and_extract(
            http_client,
            request.url,
            headers=ContentIngestionService.ingestion_headers(),
        )
    except Exception as exc:
        logger.warning("[%s] Non-HTML ingestion failed for %s: %s", request.job_id, request.url, exc)
        await pg_client.record_crawl_log(
            request.job_id, item_id, request.url, WORKER_TYPE,
            f"ingest_{kind.value}_failed", "failed", request.retry_count,
            details=str(exc)[:300],
        )
        await publish_job_stage(
            job_id=request.job_id, url=request.url, stage="site_finished", state="failed",
            detail=f"{kind.value} ingestion failed",
        )
        return

    # Archive the ORIGINAL bytes while they are still in memory. On the dark
    # network this matters more than anywhere else: the origin may be gone (or
    # slow) by the time anyone wants the file again.
    raw_ref = await RAW_STORE.store(
        job_id=request.job_id,
        item_id=item_id,
        url=ingestion.final_url,
        worker=WORKER_TYPE,
        payload=ingestion.raw_bytes,
        content_type=ingestion.content_type,
    )

    result = CrawlResult(
        job_id=request.job_id,
        task_id=request.task_id,
        item_id=item_id,
        url=ingestion.final_url,
        worker=WORKER_TYPE,
        language=request.language,
        html=ingestion.text,
        status_code=ingestion.status_code,
        network="dark",
        depth=request.depth,
        content_kind=ingestion.kind.value,
        content_type=ingestion.content_type,
        raw_object_path=raw_ref.path if raw_ref else None,
        raw_content_type=raw_ref.content_type if raw_ref else None,
        raw_size_bytes=raw_ref.size_bytes if raw_ref else None,
        raw_sha256=raw_ref.sha256 if raw_ref else None,
    )
    await handoff_durable_task(
        producer, task_id=request.task_id, topic=PRODUCE_TOPIC,
        worker_type="parser", message=result,
    )
    await pg_client.record_crawl_log(
        request.job_id, item_id, ingestion.final_url, WORKER_TYPE,
        f"{ingestion.kind.value}_extracted", "completed", request.retry_count,
    )
    await publish_job_stage(
        job_id=request.job_id, url=request.url, stage="parsing", state="passed",
        detail=f"{ingestion.kind.value} extracted ({ingestion.payload_size_bytes} bytes)",
    )
    await publish_job_stage(
        job_id=request.job_id, url=request.url, stage="site_finished", state="passed",
        detail=f"{ingestion.kind.value} extracted",
    )
    logger.info(
        "[%s] Extracted %s for %s (%d chars)",
        request.job_id, ingestion.kind.value, request.url, len(ingestion.text),
    )


# =========================================================================
# Concurrency wrapper
# =========================================================================

async def process_message_safely(
    producer: AIOKafkaProducer,
    http_client: httpx.AsyncClient,
    message_value: bytes,
) -> None:
    """Enforce concurrency limits via semaphore.

    An exception escaping ``process_request`` fails the job with the error as
    its failure reason so it never stays in ``running`` forever.
    """
    task_id, lease_token = await claim_durable_task_from_message(message_value, WORKER_TYPE)
    if task_id and not lease_token:
        logger.debug("[%s] Skipping already-claimed durable task %s", WORKER_TYPE, task_id)
        return
    heartbeat = start_durable_task_heartbeat(task_id, lease_token)
    lease_context = bind_durable_task_lease(lease_token)
    failed_reason: str | None = None
    cancelled = False
    try:
        async with semaphore:
            await process_request(producer, http_client, message_value)
    except asyncio.CancelledError:
        cancelled = True
        raise
    except Exception as exc:
        logger.error("Unhandled exception in dark worker task: %s", exc, exc_info=True)

        failed_reason = f"Dark worker crashed while processing: {exc}"
        await fail_job_from_message(
            WORKER_TYPE,
            message_value,
            failed_reason,
        )
    finally:
        unbind_durable_task_lease(lease_context)
        await stop_durable_task_heartbeat(heartbeat)
        if not cancelled:
            await complete_job_task_from_message(
                message_value,
                worker_type=WORKER_TYPE,
                failed=failed_reason is not None,
                fail_reason=failed_reason,
                lease_token=lease_token,
            )


# =========================================================================
# Main worker lifecycle
# =========================================================================

async def main() -> None:
    # --- Health + Metrics servers ---
    health = HealthServer(worker_name="dark")
    await health.start()
    metrics = WorkerMetrics(worker_name="dark", topic=CONSUME_TOPIC)
    await metrics.start()

    logger.info(
        "STARTING DARK WORKER — Kafka=%s group=dark-group "
        "consume=%s produce=%s Tor=%s concurrency=%d",
        KAFKA_BOOTSTRAP_SERVERS,
        CONSUME_TOPIC,
        PRODUCE_TOPIC,
        TOR_PROXY_URL,
        MAX_CONCURRENT_TASKS,
    )

    # --- Database ---
    await pg_client.connect()
    install_job_log_relay()

    # --- Kafka consumer ---
    consumer = AIOKafkaConsumer(
        CONSUME_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        group_id=f"{WORKER_TYPE}-group",
        # "latest" silently skipped every message queued while this worker was
        # down (fresh group / no committed offset) — jobs submitted during a
        # stack restart sat in "running" forever. "earliest" + the completed-
        # jobs dedup guard above makes restarts replay safely instead.
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        auto_commit_interval_ms=5000,
        max_poll_records=MAX_CONCURRENT_TASKS,
        session_timeout_ms=30_000,
        heartbeat_interval_ms=10_000,
        max_poll_interval_ms=300_000,
    )

    # --- Kafka producer ---
    producer = AIOKafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        acks="all",
    )

    # --- Persistent Tor HTTP client ---
    http_client = _build_tor_http_client()

    await producer.start()
    await consumer.start()
    health.mark_ready()
    logger.info(
        "DARK WORKER ONLINE — listening on '%s' "
        "(Tor=%s, persistent client, recursive crawling enabled)",
        CONSUME_TOPIC,
        TOR_PROXY_URL,
    )

    # --- Graceful shutdown ---
    loop = asyncio.get_running_loop()
    shutdown_event = asyncio.Event()

    def request_shutdown() -> None:
        logger.info("Shutdown signal received.")
        shutdown_event.set()

    for sig_name in ("SIGTERM", "SIGINT"):
        sig = getattr(signal, sig_name, None)
        if sig is not None:
            try:
                loop.add_signal_handler(sig, request_shutdown)
            except (NotImplementedError, RuntimeError):
                logger.debug("Signal handler unavailable for %s", sig_name)

    tasks: set[asyncio.Task] = set()

    try:
        while not shutdown_event.is_set():
            try:
                message = await asyncio.wait_for(consumer.getone(), timeout=1.0)
            except TimeoutError:
                continue

            metrics.record_consumed()
            logger.debug("Received message from topic '%s' (partition=%s, offset=%s)",
                         CONSUME_TOPIC, message.partition, message.offset)
            task = health.track_task(
                asyncio.create_task(
                    process_message_safely(producer, http_client, message.value)
                )
            )
            tasks.add(task)

            def _task_done(t: asyncio.Task) -> None:
                tasks.discard(t)
                try:
                    t.result()
                except asyncio.CancelledError:
                    pass
                except Exception as exc:
                    logger.error("Dark-worker task failed: %s", exc, exc_info=True)

            task.add_done_callback(_task_done)

    except asyncio.CancelledError:
        logger.info("Dark worker cancellation requested.")
    except Exception as exc:
        logger.error("Dark worker stopped: %s", exc, exc_info=True)
    finally:
        shutdown_event.set()

        # Stop health + metrics servers
        try:
            await health.stop()
            await metrics.stop()
        except Exception as exc:
            logger.error("Health/metrics server shutdown error: %s", exc)

        # Wait for in-flight tasks
        if tasks:
            logger.info("Waiting for %d active tasks …", len(tasks))
            await asyncio.gather(*tasks, return_exceptions=True)

        # Close persistent HTTP client
        try:
            await http_client.aclose()
            logger.info("Tor HTTP client closed.")
        except Exception as exc:
            logger.error("HTTP client shutdown error: %s", exc)

        # Stop Kafka
        try:
            await consumer.stop()
            logger.info("Kafka consumer stopped.")
        except Exception as exc:
            logger.error("Consumer shutdown error: %s", exc)

        try:
            await producer.stop()
            logger.info("Kafka producer stopped.")
        except Exception as exc:
            logger.error("Producer shutdown error: %s", exc)

        # Close database
        try:
            await pg_client.close()
            logger.info("PostgreSQL connection closed.")
        except Exception as exc:
            logger.error("PostgreSQL shutdown error: %s", exc)

        logger.info("DARK WORKER SHUTDOWN COMPLETE")


# =========================================================================
# Entry point
# =========================================================================

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logger.info("Worker execution interrupted by user.")
