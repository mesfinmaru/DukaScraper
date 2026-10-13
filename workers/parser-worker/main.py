import asyncio
import io
import json
import logging
import os
import re
import signal
import sys
from datetime import datetime
from typing import Any

from app.language.cleaning.cleaner import clean_and_extract_text as clean_amharic_text
from app.language.language_detection.detector import ETHIOPIC_LANGUAGES
from app.language.language_detection.detector import detect_language_from_text as detect_amharic_language
from app.language.language_filter import filter_language
from app.language.quality.scorer import score_text_quality

# All languages the pipeline can detect and store
# Quality over quantity: only Ethiopian local languages + English
SUPPORTED_LANGUAGES = ETHIOPIC_LANGUAGES | {"en"}

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from bs4 import BeautifulSoup, FeatureNotFound
from minio import Minio
from pydantic import ValidationError

# --- Path Setup ---
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "../../")))

# --- Environment-aware settings ---
APP_ENV = os.getenv("APP_ENV")
if APP_ENV == "wsl":
    from app.common.config import wsl_settings  # noqa

from app.common.config.settings import settings
from app.common.logger.logger import setup_logging as _setup_worker_logging
from app.common.utils.minio_naming import parsed_name, raw_name, site_from_url
from app.common.utils.export_format import extract_structured_tables, merge_structured_tables
from app.services.raw_object_store import (
    RawObjectRef,
    RawObjectStore,
    record_raw_metadata,
    split_path,
)

RAW_STORE = RawObjectStore()


def _object_name_from_path(path: str) -> str:
    parts = split_path(path)
    return parts[1] if parts else path
from app.pipeline.schemas import CrawlResult, ParsedItem
from app.services.content_fingerprint_service import generate_fingerprint
from app.services.link_extraction_service import LinkExtractionService
from app.storage.postgres.client import pg_client
from workers.common import (
    bind_durable_task_lease,
    handoff_durable_task,
    start_durable_task_heartbeat,
    stop_durable_task_heartbeat,
    unbind_durable_task_lease,
)
from workers.health import HealthServer
from workers.metrics import WorkerMetrics

# --- Logging Setup ---
if APP_ENV == "docker":
    _setup_worker_logging(level=logging.INFO, json_output=True)
else:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(name)s - %(levelname)s - %(message)s")
logger = logging.getLogger(__name__)



class DuplicateContentError(Exception):
    """Raised when equivalent normalized content was already accepted recently."""


class LanguageMismatchError(Exception):
    """Raised when a concrete language request cannot accept the content."""


# --- Configuration ---
KAFKA_BROKERS = settings.KAFKA_BOOTSTRAP_SERVERS
KAFKA_INPUT_TOPIC = settings.crawl_raw_topic
KAFKA_OUTPUT_TOPIC = settings.crawl_parsed_topic
MINIO_RAW_BUCKET = settings.MINIO_RAW_BUCKET
MINIO_PARSED_BUCKET = settings.MINIO_PARSED_BUCKET

minio_client = Minio(
    settings.MINIO_ENDPOINT,
    access_key=settings.MINIO_ROOT_USER,
    secret_key=settings.MINIO_ROOT_PASSWORD,
    secure=settings.MINIO_SECURE,
)


# _item_object_name and _normalize_item_suffix removed —
# use app.common.utils.minio_naming instead.


def extract_sections(raw_html: str, language: str) -> list[dict[str, Any]]:
    """Return clean, heading-based content chunks without navigation/template noise."""
    try:
        soup = BeautifulSoup(raw_html, "lxml")
    except FeatureNotFound:
        soup = BeautifulSoup(raw_html, "html.parser")
    for tag in soup.select("script, style, nav, footer, header, aside, form, .mw-editsection, .navbox, .metadata, .ambox"):
        tag.decompose()

    sections: list[dict[str, Any]] = []
    heading = "Introduction"
    level = 1
    buffer: list[str] = []

    def flush() -> None:
        text = clean_and_extract_text("\n".join(buffer), language)
        if len(text.strip()) >= 80:
            sections.append({"heading": heading, "level": level, "text": text})

    for element in soup.find_all(["h1", "h2", "h3", "h4", "p", "li"]):
        if element.name.startswith("h"):
            flush()
            heading = element.get_text(" ", strip=True)
            level = int(element.name[1])
            buffer = []
        else:
            value = element.get_text(" ", strip=True)
            if value:
                buffer.append(value)
    flush()
    return sections


def clean_and_extract_text(raw_html_or_text: str, language: str, **kwargs) -> str:
    """Compatibility wrapper around the shared Amharic-aware cleaner.

    ``**kwargs`` is forwarded (not spelled out) on purpose: a fixed two-arg
    signature silently shadowed the shared cleaner, so every call site that
    passed ``preserve_amharic=False`` for the language-detection pass died with
    ``TypeError: clean_and_extract_text() got an unexpected keyword argument
    'preserve_amharic'`` — which failed every parsed item routed through this
    worker (all surface/dark/audio crawls).
    """
    return clean_amharic_text(raw_html_or_text, language, **kwargs)


def detect_language_from_text(text: str, fallback: str = "en") -> str:
    """Compatibility wrapper around the shared language detector."""
    return detect_amharic_language(text, fallback)


def document_language(raw_html: str) -> str:
    """Read a supported document language when navigation skews text detection."""
    try:
        soup = BeautifulSoup(raw_html, "lxml")
        language = (soup.html.get("lang", "") if soup.html else "").lower().split("-", 1)[0]
        return language if language in SUPPORTED_LANGUAGES else "unknown"
    except Exception:
        return "unknown"


def extract_title(raw_html_or_text: str) -> str | None:
    try:
        soup = BeautifulSoup(raw_html_or_text, "lxml")
    except FeatureNotFound:
        soup = BeautifulSoup(raw_html_or_text, "html.parser")

    meta_title_sources = [
        {"property": "og:title"},
        {"name": "twitter:title"},
        {"name": "title"},
        {"property": "article:title"},
    ]
    for attrs in meta_title_sources:
        meta_title = soup.find("meta", attrs=attrs)
        if meta_title and meta_title.get("content"):
            value = meta_title["content"].strip()
            if value:
                return value

    if soup.title and soup.title.text:
        title_text = soup.title.text.strip()
        if title_text:
            return title_text

    for heading in soup.find_all(["h1", "h2"]):
        heading_text = heading.get_text(" ", strip=True)
        if heading_text and len(heading_text) > 5:
            return heading_text

    return None


def extract_publish_date(raw_html_or_text: str, visible_text: str = "") -> str | None:
    try:
        soup = BeautifulSoup(raw_html_or_text, "lxml")
    except FeatureNotFound:
        soup = BeautifulSoup(raw_html_or_text, "html.parser")

    candidate_sources: list[str] = []
    for selector in [
        ("meta", {"property": "article:published_time"}),
        ("meta", {"property": "og:published_time"}),
        ("meta", {"property": "article:modified_time"}),
        ("meta", {"name": "pubdate"}),
        ("meta", {"name": "publish-date"}),
        ("meta", {"name": "date"}),
        ("meta", {"itemprop": "datePublished"}),
        ("time", {"datetime": True}),
    ]:
        for tag in soup.find_all(selector[0], attrs=selector[1]):
            candidate = tag.get("content") or tag.get("datetime") or tag.get_text(" ", strip=True)
            if candidate:
                candidate_sources.append(candidate)

    candidate_sources.append(visible_text)
    candidate_sources.append(soup.get_text(" ", strip=True))

    date_patterns = [
        r"\b(\d{4}-\d{2}-\d{2})\b",
        r"\b(\d{4}/\d{2}/\d{2})\b",
        r"\b(\d{2}/\d{2}/\d{4})\b",
        r"\b(\d{1,2}\s+[A-Za-z]{3,9}\s+\d{4})\b",
        r"\b(\d{1,2}\s+[\u1200-\u137F]{2,}\s+\d{4})\b",
    ]

    for candidate in candidate_sources:
        if not candidate:
            continue
        text = str(candidate).strip()
        try:
            return datetime.fromisoformat(text.replace("Z", "+00:00")).date().isoformat()
        except ValueError:
            pass

        for pattern in date_patterns:
            match = re.search(pattern, text)
            if not match:
                continue
            value = match.group(1)
            for fmt in ("%Y-%m-%d", "%Y/%m/%d", "%d/%m/%Y", "%d %b %Y", "%d %B %Y"):
                try:
                    return datetime.strptime(value, fmt).date().isoformat()
                except ValueError:
                    continue

    return None


def _upload_to_minio_sync(
    bucket_name: str,
    object_name: str,
    payload_bytes: bytes,
    content_type: str,
):
    """Synchronously uploads a payload to MinIO in a thread worker."""
    try:
        minio_client.put_object(
            bucket_name=bucket_name,
            object_name=object_name,
            data=io.BytesIO(payload_bytes),
            length=len(payload_bytes),
            content_type=content_type,
        )
        logger.info(f"Saved {object_name} to MinIO bucket '{bucket_name}'")
    except Exception as e:
        logger.error(f"Failed to upload {object_name} to MinIO: {e}")


async def save_to_minio(
    bucket_name: str,
    object_name: str,
    payload_bytes: bytes,
    content_type: str = "application/json",
):
    """Async wrapper to prevent blocking the event loop during MinIO uploads."""
    await asyncio.to_thread(
        _upload_to_minio_sync,
        bucket_name,
        object_name,
        payload_bytes,
        content_type,
    )


async def ensure_minio_bucket(bucket_name: str) -> None:
    if not await asyncio.to_thread(minio_client.bucket_exists, bucket_name):
        await asyncio.to_thread(minio_client.make_bucket, bucket_name)
        logger.info(f"Created MinIO bucket: {bucket_name}")


async def parse_message(crawl_result: CrawlResult) -> tuple[str, dict[str, Any]]:
    """Parse a CrawlResult into structured data and persist parsed_items metadata.

    Returns:
        (item_id, parsed_item_dict) - item_id comes from PostgreSQL duka_system.parsed_items
        (auto-generated, e.g. 'ITEM00000001'). NOTE: source_type is NOT set here -
        it is determined later by the llm-worker intelligence pipeline.
    """
    source_html = crawl_result.html or ""
    start_time = asyncio.get_running_loop().time()
    # "unknown" is not a language request: workers that substituted it for an
    # unset job field made filter_language reject the page as
    # `unsupported_language`, so a crawl with no language selected discarded
    # every page it fetched. Default to "all" (no request) instead.
    requested_language = (crawl_result.language or "all").strip().lower()
    if requested_language in {"", "unknown", "auto", "any"}:
        requested_language = "all"
    # Non-HTML payloads (pdf/docx text, audio transcripts) arrive as plain prose,
    # not markup. The HTML cleaner's minimum-paragraph-length filter throws away
    # short transcripts wholesale, so bypass it for those kinds.
    is_plain_text = (crawl_result.content_kind or "html").lower() != "html"
    extracted_text = await asyncio.to_thread(
        clean_and_extract_text, source_html, requested_language, plain_text=is_plain_text
    )
    detection_text = extracted_text
    if not detection_text:
        detection_text = await asyncio.to_thread(
            clean_and_extract_text,
            source_html,
            "other",
            preserve_amharic=False,
            plain_text=is_plain_text,
        )
    if not detection_text:
        detected_language = "unknown"
    else:
        language_result = filter_language(detection_text, requested_language)
        detected_language = language_result.detected_language
        if not language_result.matches:
            raise LanguageMismatchError(
                f"requested={requested_language}, detected={detected_language}, "
                f"reason={language_result.rejection_reason}"
            )

    # --- Content dedup (Tier 2 exact hash + Tier 3 SimHash) ---
    # The old Redis-backed ContentDedupService was replaced by the Postgres
    # content_fingerprints flow (same as the crawler workers): compute the
    # fingerprint here, reject exact/near duplicates, and persist the
    # fingerprint row once the item is created below.
    if settings.DEDUP_ENABLED:
        fp = generate_fingerprint(crawl_result.url, extracted_text)
        dup_of = None
        content_match = await pg_client.check_content_duplicate(
            fp.content_fp, stale_hours=settings.DEDUP_STALE_HOURS,
        )
        # The crawler workers store a fingerprint for this same item BEFORE
        # publishing to crawl.raw, so a match on our own item_id is NOT a
        # duplicate - it is the very item we are about to create.
        if content_match and content_match.get("item_id") != crawl_result.item_id:
            dup_of = content_match["item_id"]
            logger.info(
                "Dedup hit (content exact) for %s -> duplicate of %s",
                crawl_result.url, dup_of,
            )
        if not dup_of:
            near_match = await pg_client.check_near_duplicate(
                fp.simhash_val,
                threshold=settings.DEDUP_SIMHASH_THRESHOLD,
                stale_hours=settings.DEDUP_STALE_HOURS,
            )
            if near_match and near_match.get("item_id") != crawl_result.item_id:
                dup_of = near_match["item_id"]
                logger.info(
                    "Dedup hit (near-duplicate) for %s -> duplicate of %s",
                    crawl_result.url, dup_of,
                )
        if dup_of:
            raise DuplicateContentError(f"duplicate_of={dup_of}")
    else:
        fp = None
        dup_of = None
    title = await asyncio.to_thread(extract_title, source_html)
    publish_date = await asyncio.to_thread(extract_publish_date, source_html, extracted_text)
    sections = await asyncio.to_thread(extract_sections, source_html, detected_language)
    structured_tables = (
        await asyncio.to_thread(extract_structured_tables, source_html)
        if not is_plain_text
        else []
    )
    # The crawler may already have found tables the parser cannot recover from
    # the markup it was handed — a table the browser read out of a frame, or a
    # table on a listing page the crawler paged through. Merge rather than
    # replace, de-duplicating so the same table is not stored twice when the
    # crawler inlined its frames into ``html`` and the parser sees it too.
    if not is_plain_text and crawl_result.structured_tables:
        structured_tables = merge_structured_tables(
            structured_tables, crawl_result.structured_tables
        )
    quality_score = score_text_quality(extracted_text)
    banner_leakage = any(marker in extracted_text.lower() for marker in ("{{", "[edit", "ለማስተካከል"))
    structure_valid = bool(sections) and not banner_leakage
    parse_duration = asyncio.get_running_loop().time() - start_time

    payload_data: dict[str, Any] = {
        "extracted_text": extracted_text,
        "character_count": len(extracted_text),
        "original_status_code": crawl_result.status_code,
        "title": title,
        "publish_date": publish_date,
        "detected_language": detected_language,
        "fetch_duration": crawl_result.fetch_duration,
        # The size of the ORIGINAL payload when a crawler archived it (a 2.1 MB
        # PDF), not the size of the text derived from it. Reporting the text
        # size under a field called payload_size made every document look tiny.
        "payload_size_bytes": (
            crawl_result.raw_size_bytes or len(source_html.encode("utf-8"))
        ),
        # Never leave this at the schema default: a PDF/DOCX/transcript item
        # recorded as "html" is how these ended up rendered as markup downstream.
        "content_kind": (crawl_result.content_kind or "html").lower(),
        "proxy_ip": None,
        "retry_count": None,
        "sections": sections,
        "structured_tables": structured_tables,
        "frames_scraped": int(crawl_result.frames_scraped or 0),
        "pagination": dict(crawl_result.pagination or {}),
        "search_forms": list(crawl_result.search_forms or []),
        "interaction": dict(crawl_result.interaction or {}),
        "content_quality_score": quality_score,
        "structure_valid": structure_valid,
        "banner_leakage": banner_leakage,
        "requested_language": requested_language,
        "language_mismatch": False,
        "language_rejection_reason": None,
    }

    status = "failed" if crawl_result.status_code >= 400 and not extracted_text else "completed"
    if status == "completed" and (quality_score < 0.35 or not structure_valid):
        status = "needs_review"

    # --- Persist parsed_items metadata FIRST, preserving the item_id from crawl.raw ---
    canonical_url = LinkExtractionService.normalize_url(crawl_result.url)
    item_record = await pg_client.create_parsed_item(
        job_id=crawl_result.job_id,
        source_url=canonical_url,
        raw_html_path="",
        parsed_json_path="",
        language=detected_language,
        worker_type=crawl_result.worker,
        item_id=crawl_result.item_id,
        title=title,
        publish_date=publish_date,
        character_count=len(extracted_text),
        word_count=len(extracted_text.split()) if extracted_text else 0,
    )
    item_id = item_record["item_id"]

    # Persist the fingerprint row now that the item exists (non-fatal).
    if settings.DEDUP_ENABLED and fp is not None:
        try:
            await pg_client.store_fingerprint(
                job_id=crawl_result.job_id,
                item_id=item_id,
                url=canonical_url,
                url_fingerprint=fp.url_fp,
                content_fingerprint=fp.content_fp,
                simhash_val=fp.simhash_val,
                word_count=fp.word_count,
                char_count=fp.char_count,
                text_preview=fp.text_preview,
                duplicate_of=dup_of,
                duplicate_type=None,
            )
        except Exception as fp_err:
            logger.debug("Fingerprint storage failed (non-fatal): %s", fp_err)

    # Folder layout: <site>/<JobID>_<ItemID>.<ext>.
    #
    # Two different things can be "the raw object" and they must not be confused:
    #   - a crawler that already archived the ORIGINAL payload (a .pdf, a .flac)
    #     says so on the message; that object is the archival copy and is left
    #     strictly alone — overwriting it with the text we just derived would
    #     destroy the only copy of the file;
    #   - plain HTML has no such upstream copy, so the parser stores the markup
    #     it was given, exactly as before.
    site = site_from_url(crawl_result.url)
    parsed_object_name = parsed_name(crawl_result.worker, crawl_result.job_id, item_id, site)
    parsed_json_path = f"s3://{MINIO_PARSED_BUCKET}/{parsed_object_name}"

    raw_object_name: str | None = None
    raw_html_path = crawl_result.raw_object_path
    if not raw_html_path:
        raw_object_name = raw_name(crawl_result.worker, crawl_result.job_id, item_id, site)
        raw_html_path = f"s3://{MINIO_RAW_BUCKET}/{raw_object_name}"
        raw_payload_bytes = (source_html or "").encode("utf-8")
        await save_to_minio(
            MINIO_RAW_BUCKET,
            raw_object_name,
            raw_payload_bytes,
            content_type="text/html; charset=utf-8",
        )
        await record_raw_metadata(item_id, RAW_STORE.build_ref(
            job_id=crawl_result.job_id,
            item_id=item_id,
            url=crawl_result.url,
            worker=crawl_result.worker,
            payload=raw_payload_bytes,
            content_type="text/html; charset=utf-8",
            site=site,
        ))

    await pg_client.system_pool.execute(
        "UPDATE parsed_items SET raw_html_path = $1, parsed_json_path = $2 WHERE item_id = $3",
        raw_html_path,
        parsed_json_path,
        item_id,
    )
    if crawl_result.raw_object_path:
        await record_raw_metadata(item_id, RawObjectRef(
            bucket=RAW_STORE.bucket,
            object_name=_object_name_from_path(crawl_result.raw_object_path),
            content_type=crawl_result.raw_content_type or "application/octet-stream",
            size_bytes=crawl_result.raw_size_bytes or 0,
            sha256=crawl_result.raw_sha256 or "",
        ))

    parsed_item = ParsedItem(
        job_id=crawl_result.job_id,
        item_id=item_id,
        url=canonical_url,
        worker=crawl_result.worker,
        language=detected_language,
        data=payload_data,
        status=status,
        parse_duration=parse_duration,
    )
    return item_id, parsed_item.model_dump()


async def consume_and_parse():
    # --- Health + Metrics servers ---
    health = HealthServer(worker_name="parser")
    await health.start()
    metrics = WorkerMetrics(worker_name="parser", topic=KAFKA_INPUT_TOPIC)
    await metrics.start()

    logger.info(f"Connecting to Kafka brokers at: {KAFKA_BROKERS}, listening on topic: {KAFKA_INPUT_TOPIC}")

    await ensure_minio_bucket(MINIO_RAW_BUCKET)
    await ensure_minio_bucket(MINIO_PARSED_BUCKET)
    await pg_client.connect()

    consumer = AIOKafkaConsumer(
        KAFKA_INPUT_TOPIC,
        bootstrap_servers=KAFKA_BROKERS,
        # 'earliest' so results published while the parser was down are still
        # processed after a restart — 'latest' silently dropped them, which
        # showed up as "links extracted but 0 parsed items".
        auto_offset_reset="earliest",
        group_id="parser-group",
    )
    producer = AIOKafkaProducer(bootstrap_servers=KAFKA_BROKERS)

    await consumer.start()
    await producer.start()
    health.mark_ready()
    logger.info("Parser Worker is active and processing multi-language feeds...")

    loop = asyncio.get_running_loop()
    current_task = asyncio.current_task()

    def _stop() -> None:
        if current_task:
            current_task.cancel()

    for sig_name in ("SIGTERM", "SIGINT"):
        sig = getattr(signal, sig_name, None)
        if sig is not None:
            try:
                loop.add_signal_handler(sig, _stop)
            except NotImplementedError:
                pass

    try:
        async for message in consumer:
            metrics.record_consumed()
            health.task_started()
            logger.debug(f"[Kafka Offset {message.offset}] Received new ingestion payload.")

            crawl_result: CrawlResult | None = None
            lease_token = None
            lease_context = None
            heartbeat = None
            task_failed = False
            settle_task = True
            try:
                crawl_result = CrawlResult(**json.loads(message.value.decode("utf-8")))
                if crawl_result.task_id:
                    lease_token = await pg_client.claim_durable_job_task(
                        crawl_result.task_id,
                        "parser",
                        settings.JOB_TASK_LEASE_SECONDS,
                    )
                    if not lease_token:
                        logger.debug(
                            "Skipping already-claimed parser task %s",
                            crawl_result.task_id,
                        )
                        continue
                    heartbeat = start_durable_task_heartbeat(
                        crawl_result.task_id, lease_token
                    )
                    lease_context = bind_durable_task_lease(lease_token)
                logger.info(f"Processing content from source [{crawl_result.language}]: {crawl_result.url}")

                item_id, parsed_payload = await parse_message(crawl_result)
                output_payload_bytes = json.dumps(parsed_payload, ensure_ascii=False).encode("utf-8")

                # 1. Always retain parsed evidence in MinIO.
                #    The `site` argument is not optional in practice: without it
                #    parsed_name() falls back to the legacy flat form
                #    ("surface_parsed_JOB..._ITEM....json"), which wrote a second,
                #    unreferenced copy of every item while parsed_items.
                #    parsed_json_path recorded the site-scoped key. That orphaned
                #    the object and broke raw/parsed naming parity.
                parsed_object_name = parsed_name(
                    crawl_result.worker,
                    crawl_result.job_id,
                    item_id,
                    site_from_url(crawl_result.url),
                )
                await save_to_minio(MINIO_PARSED_BUCKET, parsed_object_name, output_payload_bytes)

                # 2. Publish all non-failed items to crawl.parsed so they reach
                #    Elasticsearch, exporter, and LLM.  needs_review items
                #    (language_mismatch, quality_score < 0.35) are still published
                #    but carry their status so downstream consumers can filter.
                #
                #    NOTE: the job status is NOT touched here. A recursive job
                #    has one parsed item per site; stamping "completed" (or
                #    "failed"/"skipped") per item used to finish the job after
                #    the FIRST page while the remaining crawl messages were
                #    still in flight — which also made the crawler workers
                #    skip those messages as "already completed". The final
                #    status is owned by the outstanding-task counter
                #    (pg_client.complete_job_task).
                if parsed_payload["status"] == "failed":
                    # Per-page failure only — the job's terminal status is owned
                    # by the outstanding-task counter, not by any single item.
                    logger.info("Held item %s for failure (status=failed)", item_id)
                    task_failed = True
                    await pg_client.record_crawl_log(
                        crawl_result.job_id, item_id, crawl_result.url, "parser",
                        "parser_failed", "failed", details="Parsed item failed validation",
                    )
                    continue

                if parsed_payload["status"] == "skipped":
                    logger.info("Skipped item %s (duplicate content)", item_id)
                    continue

                # needs_review AND completed both reach the downstream pipeline.
                await handoff_durable_task(
                    producer,
                    task_id=crawl_result.task_id,
                    topic=KAFKA_OUTPUT_TOPIC,
                    worker_type="outbox",
                    message=parsed_payload,
                )
                logger.info(
                    "Published item %s to crawl.parsed (status=%s, lang=%s, mismatch=%s)",
                    item_id, parsed_payload["status"],
                    parsed_payload.get("data", {}).get("detected_language"),
                    parsed_payload.get("data", {}).get("language_mismatch"),
                )

            except json.JSONDecodeError:
                task_failed = True
                logger.warning("Failed to decode message package. Skipping invalid JSON format.")
            except ValidationError as e:
                task_failed = True
                logger.warning(f"Skipping invalid crawl result payload: {e}")
            except LanguageMismatchError as e:
                logger.info(
                    "Discarded language-mismatched item %s: %s",
                    crawl_result.url if crawl_result else "?", e,
                )
                if crawl_result:
                    await pg_client.record_crawl_log(
                        crawl_result.job_id, crawl_result.item_id, crawl_result.url,
                        "parser", "language_mismatch", "skipped", details=str(e),
                    )
            except DuplicateContentError as e:
                # Duplicate CONTENT is per-item bookkeeping, not a job failure:
                # the original item already exists, this page just adds nothing.
                logger.info(
                    "Skipping duplicate content for %s: %s",
                    crawl_result.url if crawl_result else "?", e,
                )
                if crawl_result:
                    await pg_client.record_crawl_log(
                        crawl_result.job_id, crawl_result.item_id, crawl_result.url,
                        "parser", "duplicate_content", "skipped", details=str(e),
                    )
            except Exception as loop_err:
                # Never let one bad record kill the consumer loop.
                task_failed = True
                logger.error(f"Error handling individual record: {loop_err}", exc_info=True)
                if crawl_result:
                    try:
                        await pg_client.record_crawl_log(
                            crawl_result.job_id, crawl_result.item_id, crawl_result.url,
                            "parser", "parser_failed", "failed", details=str(loop_err)[:2000],
                        )
                    except Exception:
                        logger.exception("Could not record parser failure for %s", crawl_result.item_id)
            except asyncio.CancelledError:
                settle_task = False
                raise
            finally:
                if heartbeat is not None:
                    await stop_durable_task_heartbeat(heartbeat)
                if lease_context is not None:
                    unbind_durable_task_lease(lease_context)
                if crawl_result and crawl_result.task_id and lease_token and settle_task:
                    await pg_client.complete_job_task(
                        crawl_result.job_id,
                        failed=task_failed,
                        fail_reason="parser failed to persist the crawl result" if task_failed else None,
                        task_id=crawl_result.task_id,
                        lease_token=lease_token,
                    )
                health.task_finished()

    except Exception as e:
        logger.critical(f"Fatal error in consumer pipeline loop: {e}", exc_info=True)
    except asyncio.CancelledError:
        logger.info("Parser worker cancellation requested.")
    finally:
        logger.info("Shutting down parser worker...")
        await health.stop()
        await metrics.stop()
        await consumer.stop()
        await producer.stop()
        await pg_client.close()


def handle_shutdown(loop: asyncio.AbstractEventLoop):
    logger.info("Shutdown signal received. Stopping worker...")
    for task in asyncio.all_tasks(loop=loop):
        task.cancel()


if __name__ == "__main__":
    try:
        asyncio.run(consume_and_parse())
    except KeyboardInterrupt:
        logger.info("Worker execution interrupted by user.")
