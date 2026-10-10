"""
Shared recursive crawling helper used by ALL crawl workers (surface, deep, dark).

Centralizes:
  - Link extraction from fetched HTML
  - Deduplication via Redis Bloom Filter
  - Child worker assignment (multi-signal rules engine)
  - Child CrawlRequest construction + Kafka publish

This guarantees identical recursion semantics across all three worker types,
so "shared things" (per the architecture decision) live in exactly one place.
"""

from __future__ import annotations

from urllib.parse import urlparse, urlunsplit

from aiokafka import AIOKafkaProducer

from app.common.config.settings import settings
from app.common.constants.content_extensions import datatype_matches_url
from app.common.constants.worker_assignment import assign_worker
from app.common.logger.logger import logger
from app.pipeline.schemas import CrawlRequest
from app.services.content_ingestion_service import ContentIngestionService, ContentKind
from app.services.dedup_service import DedupService
from app.services.link_extraction_service import LinkExtractionService
from app.services.job_task_queue import enqueue_job_task
from app.storage.postgres.client import pg_client

#: Auth-related job params that children inherit so auto-login/auto-signup
#: keeps applying when the crawl *reaches* a login/signup page deeper in the
#: tree. Without this only the seed page ever authenticated, while the seed
#: itself rarely is the login page. Gated on real auth pages by the worker
#: (password field or auth-shaped URL), so inheriting does not announce or
#: attempt a login on ordinary pages.
AUTH_JOB_PARAM_KEYS: tuple[str, ...] = (
    "allow_login",
    "allow_signup",
    "allow_email_verification",
    "credentials",
    "credential_email",
    "auto_signup",
    "auto_signup_email",
    "auto_password",
)


def _github_blob_audio_url(url: str) -> str:
    """Use GitHub's raw host for blob URLs that point at audio files."""
    parsed = urlparse(url)
    segments = parsed.path.strip("/").split("/")
    if (
        parsed.hostname == "github.com"
        and len(segments) >= 5
        and segments[2] == "blob"
        and datatype_matches_url(url, "audio")
    ):
        raw_path = "/" + "/".join((*segments[:2], *segments[3:]))
        return urlunsplit(("https", "raw.githubusercontent.com", raw_path, "", ""))
    return url


async def extract_and_queue_children(
    producer: AIOKafkaProducer,
    request: CrawlRequest,
    html: str,
    consume_topic: str,
    redis_url: str,
    pagination_urls: list[str] | None = None,
) -> tuple[list[str], int, int]:
    """Extract links from HTML, deduplicate, assign workers, and queue child tasks.

    Shared by surface-worker, deep-worker, and dark-worker so all three support
    identical depth-limited recursive crawling (max_depth=5 by default).

    Args:
        producer: Active AIOKafkaProducer used to publish child CrawlRequests
        request: The CrawlRequest currently being processed (parent)
        html: Raw HTML fetched for `request.url`
        consume_topic: Topic to republish child tasks onto (crawl.requests)
        redis_url: Redis connection string for the Bloom Filter dedup store
        pagination_urls: Next-page URLs discovered by
            ``page_interaction_service.detect_pagination``. They are re-admitted
            after filtering (see below) so a listing is not cut short at page 1.

    Returns:
        (extracted_links, child_tasks_queued, duplicate_links_skipped)
    """
    if request.depth >= request.max_depth:
        return [], 0, 0
    if not request.recursive_config.get("enable_extraction", True):
        return [], 0, 0

    dedup_svc = DedupService(redis_url, request.job_id)
    link_svc = LinkExtractionService()

    extracted_links = link_svc.extract_links(html, request.url)
    if not extracted_links:
        return [], 0, 0

    allowed_patterns = request.recursive_config.get("link_filter_patterns", [])
    skip_domains = request.recursive_config.get("skip_domains", [])

    # --- Scope links to the seed URL's directory tree ---
    # Prevents the crawler from drifting back to the homepage or
    # unrelated sections when the user provides a specific URL path.
    # E.g. seed bbc.com/amharic → only follow /amharic/... links.
    seed_url = request.recursive_config.get("seed_url", request.url)
    same_domain_only = request.recursive_config.get("same_domain_only", True)

    # Derive path_prefix from the seed URL so filter_links() keeps
    # the crawl within the seed's directory subtree.
    #
    # A seed that points at a *page* (``/amharic/index.html``) must scope to
    # that page's directory. Using the file path itself as the prefix keeps
    # only URLs living underneath a file name — i.e. none — so a page-seeded
    # crawl silently followed nothing and stopped at depth 0, no matter what
    # ``max_depth`` said. The same applies to ``/index.html`` seeds, which is
    # how a lot of homepages are actually written.
    path_prefix = None
    path_prefix_aliases: list[str] = []
    try:
        parsed_seed = urlparse(seed_url)
        seed_path = (parsed_seed.path or "/").rstrip("/")
        last_segment = seed_path.rsplit("/", 1)[-1]
        if seed_path and "." in last_segment:
            # A file, not a directory: scope to its parent instead.
            seed_path = seed_path[: -len(last_segment)].rstrip("/")
        if seed_path:
            path_prefix = seed_path
        datatype = getattr(request, "datatype", "all")
        if (
            parsed_seed.hostname == "github.com"
            and not ContentIngestionService.accepts_datatype(
                ContentKind.HTML, datatype
            )
        ):
            segments = seed_path.strip("/").split("/")
            if "tree" in segments:
                segments[segments.index("tree")] = "blob"
                path_prefix_aliases.append("/" + "/".join(segments))
    except Exception:
        pass

    filtered_links = link_svc.filter_links(
        extracted_links,
        allowed_patterns,
        skip_domains,
        same_domain_as=seed_url if same_domain_only else None,
        path_prefix=path_prefix,
        path_prefix_aliases=path_prefix_aliases,
    )

    # --- Datatype scoping ---
    # When the job asked for a specific content type (e.g. audio only), only
    # follow links whose extension matches. The current page is still parsed
    # for its links; it just must not drag the crawl back onto ordinary pages.
    datatype = getattr(request, "datatype", "all")
    if datatype and datatype != "all":
        filtered_links = [
            link for link in filtered_links if datatype_matches_url(link, datatype)
        ]
    if datatype == "audio":
        filtered_links = [_github_blob_audio_url(link) for link in filtered_links]

    # --- Pagination re-admission ---
    # The generic link filter classifies /page/2 and friends as non-content and
    # drops them, which silently cut every paginated listing short at page one.
    # A URL the pagination detector actually found (rel=next, a numbered pager,
    # or the page query parameter) IS the next page of the page we are standing
    # on, so it is re-admitted here — still same-domain checked, still
    # SSRF-guarded, and capped by setting so a pager cannot fan out.
    if pagination_urls:
        max_pagination_links = max(0, int(getattr(settings, "PAGE_INTERACTION_MAX_PAGES", 3)))
        admitted = 0
        for candidate in pagination_urls:
            if admitted >= max_pagination_links:
                break
            if not candidate or candidate in filtered_links:
                continue
            if not LinkExtractionService.is_safe_fetch_url(
                candidate, allow_onion=request.url.endswith(".onion")
            ):
                continue
            if same_domain_only and not LinkExtractionService.is_same_domain(
                candidate, seed_url
            ):
                continue
            if datatype and datatype != "all" and not datatype_matches_url(candidate, datatype):
                continue
            filtered_links.append(candidate)
            admitted += 1
        if admitted:
            logger.info(
                "Re-admitted %d pagination link(s) for %s", admitted, request.url
            )

    queued_count = 0
    skipped_count = 0

    for link in filtered_links:
        try:
            normalized = link_svc.normalize_url(link)

            if await dedup_svc.is_visited(normalized):
                skipped_count += 1
                continue

            child_worker = assign_worker(link)

            child_request = CrawlRequest(
                job_id=request.job_id,
                url=link,
                language=request.language,
                datatype=datatype,
                worker_type=child_worker,
                depth=request.depth + 1,
                max_depth=request.max_depth,
                parent_url=request.url,
                parent_task_id=request.task_id,
                target_layer=child_worker,
                recursive_config=request.recursive_config,
                job_params={
                    key: request.job_params[key]
                    for key in AUTH_JOB_PARAM_KEYS
                    if key in request.job_params
                },
            )

            await enqueue_job_task(producer, consume_topic, child_request)
            await dedup_svc.mark_visited(normalized)
            queued_count += 1
        except Exception as e:
            logger.warning(f"Failed to queue child task for {link}: {e}")

    # Free up the Bloom filter once we're at (or past) the final recursion level
    if request.depth >= request.max_depth - 1:
        await dedup_svc.cleanup()

    return filtered_links, queued_count, skipped_count
