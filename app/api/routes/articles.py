"""
Articles API routes - view parsed/scraped content results.

Read-only endpoints for viewing what the pipeline has produced:
  - GET /articles/search         -> full-text search via Elasticsearch
  - GET /articles/job/{job_id}   -> parsed item metadata for a job (PostgreSQL duka_system)
"""

import asyncio
import json
import os

import httpx
from fastapi import APIRouter, Depends, HTTPException, Query

from app.common.logger.logger import logger
from app.language.quality.scorer import score_text_quality
from app.security.auth import ensure_owner_or_admin, get_current_user
from app.security.scope import visible_job_ids
from app.storage.elasticsearch.client import es_client
from app.storage.minio.client import minio_client
from app.storage.postgres.client import pg_client

router = APIRouter()

#: How much extracted text the single-item endpoint returns as a preview. Enough
#: to judge whether the extraction worked, small enough that expanding one row
#: does not ship a whole article.
SAMPLE_CHARS = 1200
# The summary endpoint embeds full parsed text plus raw HTML per item, so it is
# paged. These bounds keep a single response to a sane size no matter how large
# the job is.
SUMMARY_PAGE_SIZE = 100
SUMMARY_MAX_PAGE_SIZE = 500


async def _require_job_access(job_id: str, user) -> None:
    """403 unless `user` owns `job_id` (admins pass).

    Raises 404 for a job that does not exist so this cannot be used to probe
    which job IDs are real.
    """
    job = await pg_client.get_job(job_id)
    if not job:
        raise HTTPException(status_code=404, detail="Job not found")
    ensure_owner_or_admin(owner_id=job["user_id"], user=user)

ES_INDEX = "duka_articles"

# Semantic search config (defaults mirror docker-compose llm-worker values so
# the API can query the same Qdrant collection + embedding model with no extra
# environment setup).
SEMANTIC_EMBEDDING_BASE_URL = os.getenv("EMBEDDING_BASE_URL", "http://ollama-embedding:11434")
SEMANTIC_EMBEDDING_MODEL = os.getenv("EMBEDDING_MODEL", "bge-m3")
SEMANTIC_VECTOR_DB_URL = os.getenv("VECTOR_DB_URL", "http://qdrant:6333")
SEMANTIC_VECTOR_COLLECTION = os.getenv("VECTOR_DB_COLLECTION", "duka_articles")

#: Minimum cosine similarity for a semantic hit to be returned. bge-m3 scores
#: genuinely related content well above this, while generic aggregation pages
#: and nonsense queries like "fghjkj" land below it. The threshold is kept
#: intentionally permissive for multilingual summaries, then generic boilerplate
#: is rejected separately because its score can still be moderately high.
SEMANTIC_MIN_SCORE = float(os.getenv("SEMANTIC_MIN_SCORE", "0.40"))

#: Over-fetch factor: query Qdrant for more candidates than requested, then
#: filter by score, so a strict threshold does not shrink the result below
#: ``size`` when plenty of qualifying documents exist.
SEMANTIC_OVERFETCH = 3


def _is_generic_summary(text: str) -> bool:
    """Return true for generic homepage/aggregation excerpts.

    These passages are semantically broad and commonly outrank specific articles
    even though they do not contain a real story. Language-independent markers
    cover both English and multilingual variants of the same boilerplate.
    """
    normalized = text.lower()
    generic_markers = (
        "generic snapshot",
        "generic excerpt",
        "aggregates recent",
        "latest news & updates",
        "navigation links",
        "headlines across various topics",
        "homepage",
        "provided text is a generic",
    )
    return any(marker in normalized for marker in generic_markers)


def _split_s3_path(path: str | None) -> tuple[str | None, str | None]:
    """Split an 's3://bucket/object-key' path into (bucket, object_name).

    Returns (None, None) for empty/unparsable paths so callers can skip I/O.
    """
    if not path:
        return None, None
    rest = path[len("s3://"):] if path.startswith("s3://") else path
    bucket, _, name = rest.partition("/")
    if not bucket or not name:
        return None, None
    return bucket, name


def _read_object(bucket: str, name: str) -> bytes | None:
    """Synchronous MinIO read (run inside asyncio.to_thread)."""
    try:
        response = minio_client.client.get_object(bucket, name)
        try:
            return response.read()
        finally:
            response.close()
            response.release_conn()
    except Exception:
        logger.debug("MinIO object missing: %s/%s", bucket, name)
        return None


def _ensure_quality_score(content: dict) -> None:
    """Fill in a missing ``content_quality_score`` from the stored text.

    The deep tier scored every page to decide its status but did not carry the
    value into the parsed payload, so those items persisted
    ``content_quality_score: null`` and the UI dropped the quality bar for
    exactly those articles (a job with mixed tiers showed a score on some cards
    and nothing at all on others). Re-scoring the stored text here uses the
    same pure heuristic the workers use, so the two tiers agree, and it fixes
    the objects already in MinIO without rewriting ~20k of them.

    ``content_quality_score_derived`` marks the value, so a score computed at
    read time is never mistaken for one the worker recorded.
    """
    if content.get("content_quality_score") is not None:
        return
    text = content.get("extracted_text")
    if not isinstance(text, str) or not text.strip():
        return
    content["content_quality_score"] = score_text_quality(text)
    content["content_quality_score_derived"] = True


async def _fetch_parsed_content(item: dict, *, include_raw: bool = True) -> None:
    """Attach parsed JSON + raw HTML (and object names) to a summary item.

    ``include_raw=False`` still records ``raw_object`` (the key) but skips
    reading and embedding the raw body. The raw HTML is ~97% of the payload on
    a typical page (10.1MB vs 294KB of parsed content for 25 items), and the UI
    only needs the key to stream the file on demand.
    """
    item["parsed_content"] = None
    item["raw_html"] = None
    item["parsed_object"] = None
    item["raw_object"] = None

    parsed_bucket, parsed_obj = _split_s3_path(item.get("parsed_json_path"))
    raw_bucket, raw_obj = _split_s3_path(item.get("raw_html_path"))
    if not parsed_bucket and not raw_bucket:
        return

    parsed_blob = None
    raw_blob = None
    if parsed_bucket and parsed_obj:
        item["parsed_object"] = parsed_obj
        parsed_blob = await asyncio.to_thread(_read_object, parsed_bucket, parsed_obj)
    if raw_bucket and raw_obj:
        item["raw_object"] = raw_obj
        if include_raw:
            raw_blob = await asyncio.to_thread(_read_object, raw_bucket, raw_obj)

    # Normalise the parsed object for callers. On disk it is an envelope with
    # the real payload nested under "data" (and, for a few older writers, some
    # envelope keys copied inside it too). Every consumer wants the flat shape -
    # `parsed_content.content_quality_score`, `parsed_content.extracted_text` -
    # so flatten once here instead of making each reader remember the nesting.
    # Reading the wrong level is what made quality render as "NaN%".
    if parsed_blob:
        try:
            envelope = json.loads(parsed_blob.decode("utf-8", errors="replace"))
        except (ValueError, UnicodeDecodeError):
            envelope = None
        if isinstance(envelope, dict):
            inner = envelope.get("data")
            inner = inner if isinstance(inner, dict) else {}
            merged = {k: v for k, v in envelope.items() if k != "data"}
            merged.update(inner)
            item["parsed_content"] = merged
            _ensure_quality_score(merged)
            return

    if parsed_blob:
        try:
            item["parsed_content"] = json.loads(parsed_blob.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            item["parsed_content"] = None
        if isinstance(item["parsed_content"], dict):
            _ensure_quality_score(item["parsed_content"])
    if raw_blob:
        item["raw_html"] = raw_blob.decode("utf-8", errors="replace")


async def _keyword_search_results(q: str, size: int, user, offset: int = 0) -> dict:
    """Run the forgiving Elasticsearch search used by keyword mode."""
    job_ids = await visible_job_ids(user)
    owner_filter = (
        []
        if job_ids is None
        else [{"terms": {"job_id": sorted(job_ids)}}]
    )
    query: dict = {
        "bool": {
            "should": [
                {
                    "multi_match": {
                        "query": q,
                        "fields": ["url", "extracted_text", "title"],
                        "fuzziness": "AUTO",
                    }
                },
                {
                    "wildcard": {
                        "url": {"value": f"*{q.lower()}*", "case_insensitive": True}
                    }
                },
            ],
            "minimum_should_match": 1,
            "filter": owner_filter,
        }
    }
    result = await es_client.client.search(
        index=ES_INDEX,
        query=query,
        size=size,
        from_=offset,
    )
    hits = result.get("hits", {}).get("hits", [])
    total = result.get("hits", {}).get("total", {}).get("value", 0)
    return {
        "query": q,
        "total": total,
        "total_exact": True,
        "offset": offset,
        "has_more": offset + len(hits) < total,
        "results": [hit["_source"] for hit in hits],
    }


@router.get("/search")
async def search_articles(
    q: str = Query(..., description="Full-text search query"),
    size: int = 20,
    offset: int = 0,
    user: dict = Depends(get_current_user),
):
    """Full-text search over scraped/parsed articles in Elasticsearch.

    NOTE: source_type filtering removed here - source_type is now determined
    POST-parsing by the llm-worker intelligence pipeline and lives in
    ClickHouse `intelligence_analytics`, not in this pre-analysis article index.
    """
    try:
        return await _keyword_search_results(q, size, user, max(0, min(offset, 10000)))
    except Exception as e:
        logger.error(f"Elasticsearch search failed: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail="Search failed") from e


@router.get("/search/semantic")
async def semantic_search_articles(
    q: str = Query(..., description="Free-text query embedded and matched against stored article vectors"),
    user: dict = Depends(get_current_user),
    size: int = 20,
    offset: int = 0,
):
    """Nearest-neighbor search over stored article embeddings (Qdrant).

    The query is embedded with the same multilingual model the llm-worker uses
    (bge-m3), so Amharic queries match Amharic *and* English content and vice
    versa. Complements the keyword search above: semantic matches on meaning,
    keyword matches on exact tokens. Returns 503 when the embedding service or
    vector DB is unavailable.

    Relevance is enforced, not assumed: candidates below ``SEMANTIC_MIN_SCORE``
    cosine similarity are discarded, and when nothing clears the threshold the
    endpoint reports ``understood: false`` with zero results instead of
    dressing up unrelated documents as matches. A nonsense query therefore
    gets an honest "didn't get that" rather than someone else's articles.
    """
    query_text = (q or "").strip()
    if not query_text:
        raise HTTPException(status_code=422, detail="Query must not be empty")

    if len("".join(query_text.split())) < 2:
        return {
            "query": query_text,
            "total": 0,
            "total_exact": True,
            "offset": 0,
            "has_more": False,
            "understood": False,
            "mode": "semantic",
            "results": [],
        }

    limit = max(1, min(size, 500))
    offset = max(0, min(offset, 10000))
    candidate_limit = min((offset + limit) * SEMANTIC_OVERFETCH, 10000)
    preferred_language = "am" if any("\u1200" <= char <= "\u137f" for char in query_text) else "en"

    async with httpx.AsyncClient(timeout=30) as client:
        try:
            emb_resp = await client.post(
                f"{SEMANTIC_EMBEDDING_BASE_URL}/api/embed",
                json={"model": SEMANTIC_EMBEDDING_MODEL, "input": query_text},
            )
            if emb_resp.status_code != 200:
                raise HTTPException(
                    status_code=503,
                    detail="Smart search is unavailable right now.",
                )
            vectors = emb_resp.json().get("embeddings", [])
            if not vectors:
                raise HTTPException(
                    status_code=503,
                    detail="Smart search is unavailable right now.",
                )

            # Restrict to the caller's own jobs before the vector search runs,
            # so another account's articles can never be returned. Over-fetch
            # so the similarity threshold can be applied without starving the
            # response below the requested size.
            job_ids = await visible_job_ids(user)
            base_filter: dict = {"must": []}
            if job_ids is not None:
                base_filter["must"].append(
                    {"key": "job_id", "match": {"any": sorted(job_ids)}}
                )

            async def language_candidates(*, preferred: bool) -> list[dict]:
                search_filter = {
                    "must": list(base_filter["must"]),
                    "must_not": list(base_filter.get("must_not", [])),
                }
                language_condition = {
                    "key": "language",
                    "match": {"value": preferred_language},
                }
                if preferred:
                    search_filter["must"].append(language_condition)
                else:
                    search_filter["must_not"].append(language_condition)

                search_body: dict = {
                    "vector": vectors[0],
                    "limit": candidate_limit,
                    "with_payload": True,
                    "filter": search_filter,
                }
                search_resp = await client.post(
                    f"{SEMANTIC_VECTOR_DB_URL}/collections/{SEMANTIC_VECTOR_COLLECTION}/points/search",
                    json=search_body,
                )
                if search_resp.status_code != 200:
                    raise HTTPException(
                        status_code=503,
                        detail="Smart search is unavailable right now.",
                    )
                return search_resp.json().get("result", [])

            preferred_hits, other_language_hits = await asyncio.gather(
                language_candidates(preferred=True),
                language_candidates(preferred=False),
            )
            hits = preferred_hits + other_language_hits
        except HTTPException:
            raise
        except Exception as e:
            logger.warning(f"Semantic search failed: {e}")
            raise HTTPException(
                status_code=503,
                detail="Smart search is unavailable right now.",
            ) from e

    # Relevance gate: keep semantically close stories, including multilingual
    # summaries, but reject generic homepage/aggregation excerpts that can score
    # moderately high because they share broad news vocabulary.
    qualifying = []
    for hit in hits:
        payload = hit.get("payload", {}) or {}
        score = float(hit.get("score", 0.0))
        summary = payload.get("text_summary", "") or ""
        if score >= SEMANTIC_MIN_SCORE and not _is_generic_summary(summary):
            qualifying.append(hit)
    qualifying.sort(key=lambda hit: (
        0 if str((hit.get("payload") or {}).get("language", "")).lower().startswith(preferred_language) else 1,
        -float(hit.get("score", 0.0)),
    ))
    unique_qualifying = []
    seen_items: set[str] = set()
    for hit in qualifying:
        payload = hit.get("payload", {}) or {}
        identity = str(payload.get("item_id") or hit.get("id") or "")
        if identity and identity in seen_items:
            continue
        if identity:
            seen_items.add(identity)
        unique_qualifying.append(hit)
    qualifying = unique_qualifying
    has_more = len(qualifying) > offset + limit or len(hits) >= candidate_limit
    qualifying = qualifying[offset : offset + limit]

    results = []
    for hit in qualifying:
        payload = hit.get("payload", {}) or {}
        job_id = payload.get("job_id", "")
        item_id = payload.get("item_id", "")
        results.append({
            "item_id": item_id,
            "job_id": job_id,
            "title": payload.get("title", ""),
            "url": payload.get("url", ""),
            "language": payload.get("language", ""),
            "category": payload.get("category", ""),
            "summary": payload.get("text_summary", ""),
            "score": round(float(hit.get("score", 0.0)), 4),
            "full_content_url": (
                f"/jobs/{job_id}/articles?itemId={item_id}"
                if job_id and item_id
                else ""
            ),
        })

    return {
        "query": query_text,
        "total": offset + len(results),
        "total_exact": False,
        "offset": offset,
        "has_more": has_more,
        # False when no stored article is semantically related to the query —
        # the UI turns this into "Didn't get that" instead of fake matches.
        "understood": len(results) > 0,
        "mode": "semantic",
        "results": results,
    }


@router.get("/job/{job_id}")
async def get_articles_for_job(
    job_id: str,
    user: dict = Depends(get_current_user),
):
    """
    Get parsed item metadata for a job from PostgreSQL (duka_system.parsed_items).
    Returns metadata + MinIO path references (NOT the full text - see /search for that).
    """
    await _require_job_access(job_id, user)

    items = await pg_client.get_parsed_items_by_job(job_id)
    return {
        "job_id": job_id,
        "total": len(items),
        "items": [
            {
                "item_id": item["item_id"],
                "source_url": item["source_url"],
                "language": item["language"],
                "title": item["title"],
                "publish_date": item["publish_date"].isoformat() if item["publish_date"] else None,
                "character_count": item["character_count"],
                "word_count": item["word_count"],
                "raw_html_path": item["raw_html_path"],
                "parsed_json_path": item["parsed_json_path"],
                "parsed_at": item["parsed_at"].isoformat() if item["parsed_at"] else None,
                "is_exported": item["is_exported"],
                "intelligence_processed": item["intelligence_processed"],
            }
            for item in items
        ],
    }


@router.get("/{item_id}")
async def get_article(
    item_id: str,
    user: dict = Depends(get_current_user),
):
    """Get a single parsed item's metadata by item_id (e.g. 'ITEM00000001')."""
    item = await pg_client.get_parsed_item(item_id)
    if not item:
        raise HTTPException(status_code=404, detail="Item not found")
    # asyncpg returns an immutable Record; _fetch_parsed_content enriches the row
    # in place, so it needs a real dict. Without this the endpoint raised
    # "TypeError: 'asyncpg.protocol.record.Record' object does not support item
    # assignment" and every "show me the text I captured" click rendered
    # "An unexpected error occurred".
    item = dict(item)

    # Ownership is checked after the lookup because parsed_items has no owner
    # column of its own - it inherits the owner of the job it came from.
    await _require_job_access(item["job_id"], user)

    # Pull the parsed object so the caller can show a sample of the extracted
    # text. The UI previously listed only metadata (URL, dates), which meant
    # expanding a row told you nothing about what had actually been captured.
    # Bounded below, and a missing/unreadable object degrades to no sample
    # rather than failing the request - metadata is still worth returning.
    await _fetch_parsed_content(item, include_raw=False)
    content = item.get("parsed_content") or {}
    # The parsed object nests the extraction under "data"; older/hand-built
    # objects put it at the top level. Reading only the top level silently
    # produced an empty sample for every real item.
    extracted = content.get("extracted_text") or (content.get("data") or {}).get("extracted_text") or ""
    text_sample = extracted[:SAMPLE_CHARS].strip() if isinstance(extracted, str) else ""

    return {
        "item_id": item["item_id"],
        # First slice of the extracted text, so expanding a row shows what was
        # actually scraped instead of only its metadata.
        "text_sample": text_sample,
        "text_sample_truncated": bool(extracted) and len(extracted) > SAMPLE_CHARS,
        "job_id": item["job_id"],
        "source_url": item["source_url"],
        "language": item["language"],
        "title": item["title"],
        "publish_date": item["publish_date"].isoformat() if item["publish_date"] else None,
        "character_count": item["character_count"],
        "word_count": item["word_count"],
        "raw_html_path": item["raw_html_path"],
        "parsed_json_path": item["parsed_json_path"],
        "parsed_at": item["parsed_at"].isoformat() if item["parsed_at"] else None,
        "is_exported": item["is_exported"],
        "intelligence_processed": item["intelligence_processed"],
    }


@router.get("/job/{job_id}/summary")
async def get_article_summary(
    job_id: str,
    limit: int = Query(default=SUMMARY_PAGE_SIZE, ge=1, le=SUMMARY_MAX_PAGE_SIZE),
    offset: int = Query(default=0, ge=0),
    include_raw: bool = Query(
        default=False,
        description="Embed the raw HTML body as well as its object name. Off by "
        "default: it dominates the response size and is only needed when the "
        "caller actually wants to display it.",
    ),
    user: dict = Depends(get_current_user),
):
    """Full-content summary for the article detail page.

    Returns each parsed item's metadata plus its parsed JSON payload and raw
    HTML (both streamed from MinIO) so the UI can render full-text previews.
    Missing objects degrade gracefully to null instead of failing the request.
    """
    await _require_job_access(job_id, user)

    items = await pg_client.get_parsed_items_by_job(job_id)
    if not items:
        raise HTTPException(status_code=404, detail="This job has no results yet.")

    # Paginate BEFORE fetching any MinIO content. This endpoint streams the
    # full parsed text *and* raw HTML for every item, so an unpaginated call
    # returned 17MB for a 79-item job (and gigabytes for the large legacy
    # jobs), which is what left the UI showing a single item or nothing at
    # all. `total` still reports every item so the client can page through.
    total_items = len(items)
    page = items[offset : offset + limit]

    rows = []
    for item in page:
        rows.append({
            "item_id": item["item_id"],
            "source_url": item["source_url"],
            "language": item["language"],
            "title": item["title"],
            "publish_date": item["publish_date"].isoformat() if item["publish_date"] else None,
            "character_count": item["character_count"],
            "word_count": item["word_count"],
            "parsed_at": item["parsed_at"].isoformat() if item["parsed_at"] else None,
            "is_exported": item["is_exported"],
            "intelligence_processed": item["intelligence_processed"],
            "parsed_json_path": item["parsed_json_path"],
            "raw_html_path": item["raw_html_path"],
        })

    await asyncio.gather(
        *(_fetch_parsed_content(row, include_raw=include_raw) for row in rows)
    )

    return {
        "job_id": job_id,
        "total": total_items,
        "limit": limit,
        "offset": offset,
        "has_more": offset + len(rows) < total_items,
        "items": rows,
    }