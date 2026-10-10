"""
Storage API routes - browse MinIO objects (raw HTML, parsed JSON, exports).
"""

import base64
import csv
import gzip
import html as html_lib
import io
import json
import re
import threading
import time
import zipfile
from datetime import datetime, timezone
from html.parser import HTMLParser
from pathlib import Path
from typing import Annotated, Any
from urllib.parse import quote

from fastapi import APIRouter, Depends, HTTPException, Query
from fastapi.responses import Response
from pydantic import BaseModel, Field
from starlette.concurrency import run_in_threadpool

from app.common.config.settings import settings
from app.common.logger.logger import logger
from app.common.utils.minio_naming import site_from_url
from app.security.auth import get_current_user_flexible
from app.storage.minio.client import minio_client
from app.storage.postgres.client import pg_client

router = APIRouter()

BUCKETS = {
    "raw": settings.MINIO_RAW_BUCKET,
    "parsed": settings.MINIO_PARSED_BUCKET,
    "exports": minio_client.EXPORTS_BUCKET,
}

# Formats convertible on-the-fly without extra dependencies.
# pdf/docx intentionally not offered until conversion libraries are added.
EXPORT_FORMATS = ("json", "txt", "csv", "html")
_OBJECT_LIST_CACHE_TTL = 20
_OBJECT_LIST_CACHE_LIMIT = 64
_object_list_cache: dict[tuple[str, str, bool, Any], tuple[float, list[Any]]] = {}
_object_list_cache_lock = threading.Lock()


def _list_objects_cached(bucket: str, prefix: str, recursive: bool) -> list[Any]:
    method = minio_client.client.list_objects
    method_identity = getattr(method, "__func__", method)
    cache_key = (bucket, prefix, recursive, method_identity)
    now = time.monotonic()
    with _object_list_cache_lock:
        cached = _object_list_cache.get(cache_key)
        if cached and now - cached[0] < _OBJECT_LIST_CACHE_TTL:
            return list(cached[1])

    objects = list(method(bucket, prefix=prefix, recursive=recursive))
    with _object_list_cache_lock:
        _object_list_cache[cache_key] = (time.monotonic(), objects)
        while len(_object_list_cache) > _OBJECT_LIST_CACHE_LIMIT:
            oldest = min(_object_list_cache, key=lambda key: _object_list_cache[key][0])
            del _object_list_cache[oldest]
    return list(objects)


async def _list_objects(bucket: str, prefix: str = "", recursive: bool = True) -> list[Any]:
    """List MinIO objects without blocking FastAPI's event loop."""
    return await run_in_threadpool(_list_objects_cached, bucket, prefix, recursive)


class DownloadManyRequest(BaseModel):
    """Request to download selected objects and/or folder prefixes as a ZIP."""

    names: list[str] = Field(default_factory=list, max_length=2000)
    prefixes: list[str] = Field(default_factory=list, max_length=200)
    context_prefix: str = ""
    format: str = Field(
        "raw",
        description=(
            "Conversion format applied to every object: "
            "raw (original bytes) or one of json | txt | csv | html"
        ),
    )


@router.get("/")
async def list_buckets(user: Annotated[dict, Depends(get_current_user_flexible)]):
    """List the storage buckets managed by this pipeline."""
    return {"buckets": BUCKETS}


# ---------------------------------------------------------------------------
# Per-user object scoping
# ---------------------------------------------------------------------------


def _job_id_from_object(name: str) -> str | None:
    """Extract the job id from a MinIO object name.

    Supports the worker naming scheme (``deep_raw_JOB00000001_ITEM00000001.html``)
    and folder-style prefixes (``JOB00000001/...`` or ``exports/JOB00000001/...``).
    """
    match = re.search(r"JOB\d+", name, re.IGNORECASE)
    return match.group(0).upper() if match else None


async def _allowed_job_ids(user: dict[str, Any]) -> set[str] | None:
    """The job ids a caller may see, or ``None`` for "no restriction" (admin).

    Fetched once per request instead of per object: the previous code called
    ``get_job_owners`` with up to 16k ids and then filtered the fully built
    list. Resolving the caller's own jobs up front turns that into one indexed
    query and lets the walk skip foreign objects without materialising them.
    """
    if user.get("role") == "admin":
        return None
    user_id = user.get("user_id")
    if not user_id:
        return set()
    rows = await pg_client.get_job_ids_for_user(user_id)
    return {str(row["job_id"]) for row in rows}


async def _ensure_object_access(object_name: str, user: dict[str, Any]) -> None:
    """Raise 403 unless the user owns the job that produced the object (or is admin)."""
    if user.get("role") == "admin":
        return
    user_id = user.get("user_id")
    job_id = _job_id_from_object(object_name)
    if not job_id:
        item_match = re.search(
            r"ITEM\d+", object_name.rsplit("/", 1)[-1], re.IGNORECASE
        )
        if item_match:
            row = await pg_client.system_pool.fetchrow(
                "SELECT job_id FROM parsed_items WHERE item_id = $1",
                item_match.group(0).upper(),
            )
            job_id = str(row["job_id"]).upper() if row else None
    if not user_id or not job_id:
        raise HTTPException(status_code=403, detail="Access denied")
    owners = await pg_client.get_job_owners([job_id])
    if owners.get(job_id) != user_id:
        raise HTTPException(status_code=403, detail="Access denied")


def _is_llm_context(name: str) -> bool:
    """True for the LLM audit snapshots the llm-worker drops into parsed.

    Every item gets one alongside its parsed JSON, so the parsed bucket holds
    roughly twice the objects it appears to - and the overwhelming majority of
    the extra ones are these. They are hidden from the flat listing by default
    (and never bulk-downloaded), because the content people browse is the
    parsed article, not its audit trail.
    """
    return "llm_context" in name.lower()


def _site_from_object(name: str) -> str:
    """Best-effort site label for an object.

    Folder-style objects (``raw/example.com/JOB.../ITEM....json``) carry the
    site as their first path segment. Legacy flat objects
    (``deep_raw_JOB..._ITEM....html``) have no folder, so the label is derived
    from the owning job's URL instead - the Storage page displays the folder
    segment when there is one and the URL otherwise.
    """
    if "/" in name:
        return name.split("/", 1)[0].lower()
    return ""


def _normalized_timestamp(value: datetime | None) -> datetime:
    """Return a timezone-aware UTC timestamp for deterministic sorting."""
    if value is None:
        return datetime.min.replace(tzinfo=timezone.utc)
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


@router.get("/{bucket_key}")
async def list_storage_items(
    bucket_key: str,
    user: Annotated[dict, Depends(get_current_user_flexible)] = None,
    limit: int = Query(200, ge=1, le=1000),
    offset: int = Query(0, ge=0),
    after: str = "",
    job_id: str = "",
    site: str = "",
    sort_order: str = Query("recent", pattern="^(recent|oldest)$"),
    include_context: bool = False,
):
    """
    List one page of objects in a bucket (scoped to the caller's own jobs).

    Objects are filtered and sorted by last-modified time before pagination.
    The cursor is an encoded timestamp/name pair, which keeps stable ordering
    even when multiple objects share the same modification timestamp.
    """
    if bucket_key not in BUCKETS:
        raise HTTPException(status_code=404, detail=f"Unknown bucket key. Use one of: {list(BUCKETS.keys())}")

    bucket_name = BUCKETS[bucket_key]

    try:
        allowed = await _allowed_job_ids(user)
        wanted_job = job_id.upper() if job_id else ""
        wanted_site = site.strip().lower()

        objects = await _list_objects(bucket_name)

        filtered: list[tuple[datetime, str, Any]] = []
        for obj in objects:
            name = obj.object_name
            if bucket_key == "parsed" and not name.lower().endswith((".json", ".csv")):
                continue
            jid = _job_id_from_object(name)
            # Ownership: admins are unrestricted, everyone else must match one
            # of their own job ids. Objects whose job cannot be resolved stay
            # hidden from non-admins (fail closed).
            if allowed is not None and (not jid or jid not in allowed):
                continue
            if wanted_job and jid != wanted_job:
                continue
            if wanted_site and _site_from_object(name) != wanted_site:
                continue
            # LLM audit snapshots are hidden unless explicitly asked for; they
            # otherwise double the parsed listing with files nobody browses.
            if not include_context and _is_llm_context(name):
                continue
            normalized_time = _normalized_timestamp(obj.last_modified)
            filtered.append((normalized_time, name, obj))

        filtered.sort(key=lambda entry: entry[0] if sort_order == "oldest" else -entry[0].timestamp())
        total = len(filtered)
        start = 0
        if after:
            try:
                decoded = base64.urlsafe_b64decode(after + "=" * (-len(after) % 4)).decode("utf-8")
                cursor_timestamp, cursor_name = decoded.split("\u0000", 1)
                cursor_time = _normalized_timestamp(datetime.fromisoformat(cursor_timestamp))
                start = next(
                    (
                        index + 1
                        for index, (item_time, item_name, _) in enumerate(filtered)
                        if item_time == cursor_time and item_name == cursor_name
                    ),
                    0,
                )
            except (ValueError, UnicodeDecodeError, StopIteration):
                start = 0

        if offset and not after:
            start = min(offset, total)
        page = filtered[start:start + limit]
        items = [
            {
                "object_name": name,
                "size_bytes": obj.size,
                "last_modified": obj.last_modified.isoformat() if obj.last_modified else None,
                "job_id": _job_id_from_object(name),
                "site": _site_from_object(name),
            }
            for _, name, obj in page
        ]
        has_more = start + len(items) < total
        next_cursor = None
        if has_more:
            last_time, last_name, _ = page[-1]
            next_cursor = base64.urlsafe_b64encode(
                f"{last_time.isoformat()}\u0000{last_name}".encode("utf-8")
            ).decode("ascii")

        return {
            "bucket": bucket_name,
            "total": total,
            "limit": limit,
            "offset": offset,
            "has_more": has_more,
            "next_cursor": next_cursor,
            "items": items,
        }
    except Exception as e:
        logger.error(f"Failed to list bucket {bucket_name}: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail="Could not load this list.") from e


@router.get("/{bucket_key}/browse")
async def browse_storage_items(
    bucket_key: str,
    user: Annotated[dict, Depends(get_current_user_flexible)] = None,
    prefix: str = "",
    job_id: str = "",
    site: str = "",
    include_context: bool = False,
):
    """List the immediate children of *prefix* as folders and files.

    Object names are laid out ``site/job_id/item_id``, so the Storage page can
    browse them as a folder tree (site -> job -> item) instead of a flat,
    thousands-of-rows list. Each folder carries its object count and total size,
    which a flat listing cannot show without materialising the whole bucket in
    the browser.
    """
    if bucket_key not in BUCKETS:
        raise HTTPException(
            status_code=404, detail=f"Unknown bucket key. Use one of: {list(BUCKETS.keys())}"
        )

    bucket_name = BUCKETS[bucket_key]
    wanted_prefix = prefix.strip("/")
    prefix_head = f"{wanted_prefix}/" if wanted_prefix else ""

    try:
        allowed = await _allowed_job_ids(user)
        wanted_job = job_id.upper() if job_id else ""
        wanted_site = site.strip().lower()

        scan_prefix = prefix_head
        objects = await _list_objects(bucket_name, prefix=scan_prefix)
        legacy_objects: list[Any] = []
        prefix_segments = wanted_prefix.split("/") if wanted_prefix else []
        if bucket_key == "exports" and len(prefix_segments) == 2:
            legacy_objects = [
                obj
                for obj in await _list_objects(
                    bucket_name, prefix=f"{prefix_segments[0]}/"
                )
                if len(obj.object_name.split("/")) == 2
            ]
            objects_by_name = {obj.object_name: obj for obj in objects}
            for obj in legacy_objects:
                objects_by_name.setdefault(obj.object_name, obj)
            objects = list(objects_by_name.values())
        legacy_export_items = {
            match.group(0).upper()
            for obj in objects
            if bucket_key == "exports" and len(obj.object_name.split("/")) == 2
            and (match := re.search(r"ITEM\d+", obj.object_name.rsplit("/", 1)[-1], re.IGNORECASE))
        }
        legacy_export_jobs: dict[str, str] = {}
        if legacy_export_items:
            rows = await pg_client.system_pool.fetch(
                "SELECT item_id, job_id FROM parsed_items WHERE item_id = ANY($1)",
                sorted(legacy_export_items),
            )
            legacy_export_jobs = {
                str(row["item_id"]).upper(): str(row["job_id"]).upper()
                for row in rows
            }

        folders: dict[str, dict[str, Any]] = {}
        files: list[dict[str, Any]] = []

        for obj in objects:
            name = obj.object_name
            virtual_name = name
            jid = _job_id_from_object(name)
            if bucket_key == "exports" and not jid and len(name.split("/")) == 2:
                item_match = re.search(r"ITEM\d+", name.rsplit("/", 1)[-1], re.IGNORECASE)
                if item_match:
                    jid = legacy_export_jobs.get(item_match.group(0).upper())
                    if jid:
                        site, leaf = name.split("/", 1)
                        virtual_name = f"{site}/{jid}/{leaf}"
            if allowed is not None and (not jid or jid not in allowed):
                continue
            if wanted_job and jid != wanted_job:
                continue
            if wanted_site and _site_from_object(name) != wanted_site:
                continue
            if not include_context and _is_llm_context(name):
                continue
            if prefix_head and not virtual_name.startswith(prefix_head):
                continue
            remainder = virtual_name[len(prefix_head):] if prefix_head else virtual_name
            head, sep, _tail = remainder.partition("/")
            if not head:
                continue
            if sep:
                entry = folders.setdefault(
                    head,
                    {
                        "name": head,
                        "path": f"{prefix_head}{head}/",
                        "count": 0,
                        "size_bytes": 0,
                        "job_id": _job_id_from_object(head) or jid,
                        "_last_modified": None,
                    },
                )
                entry["count"] += 1
                entry["size_bytes"] += obj.size or 0
                if obj.last_modified and (
                    entry["_last_modified"] is None
                    or obj.last_modified > entry["_last_modified"]
                ):
                    entry["_last_modified"] = obj.last_modified
            else:
                files.append(
                    {
                        "object_name": name,
                        "name": head,
                        "size_bytes": obj.size,
                        "last_modified": obj.last_modified.isoformat() if obj.last_modified else None,
                        "job_id": jid,
                        "site": _site_from_object(name),
                    }
                )

        files.sort(key=lambda entry: entry["object_name"])
        for folder in folders.values():
            modified = folder.pop("_last_modified")
            folder["last_modified"] = modified.isoformat() if modified else None
        return {
            "bucket": bucket_name,
            "prefix": wanted_prefix,
            "folders": sorted(folders.values(), key=lambda entry: entry["name"]),
            "files": files,
            "total_files": len(files) + sum(folder["count"] for folder in folders.values()),
            "total_folders": len(folders),
        }
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Failed to browse bucket {bucket_name}: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail="Could not browse this bucket.") from e


def _read_object(bucket_key: str, name: str) -> bytes:
    """Read a stored object, raising 404 if it does not exist."""
    try:
        response = minio_client.client.get_object(BUCKETS[bucket_key], name)
        try:
            data = response.read()
        finally:
            response.close()
            response.release_conn()
        return data
    except Exception as exc:
        logger.error("Failed to read storage object %s/%s: %s", bucket_key, name, exc)
        raise HTTPException(status_code=404, detail="Storage object not found") from exc


@router.get("/{bucket_key}/download")
async def download_storage_object(
    bucket_key: str,
    name: str,
    user: Annotated[dict, Depends(get_current_user_flexible)] = None,
):
    """Return a stored object for UI preview/download (owner or admin only)."""
    if bucket_key not in BUCKETS:
        raise HTTPException(status_code=404, detail="Unknown bucket key")
    await _ensure_object_access(name, user)
    data = await run_in_threadpool(_read_object, bucket_key, name)
    filename = await _download_filename(bucket_key, name)
    return Response(
        content=data,
        media_type="application/octet-stream",
        headers={"Content-Disposition": f'attachment; filename="{quote(filename, safe="")}"'},
    )


def _object_base(name: str) -> str:
    """Strip a MinIO object name down to its filename (no folders)."""
    return name.rsplit("/", 1)[-1] or name


def _base_without_ext(name: str) -> str:
    base = _object_base(name)
    return Path(base).stem or base


def _safe_filename_part(value: str) -> str:
    return re.sub(r"[^A-Za-z0-9.-]+", "-", value).strip("-.") or "unknown"


async def _download_filename(
    bucket_key: str,
    object_name: str,
    output_name: str | None = None,
) -> str:
    """Canonical download name for a stored object, including legacy keys."""
    basename = _object_base(output_name or object_name)
    suffix = "".join(Path(basename).suffixes)
    item_match = re.search(r"ITEM\d+", basename, re.IGNORECASE)
    item_id = item_match.group(0).upper() if item_match else _safe_filename_part(Path(basename).stem)
    job_id = _job_id_from_object(object_name)
    site = _site_from_object(object_name)
    if site and re.fullmatch(r"JOB\d+", site, re.IGNORECASE):
        job_id = job_id or site.upper()
        site = ""

    if bucket_key == "exports" and not job_id and item_match:
        item = await pg_client.get_parsed_item(item_id)
        if item:
            job_id = str(item.get("job_id") or "").upper() or None

    if not site and job_id:
        job = await pg_client.get_job(job_id)
        if job:
            site = site_from_url(job.get("url"))
    site = _safe_filename_part(site or "unknown").lower()

    if bucket_key == "exports":
        job_part = f"_{_safe_filename_part(job_id)}" if job_id else ""
        return f"duka-exported_{site}{job_part}_{item_id}{suffix}"
    if bucket_key in ("raw", "parsed"):
        return f"duka-{bucket_key}_{site}_{item_id}{suffix}"
    return f"duka-{_safe_filename_part(bucket_key)}_{site}_{item_id}{suffix}"


async def _bulk_download_filename(bucket_key: str, object_names: list[str]) -> str:
    """Name a ZIP from its contents using the same per-bucket convention."""
    records: list[tuple[str, str | None, str | None]] = []
    missing_job_ids: set[str] = set()
    missing_item_ids: set[str] = set()
    for name in object_names:
        job_id = _job_id_from_object(name)
        site = _site_from_object(name)
        if site and re.fullmatch(r"JOB\d+", site, re.IGNORECASE):
            job_id = job_id or site.upper()
            site = ""
        if bucket_key == "exports" and not job_id:
            item_match = re.search(r"ITEM\d+", _object_base(name), re.IGNORECASE)
            if item_match:
                missing_item_ids.add(item_match.group(0).upper())
        if not site and job_id:
            missing_job_ids.add(job_id.upper())
        if job_id:
            job_id = job_id.upper()
        match = re.search(r"ITEM\d+", _object_base(name), re.IGNORECASE)
        records.append((site, job_id, match.group(0).upper() if match else None))

    if missing_item_ids:
        rows = await pg_client.system_pool.fetch(
            "SELECT item_id, job_id FROM parsed_items WHERE item_id = ANY($1)",
            sorted(missing_item_ids),
        )
        job_by_item = {
            str(row["item_id"]).upper(): str(row["job_id"]).upper()
            for row in rows
        }
        records = [
            (site, job_id or job_by_item.get(item_id or ""), item_id)
            for site, job_id, item_id in records
        ]
        missing_job_ids.update(
            job_id for site, job_id, _ in records if job_id and not site
        )

    site_by_job: dict[str, str] = {}
    if missing_job_ids:
        async with pg_client.system_pool.acquire() as conn:
            rows = await conn.fetch(
                "SELECT job_id, url FROM jobs WHERE job_id = ANY($1)",
                sorted(missing_job_ids),
            )
        site_by_job = {
            str(row["job_id"]).upper(): site_from_url(row["url"])
            for row in rows
        }

    sites = {
        _safe_filename_part(site or site_by_job.get(job_id or "", "unknown")).lower()
        for site, job_id, _ in records
    }
    jobs = {job_id for _, job_id, _ in records if job_id}
    items = {item_id for _, _, item_id in records if item_id}

    if bucket_key == "exports":
        if len(sites) == 1 and len(jobs) == 1:
            site, job = next(iter(sites)), next(iter(jobs))
            return f"duka-exported_{site}_{job}.zip"
        site_part = next(iter(sites)) if len(sites) == 1 else "multiple-sites"
        job_part = next(iter(jobs)) if len(jobs) == 1 else "multiple-jobs"
        return f"duka-exported_{site_part}_{job_part}.zip"

    prefix = f"duka-{bucket_key}"
    site_part = next(iter(sites)) if len(sites) == 1 else "multiple-sites"
    item_part = next(iter(items)) if len(items) == 1 else "multiple-items"
    return f"{prefix}_{site_part}_{item_part}.zip"


def _output_filename(name: str, ext: str) -> str:
    """Derive a friendly export filename from the source object name."""
    return f"{_base_without_ext(name)}.{ext}"


class _TextExtractor(HTMLParser):
    """Minimal HTML -> text extraction using only the stdlib."""

    _BLOCK_TAGS = {"p", "div", "br", "li", "tr", "h1", "h2", "h3", "h4", "h5", "h6", "pre", "blockquote"}

    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.parts: list[str] = []

    def handle_data(self, data: str):
        text = re.sub(r"\s+", " ", data).strip()
        if text:
            self.parts.append(text)

    def handle_starttag(self, tag: str, attrs):
        if tag in self._BLOCK_TAGS and self.parts and not self.parts[-1].endswith("\n"):
            self.parts.append("\n")

    def handle_endtag(self, tag: str):
        if tag in self._BLOCK_TAGS and self.parts and not self.parts[-1].endswith("\n"):
            self.parts.append("\n")

    def text(self) -> str:
        return re.sub(r"\n{3,}", "\n\n", "".join(self.parts)).strip()


def _html_to_text(raw: bytes) -> str:
    parser = _TextExtractor()
    parser.feed(raw.decode("utf-8", errors="replace"))
    return parser.text()


def _convert_object(name: str, data: bytes, fmt: str) -> tuple[str, str, bytes]:
    """Convert a stored object into the requested format.

    Returns (filename, media_type, content). Handles both parsed JSON objects
    and raw HTML objects. 'raw' returns the original bytes untouched.
    """
    fmt = (fmt or "raw").lower()

    if fmt == "raw":
        return _object_base(name), "application/octet-stream", data

    # Exports are stored gzipped (``.csv.gz``). Unwrap once here so every text
    # format below sees the real CSV instead of gzip noise, which is what makes
    # an exported row previewable in the browser at all.
    if name.lower().endswith(".gz"):
        try:
            data = gzip.decompress(data)
        except (OSError, EOFError) as exc:
            raise HTTPException(
                status_code=400,
                detail=f"'{_object_base(name)}' is not a readable gzip file.",
            ) from exc
        name = name[: -len(".gz")]

    if fmt == "csv" and name.lower().endswith(".csv"):
        return _object_base(name), "text/csv; charset=utf-8", data

    parsed: dict | None = None
    try:
        parsed = json.loads(data.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        parsed = None

    is_html = parsed is None and data.lstrip()[:1] in (b"<", b"\xef\xbb\xbf<")

    if fmt == "json":
        if parsed is None and name.lower().endswith(".csv"):
            try:
                rows = list(csv.DictReader(io.StringIO(data.decode("utf-8-sig"))))
            except (UnicodeDecodeError, csv.Error) as exc:
                raise HTTPException(
                    status_code=400,
                    detail=f"'{_object_base(name)}' is not a readable CSV export.",
                ) from exc
            content = json.dumps(rows, ensure_ascii=False, indent=2).encode("utf-8")
            return _output_filename(name, "json"), "application/json", content
        if parsed is None:
            raise HTTPException(
                status_code=400,
                detail=f"'{_object_base(name)}' cannot be converted to JSON.",
            )
        content = json.dumps(parsed, ensure_ascii=False, indent=2).encode("utf-8")
        return _output_filename(name, "json"), "application/json", content

    if fmt == "csv":
        if parsed is None:
            raise HTTPException(
                status_code=400,
                detail=f"'{_object_base(name)}' is not parsed JSON; the csv format only applies to parsed objects.",
            )
        return _parsed_to_csv(name, parsed)

    if fmt == "txt":
        text = ""
        if parsed is not None:
            text = _parsed_text(parsed)
        elif is_html:
            text = _html_to_text(data)
        if not text:
            text = _html_to_text(data) if not parsed else ""
        content = text.encode("utf-8")
        return _output_filename(name, "txt"), "text/plain; charset=utf-8", content

    if fmt == "html":
        if parsed is not None:
            filename, media_type, content = _parsed_to_html(name, parsed)
            return filename, media_type, content
        if is_html:
            # Already an HTML document - hand it back untouched.
            return _object_base(name), "text/html; charset=utf-8", data
        # Raw bytes that are neither JSON nor HTML - wrap in a download page.
        body = "<p>Object is neither parsed JSON nor HTML; download the raw file instead.</p>"
        document = _html_document(body)
        return _output_filename(name, "html"), "text/html; charset=utf-8", document.encode("utf-8")

    raise HTTPException(
        status_code=400,
        detail=f"Unsupported format '{fmt}'. Available formats: raw, json, txt, csv, html.",
    )


def _parsed_text(parsed: dict) -> str:
    text = parsed.get("extracted_text") or ""
    if text:
        return text
    title = parsed.get("title") or ""
    sections = parsed.get("sections") or []
    parts = [title] if title else []
    for section in sections:
        heading = section.get("heading")
        body = section.get("text")
        if heading:
            parts.append(heading)
        if body:
            parts.append(body)
    return "\n\n".join(parts)


def _parsed_to_csv(name: str, parsed: dict) -> tuple[str, str, bytes]:
    """Flatten scalar metadata + extracted text into a one-row CSV."""
    buffer = io.StringIO()
    writer = csv.writer(buffer)
    fields = [
        "item_id", "title", "publish_date", "detected_language",
        "requested_language", "character_count", "word_count",
        "content_quality_score", "structure_valid", "language_rejection_reason",
    ]
    writer.writerow(fields + ["extracted_text"])
    writer.writerow([parsed.get(f) for f in fields] + [parsed.get("extracted_text") or ""])
    return _output_filename(name, "csv"), "text/csv; charset=utf-8", buffer.getvalue().encode("utf-8")


def _html_document(body: str) -> str:
    return (
        "<!doctype html><html><head><meta charset='utf-8'>"
        "<title>DukaScraper export</title>"
        "<style>body{font-family:system-ui,sans-serif;max-width:900px;margin:2rem auto;"
        "padding:0 1rem;color:#111}.meta{list-style:none;padding:0;display:flex;"
        "flex-wrap:wrap;gap:.4rem 1.6rem;font-size:.85rem;color:#444}"
        "pre{white-space:pre-wrap;font-family:inherit;line-height:1.6}</style>"
        f"</head><body><h1>DukaScraper export</h1>{body}</body></html>"
    )


def _parsed_to_html(name: str, parsed: dict) -> tuple[str, str, bytes]:
    """Render a readable HTML document from parsed content."""
    meta = []
    for key, label in (
        ("title", "Title"),
        ("publish_date", "Published"),
        ("detected_language", "Detected language"),
        ("character_count", "Characters"),
        ("word_count", "Words"),
        ("content_quality_score", "Quality score"),
    ):
        value = parsed.get(key)
        if value is not None and value != "":
            meta.append(f"<li><strong>{html_lib.escape(label)}:</strong> {html_lib.escape(str(value))}</li>")
    sections = parsed.get("sections") or []
    parts = []
    if meta:
        parts.append(f"<ul class='meta'>{''.join(meta)}</ul>")
    for section in sections:
        heading = section.get("heading")
        level = int(section.get("level") or 2)
        level = max(1, min(6, level))
        if heading:
            parts.append(f"<h{level}>{html_lib.escape(heading)}</h{level}>")
        if section.get("text"):
            parts.append(f"<pre>{html_lib.escape(section['text'])}</pre>")
    text = _parsed_text(parsed)
    if not parts and text:
        parts.append(f"<pre>{html_lib.escape(text)}</pre>")
    if not parts:
        parts.append("<p>No extractable text.</p>")
    document = _html_document("".join(parts))
    return _output_filename(name, "html"), "text/html; charset=utf-8", document.encode("utf-8")


@router.get("/{bucket_key}/export")
async def export_storage_object(
    bucket_key: str,
    name: str,
    fmt: str = Query("json", alias="format"),
    user: Annotated[dict, Depends(get_current_user_flexible)] = None,
):
    """Convert a stored object on-the-fly.

    format: one of json | txt | csv | html. pdf/docx are rejected with a
    clear message because no conversion libraries are installed yet.
    """
    if bucket_key not in BUCKETS:
        raise HTTPException(status_code=404, detail="Unknown bucket key")
    await _ensure_object_access(name, user)
    if fmt not in EXPORT_FORMATS:
        supported = ", ".join(EXPORT_FORMATS)
        if fmt in ("pdf", "docx"):
            detail = (
                f"'{fmt}' export is not available yet (conversion libraries are not "
                f"installed). Available formats: {supported}."
            )
        else:
            detail = f"Unsupported format '{fmt}'. Available formats: {supported}."
        raise HTTPException(status_code=400, detail=detail)

    data = await run_in_threadpool(_read_object, bucket_key, name)
    filename, media_type, content = await run_in_threadpool(_convert_object, name, data, fmt)
    filename = await _download_filename(bucket_key, name, filename)
    disposition = f'attachment; filename="{quote(filename)}"'
    return Response(
        content=content,
        media_type=media_type,
        headers={"Content-Disposition": disposition},
    )


@router.post("/{bucket_key}/download-many")
async def download_many_objects(
    bucket_key: str,
    payload: DownloadManyRequest,
    user: Annotated[dict, Depends(get_current_user_flexible)] = None,
):
    """Download several objects as a single ZIP archive.

    Every object is converted to the requested format ('raw' = original
    bytes). Useful for the Storage UI's select-all -> download flow.
    Objects owned by other users are silently skipped.
    """
    if bucket_key not in BUCKETS:
        raise HTTPException(status_code=404, detail="Unknown bucket key")

    if not payload.names and not payload.prefixes:
        raise HTTPException(status_code=400, detail="Select at least one object or folder")
    if payload.prefixes and bucket_key != "exports":
        raise HTTPException(status_code=400, detail="Folder downloads are only available for exports")

    fmt = (payload.format or "raw").lower()
    if fmt != "raw" and fmt not in EXPORT_FORMATS:
        raise HTTPException(
            status_code=400,
            detail=f"Unsupported format '{fmt}'. Available formats: raw, json, txt, csv, html.",
        )

    buffer = io.BytesIO()
    included = 0
    try:
        selected_names = set(payload.names)
        virtual_folder_for_name: dict[str, str] = {}
        normalized_prefixes = {
            f"{prefix.strip('/')}/" for prefix in payload.prefixes if prefix.strip("/")
        }
        if len(normalized_prefixes) != len(payload.prefixes):
            raise HTTPException(status_code=400, detail="Invalid folder selection")
        if any(prefix.count("/") < 1 for prefix in normalized_prefixes):
            raise HTTPException(status_code=400, detail="Select a site or job folder")
        context_prefix = f"{payload.context_prefix.strip('/')}/" if payload.context_prefix.strip("/") else ""
        if context_prefix and bucket_key != "exports":
            raise HTTPException(status_code=400, detail="Folder context is only available for exports")
        context_segments = context_prefix.strip("/").split("/") if context_prefix else []
        if bucket_key == "exports" and len(context_segments) == 2 and context_prefix:
            legacy_objects = [
                obj
                for obj in await _list_objects(
                    BUCKETS[bucket_key], prefix=f"{context_segments[0]}/"
                )
                if len(obj.object_name.split("/")) == 2
            ]
            item_ids = sorted({
                match.group(0).upper()
                for obj in legacy_objects
                if (match := re.search(
                    r"ITEM\d+", obj.object_name.rsplit("/", 1)[-1], re.IGNORECASE
                ))
            })
            if item_ids:
                rows = await pg_client.system_pool.fetch(
                    "SELECT item_id, job_id FROM parsed_items WHERE item_id = ANY($1)",
                    item_ids,
                )
                legacy_jobs = {
                    str(row["item_id"]).upper(): str(row["job_id"]).upper()
                    for row in rows
                }
                virtual_folder_for_name.update({
                    obj.object_name: context_prefix
                    for obj in legacy_objects
                    if (match := re.search(
                        r"ITEM\d+", obj.object_name.rsplit("/", 1)[-1], re.IGNORECASE
                    ))
                    and legacy_jobs.get(match.group(0).upper()) == context_segments[1].upper()
                    and obj.object_name in selected_names
                })
        for prefix in normalized_prefixes:
            selected_names.update(
                obj.object_name
                for obj in await _list_objects(BUCKETS[bucket_key], prefix=prefix)
            )
            segments = prefix.strip("/").split("/")
            if bucket_key == "exports" and len(segments) == 2:
                site_prefix = f"{segments[0]}/"
                legacy_objects = [
                    obj
                    for obj in await _list_objects(BUCKETS[bucket_key], prefix=site_prefix)
                    if len(obj.object_name.split("/")) == 2
                ]
                item_ids = sorted({
                    match.group(0).upper()
                    for obj in legacy_objects
                    if (match := re.search(
                        r"ITEM\d+", obj.object_name.rsplit("/", 1)[-1], re.IGNORECASE
                    ))
                })
                if item_ids:
                    rows = await pg_client.system_pool.fetch(
                        "SELECT item_id, job_id FROM parsed_items WHERE item_id = ANY($1)",
                        item_ids,
                    )
                    legacy_jobs = {
                        str(row["item_id"]).upper(): str(row["job_id"]).upper()
                        for row in rows
                    }
                    legacy_names = {
                        obj.object_name
                        for obj in legacy_objects
                        if (match := re.search(
                            r"ITEM\d+", obj.object_name.rsplit("/", 1)[-1], re.IGNORECASE
                        ))
                        and legacy_jobs.get(match.group(0).upper()) == segments[1].upper()
                    }
                    selected_names.update(legacy_names)
                    virtual_folder_for_name.update(
                        {name: prefix for name in legacy_names}
                    )

        allowed_job_ids = await _allowed_job_ids(user)
        legacy_job_by_item: dict[str, str] = {}
        if allowed_job_ids is not None:
            legacy_item_ids = {
                match.group(0).upper()
                for name in selected_names
                if not _job_id_from_object(name)
                and (match := re.search(
                    r"ITEM\d+", name.rsplit("/", 1)[-1], re.IGNORECASE
                ))
            }
            if legacy_item_ids:
                rows = await pg_client.system_pool.fetch(
                    "SELECT item_id, job_id FROM parsed_items WHERE item_id = ANY($1)",
                    sorted(legacy_item_ids),
                )
                legacy_job_by_item = {
                    str(row["item_id"]).upper(): str(row["job_id"]).upper()
                    for row in rows
                }

        download_paths: list[str] = []
        with zipfile.ZipFile(buffer, "w", zipfile.ZIP_DEFLATED) as archive:
            for name in sorted(selected_names):
                # LLM audit snapshots are never part of a bulk download: the
                # operator asked for the crawled content, not the model's
                # internal context dumps.
                if _is_llm_context(name):
                    continue
                if allowed_job_ids is not None:
                    job_id = _job_id_from_object(name)
                    if not job_id:
                        item_match = re.search(
                            r"ITEM\d+", name.rsplit("/", 1)[-1], re.IGNORECASE
                        )
                        job_id = legacy_job_by_item.get(item_match.group(0).upper()) if item_match else None
                    if not job_id or job_id not in allowed_job_ids:
                        continue  # fail closed for missing or foreign ownership
                try:
                    data = await run_in_threadpool(_read_object, bucket_key, name)
                except HTTPException:
                    continue  # skip missing objects
                filename, _, content = _convert_object(name, data, fmt)
                folder_prefix = next(
                    (prefix for prefix in normalized_prefixes if name.startswith(prefix)),
                    virtual_folder_for_name.get(name)
                    or (context_prefix if context_prefix and name.startswith(context_prefix) else None),
                )
                archive_name = (
                    f"{folder_prefix}{name.rsplit('/', 1)[-1]}"
                    if fmt == "raw" and name in virtual_folder_for_name
                    else name if fmt == "raw" else f"{folder_prefix}{filename}"
                ) if folder_prefix else filename
                archive.writestr(archive_name, content)
                download_paths.append(
                    folder_prefix + name.rsplit("/", 1)[-1]
                    if name in virtual_folder_for_name
                    else name
                )
                included += 1
    except Exception as exc:
        logger.error("Failed to build ZIP archive for bucket %s: %s", bucket_key, exc, exc_info=True)
        raise HTTPException(status_code=500, detail="Could not build the download.") from exc

    bytes_data = buffer.getvalue()
    filename = await _bulk_download_filename(bucket_key, download_paths)
    disposition = f'attachment; filename="{quote(filename, safe="")}"'
    return Response(
        content=bytes_data,
        media_type="application/zip",
        headers={"Content-Disposition": disposition},
    )