"""Opt-in live-link checks for raw content retention.

Run with ``RUN_LIVE_RAW_STORAGE_TESTS=1`` when public network access and MinIO
are available. The test removes each temporary object after verifying it.
"""

from __future__ import annotations

import asyncio
import os

import httpx
import pytest

from app.services import raw_object_store
from app.services.content_ingestion_service import ContentIngestionService, ContentKind
from app.services.raw_object_store import RawObjectStore

LIVE_ASSETS = [
    pytest.param(
        "html",
        "https://www.iana.org/domains/reserved",
        ContentKind.HTML,
        ".html",
        id="html",
    ),
    pytest.param(
        "pdf",
        "https://www.w3.org/WAI/ER/tests/xhtml/testfiles/resources/pdf/dummy.pdf",
        ContentKind.PDF,
        ".pdf",
        id="pdf",
    ),
    pytest.param(
        "document",
        "https://calibre-ebook.com/downloads/demos/demo.docx",
        ContentKind.DOCX,
        ".docx",
        id="docx",
    ),
    pytest.param(
        "audio",
        "https://samplelib.com/lib/preview/mp3/sample-3s.mp3",
        ContentKind.AUDIO,
        ".mp3",
        id="audio",
    ),
]


@pytest.mark.skipif(
    os.getenv("RUN_LIVE_RAW_STORAGE_TESTS") != "1",
    reason="set RUN_LIVE_RAW_STORAGE_TESTS=1 to fetch public links and write to MinIO",
)
@pytest.mark.parametrize(("item_kind", "url", "expected_kind", "expected_suffix"), LIVE_ASSETS)
async def test_live_original_is_stored_and_read_back(
    item_kind: str,
    url: str,
    expected_kind: ContentKind,
    expected_suffix: str,
) -> None:
    store = RawObjectStore()
    async with httpx.AsyncClient(follow_redirects=True, timeout=45) as client:
        if expected_kind is ContentKind.AUDIO:
            response = await client.get(url)
            response.raise_for_status()
            payload = response.content
            content_type = response.headers.get("content-type", "")
            assert content_type.startswith("audio/")
        else:
            ingestion = await ContentIngestionService.fetch_and_extract(client, url)
            assert ingestion.kind is expected_kind
            assert ingestion.text.strip()
            payload = ingestion.raw_bytes
            content_type = ingestion.content_type
            url = ingestion.final_url

    ref = await store.store(
        job_id="JOB-LIVE-RAW-CONTENT",
        item_id=f"ITEM-{item_kind.upper()}",
        url=url,
        worker="integration",
        payload=payload,
        content_type=content_type,
        site="live-integration",
    )
    assert ref is not None
    assert ref.extension == expected_suffix.removeprefix(".")
    try:
        assert ref.size_bytes == len(payload)
        assert await store.get(ref.path) == payload
    finally:
        await asyncio.to_thread(
            raw_object_store._minio_client().remove_object,
            ref.bucket,
            ref.object_name,
        )