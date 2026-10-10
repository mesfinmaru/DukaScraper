"""The crawl "Content type" selector must actually restrict the crawl.

Regression: the UI sent ``datatype`` on every submission but the request models,
the Kafka schemas, and the workers all ignored it, so choosing "Audio only"
crawled ordinary web pages. These tests pin the behaviour of each layer that now
honours it:

  * ``datatype_matches_url``   — which links a restricted crawl may follow
  * ``accepts_datatype``       — which payload kinds may be captured
  * ``build_seed_crawl_request`` — the datatype reaches topic-derived seeds
  * ``extract_and_queue_children`` — children are filtered and carry the datatype
"""
from __future__ import annotations

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from app.common.constants.content_extensions import datatype_matches_url
from app.pipeline.schemas import CrawlRequest, SearchRequest
from app.services.content_ingestion_service import ContentIngestionService, ContentKind
from app.services.discovery_service import build_seed_crawl_request

SEED = "https://example.com/podcasts"


# ---------------------------------------------------------------------------
# Link-level predicate
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("url", "datatype", "expected"),
    [
        # "all" (and an unknown value) accept everything.
        ("https://example.com/page", "all", True),
        ("https://example.com/a.mp3", "all", True),
        ("https://example.com/x", "nonsense", True),
        # Audio accepts only audio extensions.
        ("https://example.com/a.mp3", "audio", True),
        ("https://example.com/a.wav", "audio", True),
        ("https://example.com/page", "audio", False),
        ("https://example.com/a.pdf", "audio", False),
        # PDF only PDFs.
        ("https://example.com/a.pdf", "pdf", True),
        ("https://example.com/page", "pdf", False),
        # Documents only Word/ODT files.
        ("https://example.com/a.docx", "document", True),
        ("https://example.com/a.odt", "document", True),
        ("https://example.com/a.pdf", "document", False),
        # HTML accepts extensionless/HTML pages but not explicit other types.
        ("https://example.com/article", "html", True),
        ("https://example.com/article.html", "html", True),
        ("https://example.com/a.pdf", "html", False),
        ("https://example.com/a.mp3", "html", False),
    ],
)
def test_datatype_matches_url(url: str, datatype: str, expected: bool) -> None:
    assert datatype_matches_url(url, datatype) is expected


# ---------------------------------------------------------------------------
# Payload-kind predicate
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("kind", "datatype", "expected"),
    [
        (ContentKind.HTML, "all", True),
        (ContentKind.AUDIO, "all", True),
        (ContentKind.HTML, "html", True),
        (ContentKind.PDF, "html", False),
        (ContentKind.AUDIO, "html", False),
        (ContentKind.AUDIO, "audio", True),
        (ContentKind.HTML, "audio", False),
        (ContentKind.PDF, "pdf", True),
        (ContentKind.DOCX, "pdf", False),
        (ContentKind.DOCX, "document", True),
        (ContentKind.PDF, "document", False),
    ],
)
def test_accepts_datatype(kind: ContentKind, datatype: str, expected: bool) -> None:
    assert ContentIngestionService.accepts_datatype(kind, datatype) is expected


@pytest.mark.parametrize(
    ("matches", "datatype", "should_skip"),
    [
        (False, "html", True),
        (False, "audio", False),
        (False, "pdf", False),
        (True, "audio", False),
    ],
)
def test_language_mismatch_only_skips_requested_html(
    matches: bool, datatype: str, should_skip: bool
) -> None:
    assert ContentIngestionService.should_skip_html_language_mismatch(
        matches, datatype
    ) is should_skip


# ---------------------------------------------------------------------------
# Schema plumbing
# ---------------------------------------------------------------------------


def test_crawl_request_defaults_to_all() -> None:
    request = CrawlRequest(job_id="JOB1", url=SEED, worker_type="surface")
    assert request.datatype == "all"


def test_search_request_defaults_to_all() -> None:
    request = SearchRequest(job_id="JOB1", query="ethiopian podcasts")
    assert request.datatype == "all"


def test_seed_crawl_request_propagates_datatype() -> None:
    search = SearchRequest(
        job_id="JOB1", query="ethiopian podcasts", datatype="audio", network="surface"
    )
    child = build_seed_crawl_request(search, "https://example.com/a.mp3")
    assert child.datatype == "audio"


# ---------------------------------------------------------------------------
# Recursive link filtering
# ---------------------------------------------------------------------------


HTML = """
<html><body>
  <a href="/episode-1.mp3">Episode 1</a>
  <a href="/transcript.pdf">Transcript</a>
  <a href="/about">About</a>
</body></html>
"""


def _parent(datatype: str) -> CrawlRequest:
    return CrawlRequest(
        job_id="JOB1",
        url=SEED,
        language="en",
        datatype=datatype,
        worker_type="surface",
        depth=0,
        max_depth=2,
        parent_url=None,
        recursive_config={
            "enable_extraction": True,
            "seed_url": SEED,
            "same_domain_only": True,
        },
        job_params={},
    )


async def _run(
    parent: CrawlRequest,
    extracted: list[str],
    *,
    use_real_filter: bool = False,
):
    # Imported here, not at module scope: worker-loading tests shadow
    # app.pipeline.schemas with a MagicMock during collection, so a top-level
    # import can bind a mocked CrawlRequest. conftest evicts the poisoned
    # modules (see _POISONED_APP_MODULES) before tests run, so this imports the
    # real service.
    from app.services import recursive_crawl_service as rcs
    from app.services.link_extraction_service import LinkExtractionService as RealLinkExtractionService

    sent: list[bytes] = []

    async def _send(topic, value=None, key=None):
        sent.append(value)

    producer = MagicMock()
    producer.send_and_wait = _send

    with patch.object(rcs, "DedupService") as dedup_cls, \
         patch.object(rcs, "LinkExtractionService") as link_cls, \
            patch.object(
                rcs.pg_client,
                "create_durable_job_task",
                new=AsyncMock(side_effect=lambda **kwargs: (kwargs["task_id"], True)),
            ), \
            patch.object(rcs.pg_client, "mark_durable_job_task_dispatched", new=AsyncMock()), \
            patch.object(rcs.pg_client, "allocate_item_id", new=AsyncMock(return_value="ITEM1")):
        dedup_cls.return_value.is_visited = AsyncMock(return_value=False)
        dedup_cls.return_value.mark_visited = AsyncMock()
        dedup_cls.return_value.cleanup = AsyncMock()
        link_cls.return_value.extract_links = MagicMock(return_value=extracted)
        # Most tests isolate datatype filtering; one regression exercises scope.
        link_cls.return_value.filter_links = MagicMock(
            side_effect=(
                RealLinkExtractionService.filter_links
                if use_real_filter
                else lambda links, *a, **k: links
            )
        )
        link_cls.return_value.normalize_url = MagicMock(side_effect=lambda u: u)

        _, queued, _ = await rcs.extract_and_queue_children(
            producer, parent, HTML, "crawl.requests", "redis://localhost:6379/0"
        )

    return queued, sent


@pytest.mark.asyncio
async def test_audio_crawl_only_queues_audio_links() -> None:
    parent = _parent("audio")
    queued, sent = await _run(
        parent,
        [
            "https://example.com/episode-1.mp3",
            "https://example.com/transcript.pdf",
            "https://example.com/about",
        ],
    )

    assert queued == 1
    assert len(sent) == 1
    child = CrawlRequest.model_validate_json(sent[0])
    assert child.url.endswith(".mp3")
    assert child.datatype == "audio"


@pytest.mark.asyncio
async def test_audio_crawl_follows_github_tree_wav_as_raw_audio() -> None:
    parent = _parent("audio")
    parent.url = "https://github.com/IsraelAbebe/Amharic-ASR-Dataset/tree/master/data/records/train"
    parent.recursive_config["seed_url"] = parent.url
    blob_url = (
        "https://github.com/IsraelAbebe/Amharic-ASR-Dataset/blob/master/"
        "data/records/train/100101-050203_amh_57b_elicit_0.wav"
    )

    queued, sent = await _run(parent, [blob_url], use_real_filter=True)

    assert queued == 1
    child = CrawlRequest.model_validate_json(sent[0])
    assert child.url == (
        "https://raw.githubusercontent.com/IsraelAbebe/Amharic-ASR-Dataset/"
        "master/data/records/train/100101-050203_amh_57b_elicit_0.wav"
    )
    assert child.datatype == "audio"


@pytest.mark.asyncio
async def test_all_datatype_queues_everything() -> None:
    parent = _parent("all")
    queued, sent = await _run(
        parent,
        [
            "https://example.com/episode-1.mp3",
            "https://example.com/transcript.pdf",
            "https://example.com/about",
        ],
    )

    assert queued == 3
    assert all(
        CrawlRequest.model_validate_json(raw).datatype == "all" for raw in sent
    )
