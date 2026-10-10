"""Pagination must reach the frontier, and crawler tables must survive parsing.

Two regressions are pinned here:

  * ``LinkExtractionService.filter_links`` classifies ``/page/2`` as a
    non-content page and drops it — correct for a stray link, fatal for the next
    page of the listing we were asked to crawl. ``extract_and_queue_children``
    now re-admits the pagination URLs the detector found, same-domain checked
    and capped.
  * The parser and the crawler can both see the same table (the crawler read it
    from a frame, the parser read it from the HTML). ``merge_structured_tables``
    de-duplicates them instead of exporting the table twice.

Plus the schema plumbing that carries the new fields across Kafka.
"""
from __future__ import annotations

from unittest.mock import AsyncMock, MagicMock, patch

from app.common.utils.export_format import merge_structured_tables
from app.pipeline.schemas import CrawlRequest, CrawlResult, ParsedItemData
from app.services.link_extraction_service import LinkExtractionService

SEED = "https://example.com/news"


def _parent(datatype: str = "all") -> CrawlRequest:
    return CrawlRequest(
        job_id="JOB1",
        url=SEED,
        language="en",
        datatype=datatype,
        worker_type="surface",
        depth=0,
        max_depth=3,
        recursive_config={
            "enable_extraction": True,
            "seed_url": SEED,
            "same_domain_only": True,
        },
        job_params={},
    )


def test_generic_filter_drops_a_page_two_url():
    # The rule that made pagination-invisible crawling possible: "/page/2" looks
    # like a non-content page to the generic filter.
    assert LinkExtractionService.filter_links([f"{SEED}/page/2"]) == []
    # ?page=2 survives the filter, /page/2 does not — so both shapes are needed.
    assert LinkExtractionService.filter_links([f"{SEED}?page=2"]) == [f"{SEED}?page=2"]


async def _queue(pagination_urls: list[str] | None):
    from app.services import recursive_crawl_service as rcs

    sent: list[bytes] = []

    async def _send(topic, value=None, key=None):
        sent.append(value)

    producer = MagicMock()
    producer.send_and_wait = _send

    # Only the links the page itself exposes; the pagination URLs come in
    # separately, exactly as the crawl workers now pass them.
    extracted = [f"{SEED}/article-1"]

    with patch.object(rcs, "DedupService") as dedup_cls, \
         patch.object(rcs, "LinkExtractionService") as link_cls, \
            patch.object(rcs.pg_client, "create_durable_job_task", new=AsyncMock(side_effect=lambda **kwargs: (kwargs["task_id"], True))), \
            patch.object(rcs.pg_client, "mark_durable_job_task_dispatched", new=AsyncMock()), \
            patch.object(rcs.pg_client, "allocate_item_id", new=AsyncMock(return_value="ITEM1")):
        dedup_cls.return_value.is_visited = AsyncMock(return_value=False)
        dedup_cls.return_value.mark_visited = AsyncMock()
        dedup_cls.return_value.cleanup = AsyncMock()
        link_cls.return_value.extract_links = MagicMock(return_value=extracted)
        link_cls.return_value.filter_links = MagicMock(
            side_effect=lambda links, *a, **k: links
        )
        link_cls.return_value.normalize_url = MagicMock(side_effect=lambda u: u)
        # Keep the real safety predicates so the re-admission path is exercised
        # with the same guards production uses.
        link_cls.is_safe_fetch_url = LinkExtractionService.is_safe_fetch_url
        link_cls.is_same_domain = LinkExtractionService.is_same_domain

        _, queued, _ = await rcs.extract_and_queue_children(
            producer,
            _parent(),
            "<html></html>",
            "crawl.requests",
            "redis://localhost:6379/0",
            pagination_urls=pagination_urls,
        )

    return queued, [CrawlRequest.model_validate_json(value) for value in sent]


async def test_pagination_urls_are_re_admitted_to_the_queue():
    queued, children = await _queue([f"{SEED}/page/2", f"{SEED}/page/3"])

    urls = [child.url for child in children]
    assert f"{SEED}/page/2" in urls and f"{SEED}/page/3" in urls
    assert queued == 3


async def test_pagination_re_admission_is_capped_and_scoped():
    queued, children = await _queue(
        [
            f"{SEED}/page/2",
            f"{SEED}/page/3",
            f"{SEED}/page/4",
            f"{SEED}/page/5",
            "https://other.example/page/2",  # different site: refused
            "http://169.254.169.254/latest/meta-data/",  # SSRF: refused
        ]
    )

    urls = [child.url for child in children]
    # settings.PAGE_INTERACTION_MAX_PAGES caps the fan-out.
    assert len([url for url in urls if "/page/" in url]) <= 5
    assert "https://other.example/page/2" not in urls
    assert all("169.254" not in url for url in urls)
    assert queued == len(children)


async def test_without_pagination_urls_nothing_extra_is_queued():
    queued, children = await _queue(None)
    assert [child.url for child in children] == [f"{SEED}/article-1"]
    assert queued == 1


# ---------------------------------------------------------------------------
# Table merge
# ---------------------------------------------------------------------------


def test_merge_structured_tables_deduplicates_without_reordering():
    parser_tables = [
        {"title": "Prices", "headers": ["Item", "Price"], "rows": [["Tea", "5"]]},
    ]
    crawler_tables = [
        # Same table: the crawler read it out of a frame, the parser out of the
        # merged HTML. Only one copy may survive.
        {"title": "Prices", "headers": ["Item", "Price"], "rows": [["Tea", "5"]]},
        {"title": "Stock", "headers": ["Item", "Qty"], "rows": [["Tea", "9"]]},
    ]

    merged = merge_structured_tables(parser_tables, crawler_tables)

    assert [table["title"] for table in merged] == ["Prices", "Stock"]


def test_merge_structured_tables_tolerates_junk():
    merged = merge_structured_tables([None, "nope"], [{"headers": ["A"], "rows": []}])
    assert merged == [{"headers": ["A"], "rows": []}]
    assert merge_structured_tables(None, None) == []


# ---------------------------------------------------------------------------
# Schema plumbing
# ---------------------------------------------------------------------------


def test_crawl_result_carries_the_interaction_extras():
    result = CrawlResult(
        job_id="JOB1",
        item_id="ITEM1",
        url=SEED,
        html="<html></html>",
        status_code=200,
        worker="deep",
        language="en",
        structured_tables=[{"headers": ["A", "B"], "rows": [["1", "2"]]}],
        frames_scraped=2,
        pagination={"kind": "next_links", "next_urls": [f"{SEED}/page/2"], "count": 1},
        search_forms=[{"query_field": "q", "method": "get"}],
        interaction={"settled": True, "expand_steps": 1},
    )
    round_tripped = CrawlResult.model_validate_json(result.model_dump_json())

    assert round_tripped.frames_scraped == 2
    assert round_tripped.pagination["count"] == 1
    assert round_tripped.structured_tables[0]["headers"] == ["A", "B"]
    assert round_tripped.search_forms[0]["query_field"] == "q"
    assert round_tripped.interaction["settled"] is True


def test_crawl_result_defaults_keep_plain_html_unchanged():
    result = CrawlResult(
        job_id="JOB1",
        item_id="ITEM1",
        url=SEED,
        html="<html></html>",
        status_code=200,
        worker="surface",
        language="en",
    )
    assert result.structured_tables == []
    assert result.frames_scraped == 0
    assert result.pagination == {}
    assert result.search_forms == []
    assert result.interaction == {}


def test_parsed_item_data_accepts_the_interaction_extras():
    data = ParsedItemData(
        extracted_text="hello",
        character_count=5,
        original_status_code=200,
        structured_tables=[{"headers": ["A"], "rows": [["1"]]}],
        frames_scraped=1,
        pagination={"count": 2},
        search_forms=[{"query_field": "q"}],
        interaction={"settled": True},
    )
    payload = data.model_dump()
    assert payload["frames_scraped"] == 1
    assert payload["structured_tables"][0]["headers"] == ["A"]
    assert payload["pagination"] == {"count": 2}
    assert payload["search_forms"] == [{"query_field": "q"}]
    assert payload["interaction"] == {"settled": True}
