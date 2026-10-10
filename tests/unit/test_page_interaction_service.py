"""Frame-aware page interaction: tables, pagination, search forms, frames.

These tests pin the behaviour the crawl workers now depend on:

  * a table's grid survives ``colspan``/``rowspan`` and grouped headers, and a
    table nested inside another does not corrupt the outer one;
  * the next page of a listing is found from ``rel=next``, a numbered pager or
    the page query parameter, and ``is_pagination_url`` recognises it later
    (the generic link filter drops ``/page/2`` as a non-content page);
  * search forms are usable — a GET form reduces to a URL the HTTP workers can
    fetch, a JavaScript-only form is reported as such;
  * iframe documents (including ``srcdoc`` and nested ones) are fetched,
    de-duplicated and spliced into the parent document, which is what makes
    iframe content visible to a worker that has no DOM.
"""
from __future__ import annotations

from urllib.parse import parse_qsl, urlparse

import httpx

from app.services.page_interaction_service import (
    build_page_url,
    build_search_url,
    detect_pagination,
    detect_search_forms,
    extract_frame_text,
    extract_tables,
    fetch_frame_documents,
    find_frames,
    guess_page_param,
    is_pagination_url,
    merge_frames,
)
from workers.common import enrich_http_page

# ---------------------------------------------------------------------------
# Tables
# ---------------------------------------------------------------------------

SPAN_TABLE = """
<html><body>
<table>
  <caption>Quarterly revenue</caption>
  <thead>
    <tr><th colspan="2">Q1</th><th colspan="2">Q2</th></tr>
    <tr><th>Sales</th><th>Cost</th><th>Sales</th><th>Cost</th></tr>
  </thead>
  <tbody>
    <tr><td>10</td><td>4</td><td>12</td><td>5</td></tr>
    <tr><td>11</td><td>6</td><td>13</td><td>7</td></tr>
  </tbody>
  <tfoot><tr><td>21</td><td>10</td><td>25</td><td>12</td></tr></tfoot>
</table>
</body></html>
"""


def test_colspan_and_grouped_headers_keep_the_grid_aligned():
    tables = extract_tables(SPAN_TABLE, source_url="https://example.com/prices")

    assert len(tables) == 1
    table = tables[0]
    assert table.title == "Quarterly revenue"
    # The grouped header row is joined onto its children rather than becoming
    # a junk data row.
    assert table.headers == ["Q1 Sales", "Q1 Cost", "Q2 Sales", "Q2 Cost"]
    assert table.rows == [
        ["10", "4", "12", "5"],
        ["11", "6", "13", "7"],
        ["21", "10", "25", "12"],
    ]
    assert table.source_url == "https://example.com/prices"


def test_rowspan_carries_the_value_into_following_rows():
    html = """
    <table>
      <tr><th>Region</th><th>City</th></tr>
      <tr><td rowspan="2">Amhara</td><td>Bahir Dar</td></tr>
      <tr><td>Gondar</td></tr>
    </table>
    """
    tables = extract_tables(html)
    assert tables[0].headers == ["Region", "City"]
    assert tables[0].rows == [["Amhara", "Bahir Dar"], ["Amhara", "Gondar"]]


def test_nested_table_does_not_pollute_the_outer_grid():
    html = """
    <table>
      <tr><th>Outer</th><th>Value</th></tr>
      <tr><td>a</td><td><table><tr><th>Inner</th></tr><tr><td>ignored</td></tr></table></td></tr>
    </table>
    """
    tables = extract_tables(html)
    outer = [t for t in tables if "Outer" in t.headers]
    assert len(outer) == 1
    # The inner table's text is not smeared into the outer cell, and the inner
    # table itself has a single column so it is not reported as tabular data.
    assert outer[0].rows == [["a", ""]]
    assert all(table.headers[0] != "Inner" for table in tables)


def test_header_less_layout_table_is_not_treated_as_data():
    html = "<table><tr><td>a</td><td>b</td></tr><tr><td>c</td><td>d</td></tr></table>"
    assert extract_tables(html) == []


# ---------------------------------------------------------------------------
# Pagination
# ---------------------------------------------------------------------------

REL_NEXT = """
<html><body>
  <head><link rel="next" href="/news?page=2"></head>
  <div class="content"><a href="/news?page=1">1</a></div>
</body></html>
"""


def test_rel_next_is_followed():
    plan = detect_pagination(REL_NEXT, "https://example.com/news?page=1")
    assert plan.next_urls[0] == "https://example.com/news?page=2"
    assert plan.kind == "next_links"
    assert plan.detected


def test_numbered_pager_pages_are_ordered():
    html = """
    <nav class="pagination">
      <a href="/list?page=1">1</a>
      <a href="/list?page=3">3</a>
      <a href="/list?page=2">2</a>
      <a href="/list?page=2">next</a>
    </nav>
    """
    plan = detect_pagination(html, "https://example.com/list?page=1")
    assert plan.numbered_urls == [
        "https://example.com/list?page=1",
        "https://example.com/list?page=2",
        "https://example.com/list?page=3",
    ]
    assert plan.max_page_seen == 3
    assert "https://example.com/list?page=2" in plan.next_urls


def test_page_parameter_alone_yields_the_next_pages():
    plan = detect_pagination("<html><body>no links</body></html>", "https://example.com/news?p=1")
    assert plan.page_param == "p"
    assert plan.next_urls[:2] == [
        "https://example.com/news?p=2",
        "https://example.com/news?p=3",
    ]


def test_load_more_and_infinite_scroll_are_reported():
    html = """
    <html><body>
      <div data-infinite-scroll>
        <button class="load-more">Load more</button>
      </div>
    </body></html>
    """
    plan = detect_pagination(html, "https://example.com/feed")
    assert plan.infinite_scroll is True
    assert plan.load_more_selectors
    assert plan.kind == "dynamic_append"


def test_is_pagination_url_accepts_the_next_page_only():
    current = "https://example.com/list?page=2&sort=date"
    assert is_pagination_url("https://example.com/list?page=3&sort=date", current, "page")
    assert is_pagination_url("https://example.com/list/page/3", "https://example.com/list/page/2")
    # A different listing on the same host is not "the next page".
    assert not is_pagination_url("https://example.com/other?page=3", current, "page")
    # Same URL is not a step forward either.
    assert not is_pagination_url(current, current, "page")


def test_guess_page_param_and_build_page_url():
    assert guess_page_param("https://example.com/a?pg=4") == "pg"
    assert guess_page_param("https://example.com/a/page/4") == "path"
    assert guess_page_param("https://example.com/a") is None
    assert (
        build_page_url("https://example.com/a/page/4", "path", 5)
        == "https://example.com/a/page/5"
    )
    assert build_page_url("https://example.com/a?page=1", "page", 2) == (
        "https://example.com/a?page=2"
    )


# ---------------------------------------------------------------------------
# Search forms
# ---------------------------------------------------------------------------

SEARCH_PAGE = """
<html><body>
  <form role="search" action="/search" method="get">
    <input type="hidden" name="lang" value="am">
    <input type="text" name="q" placeholder="Search the site">
    <button type="submit">Go</button>
  </form>
</body></html>
"""


def test_get_search_form_reduces_to_a_url():
    forms = detect_search_forms(SEARCH_PAGE, "https://example.com/page")
    assert len(forms) == 1
    form = forms[0]
    assert form.method == "get"
    assert form.query_field == "q"
    assert form.query_selector == 'input[name="q"]'
    assert form.hidden_fields == {"lang": "am"}
    url = build_search_url(form, "coffee prices")
    assert url is not None
    assert dict(parse_qsl(urlparse(url).query)) == {
        "q": "coffee prices",
        "lang": "am",
    }


def test_javascript_only_search_form_is_flagged_and_not_reduced():
    html = """
    <form><input type="search" name="q" id="searchbox"></form>
    """
    forms = detect_search_forms(html, "https://spa.example.com/#/")
    assert forms and forms[0].uses_javascript is True
    assert build_search_url(forms[0], "x") is None


def test_newsletter_form_is_not_mistaken_for_search():
    html = """
    <form action="/subscribe"><input type="email" name="email">
      <button type="submit">Join</button></form>
    """
    assert detect_search_forms(html, "https://example.com") == []


# ---------------------------------------------------------------------------
# Frames
# ---------------------------------------------------------------------------


def test_find_frames_sees_src_and_srcdoc():
    html = """
    <html><body>
      <iframe src="/widgets/prices.html"></iframe>
      <iframe srcdoc="<p>inline</p>"></iframe>
      <iframe data-src="/lazy.html"></iframe>
      <iframe src="javascript:void(0)"></iframe>
    </body></html>
    """
    sources = find_frames(html, "https://example.com/article")
    assert [s.url for s in sources][:3] == [
        "https://example.com/widgets/prices.html",
        None,
        "https://example.com/lazy.html",
    ]
    assert sources[1].srcdoc is not None
    assert sources[1].key == "srcdoc:1"


def test_merge_frames_splices_content_at_the_iframe_position():
    main = """
    <html><body>
      <p>before</p>
      <iframe src="/frame.html"></iframe>
      <p>after</p>
    </body></html>
    """
    from app.services.page_interaction_service import FrameDocument

    documents = {
        "https://example.com/frame.html": FrameDocument(
            url="https://example.com/frame.html",
            html="<html><body><table><tr><th>A</th><th>B</th></tr>"
                 "<tr><td>1</td><td>2</td></tr></table></body></html>",
        )
    }
    merged = merge_frames(main, documents, base_url="https://example.com/article")

    assert "data-duka-frame-src=\"https://example.com/frame.html\"" in merged
    assert merged.index("before") < merged.index("<th>A</th>") < merged.index("after")
    # Frame content is now ordinary page content, so the parser sees its table.
    tables = extract_tables(merged)
    assert tables and tables[0].headers == ["A", "B"]


class FakeResponse:
    def __init__(self, url: str, html: str, status_code: int = 200) -> None:
        self.url = url
        self.text = html
        self.status_code = status_code


class FakeClient:
    """Minimal httpx-shaped client: routes URLs to canned documents."""

    def __init__(self, routes: dict[str, str], *, fail: set[str] | None = None) -> None:
        self.routes = routes
        self.fail = fail or set()
        self.requested: list[str] = []

    async def get(self, url: str, **kwargs):
        self.requested.append(url)
        if url in self.fail:
            raise httpx.ConnectError("boom")
        if url not in self.routes:
            return FakeResponse(url, "", status_code=404)
        return FakeResponse(url, self.routes[url])


async def test_fetch_frame_documents_inlines_nested_frames_and_skips_third_parties():
    outer = """
    <html><body><p>outer shell</p>
      <iframe src="/widget.html"></iframe>
      <iframe src="https://ads.tracker.example/banner.html"></iframe>
    </body></html>
    """
    widget = """
    <html><body><table><tr><th>Item</th><th>Price</th></tr>
      <tr><td>Coffee</td><td>12</td></tr></table>
      <iframe src="/nested.html"></iframe>
    </body></html>
    """
    nested = "<html><body><p>deepest</p></body></html>"
    client = FakeClient(
        {
            "https://shop.example.com/widget.html": widget,
            "https://shop.example.com/nested.html": nested,
        }
    )

    report = await fetch_frame_documents(
        client, "https://shop.example.com/list", outer, max_frames=5, max_depth=3
    )

    assert [document.url for document in report.frames] == [
        "https://shop.example.com/widget.html",
        "https://shop.example.com/nested.html",
    ]
    assert report.frames[0].depth == 1 and report.frames[1].depth == 2
    # The third-party ad frame was never fetched: cross-origin frames are ads,
    # trackers and CAPTCHAs by default.
    assert "https://ads.tracker.example/banner.html" not in client.requested
    assert report.skipped == 1
    assert "Coffee" in report.text
    assert "data-duka-frame-src" in report.html


async def test_fetch_frame_documents_honours_the_budget_and_failures():
    outer = "".join(f'<iframe src="/f{i}.html"></iframe>' for i in range(6))
    routes = {f"https://example.com/f{i}.html": f"<p>frame {i}</p>" for i in range(6)}
    client = FakeClient(routes, fail={"https://example.com/f1.html"})

    report = await fetch_frame_documents(
        client, "https://example.com/", outer, max_frames=3, max_depth=1
    )

    assert len(report.frames) == 3
    # The unreadable frame is counted as skipped rather than aborting the page.
    assert report.skipped >= 1


async def test_enrich_http_page_returns_frames_tables_and_pagination():
    page = """
    <html><body>
      <iframe src="/table.html"></iframe>
      <link rel="next" href="/list?page=2">
      <a href="/list?page=1">1</a>
      <form action="/search"><input type="search" name="q"></form>
    </body></html>
    """
    table_frame = (
        "<table><caption>Stock</caption>"
        "<tr><th>Item</th><th>Qty</th></tr><tr><td>Tea</td><td>4</td></tr></table>"
    )
    client = FakeClient({"https://example.com/table.html": table_frame})

    interaction = await enrich_http_page(client, "https://example.com/list", page)

    assert interaction.frames_scraped == 1
    assert interaction.pagination_urls == ["https://example.com/list?page=2"]
    assert interaction.structured_tables
    # The table came from the frame and is now capturable on the parent page.
    assert interaction.structured_tables[0]["title"] == "Stock"
    assert interaction.search_forms and interaction.search_forms[0]["query_field"] == "q"
    assert "data-duka-frame-src" in interaction.html


async def test_enrich_http_page_is_a_no_op_without_html():
    interaction = await enrich_http_page(FakeClient({}), "https://example.com", "")
    assert interaction.html == ""
    assert interaction.structured_tables == []
    assert interaction.pagination == {}


def test_extract_frame_text_deduplicates():
    from app.services.page_interaction_service import FrameDocument

    docs = [
        FrameDocument(url="https://a", html="<p>same</p>"),
        FrameDocument(url="https://b", html="<p>same</p>"),
        FrameDocument(url="https://c", html="<p>other</p>"),
    ]
    assert extract_frame_text(docs) == "same\nother"
