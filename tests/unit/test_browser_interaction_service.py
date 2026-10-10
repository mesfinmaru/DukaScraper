"""The browser interaction engine, exercised against a scripted fake page.

The engine is what gives the deep worker the JavaScript half of page
interaction: waiting for AJAX to settle, expanding "load more" listings,
reading nested frames, driving search forms and following pagination links.

A real browser cannot run in this suite, so the tests drive the engine through
a fake with the exact surface the engine uses (``evaluate``, ``content``,
``frames``, ``goto`` …). Behaviour that matters is asserted explicitly:

  * interaction stops dead the moment a challenge is reported — the Cloudflare
    path must not be disturbed by anything added here;
  * the settle loop only returns once the page stops changing;
  * a clicked "load more" that adds nothing ends the expansion immediately;
  * pagination stops on a challenge and on repeated content;
  * frame documents are inlined so their tables become the page's tables.
"""
from __future__ import annotations

from typing import Any

from app.services.browser_interaction_service import BrowserInteractionEngine


class FakeElement:
    def __init__(self, page: FakePage, selector: str, visible: bool = True) -> None:
        self.page = page
        self.selector = selector
        self.visible = visible

    async def is_visible(self) -> bool:
        return self.visible

    async def scroll_into_view_if_needed(self, timeout: int | None = None) -> None:
        return None

    async def click(self, timeout: int | None = None) -> None:
        self.page.clicks.append(self.selector)
        self.page.on_click(self.selector)


class FakeResponse:
    def __init__(self, url: str, status: int = 200) -> None:
        self.url = url
        self.status = status


class FakeFrame:
    def __init__(
        self,
        url: str,
        html: str,
        *,
        text: str = "",
        parent: FakeFrame | None = None,
        title: str = "",
    ) -> None:
        self.url = url
        self.html = html
        self.text = text
        self.parent_frame = parent
        self._title = title

    async def content(self) -> str:
        return self.html

    async def evaluate(self, script: str) -> str:
        return self.text if "innerText" in script else ""

    async def title(self) -> str:
        return self._title


class FakePage:
    """Fake Patchright page: enough surface for the interaction engine."""

    def __init__(
        self,
        html: str,
        *,
        url: str = "https://example.com/list",
        frames: list[FakeFrame] | None = None,
        pages: dict[str, str] | None = None,
    ) -> None:
        self.current_html = html
        self.url = url
        self.state: dict[str, Any] = {
            "ready": "complete",
            "text": 100,
            "nodes": 50,
            "resources": 5,
            "scrollHeight": 1000,
            "pendingImages": 0,
            "busy": False,
        }
        main = FakeFrame(url, html, text="main")
        self.frames: list[FakeFrame] = frames if frames is not None else [main]
        # The page's own document is always the first frame, and main_frame must
        # be that same object or the engine cannot tell the main document from
        # an iframe.
        self.main_frame = self.frames[0]
        self.pages = pages or {}
        self.selectors: dict[str, FakeElement] = {}
        self.goto_log: list[str] = []
        self.clicks: list[str] = []
        self.filled: tuple[str, str] | None = None
        self.pressed: tuple[str, str] | None = None
        self.evaluate_calls = 0

    # -- hooks the tests script -------------------------------------------
    def on_click(self, selector: str) -> None:
        """Default: a click adds content once, then does nothing."""

    async def evaluate(self, script: str) -> Any:
        self.evaluate_calls += 1
        if "document.readyState" in script and "busy" in script:
            return dict(self.state)
        if "innerText" in script:
            return "text"
        if "scrollTo" in script:
            self.state["scrollHeight"] += 250
            return None
        return None

    async def wait_for_load_state(self, state: str, timeout: int | None = None) -> None:
        return None

    async def content(self) -> str:
        return self.current_html

    async def query_selector(self, selector: str) -> FakeElement | None:
        return self.selectors.get(selector)

    async def fill(self, selector: str, value: str, timeout: int | None = None) -> None:
        self.filled = (selector, value)

    async def press(self, selector: str, key: str, timeout: int | None = None) -> None:
        self.pressed = (selector, key)
        self.current_html = "<html><body>results for " + str(self.filled) + "</body></html>"

    async def click(self, selector: str, timeout: int | None = None) -> None:
        self.clicks.append(selector)

    async def goto(self, url: str, wait_until: str | None = None, timeout: int | None = None) -> FakeResponse:
        self.goto_log.append(url)
        self.url = url
        self.current_html = self.pages.get(url, "<html><body>no such page</body></html>")
        return FakeResponse(url)

    async def title(self) -> str:
        return "Fake title"


class BlockedAfter:
    """blocked_check that reports a challenge from its Nth call onwards."""

    def __init__(self, after: int = 0, always: bool = False) -> None:
        self.calls = 0
        self.after = after
        self.always = always

    async def __call__(self, page: FakePage) -> bool:
        self.calls += 1
        if self.always:
            return True
        return self.calls > self.after


# ---------------------------------------------------------------------------
# Settling
# ---------------------------------------------------------------------------


async def test_settle_returns_once_the_page_stops_changing():
    page = FakePage("<html><body>done</body></html>")
    engine = BrowserInteractionEngine(page, settle_ms=500, quiet_ms=10)
    assert await engine.settle() is True

    page.state["busy"] = True
    engine.settle_ms = 300
    assert await engine.settle(budget_ms=300) is False


# ---------------------------------------------------------------------------
# Dynamic (AJAX) expansion
# ---------------------------------------------------------------------------


async def test_load_more_click_that_adds_nothing_ends_the_expansion():
    page = FakePage("<html><body><button class='load-more'>More</button></body></html>")
    element = FakeElement(page, "button.load-more")

    clicks = {"n": 0}

    def on_click(selector: str) -> None:
        clicks["n"] += 1
        if clicks["n"] == 1:
            page.state["text"] = page.state["text"] + 50

    element.click = lambda timeout=None: _async_click(page, element, on_click)
    page.selectors["button.load-more"] = element

    engine = BrowserInteractionEngine(page, settle_ms=600, quiet_ms=10)
    steps = await engine.expand_dynamic_content(max_steps=3)

    assert steps == 1
    # The first click added rows; the clicks that followed added nothing, so the
    # expansion stopped instead of spending its whole budget on a dead button.
    assert len(page.clicks) >= 2


async def _async_click(page: FakePage, element: FakeElement, hook) -> None:
    page.clicks.append(element.selector)
    hook(element.selector)


async def test_infinite_scroll_walks_until_the_list_stops_growing():
    page = FakePage("<html><body><div data-infinite-scroll></div></body></html>")

    # The fake grows the document by 250px per scroll and then plateaus, which
    # is exactly the signal the engine stops on.
    engine = BrowserInteractionEngine(page, settle_ms=400, quiet_ms=10)
    steps = await engine.expand_dynamic_content(max_steps=5)
    assert steps == 1


# ---------------------------------------------------------------------------
# Frames
# ---------------------------------------------------------------------------


async def test_collect_frames_keeps_nested_frames_and_drops_empty_shells():
    main = FakeFrame("https://example.com/list", "<p>main</p>", text="main")
    widget = FakeFrame(
        "https://example.com/widget.html",
        "<table><tr><th>A</th><th>B</th></tr><tr><td>1</td><td>2</td></tr></table>",
        text="widget text",
        parent=main,
    )
    nested = FakeFrame(
        "https://example.com/nested.html", "<p>deep</p>", text="deep text", parent=widget
    )
    empty = FakeFrame("about:blank", "<html></html>", text="", parent=main)
    page = FakePage("<p>main</p>", frames=[main, widget, nested, empty])

    engine = BrowserInteractionEngine(page, frame_depth=3)
    documents = await engine.collect_frames()

    assert [document.url for document in documents] == [
        "https://example.com/widget.html",
        "https://example.com/nested.html",
    ]
    assert documents[0].depth == 1 and documents[1].depth == 2


async def test_collect_frames_honours_the_depth_limit():
    main = FakeFrame("https://example.com/list", "<p>main</p>", text="main")
    widget = FakeFrame("https://example.com/w.html", "<p>w</p>", text="w", parent=main)
    nested = FakeFrame("https://example.com/n.html", "<p>n</p>", text="n", parent=widget)
    page = FakePage("<p>main</p>", frames=[main, widget, nested])

    engine = BrowserInteractionEngine(page, frame_depth=1)
    documents = await engine.collect_frames()
    assert [document.url for document in documents] == ["https://example.com/w.html"]


# ---------------------------------------------------------------------------
# Search forms
# ---------------------------------------------------------------------------


async def test_get_search_form_navigates_to_the_query_url():
    html = (
        "<form action='/search' method='get'>"
        "<input type='search' name='q'><button type='submit'>Go</button></form>"
    )
    page = FakePage(html, url="https://example.com/page")
    engine = BrowserInteractionEngine(page)

    result = await engine.run_search(None, "coffee")

    assert result["submitted"] is True
    assert page.goto_log == ["https://example.com/search?q=coffee"]
    assert page.filled is None  # GET forms are navigated, not typed into


async def test_javascript_search_form_is_filled_and_submitted_with_enter():
    html = "<form class='search'><input type='search' name='q' id='box'></form>"
    page = FakePage(html, url="https://spa.example.com/list")
    engine = BrowserInteractionEngine(page)

    result = await engine.run_search(None, "amharic news")

    assert result["submitted"] is True
    assert page.filled == ("#box", "amharic news")
    assert page.pressed == ("#box", "Enter")


async def test_run_search_without_a_query_does_nothing():
    page = FakePage("<form action='/search'><input name='q'></form>")
    engine = BrowserInteractionEngine(page)
    result = await engine.run_search(None, None)
    assert result == {"attempted": False, "query": None}
    assert page.goto_log == [] and page.filled is None


# ---------------------------------------------------------------------------
# Pagination
# ---------------------------------------------------------------------------


async def test_follow_pagination_collects_new_pages_and_stops_on_repeats():
    start = "https://example.com/list"
    page = FakePage(
        "<html><body>page one</body></html>",
        url=start,
        pages={
            "https://example.com/list?page=2": "<html><body>page two</body></html>",
            "https://example.com/list?page=3": "<html><body>page two</body></html>",
        },
    )
    engine = BrowserInteractionEngine(page, settle_ms=600, quiet_ms=10)

    plan = type(
        "Plan",
        (),
        {"next_urls": [
            "https://example.com/list?page=2",
            "https://example.com/list?page=3",
        ]},
    )()
    pages = await engine.follow_pagination(start, plan)  # type: ignore[arg-type]

    # Page 3 repeats page 2 byte for byte: a loop, not another page.
    assert len(pages) == 1
    assert pages[0]["url"] == "https://example.com/list?page=2"


async def test_follow_pagination_stops_the_instant_a_challenge_appears():
    start = "https://example.com/list"
    page = FakePage(
        "<html><body>page one</body></html>",
        url=start,
        pages={"https://example.com/list?page=2": "<html><body>page two</body></html>"},
    )
    # Two unblocked checks are needed before the first navigation (entry check
    # and the per-page check); the challenge then appears on the results page.
    blocked = BlockedAfter(after=2)
    engine = BrowserInteractionEngine(
        page, settle_ms=600, quiet_ms=10, blocked_check=blocked
    )
    plan = type("Plan", (), {"next_urls": ["https://example.com/list?page=2"]})()

    pages = await engine.follow_pagination(start, plan)

    assert pages == []
    assert page.goto_log == ["https://example.com/list?page=2"]
    assert blocked.calls >= 2


# ---------------------------------------------------------------------------
# Orchestration
# ---------------------------------------------------------------------------


async def test_run_skips_everything_while_a_challenge_is_active():
    page = FakePage("<html><body>Just a moment…</body></html>")
    engine = BrowserInteractionEngine(page, blocked_check=BlockedAfter(always=True))

    report = await engine.run("https://example.com/")

    assert report.blocked is True
    assert report.frames == [] and report.tables == []
    assert report.expand_steps == 0
    assert page.goto_log == []
    assert any("challenge" in note for note in report.notes)


async def test_run_inlines_frames_and_reports_their_tables():
    table_frame = (
        "<table><caption>Prices</caption><tr><th>Item</th><th>Price</th></tr>"
        "<tr><td>Tea</td><td>5</td></tr></table>"
    )
    main_html = (
        "<html><body><p>listing</p><iframe src='https://example.com/table.html'>"
        "</iframe></body></html>"
    )
    main = FakeFrame("https://example.com/list", main_html, text="listing")
    frame = FakeFrame("https://example.com/table.html", table_frame, text="prices")
    page = FakePage(main_html, frames=[main, frame])

    engine = BrowserInteractionEngine(page, settle_ms=600, quiet_ms=10)
    report = await engine.run("https://example.com/list", follow_pagination=False)

    assert report.settled is True
    assert report.frames_scraped == 1
    assert "data-duka-frame-src=\"https://example.com/table.html\"" in report.html
    assert any(table["title"] == "Prices" for table in report.tables)
    assert "Tea" in report.frame_text
    # The frame's table reaches the report once: inlining the frame and also
    # reading the frame document must not store (or export) the same table twice.
    signatures = [(tuple(table["headers"]), tuple(table["rows"][0])) for table in report.tables]
    assert len(signatures) == len(set(signatures)) == 1


async def test_run_appends_followed_pages_with_their_source_url():
    page = FakePage(
        "<html><head><link rel='next' href='/list?page=2'></head>"
        "<body>page one</body></html>",
        url="https://example.com/list",
        pages={"https://example.com/list?page=2": "<html><body>page two</body></html>"},
    )
    engine = BrowserInteractionEngine(page, settle_ms=600, quiet_ms=10)
    report = await engine.run("https://example.com/list")

    assert len(report.pagination_pages) == 1
    assert "data-duka-pagination-page=\"https://example.com/list?page=2\"" in report.html
    assert "page two" in report.html
    assert report.as_dict()["pagination_pages"][0]["url"].endswith("page=2")


async def test_followed_pages_contribute_tables_without_duplicating_them():
    listing = (
        "<html><head><link rel='next' href='/list?page=2'></head>"
        "<body><table><tr><th>Item</th><th>Price</th></tr><tr><td>Tea</td><td>5</td></tr></table>"
        "</body></html>"
    )
    page_two = (
        "<html><body><table><tr><th>Item</th><th>Price</th></tr>"
        "<tr><td>Coffee</td><td>9</td></tr></table></body></html>"
    )
    page = FakePage(
        listing,
        url="https://example.com/list",
        pages={"https://example.com/list?page=2": page_two},
    )
    engine = BrowserInteractionEngine(page, settle_ms=600, quiet_ms=10)

    report = await engine.run("https://example.com/list")

    # One table from the listing, one from the followed page — and the page's
    # own copy of the listing table is not double-counted.
    rows = [tuple(row) for table in report.tables for row in table["rows"]]
    assert ("Tea", "5") in rows and ("Coffee", "9") in rows
    assert len([row for row in rows if row == ("Tea", "5")]) == 1
