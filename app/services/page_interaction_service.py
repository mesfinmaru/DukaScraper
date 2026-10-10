"""Frame-aware page interaction helpers shared by EVERY crawl worker.

The crawlers historically looked at exactly one document: the HTML the request
returned. Real targets do not work that way — listings are paginated, the data
lives in a table (often inside an ``<iframe>``), and the page a naive fetch sees
is an empty shell that a JavaScript call fills in milliseconds later.

This module holds the *transport-agnostic* half of the fix:

  * ``extract_tables``      — robust table grids (``colspan``/``rowspan``,
    multi-row headers, nested tables excluded, caption titles).
  * ``detect_pagination``   — ordered next-page candidates from ``rel=next``,
    next/numbered anchors, page query parameters, "load more" controls and
    infinite-scroll markers, plus ``is_pagination_url`` so a pagination URL can
    be recognised later (the generic link filter treats ``/page/2`` as a
    non-content page and would otherwise drop it).
  * ``detect_search_forms`` / ``build_search_url`` — search forms a worker can
    drive (GET forms are reduced to a URL, so the HTTP workers can use them too).
  * ``find_frames`` / ``merge_frames`` — locate iframe documents (``src`` and
    ``srcdoc``) and splice their content back into the parent document, so text
    extraction, link extraction and table parsing all see through frames. This
    is what makes iframe content work for the HTTP workers, which have no DOM
    and previously could not see inside a frame at all.
  * ``fetch_frame_documents`` — the async, HTTP-client-agnostic driver for the
    above: fetch each frame (nested, depth-limited, same-site by default) and
    return one merged document plus per-frame metadata.

The browser-driven half (AJAX settling, load-more clicking, search submission)
lives in ``app.services.browser_interaction_service`` because it needs a live
DOM. Nothing here imports a browser, so the API and the HTTP workers can import
it freely.
"""

from __future__ import annotations

import copy
import hashlib
import re
from collections.abc import Iterable
from dataclasses import dataclass, field
from typing import Any, Protocol
from urllib.parse import parse_qsl, urlencode, urljoin, urlparse, urlunparse

from app.common.logger.logger import logger

try:  # lxml is a project dependency; html.parser is the safety net
    from bs4 import BeautifulSoup, FeatureNotFound
except ImportError:  # pragma: no cover - bs4 is a project dependency
    BeautifulSoup = None  # type: ignore[assignment]

    class FeatureNotFound(Exception):  # type: ignore[no-redef]
        pass


# ---------------------------------------------------------------------------
# Tunables (module-level so tests can exercise them without touching settings)
# ---------------------------------------------------------------------------

MAX_TABLES_PER_DOCUMENT = 25
MAX_TABLE_ROWS = 500
MAX_TABLE_COLUMNS = 40

#: Anchor text that means "the next page" in the languages this pipeline sees.
NEXT_LABEL_RE = re.compile(
    r"^\s*(?:next|next\s*page|next\s*»|older|older\s*posts|newer|more|"
    r"continue|forward|suivant|siguiente|weiter|volgende|prossimo|"
    r"nächste|seguinte|下一(?:页|頁)?|次へ|次のページ|التالي|الأقدم|ቀጣይ(?:\s*ገጽ)?)"
    r"\s*[»›→>\u203a]*\s*$",
    re.IGNORECASE,
)

#: Containers that mark a block as pagination rather than content chrome.
PAGINATION_CONTAINER_RE = re.compile(
    r"(?:^|[\s_-])(pag(?:e|er|es|ination|inate|ing)|paging|pagination|"
    r"load-?more|show-?more|next-?page|list-?nav|archive-?pages)(?:$|[\s_-])",
    re.IGNORECASE,
)

#: Controls that append more rows to the current document instead of navigating.
LOAD_MORE_SELECTORS: tuple[str, ...] = (
    "[data-load-more]", "[data-loadmore]", "[data-load-more-button]",
    "button.load-more", "a.load-more", "#load-more", "#loadMore",
    "[class*='load-more' i]", "[class*='loadmore' i]",
    "[id*='load-more' i]", "[id*='loadmore' i]",
    "[class*='show-more' i]", "[class*='view-more' i]",
    "[aria-label*='load more' i]", "[aria-label*='show more' i]",
    "button[class*='more' i]",
    "[data-testid*='load-more' i]",
)

#: Markers that a listing keeps growing as the user scrolls.
INFINITE_SCROLL_SELECTORS: tuple[str, ...] = (
    "[data-infinite-scroll]", "[data-infinite]", "[class*='infinite-scroll' i]",
    "[class*='infiniteScroll' i]", "[id*='infinite' i]", "[data-next-page]",
    "[data-page][data-total-pages]", "sentinel.pagination-sentinel",
    "[data-sentry-component='infinite-scroll']",
)

#: Query parameters that carry a page/offset, ordered most → least specific.
PAGE_PARAM_HINTS: tuple[str, ...] = (
    "page", "paged", "page_number", "pageno", "pageindex", "pageIndex",
    "p", "pg", "pagenr", "offset", "start", "from", "skip", "cursor", "after",
)

#: Field names that carry the search term in a search form.
SEARCH_FIELD_HINTS: tuple[str, ...] = (
    "q", "query", "s", "search", "searchterm", "search_term", "keyword",
    "keywords", "term", "query_string", "kw", "sq",
)

SEARCH_FORM_VALUE_RE = re.compile(r"[^0-9A-Za-z_\u0080-\uffff-]")


def _make_soup(html: str):
    """Parse ``html`` with lxml when available, else the stdlib parser."""
    if BeautifulSoup is None:  # pragma: no cover
        raise RuntimeError("beautifulsoup4 is required for page interaction")
    try:
        return BeautifulSoup(html, "lxml")
    except FeatureNotFound:  # pragma: no cover - depends on installed parsers
        return BeautifulSoup(html, "html.parser")


def _squash(text: str | None) -> str:
    return re.sub(r"\s+", " ", text or "").strip()


def _int(value: Any, default: int = 1) -> int:
    try:
        parsed = int(str(value).strip())
    except (TypeError, ValueError):
        return default
    return parsed if parsed > 0 else default


# ---------------------------------------------------------------------------
# Tables
# ---------------------------------------------------------------------------


@dataclass
class TableData:
    """One parsed table, shaped like the downstream ``structured_tables`` rows."""

    headers: list[str] = field(default_factory=list)
    rows: list[list[str]] = field(default_factory=list)
    title: str = ""
    source_url: str | None = None
    frame: bool = False

    @property
    def row_count(self) -> int:
        return len(self.rows)

    @property
    def column_count(self) -> int:
        return len(self.headers)

    def as_dict(self) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "title": self.title,
            "headers": list(self.headers),
            "rows": [list(row) for row in self.rows],
        }
        if self.source_url:
            payload["source_url"] = self.source_url
        if self.frame:
            payload["frame"] = True
        return payload


def _cell_text(cell) -> str:
    """A cell's own text, with any table nested inside it removed.

    Without this a layout cell that wraps an inner table contributes the whole
    inner table's text as one value, which is how a two-column price table ends
    up with "<inner content>" in every second column.
    """
    try:
        clone = copy.copy(cell)
        for nested in clone.find_all("table"):
            nested.decompose()
        return _squash(clone.get_text(" ", strip=True))
    except Exception:
        return _squash(cell.get_text(" ", strip=True))


def _build_grid(table, max_rows: int) -> tuple[list[list[str]], list[bool], list[bool]]:
    """Flatten a table into a rectangular grid, honouring spans.

    ``rowspan`` cells are carried down into the following rows and ``colspan``
    cells are duplicated across their columns, so a header that spans four
    columns no longer shifts every data row by three positions.
    """
    rows: list[list[str]] = []
    header_flags: list[bool] = []
    thead_flags: list[bool] = []
    pending: dict[int, tuple[int, str]] = {}

    for tr in table.find_all("tr"):
        # A nested table has its own <tr>s; only direct rows belong to this grid.
        if tr.find_parent("table") is not table:
            continue
        if len(rows) >= max_rows:
            break

        cells = tr.find_all(["th", "td"], recursive=False)
        if not cells and not pending:
            continue

        row: list[str] = []
        header_flag = False
        col = 0

        def drain_pending() -> None:
            nonlocal col
            while col in pending:
                remaining, value = pending[col]
                row.append(value)
                if remaining > 1:
                    pending[col] = (remaining - 1, value)
                else:
                    del pending[col]
                col += 1

        for cell in cells:
            drain_pending()
            text = _cell_text(cell)
            if cell.name == "th" or cell.get("scope") in {"col", "colgroup", "row"}:
                header_flag = True
            colspan = _int(cell.get("colspan"), 1)
            rowspan = _int(cell.get("rowspan"), 1)
            for offset in range(colspan):
                if len(row) < MAX_TABLE_COLUMNS:
                    row.append(text)
                if rowspan > 1:
                    pending[col + offset] = (rowspan - 1, text)
            col += colspan

        drain_pending()
        # Rows that end early still receive the cells their neighbours span into.
        for key in sorted(k for k in pending if k >= col):
            remaining, value = pending.pop(key)
            if remaining > 1:
                pending[key] = (remaining - 1, value)
            row.append(value)

        if not row or not any(row):
            continue
        rows.append(row)
        header_flags.append(header_flag)
        thead_flags.append(tr.find_parent("thead") is not None)

    width = max((len(row) for row in rows), default=0)
    if width:
        for row in rows:
            if len(row) < width:
                row.extend([""] * (width - len(row)))
    return rows, header_flags, thead_flags


def _dedupe_headers(values: Iterable[str]) -> list[str]:
    headers: list[str] = []
    for index, value in enumerate(values):
        base = _squash(value) or f"column_{index + 1}"
        header = base
        suffix = 2
        while header in headers:
            header = f"{base}_{suffix}"
            suffix += 1
        headers.append(header)
    return headers


def extract_tables(
    html: str,
    *,
    source_url: str | None = None,
    frame: bool = False,
    max_tables: int = MAX_TABLES_PER_DOCUMENT,
    max_rows: int = MAX_TABLE_ROWS,
) -> list[TableData]:
    """Extract every headed table in ``html`` as a header/rows grid.

    Improvements over ``app.common.utils.export_format.extract_structured_tables``:
    span-aware grids, two-row (grouped) headers are joined, ``<tfoot>`` rows are
    kept as data, and each table records where it came from (frame URL) so an
    iframe-only table is still attributable. It does NOT invent a header row for
    header-less tables: those are layout scaffolding on most sites, and calling
    them data would swamp the exports that the header rule currently produces.
    """
    if not html or "<table" not in html.lower():
        return []

    try:
        soup = _make_soup(html)
    except Exception as exc:  # pragma: no cover - defensive
        logger.debug("Table extraction failed to parse document: %s", exc)
        return []

    tables: list[TableData] = []
    for table in soup.find_all("table"):
        if len(tables) >= max_tables:
            break
        try:
            rows, header_flags, thead_flags = _build_grid(table, max_rows)
        except Exception as exc:  # pragma: no cover - defensive
            logger.debug("Skipping malformed table: %s", exc)
            continue
        if len(rows) < 2:
            continue

        header_index = next(
            (
                index
                for index, (flagged, values) in enumerate(zip(header_flags, rows))
                if flagged and len([v for v in values if v]) >= 2
            ),
            None,
        )
        if header_index is None:
            continue

        # Raw (un-deduplicated) parent labels: a header that spans two columns
        # legitimately repeats, and that repetition is what the sub-header row
        # disambiguates ("Q1 Sales" / "Q1 Cost").
        raw_headers = list(rows[header_index])
        headers = _dedupe_headers(raw_headers)
        data_start = header_index + 1

        # Grouped headers: a second row directly below the first is a
        # sub-header only when the markup says so — the first row repeats a
        # label (a cell spanning several columns) or both rows sit inside the
        # same <thead>. A body row that merely uses <th> cells is a data row,
        # and folding it into the headers would delete real data.
        _labels = [_squash(value) for value in raw_headers if _squash(value)]
        _grouped_header = len(set(_labels)) < len(_labels) or (
            data_start < len(rows)
            and thead_flags[header_index]
            and thead_flags[data_start]
        )
        if (
            data_start < len(rows)
            and header_flags[data_start]
            and _grouped_header
            and len([v for v in rows[data_start] if v]) >= 2
        ):
            merged = []
            for parent, child in zip(raw_headers, rows[data_start]):
                parent = _squash(parent)
                child = _squash(child)
                if child and child != parent:
                    merged.append(f"{parent} {child}".strip())
                else:
                    merged.append(parent)
            headers = _dedupe_headers(merged)
            data_start += 1

        data_rows = [
            values
            for values in rows[data_start:]
            if len(values) == len(headers) and any(_squash(v) for v in values)
        ]
        if not data_rows:
            continue

        caption = table.find("caption")
        tables.append(
            TableData(
                headers=headers,
                rows=data_rows,
                title=_squash(caption.get_text(" ", strip=True)) if caption else "",
                source_url=source_url,
                frame=frame,
            )
        )

    return tables


# ---------------------------------------------------------------------------
# Pagination
# ---------------------------------------------------------------------------


@dataclass
class PaginationPlan:
    """Everything a worker needs to walk the next pages of a listing."""

    next_urls: list[str] = field(default_factory=list)
    numbered_urls: list[str] = field(default_factory=list)
    load_more_selectors: list[str] = field(default_factory=list)
    infinite_scroll: bool = False
    page_param: str | None = None
    max_page_seen: int | None = None
    kind: str = "none"

    @property
    def detected(self) -> bool:
        return bool(
            self.next_urls or self.load_more_selectors or self.infinite_scroll
        )

    def as_dict(self) -> dict[str, Any]:
        return {
            "kind": self.kind,
            "next_urls": list(self.next_urls),
            "numbered_urls": list(self.numbered_urls),
            "load_more_selectors": list(self.load_more_selectors),
            "infinite_scroll": self.infinite_scroll,
            "page_param": self.page_param,
            "max_page_seen": self.max_page_seen,
        }


def guess_page_param(url: str) -> str | None:
    """Return the query parameter that paginates ``url``, if any.

    Cheap path heuristics (``/page/3``) are recognised too, returning the
    pseudo-parameter ``"path"`` because the next page is a path segment rather
    than a query value.
    """
    if not url:
        return None
    try:
        parsed = urlparse(url)
    except Exception:
        return None

    if re.search(r"/page/\d+(?:/|$)", parsed.path or "", re.IGNORECASE):
        return "path"

    params = {key.lower(): key for key, _ in parse_qsl(parsed.query, keep_blank_values=True)}
    for hint in PAGE_PARAM_HINTS:
        if hint.lower() in params:
            return params[hint.lower()]
    return None


def build_page_url(url: str, page_param: str | None, page_number: int) -> str | None:
    """Build the URL for ``page_number`` of the listing at ``url``."""
    if not url or page_number < 1:
        return None
    try:
        parsed = urlparse(url)
    except Exception:
        return None

    if page_param in (None, "path"):
        match = re.search(r"/page/(\d+)(/|$)", parsed.path or "", re.IGNORECASE)
        if match:
            new_path = re.sub(
                r"/page/\d+(/|$)", f"/page/{page_number}\\1", parsed.path, count=1,
                flags=re.IGNORECASE,
            )
            return urlunparse(parsed._replace(path=new_path))
        if page_param is None:
            return None
        # Numeric path with no /page/ marker: append it.
        base_path = (parsed.path or "/").rstrip("/")
        return urlunparse(parsed._replace(path=f"{base_path}/page/{page_number}"))

    query = [(k, v) for k, v in parse_qsl(parsed.query, keep_blank_values=True) if k != page_param]
    query.append((page_param, str(page_number)))
    return urlunparse(parsed._replace(query=urlencode(query)))


def is_pagination_url(candidate: str, current_url: str, page_param: str | None = None) -> bool:
    """True when ``candidate`` is just another page of ``current_url``'s listing.

    Used to let a pagination link through the generic link filter, which drops
    ``/page/2`` and friends as "non-content pages" — correct for a stray link,
    wrong for the next page of the listing we were asked to crawl.
    """
    if not candidate or not current_url:
        return False
    try:
        cand = urlparse(candidate)
        cur = urlparse(current_url)
    except Exception:
        return False

    if (cand.scheme, cand.netloc, cand.path.rstrip("/")) != (
        cur.scheme, cur.netloc, cur.path.rstrip("/")
    ):
        # /page/2 style: same directory, page segment appended or changed.
        cur_path = (cur.path or "/").rstrip("/")
        cand_path = (cand.path or "/").rstrip("/")
        if cand.scheme != cur.scheme or cand.netloc != cur.netloc:
            return False
        cur_base = re.sub(r"/page/\d+$", "", cur_path, flags=re.IGNORECASE)
        cand_base = re.sub(r"/page/\d+$", "", cand_path, flags=re.IGNORECASE)
        if cand_base != cur_base:
            return False
        if not re.search(r"/page/\d+$", cand_path, re.IGNORECASE):
            return False
        return bool(cand.query == cur.query)

    if cand.query == cur.query:
        return False
    if page_param:
        cand_query = dict(parse_qsl(cand.query, keep_blank_values=True))
        cur_query = dict(parse_qsl(cur.query, keep_blank_values=True))
        if page_param not in cand_query:
            return False
        # Everything except the page parameter must match.
        for key, value in cand_query.items():
            if key == page_param:
                continue
            if cur_query.get(key) != value:
                return False
        for key, value in cur_query.items():
            if key == page_param:
                continue
            if cand_query.get(key) != value:
                return False
        return True
    return False


def _absolute(url: str, base_url: str) -> str | None:
    try:
        absolute = urljoin(base_url or "", url.strip())
    except Exception:
        return None
    if not absolute:
        return None
    parsed = urlparse(absolute)
    if parsed.scheme.lower() not in {"http", "https"} or not parsed.netloc:
        return None
    return absolute


def _in_pagination_container(el) -> bool:
    node = el
    depth = 0
    while node is not None and depth < 8:
        if isinstance(getattr(node, "attrs", None), dict):
            blob = " ".join(
                [
                    node.get("class") and " ".join(node.get("class") or []) or "",
                    node.get("id") or "",
                    node.get("role") or "",
                    node.get("aria-label") or "",
                ]
            )
            tag = node.name if isinstance(node.name, str) else ""
            if tag in {"nav", "ul", "ol", "div"} and PAGINATION_CONTAINER_RE.search(blob or ""):
                return True
            if tag == "nav" and re.search(r"pag", blob or "", re.IGNORECASE):
                return True
        node = getattr(node, "parent", None)
        depth += 1
    return False


def detect_pagination(
    html: str,
    base_url: str,
    *,
    max_pages: int = 5,
    page_param: str | None = None,
) -> PaginationPlan:
    """Find how to reach the following pages of the listing in ``html``."""
    plan = PaginationPlan()
    if not html:
        return plan

    try:
        soup = _make_soup(html)
    except Exception as exc:  # pragma: no cover - defensive
        logger.debug("Pagination detection failed to parse document: %s", exc)
        return plan

    resolved_param = page_param or guess_page_param(base_url)
    plan.page_param = resolved_param

    ordered: list[str] = []
    numbered: list[tuple[int, str]] = []

    def add(url: str | None, *, number: int | None = None) -> None:
        if not url or url in ordered:
            return
        ordered.append(url)
        if number is not None:
            numbered.append((number, url))

    # 1. Explicit rel="next" — the most reliable signal there is.
    for el in soup.find_all(["a", "link", "area"]):
        rel = " ".join(el.get("rel") or []).lower()
        if "next" in rel.split():
            add(_absolute(el.get("href") or "", base_url))

    # 2. aria-labels and labelled/numbered anchors inside pagination chrome.
    for el in soup.find_all("a"):
        href = el.get("href") or ""
        if not href or href.startswith("#") or href.lower().startswith("javascript:"):
            continue
        label = _squash(el.get_text(" "))
        aria = _squash(el.get("aria-label") or el.get("title") or "")
        in_pager = _in_pagination_container(el)

        if NEXT_LABEL_RE.match(label or "") or re.search(
            r"next\s*page|go\s*to\s*next", aria, re.IGNORECASE
        ):
            add(_absolute(href, base_url))
            continue

        if in_pager:
            text = label or aria
            digits = re.fullmatch(r"\s*(\d{1,6})\s*", text or "")
            if digits:
                numbered.append((int(digits.group(1)), _absolute(href, base_url) or href))
            elif re.fullmatch(r"[»›→>]+", text or ""):
                add(_absolute(href, base_url))

    # 3. Numbered pages sorted ascending; only pages after the highest known
    #    one are useful, but keeping the order lets the caller walk forward.
    if numbered:
        deduped: dict[int, str] = {}
        for number, url in numbered:
            if url and number not in deduped:
                deduped[number] = url
        plan.max_page_seen = max(deduped)
        plan.numbered_urls = [deduped[n] for n in sorted(deduped)]
        for number in sorted(deduped):
            if len(ordered) >= max_pages:
                break
            add(deduped[number])

    # 4. No explicit links: derive pages from the URL's own page parameter.
    if not ordered and resolved_param:
        for number in range(2, max_pages + 1):
            add(build_page_url(base_url, resolved_param, number))

    # 5. Controls that append rows in place (the browser worker clicks these;
    #    the HTTP workers cannot, but recording them keeps the report honest).
    for selector in LOAD_MORE_SELECTORS:
        try:
            found = soup.select(selector)
        except Exception:
            continue
        if found:
            plan.load_more_selectors.append(selector)

    for selector in INFINITE_SCROLL_SELECTORS:
        try:
            if soup.select(selector):
                plan.infinite_scroll = True
                break
        except Exception:
            continue

    if plan.load_more_selectors and not ordered:
        plan.infinite_scroll = plan.infinite_scroll or True

    plan.next_urls = ordered[:max_pages]
    if plan.next_urls:
        plan.kind = "next_links"
    elif plan.load_more_selectors or plan.infinite_scroll:
        plan.kind = "dynamic_append"
    return plan


# ---------------------------------------------------------------------------
# Search forms
# ---------------------------------------------------------------------------


@dataclass
class SearchForm:
    """A search form a worker can drive without guessing."""

    action: str
    method: str = "get"
    query_field: str = ""
    query_selector: str = ""
    hidden_fields: dict[str, str] = field(default_factory=dict)
    submit_selector: str | None = None
    uses_javascript: bool = False
    form_selector: str | None = None

    def as_dict(self) -> dict[str, Any]:
        return {
            "action": self.action,
            "method": self.method,
            "query_field": self.query_field,
            "query_selector": self.query_selector,
            "hidden_fields": dict(self.hidden_fields),
            "uses_javascript": self.uses_javascript,
        }


def _css_ident(value: str) -> str:
    return SEARCH_FORM_VALUE_RE.sub("\\\\$0", value or "")


def _selector_for(field) -> str:
    if field.get("id"):
        return f"#{_css_ident(field.get('id'))}"
    if field.get("name"):
        return f"input[name=\"{field.get('name')}\"]"
    if field.get("type"):
        return f"input[type=\"{field.get('type')}\"]"
    return "input"


def detect_search_forms(html: str, base_url: str) -> list[SearchForm]:
    """Find search forms plus standalone search inputs on ``html``."""
    if not html:
        return []

    try:
        soup = _make_soup(html)
    except Exception as exc:  # pragma: no cover - defensive
        logger.debug("Search form detection failed to parse document: %s", exc)
        return []

    forms: list[SearchForm] = []

    for form in soup.find_all("form"):
        inputs = form.find_all("input")
        text_inputs = [
            field
            for field in inputs
            if (field.get("type") or "text").lower()
            in {"text", "search", "q", "query", "keyword", "keywords"}
        ]
        if not text_inputs:
            continue

        def score(field) -> int:
            name = (field.get("name") or field.get("id") or "").lower()
            value = 0
            if (field.get("type") or "").lower() == "search":
                value += 3
            if name in SEARCH_FIELD_HINTS:
                value += 3
            if "search" in name or name in {"q", "s"}:
                value += 2
            if field.get("placeholder") and "search" in (
                field.get("placeholder") or ""
            ).lower():
                value += 1
            return value

        field = max(text_inputs, key=score)
        if score(field) <= 0 and not re.search(
            r"search|find|query", _squash(str(form.get("class") or form.get("id") or "")),
            re.IGNORECASE,
        ):
            continue

        query_name = field.get("name") or field.get("id") or ""
        if not query_name:
            continue

        hidden = {
            hidden_field.get("name"): hidden_field.get("value") or ""
            for hidden_field in inputs
            if (hidden_field.get("type") or "").lower() == "hidden"
            and hidden_field.get("name")
        }

        method = (form.get("method") or "get").lower()
        action = _absolute(form.get("action") or "", base_url) or base_url

        submits = form.find_all(["button", "input"], attrs={"type": "submit"})
        submit_selector = None
        if submits:
            submit = submits[0]
            submit_selector = (
                "button[type='submit']" if submit.name == "button" else "input[type='submit']"
            )

        forms.append(
            SearchForm(
                action=action,
                method="post" if method == "post" else "get",
                query_field=query_name,
                query_selector=_selector_for(field),
                hidden_fields=hidden,
                submit_selector=submit_selector,
                uses_javascript=not (form.get("action") or "").strip(),
            )
        )

    if forms:
        return forms

    # Standalone search inputs (SPAs often run search from a lone input).
    for field in soup.find_all("input"):
        if (field.get("type") or "").lower() not in {"search", "text"}:
            continue
        name = (field.get("name") or field.get("id") or "").lower()
        placeholder = (field.get("placeholder") or "").lower()
        if name in SEARCH_FIELD_HINTS or "search" in placeholder:
            forms.append(
                SearchForm(
                    action=base_url,
                    method="get",
                    query_field=field.get("name") or field.get("id") or "q",
                    query_selector=_selector_for(field),
                    uses_javascript=True,
                )
            )
            break

    return forms


def build_search_url(form: SearchForm, query: str) -> str | None:
    """Reduce a GET search form to a URL the HTTP workers can fetch directly."""
    if not form or form.method != "get" or form.uses_javascript or not query:
        return None
    try:
        parsed = urlparse(form.action)
    except Exception:
        return None
    query_pairs = [
        (key, value) for key, value in parse_qsl(parsed.query, keep_blank_values=True)
        if key != form.query_field
    ]
    query_pairs.append((form.query_field, query))
    for key, value in form.hidden_fields.items():
        if key == form.query_field:
            continue
        if all(existing != key for existing, _ in query_pairs):
            query_pairs.append((key, value))
    return urlunparse(parsed._replace(query=urlencode(query_pairs)))


# ---------------------------------------------------------------------------
# Frames
# ---------------------------------------------------------------------------


@dataclass
class FrameSource:
    """One ``<iframe>``/``<frame>`` element found in a document."""

    url: str | None
    srcdoc: str | None = None
    name: str = ""
    title: str = ""
    index: int = 0

    @property
    def key(self) -> str:
        if self.srcdoc is not None:
            return f"srcdoc:{self.index}"
        return self.url or f"frame:{self.index}"


@dataclass
class FrameDocument:
    """A frame plus the document fetched/read from it."""

    url: str
    html: str
    depth: int = 1
    title: str = ""
    srcdoc: bool = False

    def as_dict(self) -> dict[str, Any]:
        return {
            "url": self.url,
            "depth": self.depth,
            "title": self.title,
            "length": len(self.html),
            "srcdoc": self.srcdoc,
            "sha256": hashlib.sha256(self.html.encode("utf-8", "ignore")).hexdigest()[:16],
        }


def find_frames(html: str, base_url: str) -> list[FrameSource]:
    """Locate iframe/frame documents in ``html``, in document order."""
    if not html:
        return []
    lowered = html.lower()
    if "<iframe" not in lowered and "<frame" not in lowered:
        return []

    try:
        soup = _make_soup(html)
    except Exception as exc:  # pragma: no cover - defensive
        logger.debug("Frame discovery failed to parse document: %s", exc)
        return []

    sources: list[FrameSource] = []
    for index, element in enumerate(soup.find_all(["iframe", "frame"])):
        srcdoc = element.get("srcdoc")
        src = (element.get("src") or element.get("data-src") or "").strip()
        url = _absolute(src, base_url) if src else None
        if srcdoc is None and url is None:
            continue
        sources.append(
            FrameSource(
                url=url,
                srcdoc=srcdoc,
                name=_squash(element.get("name") or ""),
                title=_squash(element.get("title") or ""),
                index=index,
            )
        )
    return sources


def _frame_key_for_element(element, base_url: str, index: int) -> str:
    srcdoc = element.get("srcdoc")
    if srcdoc is not None:
        return f"srcdoc:{index}"
    src = (element.get("src") or element.get("data-src") or "").strip()
    return _absolute(src, base_url) or f"frame:{index}"


def merge_frames(
    main_html: str,
    documents: dict[str, FrameDocument],
    *,
    base_url: str,
) -> str:
    """Splice frame documents into the parent document, in document order.

    A frame's content replaces its ``<iframe>`` element inside a ``<div
    data-duka-frame-src=...>`` wrapper. Downstream text extraction, link
    extraction and table parsing then work on frame content with no extra code,
    which is precisely how a browser renders the page anyway.
    """
    if not main_html or not documents:
        return main_html

    try:
        soup = _make_soup(main_html)
    except Exception as exc:  # pragma: no cover - defensive
        logger.debug("Frame merge failed to parse document: %s", exc)
        return main_html

    # Second index: a browser worker knows its frames by the URL the frame was
    # actually loaded from, which is not always the raw ``src`` value (relative
    # paths, redirects, srcdoc). Matching on the resolved/observed URL keeps
    # frame content in its original document position instead of dumping it at
    # the end of the page.
    by_url = {document.url: document for document in documents.values() if document.url}

    merged = 0
    for index, element in enumerate(soup.find_all(["iframe", "frame"])):
        key = _frame_key_for_element(element, base_url, index)
        document = documents.get(key)
        if document is None:
            src = (element.get("src") or element.get("data-src") or "").strip()
            resolved = _absolute(src, base_url) if src else None
            document = by_url.get(resolved) if resolved else None
            if document is None and src:
                document = by_url.get(src)
        if document is None or not document.html:
            continue

        wrapper = soup.new_tag("div")
        wrapper["data-duka-frame"] = "1"
        wrapper["data-duka-frame-src"] = document.url
        wrapper["data-duka-frame-depth"] = str(document.depth)

        try:
            inner = _make_soup(document.html)
            body = inner.body or inner
            for child in list(body.children):
                wrapper.append(child.extract())
        except Exception as exc:  # pragma: no cover - defensive
            logger.debug("Could not inline frame %s: %s", document.url, exc)
            wrapper.string = document.html

        element.replace_with(wrapper)
        merged += 1

    if not merged:
        return main_html
    return str(soup)


def extract_frame_text(documents: Iterable[FrameDocument]) -> str:
    """Plain text of every frame document, de-duplicated, in order."""
    chunks: list[str] = []
    seen: set[str] = set()
    for document in documents:
        try:
            soup = _make_soup(document.html)
        except Exception:  # pragma: no cover - defensive
            continue
        body = soup.body or soup
        text = _squash(body.get_text("\n", strip=True))
        if text and text not in seen:
            seen.add(text)
            chunks.append(text)
    return "\n".join(chunks)


class _HttpClient(Protocol):  # pragma: no cover - typing helper
    async def get(self, url: str, **kwargs: Any) -> Any: ...


@dataclass
class FrameFetchReport:
    """Result of fetching and inlining a page's frames over plain HTTP."""

    html: str
    frames: list[FrameDocument] = field(default_factory=list)
    fetched: int = 0
    skipped: int = 0
    truncated: bool = False

    @property
    def text(self) -> str:
        return extract_frame_text(self.frames)


def _same_site(candidate: str, reference: str) -> bool:
    try:
        from app.services.link_extraction_service import LinkExtractionService

        return LinkExtractionService.is_same_domain(candidate, reference)
    except Exception:
        try:
            return urlparse(candidate).hostname == urlparse(reference).hostname
        except Exception:
            return False


async def fetch_frame_documents(
    client: _HttpClient,
    url: str,
    html: str,
    *,
    max_frames: int = 25,
    max_depth: int = 3,
    allow_cross_origin: bool = False,
    timeout: float | None = None,
    headers: dict[str, str] | None = None,
    allow_url: Any = None,
) -> FrameFetchReport:
    """Fetch a page's frames (nested, depth-limited) and inline them.

    ``client`` only needs an ``async get(url, **kwargs)`` returning an object
    with ``.text``/``.content`` plus ``.status_code``/``.url`` — an
    ``httpx.AsyncClient`` matches, and so does a test double.

    Frames are fetched for the SAME registrable domain by default: ad, tracker
    and CAPTCHA frames are cross-origin by design, and pulling them in would
    pour junk into the crawl and hammer third parties.
    """
    report = FrameFetchReport(html=html)
    if not html or max_frames <= 0:
        return report

    seen_keys: set[str] = set()
    seen_hashes: set[str] = set()
    queue: list[tuple[FrameSource, int]] = [(source, 1) for source in find_frames(html, url)]
    documents: dict[str, FrameDocument] = {}

    while queue:
        source, depth = queue.pop(0)
        if len(report.frames) >= max_frames:
            report.truncated = True
            break
        if depth > max_depth:
            continue
        if source.key in seen_keys:
            continue
        seen_keys.add(source.key)

        frame_html: str | None = None
        frame_url = source.url or f"{url}#srcdoc-{source.index}"

        if source.srcdoc is not None:
            frame_html = source.srcdoc
        else:
            if source.url is None:
                report.skipped += 1
                continue
            if not allow_cross_origin and not _same_site(source.url, url):
                report.skipped += 1
                continue
            if allow_url is not None and not allow_url(source.url):
                report.skipped += 1
                continue
            try:
                kwargs: dict[str, Any] = {}
                if timeout is not None:
                    kwargs["timeout"] = timeout
                if headers:
                    kwargs["headers"] = headers
                response = await client.get(source.url, **kwargs)
                status = getattr(response, "status_code", 200)
                if status is None or 200 <= int(status) < 400:
                    frame_html = getattr(response, "text", None)
                    frame_html = frame_html() if callable(frame_html) else frame_html
                    if frame_html is None:
                        content = getattr(response, "content", b"")
                        frame_html = content.decode("utf-8", "ignore") if isinstance(content, bytes) else ""
                    frame_url = str(getattr(response, "url", source.url) or source.url)
                else:
                    report.skipped += 1
                    continue
            except Exception as exc:
                logger.debug("Frame fetch failed for %s: %s", source.url, exc)
                report.skipped += 1
                continue

        if not frame_html:
            report.skipped += 1
            continue

        digest = hashlib.sha256(frame_html.encode("utf-8", "ignore")).hexdigest()
        if digest in seen_hashes:
            report.skipped += 1
            continue
        seen_hashes.add(digest)

        title = ""
        try:
            header = re.search(r"<title[^>]*>(.*?)</title>", frame_html, re.IGNORECASE | re.DOTALL)
            title = _squash(header.group(1)) if header else ""
        except Exception:
            title = ""

        document = FrameDocument(
            url=frame_url,
            html=frame_html,
            depth=depth,
            title=title[:200],
            srcdoc=source.srcdoc is not None,
        )
        documents[source.key] = document
        report.frames.append(document)
        report.fetched += 1 if source.srcdoc is None else 0

        # Nested frames: the frame's own document may embed further frames.
        if depth < max_depth:
            for nested in find_frames(frame_html, frame_url):
                if nested.key not in seen_keys:
                    queue.append((nested, depth + 1))

    if documents:
        report.html = merge_frames(html, documents, base_url=url)
    return report


__all__ = [
    "FrameDocument",
    "FrameFetchReport",
    "FrameSource",
    "PaginationPlan",
    "SearchForm",
    "TableData",
    "build_page_url",
    "build_search_url",
    "detect_pagination",
    "detect_search_forms",
    "extract_frame_text",
    "extract_tables",
    "fetch_frame_documents",
    "find_frames",
    "guess_page_param",
    "is_pagination_url",
    "merge_frames",
]
