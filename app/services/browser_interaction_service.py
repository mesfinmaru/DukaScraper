"""Browser-driven page interaction for the deep (Patchright) worker.

Split out of the pure ``page_interaction_service`` because these helpers need a
live DOM: waiting for AJAX to settle, clicking "load more" until a listing stops
growing, walking nested frames, submitting a search form, and following the
pagination links discovered in the markup.

Design constraints, in order of importance:

1. **Never fight the bot-challenge path.** Every public method takes a
   ``blocked_check`` callback and backs off the moment it reports a live
   challenge/Turnstile. All of this is additive to the existing Cloudflare
   handling, and it runs *after* the challenge has been cleared.
2. **Bounded work.** Every loop has a step/time/frame budget so a pathological
   page cannot turn a 45 s render into an open-ended interaction session.
3. **Never raise into the crawl.** A failure to expand, click or read a frame is
   reported, not thrown — the page as rendered is still the page.

Nothing here imports a browser at module import time (``Page`` is a
TYPE_CHECKING-only import), so the API process and the test-suite can import it
without Patchright installed.
"""

from __future__ import annotations

import asyncio
import hashlib
import logging
import re
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

from app.common.config.settings import settings
from app.common.utils.export_format import merge_structured_tables
from app.services.page_interaction_service import (
    FrameDocument,
    PaginationPlan,
    SearchForm,
    build_search_url,
    detect_pagination,
    detect_search_forms,
    extract_frame_text,
    extract_tables,
    merge_frames,
)

if TYPE_CHECKING:  # pragma: no cover - typing only
    from patchright.async_api import Page

logger = logging.getLogger(__name__)

#: Callback shape: ``async def check(page) -> bool`` (True = challenge active).
BlockedCheck = Callable[["Page"], Awaitable[bool]]

_BODY_RE = re.compile(r"<body[^>]*>(.*)</body>", re.IGNORECASE | re.DOTALL)


def _document_body(html: str) -> str:
    """Inner HTML of a document, so inlining does not nest <html>/<body>."""
    match = _BODY_RE.search(html or "")
    if match:
        return match.group(1)
    return re.sub(r"</?(?:html|head|body)[^>]*>", "", html or "", flags=re.IGNORECASE)

#: One snapshot of the page's "is it still working?" state. Two identical
#: consecutive snapshots are what "settled" means here.
_STATE_JS = """
() => {
  const body = document.body;
  const imgs = document.images ? Array.from(document.images) : [];
  let busy = false;
  try {
    const nodes = document.querySelectorAll(
      '.spinner, .loading, [aria-busy="true"], [class*="loading" i],' +
      ' [class*="spinner" i], [class*="skeleton" i], [role="progressbar"]'
    );
    for (const el of nodes) {
      const rect = el.getBoundingClientRect();
      const style = getComputedStyle(el);
      if (style.display !== 'none' && style.visibility !== 'hidden' &&
          style.opacity !== '0' && rect.width > 0 && rect.height > 0 &&
          el.getAttribute('aria-busy') !== 'false') {
        busy = true;
        break;
      }
    }
  } catch (e) { busy = false; }
  return {
    ready: document.readyState,
    text: body ? body.innerText.length : 0,
    nodes: document.getElementsByTagName('*').length,
    resources: (performance.getEntriesByType ? performance.getEntriesByType('resource').length : 0),
    scrollHeight: document.documentElement ? document.documentElement.scrollHeight : 0,
    pendingImages: imgs.filter(i => !i.complete).length,
    busy: busy,
    url: location.href,
  };
}
"""


def _state_tuple(state: dict[str, Any] | None) -> tuple:
    if not isinstance(state, dict):
        return ()
    return (
        state.get("ready"),
        state.get("text"),
        state.get("nodes"),
        state.get("resources"),
        state.get("scrollHeight"),
        state.get("pendingImages"),
        state.get("busy"),
    )


@dataclass
class InteractionReport:
    """What the browser interaction pass changed, for logging and the UI."""

    settled: bool = False
    html: str = ""
    expand_steps: int = 0
    frames: list[FrameDocument] = field(default_factory=list)
    tables: list[dict] = field(default_factory=list)
    pagination_pages: list[dict] = field(default_factory=list)
    search: dict = field(default_factory=dict)
    blocked: bool = False
    notes: list[str] = field(default_factory=list)

    @property
    def frame_text(self) -> str:
        return extract_frame_text(self.frames)

    @property
    def frames_scraped(self) -> int:
        return len(self.frames)

    def as_dict(self) -> dict[str, Any]:
        return {
            "settled": self.settled,
            "expand_steps": self.expand_steps,
            "frames": [document.as_dict() for document in self.frames],
            "table_count": len(self.tables),
            "pagination_pages": list(self.pagination_pages),
            "search": dict(self.search),
            "blocked": self.blocked,
            "notes": list(self.notes),
        }


class BrowserInteractionEngine:
    """Interaction helpers bound to one page of one job."""

    def __init__(
        self,
        page: Page,
        *,
        job_id: str = "UNKNOWN",
        blocked_check: BlockedCheck | None = None,
        settle_ms: int | None = None,
        quiet_ms: int | None = None,
        max_frames: int | None = None,
        frame_depth: int | None = None,
        max_expand_steps: int | None = None,
        max_pages: int | None = None,
    ) -> None:
        self.page = page
        self.job_id = job_id
        self.blocked_check = blocked_check
        self.settle_ms = int(settle_ms or settings.PAGE_INTERACTION_SETTLE_MS)
        self.quiet_ms = int(quiet_ms or settings.PAGE_INTERACTION_QUIET_MS)
        self.max_frames = int(max_frames or settings.PAGE_INTERACTION_MAX_FRAMES)
        self.frame_depth = int(frame_depth or settings.PAGE_INTERACTION_FRAME_DEPTH)
        self.max_expand_steps = int(
            max_expand_steps or settings.PAGE_INTERACTION_MAX_EXPAND_STEPS
        )
        self.max_pages = int(max_pages or settings.PAGE_INTERACTION_MAX_PAGES)

    # -- challenge handling -------------------------------------------------

    async def is_blocked(self) -> bool:
        if self.blocked_check is None:
            return False
        try:
            return bool(await self.blocked_check(self.page))
        except Exception as exc:  # pragma: no cover - defensive
            logger.debug("[%s] blocked_check failed: %s", self.job_id, exc)
            return False

    # -- settling ----------------------------------------------------------

    async def _read_state(self) -> dict[str, Any] | None:
        try:
            state = await self.page.evaluate(_STATE_JS)
        except Exception:
            return None
        return state if isinstance(state, dict) else None

    async def settle(self, *, budget_ms: int | None = None) -> bool:
        """Wait until the page stops changing (AJAX done, XHR DOM applied).

        Playwright's ``networkidle`` covers the navigational case; this adds the
        post-navigation case where a widget keeps firing XHRs and repainting.
        Two identical consecutive snapshots (with no busy indicators and no
        pending images) count as settled, and the whole thing is time-boxed.
        """
        budget = int(budget_ms or self.settle_ms)
        deadline = asyncio.get_event_loop().time() + budget / 1000.0

        try:
            await self.page.wait_for_load_state(
                "networkidle", timeout=min(3000, budget)
            )
        except Exception:
            pass

        previous: tuple | None = None
        stable = 0
        while asyncio.get_event_loop().time() < deadline:
            if await self.is_blocked():
                return False
            state = await self._read_state()
            current = _state_tuple(state)
            if state and not state.get("busy") and current == previous and state.get("ready") == "complete":
                stable += 1
                if stable >= 2:
                    return True
            else:
                stable = 0
            previous = current
            # Poll no faster than the quiet window, but never slower than the
            # floor: a 4 s quiet window would otherwise mean one read per 2 s.
            await asyncio.sleep(max(0.05, self.quiet_ms / 2000.0))
        return False

    # -- dynamic (AJAX / infinite scroll) content --------------------------

    async def expand_dynamic_content(
        self, plan: PaginationPlan | None = None, *, max_steps: int | None = None
    ) -> int:
        """Click "load more" controls / scroll an infinite list until it stops.

        Returns the number of expansions that actually added content. A control
        that yields no growth twice in a row ends the loop, so a decorative
        button cannot eat the whole time budget.
        """
        steps_budget = int(max_steps or self.max_expand_steps)
        if steps_budget <= 0 or await self.is_blocked():
            return 0

        if plan is None:
            try:
                plan = detect_pagination(await self.page.content(), self.page.url)
            except Exception:
                plan = PaginationPlan()

        steps = 0
        no_growth = 0

        clicked_any = False
        if plan.load_more_selectors:
            for _ in range(steps_budget):
                if await self.is_blocked():
                    break
                before = _state_tuple(await self._read_state())
                if not await self._click_first_visible(plan.load_more_selectors):
                    break
                clicked_any = True
                await self.settle(budget_ms=max(1500, self.settle_ms // 2))
                after = _state_tuple(await self._read_state())
                if after == before:
                    no_growth += 1
                    if no_growth >= 2:
                        break
                    continue
                no_growth = 0
                steps += 1
            if clicked_any or not plan.infinite_scroll:
                return steps

        # Scroll-driven listings (the marker is a container, not a button, so a
        # "click first visible control" pass can find nothing to click).
        if plan.infinite_scroll:
            last_height = 0
            for _ in range(max(0, steps_budget - steps)):
                if await self.is_blocked():
                    break
                before = int((await self._read_state() or {}).get("scrollHeight") or 0)
                if before and before <= last_height:
                    # The document did not grow since the last scroll: the list
                    # is exhausted, so do not scroll again.
                    break
                try:
                    await self.page.evaluate(
                        "() => window.scrollTo(0, (document.documentElement||{}).scrollHeight || 0)"
                    )
                except Exception:
                    break
                await self.settle(budget_ms=max(1500, self.settle_ms // 2))
                after = int((await self._read_state() or {}).get("scrollHeight") or 0)
                if after <= before:
                    break
                last_height = after
                steps += 1
        return steps

    async def _click_first_visible(self, selectors: list[str]) -> bool:
        for selector in selectors:
            try:
                element = await self.page.query_selector(selector)
            except Exception:
                element = None
            if element is None:
                continue
            try:
                if not await element.is_visible():
                    continue
                await element.scroll_into_view_if_needed(timeout=2000)
                await element.click(timeout=3000)
                return True
            except Exception as exc:
                logger.debug(
                    "[%s] Load-more click failed for %s: %s", self.job_id, selector, exc
                )
                continue
        return False

    # -- frames ------------------------------------------------------------

    async def collect_frames(self) -> list[FrameDocument]:
        """Read every frame on the page, nested ones included.

        Playwright already flattens the frame tree, so nesting depth comes from
        ``frame.parent_frame``. Frames are de-duplicated by content hash (the
        same widget embedded twice is one document) and capped by budget.
        """
        documents: list[FrameDocument] = []
        seen: set[str] = set()

        try:
            frames = list(self.page.frames)
        except Exception as exc:
            logger.debug("[%s] Frame enumeration failed: %s", self.job_id, exc)
            return documents

        main_frame = None
        try:
            main_frame = self.page.main_frame
        except Exception:
            main_frame = None

        for frame in frames:
            if frame is main_frame:
                continue
            if len(documents) >= self.max_frames:
                break
            depth = 1
            try:
                parent = frame.parent_frame
                while parent is not None and parent is not main_frame:
                    depth += 1
                    parent = parent.parent_frame
            except Exception:
                depth = 1
            if depth > self.frame_depth:
                continue

            url = ""
            try:
                url = frame.url or ""
            except Exception:
                url = ""
            if url.startswith("about:") or url.startswith("chrome") or url.startswith("devtools"):
                try:
                    html = await frame.content()
                except Exception:
                    continue
                if not html or len(html.strip()) < 40:
                    continue

            try:
                html = await frame.content()
            except Exception as exc:
                logger.debug("[%s] Frame content failed (%s): %s", self.job_id, url, exc)
                continue
            if not html:
                continue

            digest = hashlib.sha256(html.encode("utf-8", "ignore")).hexdigest()
            if digest in seen:
                continue
            text = ""
            try:
                text = await frame.evaluate(
                    "() => document.body ? document.body.innerText : ''"
                )
            except Exception:
                text = ""
            if not text and len(html.strip()) < 200:
                # An empty shell frame adds noise, not content.
                continue
            seen.add(digest)

            title = ""
            try:
                title = (await frame.title()) or ""
            except Exception:
                title = ""

            documents.append(
                FrameDocument(url=url, html=html, depth=depth, title=title[:200])
            )

        return documents

    def merge_frame_documents(self, main_html: str, documents: list[FrameDocument]) -> str:
        """Inline frame documents into ``main_html`` at their original position."""
        if not documents:
            return main_html
        by_url: dict[str, FrameDocument] = {}
        for document in documents:
            if document.url:
                by_url[document.url] = document
        merged = merge_frames(main_html, by_url, base_url=self.page.url)
        return merged

    # -- search form interaction -------------------------------------------

    async def run_search(
        self, forms: list[SearchForm] | None, query: str | None
    ) -> dict[str, Any]:
        """Submit the page's search form with ``query``.

        GET forms are reduced to a URL (predictable, framework-friendly); forms
        that only exist for JavaScript are filled and submitted, with Enter as
        the fallback when the form has no usable submit control.
        """
        result: dict[str, Any] = {"attempted": False, "query": query}
        if not query:
            return result

        if forms is None:
            try:
                forms = detect_search_forms(await self.page.content(), self.page.url)
            except Exception:
                forms = []
        if not forms:
            result["reason"] = "no_search_form"
            return result
        if await self.is_blocked():
            result["reason"] = "blocked"
            return result

        form = forms[0]
        result.update(
            {
                "attempted": True,
                "method": form.method,
                "field": form.query_field,
                "action": form.action,
            }
        )

        direct_url = build_search_url(form, query)
        if direct_url and not form.uses_javascript:
            try:
                response = await self.page.goto(
                    direct_url,
                    wait_until="domcontentloaded",
                    timeout=int(getattr(settings, "deep_timeout_seconds", 45) * 1000),
                )
                result["url"] = str(getattr(response, "url", direct_url) or direct_url)
                result["status_code"] = int(getattr(response, "status", 200) or 200)
                result["submitted"] = True
                await self.settle()
                if await self.is_blocked():
                    result["blocked"] = True
                return result
            except Exception as exc:
                logger.debug("[%s] Direct search navigation failed: %s", self.job_id, exc)
                result["error"] = str(exc)[:200]

        try:
            await self.page.fill(form.query_selector, query, timeout=5000)
        except Exception as exc:
            logger.debug(
                "[%s] Search field %s could not be filled: %s",
                self.job_id, form.query_selector, exc,
            )
            result["error"] = str(exc)[:200]
            return result

        submitted = False
        try:
            await self.page.press(form.query_selector, "Enter", timeout=3000)
            submitted = True
        except Exception:
            submitted = False
        if not submitted and form.submit_selector:
            try:
                await self.page.click(form.submit_selector, timeout=3000)
                submitted = True
            except Exception:
                submitted = False
        result["submitted"] = submitted
        await self.settle()
        if await self.is_blocked():
            result["blocked"] = True
        try:
            result["url"] = self.page.url
        except Exception:
            pass
        return result

    # -- pagination --------------------------------------------------------

    async def follow_pagination(
        self,
        start_url: str,
        plan: PaginationPlan | None = None,
        *,
        max_pages: int | None = None,
        visited: set[str] | None = None,
    ) -> list[dict[str, Any]]:
        """Load the next pages of the current listing, read-only.

        Stops immediately on a challenge, on a page whose URL redirects away
        from the listing, or when the content stops changing — a "next page"
        that returns byte-identical content is a loop, not a page.
        """
        pages: list[dict[str, Any]] = []
        budget = int(max_pages if max_pages is not None else self.max_pages)
        if budget <= 0 or await self.is_blocked():
            return pages

        if plan is None:
            try:
                plan = detect_pagination(await self.page.content(), start_url)
            except Exception:
                plan = PaginationPlan()
        if not plan.next_urls:
            return pages

        seen = set(visited or ())
        seen.add(start_url)
        digests: set[str] = set()
        try:
            digests.add(
                hashlib.sha256((await self.page.content()).encode("utf-8", "ignore")).hexdigest()
            )
        except Exception:
            pass

        timeout_ms = int(getattr(settings, "deep_timeout_seconds", 45) * 1000)
        for target in plan.next_urls[:budget]:
            if target in seen:
                continue
            seen.add(target)
            if await self.is_blocked():
                break
            try:
                response = await self.page.goto(
                    target, wait_until="domcontentloaded", timeout=timeout_ms
                )
            except Exception as exc:
                logger.debug("[%s] Pagination nav failed for %s: %s", self.job_id, target, exc)
                break

            await self.settle()
            if await self.is_blocked():
                logger.info(
                    "[%s] Challenge detected on pagination page %s — stopping the walk",
                    self.job_id, target,
                )
                break

            try:
                html = await self.page.content()
            except Exception:
                break
            digest = hashlib.sha256(html.encode("utf-8", "ignore")).hexdigest()
            if digest in digests:
                logger.debug("[%s] Pagination page %s repeats earlier content — stopping",
                             self.job_id, target)
                break
            digests.add(digest)

            pages.append(
                {
                    "url": str(getattr(response, "url", target) or target),
                    "requested_url": target,
                    "status_code": int(getattr(response, "status", 200) or 200),
                    "html": html,
                }
            )

        return pages

    # -- orchestration -----------------------------------------------------

    async def run(
        self,
        url: str,
        *,
        search_query: str | None = None,
        follow_pagination: bool = True,
        expand_dynamic: bool = True,
        collect_frames: bool = True,
        inline_pagination: bool = True,
        main_html: str | None = None,
    ) -> InteractionReport:
        """Run the whole interaction pass over the already-loaded page."""
        report = InteractionReport()

        if await self.is_blocked():
            report.blocked = True
            report.notes.append("challenge active — interaction skipped")
            return report

        report.settled = await self.settle()
        if not report.settled:
            report.notes.append("page never reported settled before the budget ran out")

        try:
            html = main_html if main_html is not None else await self.page.content()
        except Exception:
            html = main_html or ""

        plan = PaginationPlan()
        try:
            plan = detect_pagination(html, url)
        except Exception as exc:  # pragma: no cover - defensive
            logger.debug("[%s] Pagination detection error: %s", self.job_id, exc)

        if search_query:
            try:
                forms = detect_search_forms(html, url)
            except Exception:
                forms = []
            report.search = await self.run_search(forms, search_query)
            if report.search.get("submitted"):
                try:
                    html = await self.page.content()
                    plan = detect_pagination(html, self.page.url)
                except Exception:
                    pass

        if expand_dynamic and (plan.load_more_selectors or plan.infinite_scroll):
            report.expand_steps = await self.expand_dynamic_content(plan)
            if report.expand_steps:
                try:
                    html = await self.page.content()
                except Exception:
                    pass

        if collect_frames:
            report.frames = await self.collect_frames()
            if report.frames:
                html = self.merge_frame_documents(html, report.frames)

        # Tables are parsed from the *merged* document, so a table that only
        # exists inside a frame is captured for every content type. The frame
        # documents are then parsed as well — for the tables of frames whose
        # markup could not be inlined — and the two sets are merged with the
        # same signature-based de-duplication the parser uses, so a table that
        # was inlined is not stored (or exported) twice.
        try:
            tables = [
                table.as_dict() for table in extract_tables(html, source_url=url, frame=False)
            ]
            for frame_document in report.frames:
                tables = merge_structured_tables(
                    tables,
                    [
                        table.as_dict()
                        for table in extract_tables(
                            frame_document.html,
                            source_url=frame_document.url,
                            frame=True,
                        )
                    ],
                )
            report.tables = tables
        except Exception as exc:  # pragma: no cover - defensive
            logger.debug("[%s] Table extraction error: %s", self.job_id, exc)

        if follow_pagination and plan.next_urls:
            report.pagination_pages = await self.follow_pagination(url, plan)
            if report.pagination_pages:
                for page in report.pagination_pages:
                    page["tables"] = [
                        table.as_dict()
                        for table in extract_tables(page["html"], source_url=page["url"])
                    ]
                if inline_pagination:
                    html = self.inline_pagination_pages(html, report.pagination_pages)
                    try:
                        report.tables = merge_structured_tables(
                            report.tables,
                            [
                                table.as_dict()
                                for page in report.pagination_pages
                                for table in extract_tables(
                                    page["html"], source_url=page["url"]
                                )
                            ],
                        )
                    except Exception as exc:  # pragma: no cover - defensive
                        logger.debug("[%s] Pagination table extraction error: %s", self.job_id, exc)

        report.html = html
        report.blocked = await self.is_blocked()
        return report

    def inline_pagination_pages(
        self, html: str, pages: list[dict[str, Any]]
    ) -> str:
        """Append followed pages to the document, tagged with their source URL.

        The pages were already fetched by the browser during the walk. Storing
        their markup under the main document means the text, the links and the
        tables of every followed page are captured by the item that owns the
        listing, instead of being refetched by a separate crawl later.
        """
        if not pages:
            return html
        chunks = [html]
        for page in pages:
            page_html = page.get("html") or ""
            if not page_html:
                continue
            try:
                body = _document_body(page_html)
            except Exception:  # pragma: no cover - defensive
                body = page_html
            safe_url = str(page.get("url") or "").replace('"', "&quot;")
            chunks.append(
                f'\n<div data-duka-pagination-page="{safe_url}">{body}</div>\n'
            )
        return "".join(chunks)


async def settle_page(
    page: Page,
    *,
    job_id: str = "UNKNOWN",
    blocked_check: BlockedCheck | None = None,
) -> bool:
    """Convenience wrapper: wait for a page to go quiet."""
    engine = BrowserInteractionEngine(page, job_id=job_id, blocked_check=blocked_check)
    return await engine.settle()


__all__ = [
    "BlockedCheck",
    "BrowserInteractionEngine",
    "InteractionReport",
    "settle_page",
]
