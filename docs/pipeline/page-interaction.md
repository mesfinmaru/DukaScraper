# Page interaction (frames, tables, pagination, AJAX, search)

The crawlers used to look at exactly one document: whatever HTML a request
returned. Real targets are not shaped like that. Listings are paginated, the
data lives in a table — often inside an `<iframe>` — and the page a plain fetch
sees is an empty shell that JavaScript fills in milliseconds later.

This capability closes those gaps without touching the anti-bot path: every
stage is additive, budgeted, and skipped while a bot challenge is live.

## What runs where

| Capability | Surface (HTTP) | Dark (Tor) | Deep (browser) | Parser |
|---|---|---|---|---|
| iframe / nested frames | fetch + inline (same-site, depth 2, ≤5 frames) | fetch + inline (≤2 frames, depth 1) | read from the live DOM, ≤25 frames | sees inlined content |
| table parsing | ✅ merged document | ✅ merged document | ✅ main + frames + followed pages | merges with its own extraction |
| pagination | next-page URLs re-admitted to the crawl queue | same, budget 1 page | follows pages in-browser and stores their content | — |
| AJAX settling | n/a (no JS) | n/a | ✅ network-idle + quiet-DOM + spinner check | — |
| load-more / infinite scroll | detected, not actionable | detected | ✅ clicked / scrolled, budgeted | — |
| search forms | detected, GET form reduces to a URL | detected | ✅ GET form navigated, JS form filled + Enter | — |

## How it is wired

* `app/services/page_interaction_service.py` — transport-agnostic half. Table
  grids (spans, grouped headers, nested tables), pagination detection
  (`rel=next`, labelled/numbered pagers, `?page=`, load-more, infinite-scroll),
  search-form detection and URL reduction, iframe discovery, and the async
  frame fetcher that inlines frame documents into their parent.
* `app/services/browser_interaction_service.py` — browser half used by the deep
  worker: AJAX settling, dynamic expansion, nested-frame collection, search
  submission, pagination walking. Takes a `blocked_check` callback and stops
  the moment the worker's own Cloudflare detector reports a challenge.
* `workers/common.enrich_http_page` — the HTTP workers' entry point.
* `LinkExtractionService.filter_links` drops `/page/2` as a non-content page.
  `extract_and_queue_children(..., pagination_urls=…)` therefore re-admits the
  URLs the detector actually found, still SSRF-guarded, same-domain checked and
  capped by `PAGE_INTERACTION_MAX_PAGES`.
* `CrawlResult` / `ParsedItemData` carry `structured_tables`, `frames_scraped`,
  `pagination`, `search_forms` and `interaction`; the parser merges the
  crawler's tables with its own (de-duplicated on headers + first row).

## Cloudflare safety

The deep worker skips the entire interaction pass when a challenge is active,
when the captured content is still the interstitial, or when the content came
from the Camoufox fallback (whose page is a different browser — interacting with
the Patchright tab would read the wrong page). During pagination and expansion
every step re-checks the challenge and aborts on the first sign of one.

## Budgets

All tunables live in `settings` and are overridable by environment variable; see
[environment-variables.md](../operations/environment-variables.md). Defaults:
3 extra listing pages, 25 frames (browser, 5 over HTTP), 3 expansion steps, 6 s
settle budget, 700 ms quiet window. Set `PAGE_INTERACTION_ENABLED=false` to turn
the whole pass off.

## Optional search interaction

Submitting a site's search box is opt-in, because crawling a search endpoint on
every page would be both surprising and expensive. Provide a query and the deep
worker drives the form:

```json
{ "job_params": { "search_query": "coffee prices" } }
```

`job_params.interaction_query` and `job_params.interaction.search_query` are
accepted as aliases. Without a query the forms are still detected and reported
(`search_forms` on the item), they are just not submitted.

## Tests

* `tests/unit/test_page_interaction_service.py` — spans, grouped headers, pager
  shapes, search-form reduction, frame discovery/merge/fetch.
* `tests/unit/test_browser_interaction_service.py` — settle, expansion,
  nested frames, search submission, pagination stop conditions, and the
  challenge short-circuit.
* `tests/unit/test_pagination_queueing.py` — pagination re-admission, table
  merge, and the Kafka schema plumbing.
