# How DukaScraper Actually Works — Derived from Code, Not README

Every statement below was read out of the source in this checkout. File paths are
given so each claim can be checked. Where behaviour is surprising, the "why" is
usually written in the code's own comments and is repeated here.

---

## 1. The moving parts (from `docker-compose.yml`)

| Container | Role | Ports |
|---|---|---|
| `duka-api` | FastAPI app (`app/main.py`). Serves REST + WebSockets, owns the **watchdog**, the **durable task dispatcher**, the Redis→WS listener and the `/grafana` `/prometheus` proxies. | 8000 |
| `surface-worker` | HTTP crawler (httpx). Fast path; escalates to DEEP on blocks. | /health 8080 |
| `deep-worker` | Browser crawler (Patchright/Chromium + Camoufox fallback, Xvfb headful). | /health 8080 |
| `dark-worker` | Tor crawler (httpx over SOCKS5 → `tor:9050`). | /health 8080 |
| `discovery-worker` | Turns a topic/query into seed URLs. | /health 8080 |
| `parser-worker` | `crawl.raw` → clean text/metadata → `crawl.parsed`. | /health 8080 |
| `transcribe-worker` | Audio → text (faster-whisper). | /health 8080 |
| `llm-worker` | Intelligence classification of parsed items (hosted Groq or Ollama), RAG. | /health 8080 |
| `exporter-worker` | Elasticsearch + ClickHouse + MinIO exports. | /health 8080 |
| `kafka`, `kafka-2`, `kafka-3` | 3-broker KRaft cluster, replication factor 3. | 9092/29092 … |
| `kafka-topics-init` | Creates the 6 topics with fixed partitions/replication. | — |
| `postgres` | `duka_system` (control plane). Schema from `database/postgres/01_duka_system.sql`. | 5432 |
| `redis` | Pub/sub for job events, job log/stage history, URL dedup, robots politeness. | 6379 |
| `minio` | `duka-raw-data`, `duka-parsed-data`, `duka-exports`. | 9000/9001 |
| `elasticsearch` + `kibana` | `duka_articles` keyword index. | 9200 / 5601 |
| `clickhouse` | `duka_scraper`: analytics + intelligence tables. | 8123 |
| `qdrant` + `ollama-embedding` | Embeddings (`bge-m3`, 1024-dim) for RAG and semantic search. | 6333 / 11435 |
| `tor` | SOCKS5 proxy for dark web. | 9050 |
| `prometheus`, `alertmanager`, `grafana`, `pgadmin`, `kafka-ui` | Observability. | 9090 / 9093 / 3000 / 5050 / 8088 |

### Topics (`app/pipeline/topics/topics.py`, created by `kafka-topics-init`)

```
crawl.requests      API → surface/deep/dark          (10 partitions, RF 3)
crawl.raw           crawl worker/transcribe → parser (10 partitions, RF 3)
crawl.parsed        parser/deep → outbox → ES/exporter/LLM (10 partitions, RF 3)
search.requests     API → discovery-worker           (5 partitions, RF 3)
audio.requests      crawl worker → transcribe-worker (3 partitions, RF 3)
crawl.requests.dlq  terminal crawl failures          (5 partitions, RF 3)
```

There is **no** `crawl.requests.retry` topic: escalation re-publishes onto
`crawl.requests` itself with `retry_count` bumped and a hard cap
(`MAX_RETRY_COUNT = 3` in the surface worker).

### Which store holds what

| Store | Contents |
|---|---|
| Postgres `duka_system` | `users`, `auth_sessions`, `jobs`, **`job_tasks` (durable ledger)**, `parsed_items`, `crawl_log`, `content_fingerprints`, `exports`, `alerts` + `alert_reads` (per-user read state) + `alert_jobs` (which jobs raised a shared threat card), credentials, discovered external links, model evaluations |
| MinIO raw | original payloads (HTML markup, the real PDF/DOCX/audio bytes) |
| MinIO parsed | the extracted JSON (`ParsedItemData`: text, sections, tables, quality…) |
| MinIO exports | per-item csv/json/parquet under `<site>/<job>/<item>.<fmt>` |
| Elasticsearch | `duka_articles` — keyword search over `extracted_text`/`title` |
| ClickHouse | `crawler_performance`, `scraped_analytics`, `intelligence_analytics`, `intelligence_entities`, `model_evaluations` |
| Qdrant | article embeddings (RAG context + `/articles/search/semantic`) |
| Redis | `duka:job_updates` pub/sub, `duka:job_logs:*`, `duka:job_stages:*` (7-day TTL, 500 lines), `crawl:bloom:<job>` |

---

## 2. API process startup (`app/main.py::lifespan`)

1. Connect Postgres; if `INITIAL_ADMIN_*` are set, `ensure_initial_admin()` creates the bootstrap admin (idempotent).
2. Start the Kafka producer, then a **background reconnector loop** (`_keep_kafka_connected`) that keeps retrying every 2 s while broken and every 30 s when healthy — so a slow broker never permanently disables submissions.
3. `start_job_task_dispatcher()` — the Postgres outbox → Kafka pump.
4. Connect MinIO, ClickHouse; connect Elasticsearch (30 retries) and create the `duka_articles` index.
5. `start_job_updates_listener()` — Redis pub/sub fan-out to WebSockets.
6. `start_job_watchdog()` — fails jobs with no activity for `JOB_STALE_JOB_SECONDS` (1800 s).
7. `start_infra_monitor()` — pushes dependency outages into the alert feed.

Endpoints: `/` (metadata), `/health` (**liveness** — always `200`, reports a `services` snapshot), `/ready` (**readiness** — `503` unless every dependency is up), `/metrics` (Prometheus text). Grafana and Prometheus are mounted at the *root* (`/grafana`, `/prometheus`) because Grafana generates asset/WS URLs from its own `root_url` (`GF_SERVER_SERVE_FROM_SUB_PATH=true`); a deeper prefix makes Grafana 404 its own assets inside the frame.

---

## 3. Job lifecycle — the nine stages

### Stage 0 — Auth
`app/security/auth.py`: Argon2 (`pwdlib`) password hashes; JWT HS256 access (`ACCESS_TOKEN_EXPIRE_MINUTES=30`) + refresh (`REFRESH_TOKEN_EXPIRE_DAYS=7`) with claims `sub`, `role`, `sid`, `typ`. Every session is a DB row (`auth_sessions`) so logout/`revoke_all_auth_sessions` really invalidates tokens. OTP + email-verification + password-reset flows live in `app/api/routes/auth.py`. Ownership is enforced everywhere via `ensure_owner_or_admin`; storage/search are scoped by the caller's job ids (`app/security/scope.py`).

### Stage 1 — Submission (`app/api/routes/jobs.py` → `app/pipeline/main.py`)
Three doors, one shape:

* `POST /api/v1/jobs/trigger` — `ScrapeRequest{url, language, datatype, worker_override, max_depth, recursive_config, job_params}`
* `POST /api/v1/jobs/discover` — `DiscoverRequest{query, network ∈ surface|deep|dark|all, max_results, engines, max_depth}`
* `POST /api/v1/jobs/batch` — up to 500 URLs + login/signup permissions

Common preflight in `_require_outbound_internet()`: TCP probes (`1.1.1.1:443`, `8.8.8.8:443`, `9.9.9.9:443`, 3 s timeout, 15 s result cache) — all must fail to reject with a **503 "No internet connection detected"**. This exists because without it the job would be persisted, published, and then spin `running` for 30 minutes until the watchdog failed it.

Then, for a URL crawl:
1. `assign_worker_with_reason(url, worker_override)` (rules engine, §4).
2. `job_params` containing `auto_signup` / `allow_login` / `allow_signup` / `credentials` **force `deep`** regardless of the rules — only the browser worker can do Patchright form automation.
3. `pg_client.ensure_user()` — the JWT's `sub` is normalized to 8 chars and upserted.
4. **Duplicate guard** — `get_active_job_for_url()`: a queued/running job for the same URL+user returns the existing job with `duplicate: true` instead of starting a second crawl.
5. `recursive_config` gets `seed_url=url` and `same_domain_only=True` injected.
6. `create_job_with_task(...)` inserts the `jobs` row **and** the first `job_tasks` row in one transaction; then `update_job_status(..., "running")`.

For a topic crawl the job's `url` is the synthetic marker `search://<network>/<query>` — that is deliberate, so the UI shows it came from discovery, and the duplicate guard works per query.

### Stage 2 — Durable enqueue + publish (`app/services/job_task_queue.py`)
`enqueue_job_task()` writes the `job_tasks` row **before** publishing:

* `task_id` = uuid4 (reused if the caller already has one)
* `worker_type` = assigned worker (or `discovery`/`transcribe` inferred from the topic)
* `dedupe_key` = `child:<job>:<topic>:<url>` for children, `item:<worker>:<item_id>` otherwise
* the insert bumps `jobs.active_tasks` and resurrects a terminal job back to `running`
* then it publishes to Kafka and marks the row `queued`; **a Kafka failure is not fatal** — the row stays for the dispatcher

This is the single most important mechanism in the system: **Kafka is the fast path, Postgres is the source of truth.**

### Stage 3 — Worker claim and ownership
All three crawl workers consume **the same topic in separate consumer groups** (`surface-group`, `deep-group`, `dark-group`), so every message is delivered to all three. Two guards make that safe (`workers/common.py`):

* `owns_message()` — only the worker whose `worker_type` matches the message may settle the task. Without it one message was settled up to 3× and the job could close while pages were in flight.
* `claim_durable_task_from_message()` — `claim_durable_job_task(task_id, worker_type, lease)` takes a uuid **lease token** (`JOB_TASK_LEASE_SECONDS=900`), only from `pending`/`queued`, or from a `running` row whose lease expired. A heartbeat task renews it every `lease/3` seconds.

Workers then do a second idempotency check: if the job is already `completed`/`failed`/`skipped`, skip the message without re-fetching (matters because `auto_offset_reset="earliest"` replays everything after a restart).

Pause gate: `wait_while_paused(job_id)` **waits** rather than dropping the message, polling every 2 s — so resuming continues exactly where it stopped and no page is lost.

### Stage 4 — Crawl (three implementations, one contract)

Every crawl worker, for one message:

1. `site_started` stage event (per-site timeline in the UI).
2. `ContentIngestionService.classify_url()` — PDF/DOCX/audio leave the HTML path immediately (§6).
3. Robots/politeness check via Redis (`PolitenessService`) — a disallowed page is logged `robots_disallowed/skipped` and **does not** fail the job.
4. Fetch.
5. Escalation check (`check_escalation`) — surface only.
6. Language validation (`PageValidationService` / `filter_language`).
7. Link extraction + child queuing (§7).
8. Datatype enforcement (§6).
9. Fingerprint + dedup bookkeeping (§8).
10. Publish `CrawlResult` on `crawl.raw`, `record_crawl_log(...)`, stages `parsing` → `site_finished`.

**surface** (`workers/surface-worker/main.py`): httpx with `fetch_with_agent_rotation` (3 attempts), a rule-based proxy picker (`am` language prefers `africa/local/eu` proxies, otherwise round-robin), then an HTTP interaction pass (`enrich_http_page`) that **inlines same-site iframes** by re-fetching them, extracts tables, detects pagination and search forms. HTML over 500 KB is truncated before Kafka (`MessageSizeTooLargeError` guard).

**deep** (`workers/deep-worker/main.py`): `DeepWorker.process_job()` with dual-stage navigation (`commit` then `domcontentloaded`), a thin-HTML retry loop (`< 500 B` → retry once with a fresh page), Cloudflare Turnstile detection/solving, Camoufox fallback for challenges it cannot pass, HTTP interstitial ("Continue") clearing, portal configs (`configs/domains/*.json` + `app/services/portal_handler.py`), auto-login and full auto-signup with email verification, then **parses inline, bypassing parser-worker** (it uses `rendered_text` from `document.body.innerText` when it is richer than the HTML extraction), creates the `parsed_items` row itself, writes the raw HTML to `duka-raw-data` and the parsed JSON to `duka-parsed-data`, and hands off to the **outbox** on `crawl.parsed` (`PRODUCE_TOPIC = settings.crawl_parsed_topic`, `worker_type="outbox"`). Only its non-HTML payloads go to `crawl.raw` for the parser (`CRAWL_RAW_TOPIC`, `worker_type="parser"`). It also fails a job if a **requested** signup failed (so a registration form is never stored as content) unless the site simply has no signup form.

**dark** (`workers/dark-worker/main.py`): one persistent `httpx.AsyncClient` over `socks5h://tor:9050` with retries and a 20 MB response cap; same escalation/validation/recursion contract.

### Stage 5 — Escalation (surface → deep)
`check_escalation(status_code, html, "surface")` fires on HTTP `401/403/407/429/451`, on real auth/challenge **HTML elements** (`<form>` + password input, `cf-chl`/`challenge-platform`/`hcaptcha`/`recaptcha` script or iframe, PerimeterX/DataDome/Akamai/Imperva markers), or on an empty SPA shell (`<div id="root"></div>`). On success the site is re-published as a `CrawlRequest` with `worker_type="deep"`, `retry_count+1`, `task_id=None`, and `parent_task_id` kept for lineage; the surface worker then returns **without** publishing a partial result. When `retry_count >= 3` the site is closed as `escalation_exhausted/failed` instead of spinning forever.

### Stage 6 — Parse (`workers/parser-worker/main.py`)
`parse_message()` runs the shared Amharic-aware cleaner (`plain_text=True` for non-HTML, so short transcripts are not filtered away), detects language via `filter_language` (raises `LanguageMismatchError` on mismatch of a concrete request), dedups (Tier 2 exact hash + Tier 3 SimHash), extracts title (og/twitter/`<title>`/h1), publish date (metadata + 5 date patterns incl. Ethiopic month names), heading-based `sections`, structured tables (merging whatever the crawler already found), and a `score_text_quality` score.

Status assignment:
* `failed` when `status_code >= 400` and no text
* `needs_review` when quality `< 0.35` or `structure_valid` is false (banner leakage: `{{`, `[edit`, `ለማስተኛል`)
* otherwise `completed`

It then:
1. creates the `parsed_items` row (keeping the crawler's `item_id`),
2. stores the parsed JSON in `duka-parsed-data` under `<site>/<job>_<item>.json`,
3. stores the raw markup **only if the crawler did not already archive the original** — overwriting an archived PDF with its extracted text would destroy the only copy,
4. hands the task to the next durable stage.

### Stage 7 — Durable handoff & the outbox
`handoff_durable_task()` **advances the same `job_tasks` row** to the next stage (`advance_durable_job_task`: new topic/worker/payload, back to `pending`, lease cleared) and publishes. For crawl workers this targets `worker_type="parser"` (on `crawl.raw`), so the parser owns the row and settles it. For the parser — and for the deep worker's inline-parsed HTML — the target is `worker_type="outbox"`, for which `handoff_durable_task` **returns without publishing**: the API's dispatcher (`job_task_queue._dispatch_loop`) then claims the outbox row, publishes it to `crawl.parsed`, and completes the task. That makes the parsed→downstream hop crash-safe even if the producing worker dies mid-handoff.

The dispatcher also requeues work whose lease expired (`attempts < 5` → `pending`) and fails tasks that exhausted the 5-attempt recovery limit.

### Stage 8 — Export & intelligence (fan-out consumers)
* **exporter-worker**: `ParsedItem` → Elasticsearch (`duka_articles`, `id=item_id`), `mark_item_exported`, ClickHouse `scraped_analytics`; batches (default 100 items / 60 s) are written to MinIO `duka-exports` as per-item files and one `exports` row per batch. It deliberately does **not** re-upload the parsed object — the producing tier owns that key (`parser-worker`, or the deep worker for rendered HTML) and its payload is richer.
* **llm-worker**: consumes `crawl.parsed`, decodes, and **enqueues into a durable Postgres queue** (`app/services/llm_analysis_queue.py`); the Kafka offset is committed immediately so a crash loses nothing. `run_analysis_batches` then does the slow work: optional RAG retrieval (Qdrant + `bge-m3`, current item excluded, score threshold `0.35`), category-anchor hints, LLM call with retries/backoff and truncation detection, then persists `IntelligenceAnalytics` to ClickHouse (ReplacingMergeTree + deterministic ids → re-delivery safe), stores the prompt snapshot in MinIO, marks `intelligence_processed`, and — on a **new, escalated, or first-sighted-by-this-job** high-severity finding — writes an alert and sends one email (`_maybe_raise_alert`). Threat cards are keyed on the **site** (`alerts` carries a partial unique index on `url WHERE alert_type='threat'`), so two jobs finding the same page share one card that counts the extra sighting and clears its read markers instead of appending a duplicate; `alert_jobs` keeps that shared card visible to every job that raised it. That email goes to the job's owner **and** every active admin (de-duplicated), while system incidents — crashes via `record_crash_alert`, dependency outages via the infra monitor, failed exports via `update_export_status` — are administrator-only. Provider failures are classified as retry vs terminal (`_looks_transient` / `_classify_llm_error`).

### Stage 9 — Settlement (the single source of truth)
`complete_job_task()` runs in one transaction. It flips the `job_tasks` row to `completed`/`failed` (lease-checked), decrements `jobs.active_tasks`, and — **only when the counter reaches zero and the job is still `pending`/`running`/`needs_review`** — decides the terminal status from the job's **site outcomes** using `_SETTLE_STATUS_CASE`:

| Situation | Terminal status |
|---|---|
| ≥1 site `failed` **and** ≥1 site `completed`/`skipped` | `needs_review` |
| ≥1 site `completed` | `completed` |
| ≥1 site `skipped`, none `failed` | `skipped` |
| otherwise | `failed` |

`_SITE_OUTCOME_SQL` explicitly excludes the settlement's own synthetic rows (`task_failed`, `all_sites_failed`, `some_sites_failed`, `datatype_no_match`) so they can never be read back as site outcomes. Exactly **one** human-readable reason row is written, using a `DELETE…CTE` + `INSERT` so repeated late settlements replace rather than stack (the previous plain INSERT produced 17 duplicate `all_sites_failed` rows on one live job):

* `skipped` → `_describe_filtered_result` ("No *audio* content was found — the 55 pages this crawl reached held *html* instead…")
* `needs_review` → `_describe_mixed_result` ("2 of 57 sites failed (http_404 ×2); 55 skipped — the requested audio content was not there")
* `failed` → `_describe_empty_result`, which branches on what was actually attempted: audio handoff without transcript, document extraction that produced nothing, unsolved anti-bot challenge, failed login/signup, registration required, every request failed.

A `job_status` event is published on every terminal transition (Redis → WebSocket).

---

## 4. Worker assignment rules (`app/common/constants/worker_assignment.py`)

Priority chain, first match wins:

1. explicit `worker_override`
2. `.onion` / `.i2p` / `.loki` / `.zeronet` → **dark**
3. known WAF/CDN-protected domains (shopify, nike, ticketmaster, banks…) → **deep**
4. auth/JS-heavy platform whitelist (linkedin, facebook, x, instagram, tiktok, github, youtube, aws/azure/gcp consoles…) → **deep**
5. Ethiopian gov/telecom domains (`*.gov.et`, ethiotelecom, safaricom) → **deep**
6. curated Ethiopian surface-safe domains (news: ena.et, fanabc, addisstandard…; academic: aau/astu/haramaya/mu/bdu…) → **surface**
7. URL path heuristics (`/login`, `/signup`, `/auth`, `/admin`, `/checkout`, `/sso`, `/oauth`, `/portal`…) → **deep** — *only for unknown domains*
8. query-param heuristics (`oauth`, `sso`, `token`, `access_token`, `redirect_uri`…) → **deep** — same restriction
9. `*.et` fallback → **surface**
10. default → **surface**

Domain classification deliberately runs **before** path heuristics so `fanabc.com/login` stays on surface instead of being dragged to deep.

---

## 5. Real-time UI (Redis → WebSocket)

`app/common/job_events.py` is the backbone. `publish_job_stage` / `publish_job_log` / `publish_job_event` publish to `duka:job_updates` **and** push to capped, 7-day-TTL Redis lists so a client that opens a finished job still gets the full timeline.

A `JobLogRelayHandler` is installed in every worker process: any log record containing `[JOBxxxxx]` (or emitted while a context var is set by `set_current_job_id`) becomes a live console line for that job.

`app/api/websocket/job_status.py` exposes:
* `WS /api/v1/ws/jobs/{job_id}` — per-job stream; sends `connected`, `initial_status`, then replays stored stage+log history, then live events.
* `WS /api/v1/ws/jobs?token=…&user_id=…` — job feed; JWT **and** DB session are validated, and scope is owner-or-admin.

Fallback: if Redis is down, publishing is a silent no-op and the UI's periodic REST refresh (`ui/src/useAutoRefresh.ts`) carries on.

The UI pages map 1:1 to the API surface (`ui/src/App.tsx`): Dashboard, NewCrawl, Jobs, JobDetail, JobArticles, Search, Storage, Analytics, Alerts, Monitoring (admin), Users (admin), plus login/OTP/verify-email/forgot-password outside the shell.

---

## 6. Scenario playbook — datatypes and non-HTML content

`ContentIngestionService.classify_url()` (extension) and `kind_from_response()` (Content-Type / magic bytes) decide:

* `pdf` → `pypdf` text; `document` (docx/odt/rtf/doc) → `python-docx`; `audio` → **handed off** to `audio.requests`.
* Anything in `NON_CONTENT_EXTENSIONS` (images, scripts, archives, fonts, video) → `OTHER` and is not fetched as content.

Two rules matter:

1. **A URL that lies is re-routed.** `arxiv.org/pdf/1706.03762` has no extension, classified as HTML, but the server says `application/pdf`, so the surface worker re-routes to ingestion and stores the real bytes. Only PDF/DOCX/AUDIO are re-routed; `OTHER` stays on the HTML path (an unrecognised type is more often an odd page header than a document).
2. **`datatype` restricts capture, not traversal.** `accepts_datatype()` gates storing: for an audio-only crawl an HTML page is logged `datatype_filtered/skipped` but is still walked for audio links. And `should_skip_html_language_mismatch()` means an HTML page with the "wrong" language is *only* skipped when HTML is itself a wanted kind — so an Amharic-audio crawl is not blocked by English navigation.

Ingestion uses deliberately **non-browser** headers (`DukaScraper/1.0 …`) because a spoofed Chrome UA against httpx's TLS fingerprint gets a hard 403 from strict CDNs (w3.org: 403 with the fake UA, 200 without).

### Audio path in detail
Crawl worker → `hand_off_audio()` → `enqueue_job_task(topic=audio.requests, worker_type="transcribe", dedupe_key="audio:<item>")` (the slot is registered **before** publishing, so the job cannot complete while a transcription is pending) → transcribe-worker fetches (or reuses the archived object), decodes to 16 kHz PCM, runs Whisper, applies the language filter, emits a normal `CrawlResult(content_kind="audio")` to `crawl.raw`, records `audio_transcribed/completed` (without this row the finalizer saw no `completed` site and reported every transcribed job as failed). A failed transcription records a failure and settles the slot — it never fails the job.

---

## 7. Scenario playbook — recursion

`extract_and_queue_children()` (`app/services/recursive_crawl_service.py`) is shared by all three workers:

1. Stop when `depth >= max_depth` or `enable_extraction` is false.
2. Extract links (`LinkExtractionService`), then filter: allow-patterns, skip-domains, `same_domain_only` (against the **seed**, not the current page), and a **path prefix derived from the seed's directory**. A page seed like `/amharic/index.html` scopes to `/amharic` — using the file path itself as prefix kept nothing, which is why `max_depth` used to be silently ignored for page seeds.
3. Datatype scoping: only links whose extension matches are followed; GitHub `blob` audio URLs are rewritten to `raw.githubusercontent.com`.
4. **Pagination re-admission**: next-page URLs found by the interaction pass (which the generic filter would drop as non-content) are added back, still same-domain-checked and SSRF-guarded, capped by `PAGE_INTERACTION_MAX_PAGES`.
5. Redis dedup per job (`crawl:bloom:<job>`, RedisBloom with SET fallback, fails open), then `assign_worker(link)` per child and `enqueue_job_task` with `depth+1`, `parent_url`, `parent_task_id`, and inherited auth job params (`AUTH_JOB_PARAM_KEYS`) so auto-login works when the crawl *reaches* a login page deeper in the tree.
6. The Bloom key gets a TTL once the final level is reached.

---

## 8. Scenario playbook — deduplication (3 tiers)

| Tier | Mechanism | Where |
|---|---|---|
| 1 | URL visited set (normalized URL) | Redis `crawl:bloom:<job>` |
| 2 | exact content hash | Postgres `content_fingerprints.content_fingerprint` |
| 3 | near-duplicate SimHash, Hamming distance ≤ `DEDUP_SIMHASH_THRESHOLD` (5) | Postgres |

Fingerprints are written by the crawl worker **and** re-checked by the parser (a match on the worker's own `item_id` is not a duplicate — it is the item being created). `DEDUP_STALE_HOURS=24` makes older content eligible to be re-fetched. `GET /jobs/{id}/dedup/stats`, `/dedup/{item_id}/duplicates` and `/dedup/check` expose the result; `duplicate_of`/`duplicate_type` are stored on the fingerprint row.

---

## 9. Scenario playbook — auth, signup, portals, challenges

For a job with `allow_login`/`allow_signup`/`credentials` (forced to deep):

1. An explicitly selected `credential_email` is decrypted; otherwise the most recent stored credential for the domain is reused; otherwise (`allow_signup`) a synthetic identity `dukaXXXXX` / `Duka@12345` is generated with the **plain seed Gmail inbox** as the verification address.
2. Auth work only runs on a real auth page (`input[type=password]` in the DOM or an auth-shaped URL) — this gating is what stopped every page of a crawl from announcing "logging in".
3. `handle_login` fills username/password selectors and submits. `auto_signup_handler.py` (2k lines) covers signup forms, email verification via Gmail OAuth2 or IMAP, and success/failure classification; a successful signup is persisted to `credential_usage` so the next crawl logs in instead.
4. Portal configs (`configs/domains/aau_student_portal.json`, bank/github/facebook/… ) drive portal-specific extraction into `portal_structured_data`.

Cloudflare handling in the deep worker: `_is_cloudflare_challenge`, `_turnstile_state`, `_click_turnstile_widget`, `_poll_turnstile_token`, then the **Camoufox** fallback (headful Firefox over Xvfb, per-profile deterministic locale/timezone, optional geoip, WebGL config, semaphore-limited to `DEEP_MAX_CONCURRENT_CAMOUFOX=2` because two concurrent full browsers exhaust a 7.6 GB container). If the captured HTML still carries the challenge runtime (`_cf_chl_opt` / `challenges.cloudflare.com`) the page is **failed**, never stored as content — with a structural (locale-independent) signal taking precedence over the English title veto, because a localized interstitial ("Nur einen Moment…") once slipped through as a completed item. Note that the browsers' timezone is not cosmetic: a Windows/en-US fingerprint reporting a UTC clock is exactly the combination Cloudflare's managed challenge never lets through.

---

## 10. Scenario playbook — pause / resume / cancel / retry / resubmit

| Action | Code | Effect |
|---|---|---|
| `POST /jobs/{id}/pause` | `pause_job` | `paused`. In-flight pages finish and are kept; workers block on `wait_while_paused` before the next message. |
| `POST /jobs/{id}/resume` | `resume_job` | Back to `running`; blocked workers continue from the same point. |
| `POST /jobs/{id}/cancel` | `cancel_job` | Terminal jobs are rejected with 409; otherwise the job and its data are removed. |
| `POST /jobs/{id}/retry` | route → `fail_job` + `submit_crawl_job` | Allowed only for `running`/`pending`/`failed`. A stuck `running` job is failed first, then a **new** job is submitted for the same URL. |
| `POST /jobs/{id}/resubmit-failed` | `resubmit_job_sites` | The failed-sites button. `reserve_job_tasks()` sets the job back to `running` **and** `active_tasks += n` in one statement **before** publishing, then re-publishes each URL as a `CrawlRequest` carrying the **same `job_id`** and the job's own `datatype`. If nothing was published the slots are handed straight back (503); a partial publish releases the remainder. Reserving first closes the race where a consumer picked the message up while the job was still terminal and dropped the site as finished. |

The distinction matters: `/retry` creates a new job, `/resubmit-failed` keeps the same job and its site history.

---

## 11. Failure matrix — what breaks, what happens

| Failure | Handling |
|---|---|
| Broker down at submission | 503 with a retryable message; producer reconnects in the background. Task row could not be published → stays in the outbox, dispatcher publishes it later. |
| No internet on the crawler | 503 preflight, nothing persisted. |
| Worker OOM/killed | Lease (`900 s`) expires → dispatcher requeues (until `attempts >= 5`, then the task is failed) ; the **watchdog** fails the job after 1800 s of no activity. |
| One page throws | `process_message_safely` catches, calls `fail_job_from_message` and settles the task with `failed=True`; sibling sites keep running. The final job status comes from the site mix. |
| Every page of a recursive job fails | Job `failed` with a generated reason naming the actual failures. |
| Most pages skipped on purpose, a few 404 | `needs_review` with "2 of 57 sites failed (http_404 ×2); 55 skipped …". |
| Page language ≠ requested | `skipped` when HTML is wanted; traversal continues for restricted datatypes. |
| Duplicate content | `duplicate_content/skipped` — per-item bookkeeping, not a job failure. |
| Redis down | Events/logs silently dropped; UI falls back to polling. Dedup fails **open**. |
| ClickHouse/ES down | Crawl continues; metrics/indexing errors are logged per item, never fatal. |
| LLM provider rate-limited | Item stays unprocessed, queue retries with backoff; transient vs terminal classified. |
| LLM/embeddings/vector DB unavailable | Worker degrades: RAG disabled, `/articles/search/semantic` returns 503; analysis falls back / retries. |
| Audio transcribed but empty | Job reason says so explicitly instead of "No pages were stored". |

---

## 12. Config knobs worth knowing (`app/common/config/settings.py`)

| Setting | Default | Meaning |
|---|---|---|
| `SURFACE_MAX_CONCURRENT_TASKS` | 50 | surface semaphore |
| `DEEP_MAX_CONCURRENT_JOBS` / `DEEP_MAX_CONCURRENT_CAMOUFOX` | 5 / 2 | browser concurrency; Camoufox cap protects memory |
| `DEEP_MESSAGE_BUDGET_SECONDS` | 240 | hard wall-clock per crawl message |
| `DARK_MAX_CONCURRENT_TASKS` / `DARK_MAX_RESPONSE_BYTES` | 10 / 20 MB | Tor concurrency and cap |
| `JOB_TASK_LEASE_SECONDS` / `MAX_ATTEMPTS` / `RESEND_AFTER` / `DISPATCH_INTERVAL` | 900 / 5 / 30 / 2 | durable ledger timing |
| `JOB_STALE_JOB_SECONDS` / `JOB_WATCHDOG_INTERVAL_SECONDS` | 1800 / 60 | watchdog |
| `DEDUP_ENABLED` / `DEDUP_SIMHASH_THRESHOLD` / `DEDUP_STALE_HOURS` | true / 5 / 24 | dedup |
| `DEDUP_SIMHASH_THRESHOLD` 3 = strict, 5 = balanced, 7 = relaxed | | |
| `CRAWL_MAX_DEPTH` / `CRAWL_MAX_LINKS_PER_PAGE` | 10 / 25 | recursion |
| `PAGE_INTERACTION_*` | enabled, 3 pages, 25 frames, depth 3, 6 s settle, 700 ms quiet, 3 expansions, 500 rows | interaction pass |
| `INGESTION_MAX_PAYLOAD_BYTES` / `TRANSCRIBE_MAX_PAYLOAD_BYTES` | 25 MB / 100 MB | OOM guards |
| `TRANSCRIBE_MODEL` | `base` | faster-whisper |
| `CONNECTIVITY_*` | enabled, 3 targets, 3 s, 15 s cache | preflight |
| `OBEY_ROBOTS_TXT` | false | politeness is opt-in |

---

## 13. The five invariants that keep this correct

If you change anything here, change it against these:

1. **A task exists in Postgres before it exists in Kafka**, and only a lease holder may settle it. (`job_task_queue`, `claim/advance/complete_durable_job_task`)
2. **Only the assigned worker settles a message**, even though three consumer groups receive it. (`owns_message`)
3. **A job's terminal status is a function of its sites, not of any single message**, and settlement rows are excluded from that reading. (`_SETTLE_STATUS_CASE`, `_SITE_OUTCOME_SQL`, `complete_job_task`)
4. **One reason row per job, rewritten atomically.** (`DELETE … CTE` + `INSERT`)
5. **Per-item failure never means job failure**, and `datatype`/language filtering must never silently become a failure. (`record_crawl_log` + `_describe_*`)
