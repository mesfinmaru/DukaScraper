# Job outcome, partial-failure flagging and failed-site retry

Verified on the local Docker stack on 2026-10-10 against job
`JOB1791637596877` (topic discovery, English, **audio**, 58 sites).

## The report that started this

```
Status: Failed
Why it failed: No content was stored — every crawled page failed or was skipped
Site progress (58): 56 done, 2 failed
```

56 of 58 sites behaved exactly as asked. `crawl_log` showed 55
`datatype_filtered/skipped` (HTML pages in an audio-only crawl), 3
`language_mismatch/skipped` and 2 `http_404/failed`. The job was still marked
`failed` for the whole crawl, with a reason that neither explained the two
broken links nor mentioned the 56 sites that were skipped on purpose.

## 1. Partial success is `needs_review`, not `failed`

`complete_job_task` (`app/storage/postgres/client.py`) now decides a job's
terminal status from its **sites**, identically on both settle paths:

| sites | status |
|---|---|
| some failed, some completed/skipped | `needs_review` |
| something completed | `completed` |
| nothing failed, every site skipped on purpose (datatype/robots/language) | `skipped` |
| everything failed / nothing happened | `failed` |

The synthetic rows the settlement writes itself (`task_failed`,
`all_sites_failed`, `some_sites_failed`, `datatype_no_match`) are excluded from
those counts so a summary can never be read back as a site outcome.

The reason for a mixed result is now recorded and shown in the UI, instead of
the generic "no content was stored":

> `2 of 57 sites failed (http_404 ×2); 55 skipped — the requested audio content was not there`

Live result after a retry of the two broken links, read back through
`GET /api/v1/jobs/{id}` and rendered on the job page:

```
status : needs_review
reason : 2 of 57 sites failed (http_404 ×2); 55 skipped — the requested audio content was not there
UI     : badge "Needs review", "Needs review — check which sites failed",
         card "REVIEW FAILED SITES", Site progress 56 done / 2 failed
```

## 2. The retry actually retries

The failed-site button reported "Resubmitted 2 site(s)" eight times while the
two sites were never re-fetched: the messages were published **before** the job
was moved back to `running`, so the workers' "already finished" guard dropped
each one. That is why the two rows restarted their timer at 0 s and then sat
there — no `site_started`, no `fetching`, nothing.

`resubmit_job_sites` (`app/pipeline/main.py`) now **reserves the work first**
(`pg_client.reserve_job_tasks`: `active_tasks += n` and back to `running` in one
statement) and only then publishes, giving the slots back if a publish fails. The
retry also carries the job's own `datatype` instead of forcing `all`.

Live evidence (two new `http_404` rows after the click, job re-settled and
`active_tasks` back to 0):

| before fix | after fix |
|---|---|
| 8 resubmits, 0 new `crawl_log` rows, job stayed `failed` | 1 resubmit, 2 new `http_404` rows, job `needs_review` |

## 3. One reason row, not seventeen

Every late message that settled the already-failed job appended another
`all_sites_failed` row — 17 identical rows on this one job. Each summary is now
written as a single statement whose CTE deletes the previous summary, so the
reason always describes the current state.

## 4. Retry confirmation readable at a glance

`AutoDismissingNotice` (`ui/src/pages/JobDetail.tsx`) rendered its count-down as
a dim `text-emerald-300` chip on the dark card, which produced
"Started 2 crawls for the failed sites.less than 2s×". The count-down is now
plain text in the notice's own colour (`closes in 5s`, inheriting the tuned
`.msg-*` contrast in both themes) next to a `text-current` dismiss button.

## 5. Bug found by the datatype matrix: page-seeded crawls never recursed

`extract_and_queue_children` used the seed URL's whole path as the link-filter
`path_prefix`. For a page seed (`/amharic/index.html`) that keeps only URLs
"underneath a file name" — none — so a page-seeded crawl followed **no links at
all** and stopped at depth 0 whatever `max_depth` said. Fixed by scoping to the
seed's *directory*; `/index.html` seeds now fall back to the whole domain
instead of nothing. Regression tests: `tests/unit/test_recursive_seed_scope.py`.

## 6. Datatype × language × mode verification

Harness: `tmpout/e2e_datatype_matrix.py` (real API, workers, Kafka, Postgres,
parser and transcribe workers). Each combination gets its own fixture path and
a unique document/binary nonce so the dedup layer cannot answer for a previous
combination. `url` mode serves fixtures from the host
(`http://host.docker.internal:8099`) with `max_depth=2`; `topic` mode submits the
real `/jobs/discover` path on the surface network.

URL mode, latest job per combination — **9 PASS / 1 REVIEW**:

| datatype | en | am |
|---|---|---|
| html | PASS (2 items) | PASS (1 item) |
| pdf | PASS (`application/pdf` stored) | REVIEW — fixture PDF is Latin-only, so the `am` language gate keeps it out (extraction itself ran: `pdf_extracted/completed`) |
| document | PASS (DOCX stored) | PASS (DOCX stored) |
| audio | PASS (`audio_handoff/passed` → whisper ran) | PASS (same) |
| all | PASS (html + pdf + docx + audio links all followed from one seed) | PASS (html + am DOCX; the Latin PDF is rejected by the language gate) |

Topic mode (surface/DDG, `search://surface/amharic audio datasets`): the job
discovered and crawled 14 sites (`valid_content/completed` ×14), hit 1
`browser_render/failed` and 1 `http_404/failed`, and settled as
`needs_review` with a `some_sites_failed` summary — the partial-failure path in
action on real pages.

### Findings left unchanged (they are product decisions, not defects)

* **The `am` language gate rejects any page whose visible text mixes Ethiopic
  and Latin letters.** `filter_language` (`app/language/language_filter.py`)
  returns `language_mismatch` as soon as `latin_letters > 0 and
  ethiopic_letters > 0`, and the module-level note deliberately keeps a few
  Amharic words inside an English page out. The consequence is that real
  Amharic pages with English navigation ("PDF", brand names, links) are
  filtered out. This is pinned by `tests/unit/test_strict_language_filtering.py`,
  so it was reported rather than changed unilaterally.
* **Audio storage needs a real speech clip.** The matrix WAV is a tone, so
  whisper produced no usable text and the transcribe worker logged
  `transcript language mismatch: requested=en, detected=unknown`. The handoff,
  download, Whisper run and settlement all executed; only storage needs speech
  to exercise.

### Not verified

* No live browser/CDP run for frame, table and pagination harvesting
  (`docs/pipeline/page-interaction.md`); the local stack could not be pointed at
  a real Cloudflare-protected target in this session.
* Topic mode was run once (English/html); the remaining topic combinations were
  not run to completion inside the session budget.
* The Docker host hit intermittent DNS/`docker exec` stalls during the last
  stages of the matrix, so a few queries were retried.
