# System-wide verification report

Date: 2026-10-05
Scope: UI fixes + end-to-end verification of the running DukaScraper stack
Environment: local Docker stack (api, workers, postgres, kafka, minio, clickhouse,
elasticsearch, redis, tor, qdrant, ollama-embedding) healthy; Vite dev server on
`http://127.0.0.1:5173`.

## 1. Changes verified

| # | Change | File(s) | Verified by |
|---|--------|---------|-------------|
| 1 | API-unreachable message no longer points at a non-existent "Settings (top-right)" | `ui/src/api.ts` | code + build |
| 2 | Parsed items rows gained an icon that opens the item's parsed page | `ui/src/pages/JobDetail.tsx` | live click → Job Articles |
| 3 | Parsed sections render in full (removed `line-clamp-3`) | `ui/src/pages/JobArticles.tsx` | DOM: no `.line-clamp-3` |
| 4 | Analytics "By severity" card is a line graph | `ui/src/pages/Analytics.tsx`, `ui/src/components/SeverityTrendChart.tsx` | live render |
| 5 | Dashboard "Threat severity" card shows a % comparison line chart | `ui/src/pages/Dashboard.tsx`, `ui/src/components/SeverityTrendChart.tsx` | live render |
| 6 | "failed" counter in Site progress header has a retry icon that recrawls only failed sites as new jobs | `ui/src/pages/JobDetail.tsx` | live click → new job created |

## 2. Automated checks

| Check | Command | Result |
|-------|---------|--------|
| Backend unit + system suite | `.venv/Scripts/python.exe -m pytest tests/unit tests/system -q` | **753 passed** (69 s) |
| UI typecheck + production build | `cd ui && npm run build` | **success** |
| UI lint | `cd ui && npm run lint` | **0 errors** (38 pre-existing style warnings) |

## 3. Live end-to-end checks (real stack)

- **Dashboard** — renders; the new "Share by severity" line chart plots S1–S5
  (0–80 % axis). 152 jobs / 79 failed reconciled from the API.
- **Analytics** — "By severity" line chart plots S1–S5 with counts
  (192/11/24/13/0) and a 0–192 axis; flagged-content table loads 240 items.
- **Failed-site recrawl** — triggered `JOB1791169178715` against an invalid host;
  the Site progress header showed `1 failed` with an enabled retry button
  (aria-label "Recrawl 1 failed site as new job"). Clicking it showed
  "Requeued 1 failed site as new job." and created new job
  `JOB1791169254398` for the same URL (confirmed via `/api/v1/jobs/all`).
- **Parsed items** — job `JOB1791159505268` parsed-items table exposes an
  "Open parsed page" link (`#/jobs/.../articles?itemId=...`); clicking it opens
  the Job Articles page filtered to that item. Sections are not truncated.
- **Admin pages** — Users (6 rows), Storage (200 rows) render with no error
  banners.
- **Auth** — `POST /api/v1/auth/login` returns access/refresh tokens and the
  verified admin profile.

## 4. Capability coverage (from `tests/system/test_capability_matrix.py`, 36 tests)

- **Data types**: HTML, PDF, DOCX, and audio (crawl hand-off → `audio.requests`
  → transcribe worker → `crawl.raw` → `CrawlResult`). Audio is never converted
  inline.
- **Anti-bot**: HTTP 403 and Cloudflare markers trigger escalation; surface/dark
  re-publish as deep; deep worker recognises the Cloudflare challenge page and
  rotates stealth fingerprints.
- **Auto-login**: credential crypto round-trips; portal login steps execute with
  stored credentials; required-step failure fails login, optional-step failure is
  tolerated.
- **Auto-signup + email verification**: login path, new-signup path, already-
  registered fallback, anti-bot Q&A solving, 6-digit code / verification-link
  extraction, IMAP reader.
- **Amharic (`am`)**: text round-trip tests exist in the LLM batch runner, Groq
  batch, analysis queue, alert service and short-content tests.

## 5. Audio verification (both languages)

- transcribe-worker container: `healthy`, `TRANSCRIBE_ENABLED=True`,
  `TRANSCRIBE_MODEL=base`.
- The worker's real `transcribe_bytes` path was exercised inside the container
  with a generated WAV payload: it decoded via ffmpeg and ran faster-whisper
  successfully (Whisper auto-detected `en`). `audio/wav` and `audio/mpeg` content
  types both completed.
- Language is carried through `CrawlRequest → AudioTranscriptionRequest →
  CrawlResult`; Whisper auto-detects the spoken language, so both `en` and `am`
  audio flow through the same path.

**Limitation (not a failure):** the repository contains no Amharic speech
fixture, so real Amharic transcription *accuracy* was not measured here. Only
the pipeline, decode and language-detection paths were verified live.

## 6. Caveats

- The browser Preview tab is shared with the user and was also being navigated
  by hand during verification; a couple of hash routes changed mid-check. The
  checks above were each repeated with an explicit tab id.
- Failed jobs return `404` for `/api/v1/articles/job/{id}` when they produced no
  parsed items; the UI handles this (renders an empty state) but the browser
  console logs the 404. This is expected, not a regression.
