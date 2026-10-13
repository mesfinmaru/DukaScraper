# Depth-1 seed crawl of scrapingcourse.com — evidence and open gaps

Harness: `tmpout/sc_seed_depth1.py` (trigger + wait), `tmpout/sc_seed_adjudicate.py`
(per-URL verdict from stored artifacts), `tmpout/sc_challenge_matrix.py` (per-challenge).

## What the seed crawl is asked to do

One job, seed `https://www.scrapingcourse.com`, `max_depth=1`, generic job params
(`allow_login`, demo credentials). The crawler must discover the 12 published
challenges by itself through link extraction and clear each one.

## Run A — JOB1791757093477 (before the login fix), seed `/`, depth 1

| URL | verdict | stored |
|---|---|---|
| `/` | PASS | 1032 chars |
| `/cloudflare-challenge` | PASS | 120 chars, "You bypassed the Cloudflare challenge! :D" |
| `/button-click`, `/infinite-scrolling`, `/pagination`, `/table-parsing` | PASS | 397–452 chars |
| `/ecommerce/` | FAIL | skipped `duplicate_content` (deduped against an item from an earlier job) |
| `/javascript-rendering` | FAIL | `needs_review/insufficient_content` + `language_mismatch` skip |
| `/antibot-challenge` | FAIL | `HTTP 403`, no content |
| `/login/cf-antibot` | FAIL | "Cloudflare challenge not solved: page content is the challenge interstitial" |
| `/login`, `/login/csrf`, `/login/cf-turnstile` | FAIL | **login form stored as the page** (173–276 chars) |

10 of 14 URLs passed. Job ended `needs_review`
("2 of 13 sites failed (browser_render ×2)").

### Root cause of the three login failures (found and fixed)

The portal handler reported `login_successful=True` after the login steps ran —
every selector matched, the click landed, the POST was refused, and the page
re-rendered the form. The handler had no check that the form was gone, so:

* the crawl stored the login form as the authenticated content, and
* the worker's existing fresh-token retry (the path that fixes a 419) never ran,
  because it is only entered when `login_successful` is False.

Fix, both sides:
1. `app/services/portal_handler.py` — `_visible_password_field()` + a post-step
   check: a login form still on screen after the steps means the submit was
   rejected. `login_successful=False`, `login_error="still on login form"`.
2. `workers/deep-worker/main.py` —
   * `_login_form_still_present()` joins the storage gate, so a rejected login
     fails the page instead of publishing the form as content;
   * the reload-and-retry-once-with-a-fresh-token path now also accepts the
     "still on login form" signal, on both the Chromium and Camoufox paths.

## Run B — JOB1791758059393 (after the fix), seed `/?seedsrc=1`, depth 1

| URL | verdict | stored |
|---|---|---|
| `/login`, `/login/csrf`, `/login/cf-turnstile` | **PASS** | "Success Page — Welcome, Scraper!" + protected product list (407/440/407 chars) |
| `/cloudflare-challenge` | FAIL | **page budget exceeded (240s) — site abandoned** |
| `/antibot-challenge` | FAIL | page budget exceeded (240s) |
| `/login/cf-antibot` | FAIL | page budget exceeded (240s) |
| `/ecommerce/` | FAIL | duplicate of an item from an earlier job |
| `/javascript-rendering` | FAIL | `insufficient_content` + `language_mismatch` skip |
| 6 interaction/static pages | PASS | 397–1032 chars |

Job ended `needs_review` ("3 of 14 sites failed (browser_render ×3)").

So: **the login half is fixed and verified in-crawl; the Cloudflare half is not
yet passing all at once.**

## Why the three Cloudflare pages die together (open)

All three burned the full 240s `DEEP_MESSAGE_BUDGET_SECONDS` and were abandoned.
The Camoufox fallback allows up to 3 attempts at `CAMOUFOX_ATTEMPT_CAP_SECONDS`
(~75–100s) each, so a page that needs more than two attempts cannot finish
inside 240s of its own work. Queue waiting is no longer charged to the page
(`_PageBudget` + `_credit_message_budget`), which removed the "died while queued"
variant, but the attempt budget itself is still larger than the page budget.

Measured variance: `/cloudflare-challenge` passed alone and in Run A, and failed
in Run B with three challenge pages in flight — the pages are not individually
broken, they contend.

## Site-specific config: only the login pages need one

`configs/domains/scrapingcourse.json` supplies the login steps and is discovered
by URL (`find_config_for_url`). With that file moved aside and the worker
restarted, `login-plain` ran the *generic* login path and failed:
`Requested login failed — captured page is an auth error page (still on login
form)`, no item stored (JOB1791758642323). So:

* Cloudflare, interaction, table, pagination and static challenges need **no**
  site config — they pass generically.
* The login challenges currently **do** depend on the discovered login steps.

## Auto-signup with email verification: broken in this deployment (now honest)

* `https://www.scrapingcourse.com` has **no signup endpoint**: `/register`,
  `/signup`, `/sign-up`, `/my-account`, `/account` → 404; the home page links
  only to `/login`, `/login/csrf`, `/login/cf-turnstile`, `/login/cf-antibot`.
  There is no real-site signup flow to drive on this domain.
* The verification inbox cannot be read: live probe
  (`tmpout/verify_gmail_inbox_live.py JOB in deep-worker`) —
  `Gmail token refresh failed: {"error": "invalid_grant"}` for
  `dukascraper@gmail.com`, `IMAP_USERNAME`/`IMAP_PASSWORD` empty, and no
  credential row for that address in `credential_usage`.
* The handler used to answer `"Signup successful — verification email sent"`
  and publish the signup stage as passed in exactly that state. It now returns
  an explicit `"…The account is NOT verified."` message and logs the missing
  inbox configuration, so an unverified account cannot look verified.

## Checks run

* `tests/unit` — 720 passed (`test_storage_migration.py` excluded: it fails to
  collect because `scripts.migrate_storage_layout` is absent from this checkout,
  pre-existing).
* `tests/system` — 296 passed, 5 failed. All 5 fail at `HEAD` in a clean
  worktree too (stale mocks: `patch("app.api.routes.jobs.pg_client")` leaves
  `get_job_task_summary` as a sync `MagicMock` while `jobs.py` — untouched here —
  awaits it). Not caused by these changes.
* New unit coverage: `_PageBudget` crediting and the dynamic budget waiter, the
  login-form storage gate + its retry wiring, and the unverified-signup message.

---

# Round 2 — "depth 1 + allow_login, all 12, with NO site config"

Run: `JOB1791759739516`, seed `https://www.scrapingcourse.com/?generic=1`, `max_depth=1`,
`allow_login` + demo credentials, `configs/domains/scrapingcourse.json` **moved aside**
(verified: 0 matches, restored afterwards — `git status` clean for `configs/`).

Result: `needs_review`, **6 of 14 sites failed** — the three login pages and the three
Cloudflare pages, plus the ecommerce/javascript-rendering skips seen in every run.
The requirement (all 12, generic only) is therefore **not met**. The reasons are now
specific:

## The login pages need the stealth browser, and the generic path never gets there

1. This site's login form is Turnstile-gated. Patchright/Chromium cannot obtain a token:
   `Turnstile widget present without a token — Chromium cannot solve this gate, handing
   the page to Camoufox` (`JOB1791760500861`).
2. So the Chromium submit is refused and the server re-renders the form. The crawler used
   to call that a success and store the form; it now verifies and retries
   (`Authentication barrier detected` → `Login form still present after submitting —
   reloading the form and retrying once with a fresh token` → `Login was rejected: the
   login form is still on the page after a retry`), which is honest but still a failure.
3. The logins that DID succeed on this site succeeded **inside Camoufox**:
   `Camoufox cleared Cloudflare on attempt 1`, `Running configured portal login inside
   Camoufox`, `Camoufox portal login succeeded`, `Login already completed inside Camoufox;
   using captured authenticated content` (runs B and 1791757723482).
4. But the Camoufox login escalation runs only when the page is still a Cloudflare
   *interstitial* (`is_still_challenge`). A Turnstile-gated login form is deliberately NOT
   classified as a challenge — that detector fix is what stopped every real page with an
   empty widget from reading as an unsolved challenge. Net effect: a generic login on a
   Turnstile-gated form can never reach the browser that can pass it.

Next step (not done): escalate the login to Camoufox when the auth form is Turnstile-gated
or the Chromium submit was refused (`turnstile_handed_off`, or a live
`_page_has_turnstile(page)` probe), not only when the page is an interstitial. That routes
the generic login down the path the configured login already takes successfully.

## The Cloudflare pages

`cloudflare-challenge`, `antibot-challenge`, `login/cf-antibot` still fail. Two measured
causes:

* The interstitial reaches `Verification successful. Waiting for www.scrapingcourse.com to
  respond` and the final redirect never fires (Ray IDs `a4918022bede8cf6`, `a4917ff05ed48cf6`),
  so the captured page is the interstitial. The worker's
  `Verification passed but redirect never fired — forcing reload` recovery does not get it
  past this state.
* With two fallbacks admitted at once the whole worker stalled for five minutes: no log
  lines, 30–60s to answer a metrics scrape, and Kafka heartbeats timing out
  (`Heartbeat session expired`, `RequestTimedOutError`) — and the waiting pages were then
  killed by the wall-clock budget. Hence, this round:

Changes applied (generic, not site-specific):

| Setting | Was | Now | Why |
|---|---|---|---|
| `DEEP_MAX_CONCURRENT_CAMOUFOX` | 2 | 1 | two headful Firefox instances starved the event loop and lost the Kafka coordinator; measured |
| `DEEP_MESSAGE_BUDGET_SECONDS` | 240 | 480 | the stealth plan is 3 attempts × `CAMOUFOX_ATTEMPT_CAP_SECONDS` (120s); 240s could never reach attempt 3 |

Both are load-bearing for the remaining Cloudflare failures and are unit-tested
(`TestStealthFallbackFitsTheBox`), but they did not by themselves make the pages pass.

## Verified this round

* Generic login path: attempts the form, verifies the result, retries once with a **fresh
  navigation** (`goto`, matching the configured path — a reload re-used the rejected
  token), then fails the page instead of storing the form. Unit-tested
  (`TestGenericLoginIsVerified`, 6 cases) with a stub page.
* A skipped login now says why:
  `Auth gate skipped for <url> — camoufox_authenticated=… still_challenge=… credentials=…
  signup_ran=… auth_page=…` — without it, the earlier run failed the login pages with no
  login attempted and no explanation anywhere in the log.
* 728 unit tests pass; ruff clean on the files touched (the 7 findings in
  `workers/deep-worker/main.py` are the pre-existing ones present at `HEAD`).
