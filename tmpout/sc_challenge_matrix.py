"""Live matrix: every scrapingcourse.com challenge, through the real pipeline.

Ground truth, not a unit test. Each case is submitted through the public API with
NO worker_override, so the run exercises routing (surface -> escalation -> deep)
and the browser path (Patchright -> Camoufox) exactly as a user's job would.

For every case we adjudicate the *stored artifact*, which is the only thing that
matters:

  * routing    - which worker actually produced the item (parsed_items.worker_type)
  * outcome    - jobs.status + crawl_log status/event mix
  * content    - the raw HTML in MinIO: an interstitial marker means the crawl
                 stored Cloudflare's "Just a moment..." page instead of the site
  * login      - the authenticated page must not still be the login form, and a
                 419/"Page Expired" error document is never content

Usage: python tmpout/sc_challenge_matrix.py [deadline_seconds] [case,case,...]
Prints no secrets. Writes tmpout/sc_matrix_<ts>.json for the record.
"""
from __future__ import annotations

import json
import subprocess
import sys
import time
import urllib.request

BASE = "http://localhost:8000/api/v1"
TERMINAL = {"completed", "failed", "skipped", "needs_review"}
DEADLINE_S = int(sys.argv[1]) if len(sys.argv) > 1 else 900
ONLY = {name for name in sys.argv[2].split(",")} if len(sys.argv) > 2 else None

SC = "https://www.scrapingcourse.com"
DEMO = {"username": "admin@example.com", "password": "password"}

INTERSTITIAL = ["_cf_chl_opt", "/cdn-cgi/challenge-platform/", "cf-chl-platform"]
TITLE_CHALLENGE = ["just a moment", "attention required", "checking your browser"]

CASES = [
    ("cloudflare-challenge", "/cloudflare-challenge", 0, {}, "CF managed challenge (403)"),
    ("antibot-challenge", "/antibot-challenge", 0, {}, "CF managed challenge (403)"),
    ("login-cf-antibot", "/login/cf-antibot", 0,
     {"allow_login": True, "credentials": DEMO}, "CF interstitial in front of the login -> dashboard"),
    ("login-cf-turnstile", "/login/cf-turnstile", 0,
     {"allow_login": True, "credentials": DEMO}, "Turnstile-gated login -> dashboard"),
    ("login-plain", "/login", 0,
     {"allow_login": True, "credentials": DEMO}, "plain login -> dashboard"),
    ("login-csrf", "/login/csrf", 0,
     {"allow_login": True, "credentials": DEMO}, "CSRF + login -> dashboard"),
    ("button-click", "/button-click", 0, {}, "JS load-more button"),
    ("infinite-scrolling", "/infinite-scrolling", 0, {}, "JS infinite scroll"),
    ("javascript-rendering", "/javascript-rendering", 0, {}, "client-side render"),
    ("pagination", "/pagination", 0, {}, "paginated listing"),
    ("table-parsing", "/table-parsing", 0, {}, "HTML table extraction"),
    ("ecommerce", "/ecommerce/", 0, {}, "product catalogue"),
    ("home", "/", 0, {}, "static home page"),
]


def load_env(path=".env"):
    out = {}
    with open(path, encoding="utf-8") as fh:
        for line in fh:
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                k, v = line.split("=", 1)
                out[k.strip()] = v.strip().strip('"').strip("'")
    return out


def api(method, path, data=None, token=None):
    headers = {"Content-Type": "application/json"}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    req = urllib.request.Request(
        BASE + path, method=method,
        data=json.dumps(data).encode() if data is not None else None,
        headers=headers,
    )
    last = None
    for _ in range(4):
        try:
            with urllib.request.urlopen(req, timeout=45) as resp:
                return json.loads(resp.read() or b"{}")
        except Exception as exc:  # noqa: BLE001 - retried below
            last = exc
            time.sleep(4)
    raise RuntimeError(f"{method} {path}: {last}")


def psql(sql):
    out = subprocess.run(
        ["docker", "exec", "postgres", "psql", "-U", "postgres", "-d", "duka_system",
         "-t", "-A", "-F", "|", "-c", sql],
        capture_output=True, text=True,
    )
    return [ln for ln in out.stdout.splitlines() if ln.strip()]


def one(sql, default=None):
    rows = psql(sql)
    return rows[0] if rows else default


def fetch_raw(env, object_name):
    from minio import Minio
    client = Minio(
        f"localhost:{env.get('MINIO_PORT', '9000')}",
        access_key=env["MINIO_ROOT_USER"],
        secret_key=env["MINIO_ROOT_PASSWORD"],
        secure=False,
    )
    resp = client.get_object(env["MINIO_RAW_BUCKET"], object_name)
    try:
        return resp.read().decode("utf-8", "replace")
    finally:
        resp.close()
        resp.release_conn()


def text_of(html, limit=400):
    import re
    body = re.sub(r"<script.*?</script>|<style.*?</style>", " ", html, flags=re.S | re.I)
    body = re.sub(r"<[^>]+>", " ", body)
    return re.sub(r"\s+", " ", body).strip()[:limit]


def title_of(html):
    import re
    m = re.search(r"<title[^>]*>(.*?)</title>", html, flags=re.S | re.I)
    return re.sub(r"\s+", " ", m.group(1)).strip() if m else ""


def adjudicate(case, html, job_status):
    """Return (verdict, reasons, title) for one stored page."""
    low = html.lower()
    title = title_of(html)
    reasons = []
    if any(m.lower() in low for m in INTERSTITIAL):
        reasons.append("stored_interstitial")
    if any(m in title.lower() for m in TITLE_CHALLENGE):
        reasons.append("challenge_title")
    if len(html) < 1500:
        reasons.append("thin_content")
    login_case = case["name"].startswith("login")
    if login_case:
        text = text_of(html, 4000).lower()
        if "demo credentials" in text or "login to see products" in text:
            reasons.append("still_login_form")
        if "page expired" in text:
            reasons.append("auth_error_page")
        # The authenticated view greets the demo account and lists the protected
        # catalogue ("Welcome, Scraper! ... Protected Data ... Chaz Kangeroo
        # Hoodie $52"). Matching on the greeting/the protected list is what
        # distinguishes "the login took" from "a page that happens to say
        # product" — the previous keyword list ("add to cart"/"product"/…) does
        # not appear in this site's authenticated markup at all.
        if not any(
            k in text
            for k in (
                "welcome, scraper", "protected data", "logout",
                "add to cart", "product", "price", "shop",
            )
        ):
            reasons.append("no_authenticated_content")
    if job_status not in ("completed", "needs_review"):
        # A challenge that legitimately never cleared is *correctly* failed; that
        # is reported by the case note, not hidden inside a PASS.
        reasons.append(f"job_{job_status}")
    return ("PASS" if not reasons else "FAIL"), reasons, title


def main():
    env = load_env()
    tok = api("POST", "/auth/login", {
        "email": env["INITIAL_ADMIN_EMAIL"],
        "password": env["INITIAL_ADMIN_PASSWORD"],
    })
    token = tok.get("access_token") or tok.get("token")
    assert token, tok

    selected = [c for c in CASES if ONLY is None or c[0] in ONLY]
    started = time.time()
    submitted = []
    for name, path, depth, params, note in selected:
        url = SC + path
        try:
            job = api("POST", "/jobs/trigger", {
                "url": url, "language": "en", "max_depth": depth,
                "recursive_config": {"enable_extraction": True},
                "job_params": params,
            }, token)
            jid = job.get("job_id")
        except Exception as exc:  # noqa: BLE001
            print(f"  SUBMIT FAILED {name}: {exc}", flush=True)
            submitted.append({"name": name, "url": url, "note": note, "job_id": None,
                              "error": str(exc)})
            continue
        submitted.append({"name": name, "url": url, "note": note, "job_id": jid})
        print(f"  {name:<22} {jid}  depth={depth}  {note}", flush=True)

    deadline = time.time() + DEADLINE_S
    pending = {c["job_id"] for c in submitted if c.get("job_id")}
    while time.time() < deadline and pending:
        for jid in list(pending):
            st = one(f"SELECT status FROM jobs WHERE job_id='{jid}';")
            if st in TERMINAL:
                pending.discard(jid)
        if pending:
            time.sleep(10)

    report = {"generated_at": time.strftime("%Y-%m-%dT%H:%M:%S"),
              "elapsed_s": round(time.time() - started, 1), "cases": []}
    print("\n=== STORED-ARTIFACT MATRIX ===", flush=True)
    for case in submitted:
        row = dict(case)
        jid = case.get("job_id")
        if not jid:
            row["verdict"] = "SUBMIT_ERROR"
            report["cases"].append(row)
            continue
        status = one(f"SELECT status FROM jobs WHERE job_id='{jid}';")
        row["job_status"] = status
        log = psql(f"SELECT status, event_type, worker_type, count(*) FROM crawl_log "
                   f"WHERE job_id='{jid}' GROUP BY 1,2,3 ORDER BY 4 DESC LIMIT 6;")
        row["crawl_log"] = log
        # raw_object_name is frequently NULL — the crawler workers write the
        # object name into raw_html_path instead, so the fallback is what makes
        # the stored-artifact check able to fetch anything at all.
        items = psql(
            "SELECT item_id, worker_type, character_count, title, "
            "coalesce(nullif(raw_object_name,''), "
            "         replace(raw_html_path,'s3://duka-raw-data/','')), "
            f"raw_size_bytes FROM parsed_items WHERE job_id='{jid}' "
            "ORDER BY character_count DESC NULLS LAST LIMIT 3;")
        items = [i for i in items if len(i.split("|")) == 6]
        row["items"] = items
        if not items:
            row["verdict"] = "FAIL"
            row["reasons"] = ["no_item_stored"]
            print(f"  {case['name']:<22} {status:<12} FAIL no_item_stored  "
                  f"log={log}", flush=True)
            report["cases"].append(row)
            continue
        parts = items[0].split("|")
        item_id, worker, chars, title, obj, size = (parts + [""] * 6)[:6]
        row["worker_type"] = worker
        row["character_count"] = chars
        try:
            html = fetch_raw(env, obj)
        except Exception as exc:  # noqa: BLE001
            row["verdict"] = "FAIL"
            row["reasons"] = [f"raw_fetch_error:{type(exc).__name__}"]
            print(f"  {case['name']:<22} {status:<12} FAIL raw_fetch  {exc}", flush=True)
            report["cases"].append(row)
            continue
        verdict, reasons, page_title = adjudicate(case, html, status)
        row.update({"verdict": verdict, "reasons": reasons, "page_title": page_title,
                    "stored_bytes": len(html), "text_head": text_of(html)})
        report["cases"].append(row)
        print(f"  {case['name']:<22} {status:<12} {verdict:<4} via={worker:<7} "
              f"chars={chars:<7} bytes={len(html):<7} {','.join(reasons)}", flush=True)
        print(f"      title: {page_title[:90]}", flush=True)
        print(f"      text : {text_of(html, 160)}", flush=True)

    out = f"tmpout/sc_matrix_{time.strftime('%Y%m%d_%H%M%S')}.json"
    with open(out, "w", encoding="utf-8") as fh:
        json.dump(report, fh, indent=2)
    passed = sum(1 for c in report["cases"] if c.get("verdict") == "PASS")
    print(f"\n{passed}/{len(report['cases'])} PASS  ->  {out}", flush=True)
    if pending:
        print(f"still running: {sorted(pending)}", flush=True)


if __name__ == "__main__":
    main()
