"""Adjudicate one crawl job per URL: stored artifact, not exit codes.

Reads every URL the job touched, joins it to the parsed item it produced, pulls
the raw HTML from MinIO and reports whether the page stored is the real page
(no Cloudflare interstitial marker) and, for a login page, whether it is the
authenticated view rather than the form or an auth-error page.

Usage: python tmpout/sc_seed_adjudicate.py JOB_ID
"""
from __future__ import annotations

import re
import subprocess
import sys

from minio import Minio

INTERSTITIAL = ["_cf_chl_opt", "/cdn-cgi/challenge-platform/", "cf-chl-platform"]
LOGIN_HINTS = ("/login", "/signin", "/sign-in", "/account", "/dashboard")


def load_env(path=".env"):
    out = {}
    for line in open(path, encoding="utf-8"):
        line = line.strip()
        if line and not line.startswith("#") and "=" in line:
            k, v = line.split("=", 1)
            out[k.strip()] = v.strip().strip('"').strip("'")
    return out


def psql(sql):
    return subprocess.run(
        ["docker", "exec", "postgres", "psql", "-U", "postgres", "-d", "duka_system",
         "-t", "-A", "-F", "|", "-c", sql],
        capture_output=True, text=True,
    ).stdout


def plain(html, limit=170):
    body = re.sub(r"<script.*?</script>|<style.*?</style>", " ", html, flags=re.S | re.I)
    body = re.sub(r"<[^>]+>", " ", body)
    return re.sub(r"\s+", " ", body).strip()[:limit]


def main():
    jid = sys.argv[1]
    env = load_env()
    client = Minio(
        f"localhost:{env.get('MINIO_PORT', '9000')}",
        access_key=env["MINIO_ROOT_USER"], secret_key=env["MINIO_ROOT_PASSWORD"], secure=False,
    )
    job = psql(
        "SELECT status||'|'||mode||'|'||url||'|'||max_depth FROM jobs "
        f"WHERE job_id='{jid}';"
    ).strip()
    print(f"job {jid}: status|mode|url|depth = {job}", flush=True)

    events = [r for r in psql(
        "SELECT url, worker_type, status, coalesce(event_type,'-'), "
        "coalesce(retry_count::text,'-'), coalesce(left(details,70),'-') "
        f"FROM crawl_log WHERE job_id='{jid}' ORDER BY log_id;"
    ).splitlines() if r.strip()]
    by_url: dict[str, list[list[str]]] = {}
    for row in events:
        parts = (row.split("|") + ["", "", "", "", "", ""])[:6]
        by_url.setdefault(parts[0], []).append(parts)

    items = [r for r in psql(
        "SELECT source_url, worker_type, coalesce(character_count::text,'0'), "
        "coalesce(title,''), coalesce(nullif(raw_object_name,''), "
        f"replace(raw_html_path,'s3://duka-raw-data/','')) FROM parsed_items WHERE job_id='{jid}';"
    ).splitlines() if r.strip()]
    item_by_url = {}
    for row in items:
        parts = (row.split("|") + ["", "", "", "", ""])[:5]
        item_by_url[parts[0]] = parts

    passed = failed = 0
    print("\n=== PER-URL ===", flush=True)
    for url in sorted(by_url):
        rows = by_url[url]
        statuses = sorted({r[2] for r in rows})
        workers = sorted({r[1] for r in rows if r[1]})
        item = item_by_url.get(url)
        title = item[3] if item else ""
        chars = item[2] if item else ""
        obj = item[4] if item else ""
        html = ""
        if obj:
            try:
                html = client.get_object(env["MINIO_RAW_BUCKET"], obj).read().decode("utf-8", "replace")
            except Exception as exc:  # noqa: BLE001
                print(f"  raw fetch failed for {url}: {exc}", flush=True)
        text = plain(html) if html else ""
        marks = [m for m in INTERSTITIAL if html and m.lower() in html.lower()]

        bad = []
        if marks:
            bad.append("INTERSTITIAL")
        if not item:
            if "completed" in statuses:
                bad.append("completed-with-no-item")
        if "page expired" in text.lower():
            bad.append("auth-error-page")
        if any(h in url for h in LOGIN_HINTS) and html and "welcome, scraper" not in text.lower():
            bad.append("login-not-authenticated")
        verdict = "PASS" if not bad else "FAIL"
        passed += verdict == "PASS"
        failed += verdict == "FAIL"
        print(f"  {verdict} {url}", flush=True)
        print(f"      statuses={statuses} workers={workers} title={title[:52]!r} chars={chars} "
              f"markers={marks or 'none'}", flush=True)
        print(f"      text={text[:150]!r}", flush=True)
        for r in rows:
            if r[2] in ("failed", "needs_review", "skipped"):
                print(f"      log: {r[2]}/{r[3]} retry={r[4]} details={r[5]}", flush=True)
    print(f"\n{passed} PASS / {failed} FAIL over {len(by_url)} URLs; "
          f"items stored: {len(item_by_url)}", flush=True)


if __name__ == "__main__":
    main()
