"""Adjudicate a finished job from its STORED artifacts (MinIO + Postgres).

The per-URL harness joins crawl_log to parsed_items on the URL string; a crawl
normalizes some URLs (a trailing slash disappears), so the join silently misses
items and every URL reads as "no-item". This reads the items directly, fetches
each raw HTML out of MinIO, and reports what was actually stored:

  * an interstitial marker means Cloudflare's challenge page was stored;
  * a login page must show the authenticated view, not the form;
  * thin text with a challenge marker is a gate shell, not content.

Usage: python tmpout/adjudicate_job.py JOB_ID [--full]
"""
from __future__ import annotations

import os
import re
import subprocess
import sys

from minio import Minio

INTERSTITIAL = ["_cf_chl_opt", "/cdn-cgi/challenge-platform/", "cf-chl-platform"]
CHALLENGE_TITLES = ["just a moment", "attention required", "checking your browser"]
AUTHENTICATED = ("welcome, scraper", "protected data", "logout")
LOGIN_FORM = ("demo credentials", "login to see products")


def load_env(path=".env"):
    out = {}
    with open(path, encoding="utf-8") as fh:
        for line in fh:
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                k, v = line.split("=", 1)
                out[k.strip()] = v.strip().strip('"').strip("'")
    return out


def psql(sql):
    out = subprocess.run(
        ["docker", "exec", "postgres", "psql", "-U", "postgres", "-d", "duka_system",
         "-t", "-A", "-F", "|", "-c", sql],
        capture_output=True, text=True,
    )
    if out.returncode != 0:
        raise RuntimeError(out.stderr.strip() or "psql failed")
    return [ln for ln in out.stdout.splitlines() if ln.strip()]


def text_of(html, limit=200):
    body = re.sub(r"<script.*?</script>|<style.*?</style>", " ", html, flags=re.S | re.I)
    body = re.sub(r"<[^>]+>", " ", body)
    return re.sub(r"\s+", " ", body).strip()[:limit]


def title_of(html):
    m = re.search(r"<title[^>]*>(.*?)</title>", html, flags=re.S | re.I)
    return re.sub(r"\s+", " ", m.group(1)).strip() if m else ""


def main() -> int:
    job_id = sys.argv[1]
    verbose = "--full" in sys.argv
    env = load_env()
    client = Minio(
        f"localhost:{env.get('MINIO_PORT', '9000')}",
        access_key=env["MINIO_ROOT_USER"],
        secret_key=env["MINIO_ROOT_PASSWORD"],
        secure=False,
    )
    status = psql(f"SELECT status FROM jobs WHERE job_id='{job_id}';")
    print(f"job {job_id} status={status[0] if status else '?'}")
    rows = psql(
        "SELECT source_url, coalesce(character_count,0), coalesce(worker_type,'-'), "
        "coalesce(nullif(raw_object_name,''), replace(coalesce(raw_html_path,''),"
        f"'s3://duka-raw-data/','')) FROM parsed_items WHERE job_id='{job_id}' "
        "ORDER BY source_url;"
    )
    failures = psql(
        f"SELECT url, left(coalesce(details,''),90) FROM crawl_log WHERE job_id='{job_id}' "
        "AND status='failed' ORDER BY log_id;"
    )
    passed = 0
    for row in rows:
        url, chars, worker, obj = (row.split("|") + [""] * 4)[:4]
        reasons = []
        html = ""
        if obj:
            try:
                html = client.get_object(env["MINIO_RAW_BUCKET"], obj).read().decode(
                    "utf-8", "replace"
                )
            except Exception as exc:  # noqa: BLE001
                reasons.append(f"raw_fetch_failed:{type(exc).__name__}")
        done = html.lower()
        marks = [m for m in INTERSTITIAL if m.lower() in done]
        title = title_of(html)
        text = text_of(html, 400)
        if marks:
            reasons.append("stored_interstitial")
        if any(t in title.lower() for t in CHALLENGE_TITLES):
            reasons.append("challenge_title")
        if "/login" in url:
            low = text.lower()
            if any(k in low for k in LOGIN_FORM):
                reasons.append("login_form_stored")
            elif not any(k in low for k in AUTHENTICATED):
                reasons.append("not_authenticated")
        verdict = "PASS" if not reasons else "FAIL"
        passed += verdict == "PASS"
        print(f"  {verdict:<4} {url}")
        print(f"        chars={chars:<6} worker={worker:<8} bytes={len(html):<7} "
              f"title={title[:60]!r}")
        if reasons:
            print(f"        reasons={reasons}")
        if verbose or reasons:
            print(f"        text={text[:200]!r}")
    if failures:
        print("failed sites:")
        for f in failures:
            print(f"  {f}")
    print(f"\n{passed}/{len(rows)} stored items PASS   "
          f"({len(failures)} failed site(s))")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
