"""Seed crawl of https://www.scrapingcourse.com at depth 1, adjudicated per URL.

One job, one seed, and the recursion (link extraction) has to reach all 12
published challenges by itself. Children are tasks on the SAME job_id, so the
job's own terminal status is the answer to "can it pass all 12 at once".

Every stored page is then adjudicated from MinIO: a Cloudflare interstitial
marker means the challenge was not cleared, and a login page must show the
authenticated content rather than the form.

Usage: python tmpout/sc_seed_depth1.py [deadline_seconds]
"""
from __future__ import annotations

import json
import re
import subprocess
import sys
import time
import urllib.request

from minio import Minio

BASE = "http://localhost:8000/api/v1"
# The seed URL is overridable so a second run is not folded into the previous
# job by the API's same-URL resubmission rule (which also upgrades depth to 5).
SEED = sys.argv[2] if len(sys.argv) > 2 else "https://www.scrapingcourse.com"
DEADLINE_S = int(sys.argv[1]) if len(sys.argv) > 1 else 900
TERMINAL = {"completed", "failed", "skipped", "needs_review"}
INTERSTITIAL = ["_cf_chl_opt", "/cdn-cgi/challenge-platform/", "cf-chl-platform"]
DEMO = {"username": "admin@example.com", "password": "password"}


def load_env(path=".env"):
    out = {}
    for line in open(path, encoding="utf-8"):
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
    with urllib.request.urlopen(req, timeout=45) as resp:
        return json.loads(resp.read() or b"{}")


def psql(sql):
    return subprocess.run(
        ["docker", "exec", "postgres", "psql", "-U", "postgres", "-d", "duka_system",
         "-t", "-A", "-F", "|", "-c", sql],
        capture_output=True, text=True,
    ).stdout


def fetch(env, client, obj):
    if not obj:
        return None
    try:
        return client.get_object(env["MINIO_RAW_BUCKET"], obj).read().decode("utf-8", "replace")
    except Exception:
        return None


def plain(html, limit=200):
    body = re.sub(r"<script.*?</script>|<style.*?</style>", " ", html, flags=re.S | re.I)
    body = re.sub(r"<[^>]+>", " ", body)
    return re.sub(r"\s+", " ", body).strip()[:limit]


def main():
    env = load_env()
    client = Minio(
        f"localhost:{env.get('MINIO_PORT', '9000')}",
        access_key=env["MINIO_ROOT_USER"], secret_key=env["MINIO_ROOT_PASSWORD"], secure=False,
    )
    token = api("POST", "/auth/login", {
        "email": env["INITIAL_ADMIN_EMAIL"], "password": env["INITIAL_ADMIN_PASSWORD"],
    })
    token = token.get("access_token") or token.get("token")

    job = api("POST", "/jobs/trigger", {
        "url": SEED, "language": "en", "max_depth": 1,
        "recursive_config": {"enable_extraction": True},
        "job_params": {"allow_login": True, "credentials": DEMO},
    }, token)
    jid = job.get("job_id")
    print(f"seed job {jid}  url={SEED}  max_depth=1  allow_login=true", flush=True)

    started = time.time()
    while time.time() - started < DEADLINE_S:
        status = psql(f"SELECT status FROM jobs WHERE job_id='{jid}';").strip()
        mode = psql(f"SELECT mode FROM jobs WHERE job_id='{jid}';").strip()
        log = [r for r in psql(
            f"SELECT status, count(*) FROM crawl_log WHERE job_id='{jid}' GROUP BY 1;"
        ).splitlines() if r.strip()]
        urls = [r for r in psql(
            f"SELECT url FROM crawl_log WHERE job_id='{jid}' GROUP BY 1;"
        ).splitlines() if r.strip()]
        print(
            f"  [{int(time.time() - started):>4}s] status={status} mode={mode} "
            f"urls={len(urls)} log={log}",
            flush=True,
        )
        if status in TERMINAL:
            break
        time.sleep(20)

    print("\n=== PER-URL VERDICT (stored artifacts) ===", flush=True)
    urls = [r for r in psql(
        f"SELECT url FROM crawl_log WHERE job_id='{jid}' GROUP BY 1 ORDER BY 1;"
    ).splitlines() if r.strip()]
    rows = []
    for url in urls:
        events = [r for r in psql(
            "SELECT c.status||':'||c.event_type||':'||c.worker_type||'|'||coalesce("
            "  nullif(p.title,''),'' )||'|'||coalesce(p.character_count::text,'')||'|'||coalesce("
            "  nullif(p.raw_object_name,''), replace(p.raw_html_path,'s3://duka-raw-data/',''))"
            f" FROM crawl_log c LEFT JOIN parsed_items p ON p.job_id=c.job_id AND p.source_url=c.url"
            f" WHERE c.job_id='{jid}' AND c.url='{url}' ORDER BY c.log_id;"
        ).splitlines() if r.strip()]
        statuses = [e.split("|")[0] for e in events]
        # A row with no parsed item concatenates to NULL -> an empty line, so the
        # field count is checked before indexing.
        item = next(
            (e for e in events if len(e.split("|")) >= 5 and e.split("|")[3]),
            None,
        )
        html = fetch(env, client, item.split("|")[4] if item else "")
        marks = [m for m in INTERSTITIAL if html and m.lower() in html.lower()] if html else []
        title = item.split("|")[2] if item else ""
        chars = item.split("|")[3] if item else ""
        text = plain(html, 140) if html else ""
        bad = []
        if marks:
            bad.append("INTERSTITIAL")
        if not item:
            bad.append("no-item")
        if "/login" in url and html and ("welcome, scraper" not in text.lower()):
            bad.append("login-not-authenticated")
        if "page expired" in text.lower():
            bad.append("auth-error-page")
        verdict = "PASS" if not bad else "FAIL(" + ",".join(bad) + ")"
        rows.append((url, verdict, title, chars, marks))
        print(f"  {verdict:<28} {url}", flush=True)
        print(f"      statuses={sorted(set(statuses))} title={title[:48]!r} chars={chars} "
              f"markers={marks or 'none'}", flush=True)
        if text:
            print(f"      text={text!r}", flush=True)

    passed = sum(1 for r in rows if r[1] == "PASS")
    print(
        f"\nfinal job status: "
        f"{psql(f'SELECT status FROM jobs WHERE job_id = ' + repr(jid) + ';').strip()}",
        flush=True,
    )
    print(f"{passed}/{len(rows)} URLs PASS", flush=True)
    out = f"tmpout/sc_seed_depth1_{jid}.json"
    with open(out, "w", encoding="utf-8") as fh:
        json.dump({"job_id": jid, "rows": rows}, fh, indent=2)
    print(f"written {out}", flush=True)


if __name__ == "__main__":
    main()
