"""Trigger one crawl job through the API, wait for it, and report per-URL results.

Usage:
  python tmpout/run_job.py URL [max_depth] [--login] [--signup] [--deadline S]

Prints the job id, the terminal status, every crawl_log row for the job, and the
stored item (title, chars, first 200 chars of text) for each URL.
"""
from __future__ import annotations

import json
import subprocess
import sys
import time
import urllib.request

BASE = "http://localhost:8000/api/v1"
TERMINAL = {"completed", "failed", "skipped", "needs_review"}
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
    with urllib.request.urlopen(req, timeout=60) as resp:
        return json.loads(resp.read() or b"{}")


def psql(sql):
    return subprocess.run(
        ["docker", "exec", "postgres", "psql", "-U", "postgres", "-d", "duka_system",
         "-t", "-A", "-F", "|", "-c", sql],
        capture_output=True, text=True,
    ).stdout


def main() -> int:
    args = [a for a in sys.argv[1:] if not a.startswith("--")]
    flags = {a for a in sys.argv[1:] if a.startswith("--")}
    url = args[0]
    depth = int(args[1]) if len(args) > 1 else 0
    deadline = 600
    for f in flags:
        if f.startswith("--deadline="):
            deadline = int(f.split("=", 1)[1])

    env = load_env()
    token = api("POST", "/auth/login", {
        "email": env["INITIAL_ADMIN_EMAIL"], "password": env["INITIAL_ADMIN_PASSWORD"],
    })
    token = token.get("access_token") or token.get("token")

    params: dict = {"language": "en", "max_depth": depth}
    job_params: dict = {}
    if "--login" in flags:
        job_params["allow_login"] = True
        job_params["credentials"] = DEMO
    if "--signup" in flags:
        job_params["allow_signup"] = True
    if job_params:
        params["job_params"] = job_params
    if depth:
        params["recursive_config"] = {"enable_extraction": True}

    job = api("POST", "/jobs/trigger", {"url": url, **params}, token)
    jid = job.get("job_id")
    print(f"job {jid} url={url} depth={depth} params={job_params or '-'}", flush=True)

    started = time.time()
    while time.time() - started < deadline:
        status = psql(f"SELECT status FROM jobs WHERE job_id='{jid}';").strip()
        print(f"  [{int(time.time() - started):>4}s] status={status}", flush=True)
        if status in TERMINAL:
            break
        time.sleep(15)

    print("\n=== CRAWL LOG (latest per url) ===", flush=True)
    print(psql(
        f"SELECT DISTINCT ON (url) url, status, worker_type, coalesce(event_type,'-') "
        f"FROM crawl_log WHERE job_id='{jid}' ORDER BY url, log_id DESC;"
    ).strip(), flush=True)
    print("\n=== DETAILS ===", flush=True)
    print(psql(
        f"SELECT url, coalesce(details,'-') FROM crawl_log WHERE job_id='{jid}' ORDER BY log_id;"
    ).strip()[:4000], flush=True)
    print("\n=== STORED ITEMS ===", flush=True)
    print(psql(
        "SELECT source_url, coalesce(title,''), coalesce(character_count,0) "
        f"FROM parsed_items WHERE job_id='{jid}' ORDER BY source_url;"
    ).strip(), flush=True)
    print("\n=== RAW OBJECTS ===", flush=True)
    print(psql(
        "SELECT source_url, coalesce(raw_object_name, replace(raw_html_path,'s3://duka-raw-data/','')) "
        f"FROM parsed_items WHERE job_id='{jid}' ORDER BY source_url;"
    ).strip(), flush=True)
    final_status = psql(f"SELECT status FROM jobs WHERE job_id='{jid}';").strip()
    print(f"\nfinal status: {final_status}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
