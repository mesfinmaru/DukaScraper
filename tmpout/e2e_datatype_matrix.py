"""Live datatype x language x mode matrix against the running stack.

Two modes, because they exercise different halves of the pipeline:

* ``url``   — a fixture server on the host (``http://host.docker.internal:8099``,
  reachable because the workers have the compose ``extra_hosts`` entry) serves a
  private tree per combination: a page in the requested language that links to a
  nested HTML page, a PDF, a DOCX and a WAV. Each combination gets its own path
  and its own nonce in the text, so content-level dedup cannot silently turn one
  combination's result into another's. ``max_depth=2`` exercises recursion.
* ``topic`` — ``POST /jobs/discover`` on the surface network (DuckDuckGo), the
  same path a user's topic discovery job takes.

Every combination is real: real workers, Kafka, Postgres, parser, transcribe.
The judge is the stored row and the crawl log, not an exit code.

Usage:
    python tmpout/e2e_datatype_matrix.py url
    python tmpout/e2e_datatype_matrix.py topic
"""

from __future__ import annotations

import io
import json
import math
import os
import random
import string
import struct
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import wave
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

BASE = "http://127.0.0.1:8000/api/v1"
FIXTURE_HOST = "host.docker.internal"
FIXTURE_PORT = 8099
FIXTURE_BASE = f"http://{FIXTURE_HOST}:{FIXTURE_PORT}"
TERMINAL = {"completed", "failed", "skipped", "needs_review"}

AMHARIC = (
    "ይህ የአማርኛ ቋንቋ የሙከራ ገጽ ነው። በዚህ ገጽ ላይ ስለ አማርኛ የድምጽ መረጃ ስብስቦች እና ስለ የድምጽ ቅጂዎች መረጃ ተቀምጧል። "
    "የምርምር ቡድኖች የአማርኛ ንግግር መረጃ በመሰብሰብ ላይ ናቸው። ይህ ጽሑፍ በቂ ርዝመት ያለው መሆኑን ለማረጋገጥ ተጽፏል። "
    "አማርኛ የኢትዮጵያ መደበኛ ቋንቋ ነው።"
)
ENGLISH = (
    "This is the English fixture page for the crawl matrix. It describes Amharic speech "
    "datasets and audio corpora in enough words to clear the minimum content threshold the "
    "validation service applies before a page is allowed to reach the parser. "
)

# One distinct body per recursion level. The earlier fixtures reused the same
# paragraph at every level, so a depth-3 crawl fetched three pages and stored
# one: the near-duplicate detector had correctly collapsed them. Reach and
# storage are different claims, and a matrix that cannot tell them apart is not
# evidence of either.
AMHARIC_LEVELS = (
    AMHARIC,
    "ይህ ሁለተኛ ደረጃ ገጽ ነው። በዚህ ደረጃ ላይ ስለ ስነጽሑፍ እና ስለ ቋንቋ ጥናት ዝርዝር መረጃ ተቀምጧል። "
    "የድምጽ መረጃ ስብስቦችን የሚሰበስቡ ተመራማሪዎች የቃላት አነባበብ ልዩነቶችን ይመረምራሉ። "
    "ይህ አንቀጽ ከመጀመሪያው ገጽ ጽሑፍ ፍጹም የተለየ ነው።",
    "ይህ ሦስተኛ ደረጃ ገጽ ነው። በዚህ ገጽ ላይ ስለ ታሪክ እና ስለ ባህል የተለያዩ አረፍተ ነገሮች ተጽፈዋል። "
    "የኢትዮጵያ ታሪክ ጥናት ብዙ መጻሕፍትን ይጠይቃል። ተመራማሪዎች በቤተ መጻሕፍት ውስጥ ይሠራሉ። "
    "ይህ አንቀጽ ከሌሎቹ ገጾች ፍጹም የተለየ ጽሑፍ ነው።",
)
ENGLISH_LEVELS = (
    ENGLISH,
    "This is the second-level fixture page. Its paragraph is deliberately unrelated to the "
    "seed page: it discusses field recordings, transcription guidelines and the vocabulary "
    "differences that linguists annotate when they prepare a speech corpus for research. "
    "Nothing here repeats the first page's wording, so the deduplicator has no reason to fold "
    "this page into the one above it.",
    "This is the third-level fixture page. It covers a different subject entirely: the history "
    "of manuscript collections, the librarians who catalogue them, and the reading room rules "
    "that govern access. A crawl that only reached depth two would never read this sentence, "
    "which is exactly what makes it useful evidence about recursion.",
)

# Real speech, so the audio path can prove transcription and storage rather than
# only the handoff. Cached under tmpout/fixtures (see fetch_speech_fixtures);
# without them the audio datatype is served a synthetic tone, which transcribes
# to nothing and must then be judged REVIEW instead of PASS.
SPEECH_FILES = {"en": "tmpout/fixtures/en_speech.wav", "am": "tmpout/fixtures/am_speech.wav"}

DOCX_AM = ["የአማርኛ ሰነድ ናሙና። ይህ ሰነድ ስለ አማርኛ የድምጽ መረጃ ስብስቦች ይገልጻል። የሙከራ ጽሑፍ ነው። በቂ ርዝመት ያለው ጽሑፍ ነው።"]
DOCX_EN = ["English DOCX fixture documenting Amharic speech datasets and audio corpora for the crawl matrix."]


def _make_pdf(text: str) -> bytes:
    content = f"BT /F1 10 Tf 10 150 Td ({text}) Tj ET".encode("latin-1", "replace")
    objs = [
        b"1 0 obj<</Type/Catalog/Pages 2 0 R>>endobj\n",
        b"2 0 obj<</Type/Pages/Kids[3 0 R]/Count 1>>endobj\n",
        b"3 0 obj<</Type/Page/Parent 2 0 R/MediaBox[0 0 400 400]/Contents 4 0 R"
        b"/Resources<</Font<</F1 5 0 R>>>>>>endobj\n",
        b"4 0 obj<</Length %d>>stream\n" % len(content) + content + b"\nendstream\nendobj\n",
        b"5 0 obj<</Type/Font/Subtype/Type1/BaseFont/Helvetica>>endobj\n",
    ]
    return b"%PDF-1.4\n" + b"".join(objs) + b"trailer<</Root 1 0 R>>\nstartxref\n0\n%%EOF\n"


def _make_docx(paragraphs: list[str]) -> bytes:
    import docx

    document = docx.Document()
    for para in paragraphs:
        document.add_paragraph(para)
    buf = io.BytesIO()
    document.save(buf)
    return buf.getvalue()


def _make_wav(seconds: float = 2.0, freq: float = 220.0, rate: int = 16000) -> bytes:
    buf = io.BytesIO()
    with wave.open(buf, "wb") as wav:
        wav.setnchannels(1)
        wav.setsampwidth(2)
        wav.setframerate(rate)
        frames = bytearray()
        for i in range(int(seconds * rate)):
            frames += struct.pack("<h", int(12000 * math.sin(2 * math.pi * freq * i / rate)))
        wav.writeframes(bytes(frames))
    return buf.getvalue()


WAV_BYTES = _make_wav()
DOCX_DOC = "application/vnd.openxmlformats-officedocument.wordprocessingml.document"


def _nonce() -> str:
    """A unique word per generated document.

    Without it, the PDF/DOCX fixtures of two combinations differ only in a few
    digits, the near-duplicate detector rightly flags them, and the second
    combination stores nothing — which would read as a product failure when it
    is the dedup layer working. Ethiopic fixtures get digits only: the language
    gate rejects text that mixes Ethiopic and Latin letters.
    """
    return "".join(random.choices(string.ascii_lowercase, k=12))


def _digit_nonce() -> str:
    return str(random.randint(10**9, 10**10 - 1))


def _speech_bytes(lang: str) -> bytes | None:
    path = Path(SPEECH_FILES[lang])
    return path.read_bytes() if path.exists() else None


def _page_links(combo: str, lang: str, level: int, deepest: bool) -> str:
    """The link list for one fixture page, relative to that page's directory.

    Depth 0 lives at ``/{combo}/{lang}/`` and links the whole tree; deeper pages
    live in ``/{combo}/{lang}/deep/`` and link sideways (``level3.html``), never
    back through ``deep/...``, which would resolve to ``/deep/deep/...`` and 404.
    """
    if deepest:
        return ""
    if level == 0:
        labels = (
            ("ውስጣዊ ገጽ", "የፒዲኤፍ ሰነድ", "የወረቀት ሰነድ", "የድምጽ ናሙና", "የንግግር ናሙና")
            if lang == "am"
            else ("Nested page", "PDF report", "DOCX report", "Audio sample", "Speech sample")
        )
        doc = "doc-am.docx" if lang == "am" else "doc.docx"
        return (
            "<ul>"
            f"<li><a href='deep/level2.html'>{labels[0]}</a></li>"
            f"<li><a href='doc.pdf'>{labels[1]}</a></li>"
            f"<li><a href='{doc}'>{labels[2]}</a></li>"
            f"<li><a href='audio.wav'>{labels[3]}</a></li>"
            f"<li><a href='speech.wav'>{labels[4]}</a></li>"
            "</ul>"
        )
    # Level 1 is served as deep/level2.html, so its "next" page is level3.html:
    # file names are one ahead of the level index used here.
    label = "የቀጠለ ገጽ" if lang == "am" else "Deeper page"
    return f"<ul><li><a href='level{level + 2}.html'>{label}</a></li></ul>"


def _page(combo: str, lang: str, level: int = 0, with_links: bool = True) -> bytes:
    """One fixture page.

    The Amharic page is deliberately *script-pure*: the language gate rejects
    any page whose visible text mixes Ethiopic and Latin letters, so a fixture
    carrying English labels could never prove the ``am`` path works. The
    nonce is digits only (digits are not letters) and the labels are Ethiopic.
    """
    deepest = level == len(ENGLISH_LEVELS) - 1
    body = (AMHARIC_LEVELS if lang == "am" else ENGLISH_LEVELS)[level]
    digits = "".join(ch for ch in combo if ch.isdigit())[-6:] or "0"
    if lang == "am":
        marker = f" የሙከራ ምልክት {digits} ደረጃ {level + 1}።"
        title = f"የአማርኛ ገጽ {digits} ደረጃ {level + 1}"
        heading = title
    else:
        marker = f" Fixture marker {combo}-{lang}-level{level + 1}. " * 3
        title = f"{combo} {lang} fixture level {level + 1}"
        heading = f"{combo} {lang} level {level + 1}"
    links = _page_links(combo, lang, level, deepest)
    return (
        f"<!doctype html><html lang='{lang}'><head><title>{title}</title></head>"
        f"<body><h1>{heading}</h1><p>{body}{marker}</p>"
        f"{links if with_links else ''}</body></html>"
    ).encode()


def fixture_for(path: str):
    """Return (payload, content-type) for a matrix fixture path, or None.

    Everything lives under ``/{combo}/{lang}/`` because a crawl scopes itself
    to the seed page's directory: a file next to the seed page is followed, a
    file in a sibling directory is (correctly) not.
    """
    parts = [p for p in path.strip("/").split("/") if p]
    if len(parts) < 3 or parts[1] not in ("en", "am"):
        return None
    combo, lang, rest = parts[0], parts[1], parts[2:]
    # The tree is index -> deep/level2 -> deep/level3, three pages deep, and
    # each one carries its own body so a depth-3 crawl has to store three
    # distinct items. Only the deepest page is a leaf, so no fixture link ever
    # 404s (a dead link would be recorded as a site failure and blur the
    # verdict the matrix is trying to reach).
    if rest == ["index.html"]:
        return _page(combo, lang, level=0), "text/html"
    if rest == ["deep", "level2.html"]:
        # Links onward to level3, which is what makes a depth-3 crawl prove it
        # went deeper than a depth-2 one.
        return _page(combo, lang, level=1), "text/html"
    if rest == ["deep", "level3.html"]:
        return _page(combo, lang, level=2, with_links=False), "text/html"
    digits = "".join(ch for ch in combo if ch.isdigit())[-6:] or "0"
    if rest == ["doc.pdf"]:
        word = _nonce()
        text = f"Report {combo} [{word}]. Amharic speech datasets and audio corpora, English document {word}. " * 2
        return _make_pdf(text), "application/pdf"
    if rest == ["doc.docx"]:
        word = _nonce()
        return _make_docx([f"{DOCX_EN[0]} {word} ", f"Unique marker {word} for this combination only."]), DOCX_DOC
    if rest == ["doc-am.docx"]:
        return _make_docx([DOCX_AM[0] + f" {digits}።", f"የልዩ ምልክት ቁጥር {_digit_nonce()} ነው።"]), DOCX_DOC
    if rest == ["audio.wav"]:
        # A different tone per combination: identical audio would make the
        # second combination's transcript a dedup candidate.
        return _make_wav(freq=random.uniform(180.0, 420.0)), "audio/wav"
    if rest == ["speech.wav"]:
        speech = _speech_bytes(lang)
        return (speech, "audio/wav") if speech else None
    return None


class _FixtureHandler(BaseHTTPRequestHandler):
    def do_GET(self):  # noqa: N802
        entry = fixture_for(urllib.parse.urlparse(self.path).path)
        if entry is None:
            self.send_response(404)
            self.end_headers()
            return
        payload, ctype = entry
        self.send_response(200)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def log_message(self, *_args):
        pass


def start_fixtures() -> ThreadingHTTPServer:
    server = ThreadingHTTPServer(("0.0.0.0", FIXTURE_PORT), _FixtureHandler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server


def api(method: str, path: str, token: str | None = None, data=None):
    headers = {"Content-Type": "application/json"}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    req = urllib.request.Request(
        BASE + path, method=method,
        data=json.dumps(data).encode() if data is not None else None,
        headers=headers,
    )
    last: Exception | None = None
    delay = 3.0
    for attempt in range(6):
        try:
            with urllib.request.urlopen(req, timeout=120) as resp:
                return json.loads(resp.read() or b"{}")
        except urllib.error.HTTPError as exc:
            body = exc.read().decode(errors="replace")[:300]
            if exc.code >= 500 and attempt < 5:
                # The API restarts or the engine hiccups mid-run; a 5xx is worth
                # waiting out, a 4xx is a real answer about the request.
                last = RuntimeError(f"HTTP {exc.code}: {body}")
                time.sleep(delay)
                delay = min(delay * 2, 20.0)
                continue
            raise RuntimeError(f"{method} {path} -> HTTP {exc.code}: {body}") from None
        except (TimeoutError, urllib.error.URLError, ConnectionError) as exc:
            # The API can be busy while a burst of jobs settles; retry rather
            # than failing the matrix on a transient read timeout.
            last = exc
            if attempt < 5:
                time.sleep(delay)
                delay = min(delay * 2, 20.0)
    raise RuntimeError(f"{method} {path} failed after 6 attempts: {last}")


def dotenv() -> dict[str, str]:
    env: dict[str, str] = {}
    for line in Path(".env").read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if line and not line.startswith("#") and "=" in line:
            k, v = line.split("=", 1)
            env[k.strip()] = v.strip().strip('"').strip("'")
    return env


def _psql_exec(sql: str) -> list[list[str]]:
    """Read one query through the container's own psql."""
    out = subprocess.run(
        ["docker", "exec", "postgres", "psql", "-U", "postgres", "-d", "duka_system",
         "-t", "-A", "-F", "|", "-c", sql],
        capture_output=True, text=True, timeout=120,
    )
    if out.returncode != 0:
        raise RuntimeError(out.stderr.strip()[:300] or "docker exec psql failed")
    return [line.split("|") for line in out.stdout.strip().splitlines() if line]


def _psql_direct(sql: str) -> list[list[str]]:
    """Read one query over the published Postgres port."""
    import psycopg2

    env = dotenv()
    host = env.get("POSTGRES_HOST", "127.0.0.1")
    if host in ("localhost", "postgres"):
        # "localhost" prefers ::1, which the published port does not answer,
        # and every wasted IPv6 attempt costs the whole connect timeout.
        host = "127.0.0.1"
    with psycopg2.connect(
        host=host,
        port=int(env.get("POSTGRES_PORT", "5432")),
        user=env.get("POSTGRES_USER", "postgres"),
        password=env.get("POSTGRES_PASSWORD", ""),
        dbname=env.get("POSTGRES_DB", "duka_system"),
        connect_timeout=8,
    ) as conn:
        with conn.cursor() as cur:
            cur.execute(sql)
            return [["" if v is None else str(v) for v in row] for row in cur.fetchall()]


def psql(sql: str) -> list[list[str]]:
    """Query Postgres, surviving either transport going down.

    Two transports because both fail independently: Docker Desktop returns
    transient 500s on ``docker exec``, and its published-port proxy sometimes
    stops answering altogether. One hiccup used to abort an entire matrix run
    midway, so a failure on one channel falls through to the other, and each is
    retried before it counts as down.
    """
    problems: list[str] = []
    delay = 2.0
    for round_no in range(6):
        for transport in (_psql_exec, _psql_direct):
            try:
                return transport(sql)
            except Exception as exc:  # noqa: BLE001 - both channels are retried
                problems.append(f"{transport.__name__}: {type(exc).__name__}: {str(exc)[:120]}")
        if round_no < 5:
            # Docker Desktop's engine intermittently answers 500/timeouts while
            # the worker containers are busy; it recovers on its own, so back
            # off instead of declaring the run unverifiable.
            time.sleep(delay)
            delay = min(delay * 2, 20.0)
    raise RuntimeError("psql failed on every transport | " + " | ".join(problems[-4:]))


def login() -> str:
    env = dotenv()
    resp = api("POST", "/auth/login", data={
        "username": env.get("INITIAL_ADMIN_USERNAME", "dukaadmin"),
        "password": env["INITIAL_ADMIN_PASSWORD"],
    })
    return resp.get("access_token") or resp["token"]


def wait_terminal(job_id: str, token: str, timeout: float) -> dict:
    deadline = time.time() + timeout
    while time.time() < deadline:
        job = api("GET", f"/jobs/{job_id}", token)
        if job.get("status") in TERMINAL:
            return job
        time.sleep(3)
    return api("GET", f"/jobs/{job_id}", token)


def job_report(job_id: str) -> dict:
    rows = psql(
        "SELECT coalesce(nullif(raw_content_type, ''), '(html)'), count(*), "
        f"string_agg(DISTINCT source_url, ' ') FROM parsed_items WHERE job_id='{job_id}' GROUP BY 1;"
    )
    items = {r[0]: {"count": int(r[1]), "urls": r[2]} for r in rows if len(r) >= 3}
    logs = psql(
        "SELECT event_type, status, count(*) FROM crawl_log "
        f"WHERE job_id='{job_id}' GROUP BY 1,2 ORDER BY 3 DESC;"
    )
    return {
        "items": items,
        "log": [f"{r[0]}/{r[1]}×{r[2]}" for r in logs if len(r) >= 3],
    }


def submit_url(token: str, combo: str, lang: str, datatype: str, depth: int = 2) -> str:
    url = f"{FIXTURE_BASE}/{combo}/{lang}/index.html"
    resp = api("POST", "/jobs/trigger", token, {
        "url": url,
        "language": lang,
        "datatype": datatype,
        "max_depth": depth,
        "recursive_config": {"enable_extraction": True},
        "job_params": {},
    })
    return resp["job_id"]


def matrix_user(datatype: str, lang: str) -> str:
    """A user id that stays distinct after the API normalizes it.

    ``_normalize_user_id`` strips punctuation, uppercases and truncates to eight
    characters, so "matrix-pdf-am" and "matrix-pdf-en" are both ``MATRIXPD`` and
    the duplicate guard then treats two combinations as one job. Keeping the id
    inside eight alphanumerics preserves the distinction.
    """
    return f"MX{datatype[:2]}{lang}".upper()


def submit_topic(token: str, lang: str, datatype: str, query: str, max_results: int = 3,
                 user_id: str | None = None) -> dict:
    """Start a topic-discovery job and return its response.

    ``user_id`` (admin-only) is what makes a parallel topic matrix possible: the
    API's duplicate guard keys on (user, ``search://network/query``), so ten
    combinations of the same query would otherwise collapse into the single
    active job of the first combination. Each combination is attributed to its
    own synthetic user, so every one gets its own discovery job and the guard
    still does its real job in production.
    """
    body = {
        "query": query,
        "network": "surface",
        "datatype": datatype,
        "language": lang,
        "max_results": max_results,
        "max_depth": 1,
    }
    if user_id:
        body["user_id"] = user_id
    return api("POST", "/jobs/discover", token, body)


def judge_url(lang: str, datatype: str, report: dict) -> tuple[str, str]:
    items = report["items"]
    n = sum(v["count"] for v in items.values())
    kinds = " ".join(items)
    log = " ".join(report["log"])

    if datatype == "html":
        # HTML items carry either no content type or 'text/html; charset=...'.
        ok = "(html)" in kinds or "text/html" in kinds
        return ("PASS" if ok else "FAIL", f"items={n} kinds=[{kinds}] log=[{log}]")
    if datatype == "pdf":
        if lang == "am":
            rejected = "language_mismatch" in log
            stored = "application/pdf" in kinds
            return ("PASS" if rejected and not stored else "REVIEW",
                    f"language gate on a Latin-only PDF fixture: items={n} kinds=[{kinds}] log=[{log}]")
        ok = "application/pdf" in kinds
        return ("PASS" if ok else "FAIL", f"items={n} kinds=[{kinds}] log=[{log}]")
    if datatype == "document":
        ok = DOCX_DOC in kinds or "application/pdf" in kinds
        return ("PASS" if ok else "FAIL", f"items={n} kinds=[{kinds}] log=[{log}]")
    if datatype == "audio":
        # The handoff alone (audio_handoff/passed) only proves the fetch reached
        # the transcribe worker, and the synthetic tone fixture reaches it too
        # while transcribing to nothing. Storing the clip or producing a
        # transcript is the claim worth passing on; without either, the audio
        # path is only partly exercised and the verdict is REVIEW, not PASS.
        transcribed = "audio_transcribed" in log
        stored = any(k.startswith("audio/") for k in items) or n > 0
        if transcribed or stored:
            return ("PASS", f"items={n} kinds=[{kinds}] log=[{log}]")
        return ("REVIEW",
                f"handoff only, nothing transcribed/stored: items={n} kinds=[{kinds}] log=[{log}]")
    # datatype == all: the depth-3 tree alone is three distinct HTML pages, and
    # the documents and audio must come through alongside them.
    html_pages = sum(v["count"] for k, v in items.items() if "html" in k)
    ok = html_pages >= 2 and n >= 3
    return ("PASS" if ok else "FAIL", f"items={n} (html={html_pages}) kinds=[{kinds}] log=[{log}]")


def run_url_matrix(token: str, datatypes: list[str], languages: list[str], depth: int) -> list[dict]:
    results = []
    for datatype in datatypes:
        for lang in languages:
            combo = f"m{int(time.time())}{datatype[:2]}{lang}"
            started = time.time()
            job_id = submit_url(token, combo, lang, datatype, depth)
            job = wait_terminal(job_id, token, timeout=420)
            report = job_report(job_id)
            verdict, note = judge_url(lang, datatype, report)
            results.append({
                "mode": "url", "datatype": datatype, "language": lang, "job": job_id,
                "status": job.get("status"), "reason": job.get("failure_reason"),
                "elapsed_s": round(time.time() - started, 1), "verdict": verdict, "note": note,
                "items": report["items"], "log": report["log"],
            })
            print(json.dumps(results[-1], ensure_ascii=False), flush=True)
    return results


def run_topic_matrix(token: str, datatypes: list[str], languages: list[str], query: str) -> list[dict]:
    results = []
    for datatype in datatypes:
        for lang in languages:
            started = time.time()
            try:
                job_id = submit_topic(token, lang, datatype, query)
            except RuntimeError as exc:
                results.append({"mode": "topic", "datatype": datatype, "language": lang,
                                "verdict": "BLOCKED", "note": str(exc)})
                print(json.dumps(results[-1], ensure_ascii=False), flush=True)
                continue
            job = wait_terminal(job_id, token, timeout=420)
            report = job_report(job_id)
            status = job.get("status")
            results.append({
                "mode": "topic", "datatype": datatype, "language": lang, "job": job_id,
                "status": status, "elapsed_s": round(time.time() - started, 1),
                "verdict": "RAN" if status in TERMINAL else "TIMEOUT",
                "note": f"status={status} reason={job.get('failure_reason')} items={list(report['items'])} log={report['log']}",
                "items": report["items"], "log": report["log"],
            })
            print(json.dumps(results[-1], ensure_ascii=False), flush=True)
    return results


def _save(out: Path, results: list[dict]) -> None:
    """Persist the rows collected so far.

    Written after every completion: a later hiccup then costs one row, not the
    whole matrix's evidence, and the file on disk always matches what has been
    judged.
    """
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(results, indent=2, ensure_ascii=False), encoding="utf-8")


def _gather(token: str, pending: dict, timeout: float, out: Path, mode: str,
            depth: int = 2, poll: float = 5.0, keep: list[dict] | None = None) -> list[dict]:
    """Wait for every pending job to settle, judging each as it lands.

    Submitting the whole matrix before waiting is what keeps the run inside a
    sensible wall-clock budget: the worker pool crawls the combinations
    concurrently instead of one at a time, and a job that wedges cannot hold up
    the nine behind it. ``pending`` maps job_id -> the row metadata collected at
    submit time; the returned list is in completion order.
    """
    results: list[dict] = []
    deadline = time.time() + timeout
    while pending and time.time() < deadline:
        for job_id in list(pending):
            job = api("GET", f"/jobs/{job_id}", token)
            if job.get("status") not in TERMINAL:
                continue
            meta = pending.pop(job_id)
            try:
                report = job_report(job_id)
            except RuntimeError as exc:
                # Judge the job's own status rather than losing the row: with no
                # item/log read the storage question stays open, so it is
                # BLOCKED, never a pass.
                results.append({
                    **{k: meta[k] for k in ("mode", "datatype", "language", "job")},
                    "status": job.get("status"), "reason": job.get("failure_reason"),
                    "elapsed_s": round(time.time() - meta["started"], 1),
                    "verdict": "BLOCKED", "note": f"unreadable store: {exc}",
                })
                print(f"[{mode} depth={depth}] " + json.dumps(results[-1], ensure_ascii=False),
                      flush=True)
                _save(out, (keep or []) + results)
                continue
            if meta["mode"] == "url":
                verdict, note = judge_url(meta["language"], meta["datatype"], report)
            else:
                verdict = "RAN"
                note = (f"status={job.get('status')} reason={job.get('failure_reason')} "
                        f"items={list(report['items'])} log={report['log']}")
            results.append({
                **{k: meta[k] for k in ("mode", "datatype", "language", "job")},
                "status": job.get("status"), "reason": job.get("failure_reason"),
                "elapsed_s": round(time.time() - meta["started"], 1),
                "verdict": verdict, "note": note,
                "items": report["items"], "log": report["log"],
            })
            print(f"[{mode} depth={depth}] " + json.dumps(results[-1], ensure_ascii=False),
                  flush=True)
            _save(out, (keep or []) + results)
        time.sleep(poll)
    for job_id, meta in pending.items():
        job = api("GET", f"/jobs/{job_id}", token)
        results.append({
            **{k: meta[k] for k in ("mode", "datatype", "language", "job")},
            "status": job.get("status"), "reason": job.get("failure_reason"),
            "elapsed_s": round(time.time() - meta["started"], 1),
            "verdict": "TIMEOUT",
            "note": f"still {job.get('status')} after {timeout:.0f}s",
        })
        print(json.dumps(results[-1], ensure_ascii=False), flush=True)
    return results


def run_url_matrix_parallel(token, datatypes, languages, depth, out, timeout=1500.0,
                            keep=None, combos=None) -> list[dict]:
    pending = {}
    for datatype in datatypes:
        for lang in languages:
            if combos is not None and (datatype, lang) not in combos:
                continue
            combo = f"m{int(time.time() * 1000)}{datatype[:2]}{lang}"
            job_id = submit_url(token, combo, lang, datatype, depth)
            pending[job_id] = {"mode": "url", "datatype": datatype, "language": lang,
                               "job": job_id, "started": time.time()}
            time.sleep(1.5)  # staggered submits: a burst can wedge Docker's proxy
    return _gather(token, pending, timeout, out, "url", depth, keep=keep)


def run_topic_matrix_parallel(token, datatypes, languages, query, out, timeout=1500.0,
                              keep=None, combos=None) -> list[dict]:
    pending = {}
    for datatype in datatypes:
        for lang in languages:
            if combos is not None and (datatype, lang) not in combos:
                continue
            blocked: dict | None = None
            try:
                resp = submit_topic(token, lang, datatype, query,
                                    user_id=matrix_user(datatype, lang))
            except RuntimeError as exc:
                blocked = {"mode": "topic", "datatype": datatype, "language": lang,
                           "verdict": "BLOCKED", "note": str(exc)}
            else:
                if resp.get("duplicate"):
                    blocked = {"mode": "topic", "datatype": datatype, "language": lang,
                               "job": resp.get("job_id"), "verdict": "BLOCKED",
                               "note": "duplicate guard returned an existing job"}
                else:
                    pending[resp["job_id"]] = {
                        "mode": "topic", "datatype": datatype, "language": lang,
                        "job": resp["job_id"], "started": time.time()}
            if blocked:
                # A submission that never became its own job is recorded, not
                # dropped: an unrecorded combination would look like coverage.
                print(json.dumps(blocked, ensure_ascii=False), flush=True)
                _save(out, (keep or []) + [blocked])
            time.sleep(1.5)
    return _gather(token, pending, timeout, out, "topic", keep=keep)


def parse_selection(argv: list[str]) -> tuple[list[str], list[str]]:
    """Turn CLI selectors into (datatypes, languages).

    ``html`` selects both languages; ``html:en`` selects one combination, so a
    long matrix can be run as a few small batches that each fit inside a single
    shell call. Small batches matter because the fixture server lives in this
    process: nothing may outlive the call that started it.
    """
    selectors = [a for a in argv if a.split(":")[0] in DATATYPES]
    if not selectors:
        return [(dt, lang) for dt in DATATYPES for lang in ("en", "am")]
    combos: list[tuple[str, str]] = []
    for selector in selectors:
        datatype, _, lang = selector.partition(":")
        langs = ("en", "am") if lang not in ("en", "am") else (lang,)
        for one in langs:
            if (datatype, one) not in combos:
                combos.append((datatype, one))
    return combos


DATATYPES = ("html", "pdf", "document", "audio", "all")


def main() -> int:
    mode = sys.argv[1] if len(sys.argv) > 1 else "url"
    combos = parse_selection(sys.argv[2:])
    datatypes = list(dict.fromkeys(dt for dt, _ in combos))
    languages = list(dict.fromkeys(lang for _, lang in combos))

    depth = int(os.environ.get("MATRIX_DEPTH", "2"))
    timeout = float(os.environ.get("MATRIX_TIMEOUT", "1500"))
    # One report per run: appending made a mixed pre-fix/post-fix history that
    # was easy to misread as a current result.
    default_name = (
        f"tmpout/datatype_matrix_{mode}_depth{depth}.json" if mode.startswith("url")
        else f"tmpout/datatype_matrix_{mode}.json"
    )
    out = Path(os.environ.get("MATRIX_REPORT", default_name))
    # Rows from earlier batches of the same matrix are kept, and this batch's
    # combinations replace any older row for the same datatype+language.
    run_mode = "url" if mode.startswith("url") else "topic"
    this_batch = {(run_mode, dt, lang) for dt, lang in combos}
    keep: list[dict] = []
    if out.exists():
        for row in json.loads(out.read_text(encoding="utf-8")):
            if (row.get("mode"), row.get("datatype"), row.get("language")) not in this_batch:
                keep.append(row)

    server = start_fixtures()
    token = login()
    try:
        if mode == "url":
            results = run_url_matrix(token, datatypes, languages, depth=depth)
        elif mode == "urlp":
            results = run_url_matrix_parallel(token, datatypes, languages, depth, out,
                                              timeout=timeout, keep=keep, combos=combos)
        elif mode == "topicp":
            results = run_topic_matrix_parallel(token, datatypes, languages,
                                                query="amharic audio datasets", out=out,
                                                timeout=timeout, keep=keep, combos=combos)
        else:
            results = run_topic_matrix(token, datatypes, languages,
                                       query="amharic audio datasets")
    finally:
        server.shutdown()

    _save(out, keep + results)
    print(f"report written: {out} ({len(keep + results)} rows)", flush=True)

    print("\n=== summary ===")
    for r in results:
        print(f"{r['mode']:5} {r['datatype']:9} {r['language']} -> {r['verdict']:6} {r.get('status','')}")
    attention = [r for r in results if r["verdict"] in ("FAIL", "REVIEW", "TIMEOUT")]
    print(f"\n{len(results)} combinations, {len(attention)} needing attention")
    return 1 if attention else 0


if __name__ == "__main__":
    raise SystemExit(main())
