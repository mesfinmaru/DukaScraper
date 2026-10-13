"""
Deep Worker — Headless browser rendering pipeline.

Consumes crawl requests from Kafka, renders pages via Patchright (patched
Playwright) to bypass Cloudflare / Akamai bot management, solves CAPTCHAs,
handles login forms, extracts DOM + cookies, and publishes structured results
back to Kafka (crawl.parsed).

Anti-bot countermeasures:
  - Patchright strips CDP signatures, C++ automation markers, and TLS/JA3
    fingerprints at the driver level.
  - Chromium flags disable IPv6 resolution, DNS prefetch, and Blink
    automation features that trigger bot detection.
  - Modular UniversalCaptchaSolver handles Cloudflare Turnstile, Google
    reCAPTCHA v2 (audio), and static image CAPTCHAs (OCR).

Navigation strategy:
  - Stage 1: goto(wait_until="commit") captures response headers without
    blocking on full DOM load — eliminates HTTP 599 hanging states.
  - Stage 2 (fallback): retry with domcontentloaded on timeout.
  - After navigation, solver pipeline runs against any detected challenges.
"""

import asyncio
import contextvars
import httpx
import io
import json
import logging
import os
import re
import signal
import sys
import time

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from minio import Minio
from patchright.async_api import (
    BrowserContext,
    Page,
    Response,
    async_playwright,
)
from browserforge.fingerprints import Screen
from pydantic import ValidationError

# --- Path Setup (matches surface/dark worker convention) ---
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "../../")))

# --- Environment-aware settings ---
APP_ENV = os.getenv("APP_ENV")
if APP_ENV == "wsl":
    from app.common.config import wsl_settings  # noqa

from app.common.config.settings import settings
from app.common.logger.logger import setup_logging as _setup_worker_logging
from app.language.cleaning.cleaner import clean_and_extract_text
from app.language.language_detection.detector import detect_language_from_text, ETHIOPIC_LANGUAGES
from app.language.language_filter import filter_language
from app.language.quality.scorer import score_text_quality

# All languages the pipeline can detect and store
SUPPORTED_LANGUAGES = ETHIOPIC_LANGUAGES | {
    "en", "fr", "es", "de", "it", "pt", "sw", "tr", "hi", "ar", "ru",
}
from app.pipeline.schemas import CrawlRequest, CrawlResult, ParsedItem, ParsedItemData
from app.services.browser_interaction_service import BrowserInteractionEngine
from app.services.content_fingerprint_service import generate_fingerprint
from app.services.content_ingestion_service import ContentIngestionService, ContentKind
from app.services.link_extraction_service import LinkExtractionService
from app.services.page_interaction_service import detect_search_forms
from app.services.raw_object_store import RawObjectStore

RAW_STORE = RawObjectStore()
from app.common.utils.minio_naming import parsed_name, raw_name, raw_suffix, site_from_url
from app.services.portal_handler import (
    PortalHandler,
    PortalConfig,
    find_config_for_url,
    handle_http_interstitial,
    generic_portal_login,
)
from app.services.auto_signup_handler import auto_signup_handler
from app.common.job_events import (
    install_job_log_relay,
    publish_job_stage,
    reset_current_job_id,
    set_current_job_id,
)
from app.services.credential_service import credential_service
from app.storage.clickhouse.client import ch_client
from app.storage.postgres.client import pg_client
from workers.common import (
    complete_job_task_from_message,
    bind_durable_task_lease,
    claim_durable_task_from_message,
    extract_and_queue_children,
    extract_job_context,
    fail_job_from_message,
    handoff_durable_task,
    start_durable_task_heartbeat,
    stop_durable_task_heartbeat,
    unbind_durable_task_lease,
    owns_message,
    shared_proxy_manager,
    wait_while_paused as _wait_while_paused,
)
from workers.health import HealthServer
from workers.metrics import WorkerMetrics

# Optional: audio solver for reCAPTCHA v2
try:
    from playwright_recaptcha import recaptchav2

    HAS_RECAPTCHA_LIB: bool = True
except ImportError:
    HAS_RECAPTCHA_LIB = False

# Optional: Tesseract OCR for static image CAPTCHAs
try:
    import pytesseract
    from PIL import Image

    HAS_OCR_LIB: bool = True
except ImportError:
    HAS_OCR_LIB = False

# Optional: Camoufox (Firefox-based anti-fingerprint browser) for Cloudflare fallback
try:
    from camoufox.async_api import AsyncCamoufox

    HAS_CAMOUFOX: bool = True
except ImportError:
    HAS_CAMOUFOX = False

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------
# Only configure root logging when executed as a script. When imported as a
# module (tests, tooling), leave the host process's logging setup untouched.
#
# In the container this has to be the shared JSON setup, not basicConfig: every
# other worker (surface, dark, discovery, parser, transcribe, exporter) logs one
# JSON object per line, so the deep worker was the only container whose output
# could not be parsed the same way — its timing/phase lines arrived as bare
# prose alongside everyone else's structured records.
if __name__ == "__main__" or __name__ == "workers.deep-worker.main":
    if APP_ENV == "docker":
        _setup_worker_logging(level=logging.INFO, json_output=True)
    else:
        logging.basicConfig(
            level=logging.INFO,
            format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
        )
logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Kafka & Pipeline Configuration
# ---------------------------------------------------------------------------
KAFKA_BOOTSTRAP_SERVERS: str = settings.KAFKA_BOOTSTRAP_SERVERS
CONSUME_TOPIC: str = settings.crawl_request_topic
PRODUCE_TOPIC: str = settings.crawl_parsed_topic
CRAWL_RAW_TOPIC: str = settings.crawl_raw_topic
WORKER_TYPE: str = "deep"

# ---------------------------------------------------------------------------
# MinIO — raw payload storage
# ---------------------------------------------------------------------------
RAW_BUCKET: str = settings.MINIO_RAW_BUCKET
PARSED_BUCKET: str = settings.MINIO_PARSED_BUCKET

_minio_client = Minio(
    settings.MINIO_ENDPOINT,
    access_key=settings.MINIO_ROOT_USER,
    secret_key=settings.MINIO_ROOT_PASSWORD,
    secure=settings.MINIO_SECURE,
)

# ---------------------------------------------------------------------------
# Concurrency — cap parallel browser jobs to avoid resource exhaustion
# ---------------------------------------------------------------------------
MAX_CONCURRENT_JOBS: int = settings.DEEP_MAX_CONCURRENT_JOBS
_semaphore: asyncio.Semaphore = asyncio.Semaphore(MAX_CONCURRENT_JOBS)

# ---------------------------------------------------------------------------
# Browser launch arguments — anti-detection hardening
# ---------------------------------------------------------------------------
CHROMIUM_ARGS: list[str] = settings.DEEP_CHROMIUM_ARGS
DEFAULT_USER_AGENT: str = settings.DEEP_DEFAULT_USER_AGENT
BROWSER_CONTEXT_KWARGS: dict[str, object] = settings.DEEP_BROWSER_CONTEXT_KWARGS

# ---------------------------------------------------------------------------
# Concurrency guard for the Camoufox stealth fallback.
#
# Measured ceiling, not a guess: the deep worker runs up to
# DEEP_MAX_CONCURRENT_JOBS Chromium contexts, and every one of those that hits
# Cloudflare launches a *second*, headful Firefox on top. On a 7.6 GB container
# that combination exhausts memory — observed as OSError "Cannot allocate
# memory" while importing the worker module, and as portal logins dying on
# "Click Login button: Timeout 30000ms exceeded" (Playwright's actionability
# wait cannot complete when the machine is swapping).
#
# A shared X display was measured and ruled out as the cause: two concurrent
# portal logins on one display succeeded 2/2, and two on separate displays
# 2/2 in the same time. The limit is RAM, so the fallback is what gets bounded.
# ---------------------------------------------------------------------------
def _resolve_camoufox_limit() -> int:
    """Read the Camoufox concurrency limit, tolerating bad or absent config.

    int() rather than max() directly, so a mocked or non-numeric settings value
    cannot take the whole worker down at import time.
    """
    try:
        return max(1, int(settings.DEEP_MAX_CONCURRENT_CAMOUFOX))
    except (TypeError, ValueError):
        return 2


_camoufox_slots = asyncio.Semaphore(_resolve_camoufox_limit())
# Measured, not guessed. One headful Camoufox over this container's Xvfb costs
# ~650 MiB of container memory (606 MiB -> 1259 MiB on launch) with a 437 MiB
# peak Firefox process tree, and launched + loaded a page + closed in 14.9s.
# See tmpout/camoufox_memory_probe.py. The old 1400 MiB floor therefore refused
# fallbacks that would plainly have fit: a depth-1 crawl of scrapingcourse.com
# logged "Camoufox fallback skipped at 1305 MiB available; minimum is 1400 MiB"
# and failed pages on the interstitial that the same box cleared minutes
# earlier. 900 MiB keeps ~250 MiB of headroom above the real peak while still
# refusing a launch that cannot fit.
CAMOUFOX_MIN_AVAILABLE_MEMORY_MB = max(
    0, int(os.getenv("DEEP_CAMOUFOX_MIN_AVAILABLE_MEMORY_MB", "900"))
)

# How long one fingerprint attempt may take, launch included. The default used
# to be 75s, which is shorter than a headful Firefox launch (~20-30s under
# Xvfb) plus a managed-challenge poll: measured on scrapingcourse.com, every
# attempt was killed mid-verification with "Camoufox attempt N exceeded 75s
# cap", so the browser never got to finish a challenge it was passing. The cap
# still exists — one stuck browser must not hold a slot forever — but it now
# leaves room for the work.
CAMOUFOX_ATTEMPT_CAP_SECONDS: float = max(
    60.0, float(os.getenv("DEEP_CAMOUFOX_ATTEMPT_CAP_SECONDS", "120"))
)

# How long to queue behind another in-flight fallback before giving up. This
# must outlast one full attempt by whichever job holds the slot, or the third
# concurrent challenge job always loses: measured with 13 jobs at once, the
# `/antibot-challenge` page failed with "No Camoufox slot free within 30s" and
# then reported "Camoufox fallback FAILED", although Camoufox never ran.
#
# 170s was still too short: the holder of the slot may need a whole ATTEMPT
# SEQUENCE (max_retries x CAMOUFOX_ATTEMPT_CAP_SECONDS = 3 x 120s), and on a
# depth-1 crawl of scrapingcourse.com the three Cloudflare pages queued behind
# each other, two gave up with "No Camoufox slot free within 170s" and the job
# failed them on the interstitial — while a sibling page had just proved the
# same browser clears the same challenge. Queue time is credited back to the
# waiting page (see _PageBudget), so waiting longer costs that page nothing but
# wall time.
CAMOUFOX_SLOT_WAIT_SECONDS: float = max(
    30.0, float(os.getenv("DEEP_CAMOUFOX_SLOT_WAIT_SECONDS", "360"))
)

# How long to wait for concurrent browsers to release memory before refusing a
# fallback for lack of RAM (see _acquire_camoufox_slot).
CAMOUFOX_MEMORY_WAIT_ATTEMPTS: int = max(
    0, int(os.getenv("DEEP_CAMOUFOX_MEMORY_WAIT_ATTEMPTS", "6"))
)
CAMOUFOX_MEMORY_WAIT_INTERVAL: float = max(
    0.0, float(os.getenv("DEEP_CAMOUFOX_MEMORY_WAIT_INTERVAL", "5"))
)
PORTAL_HANDLER_TIMEOUT_SECONDS = float(
    os.getenv("DEEP_PORTAL_HANDLER_TIMEOUT_SECONDS", "90")
)


def _available_memory_mb() -> int | None:
    """Read the host-visible memory budget exposed by Docker/Linux."""
    try:
        with open("/proc/meminfo", encoding="ascii") as meminfo:
            for line in meminfo:
                if line.startswith("MemAvailable:"):
                    return int(line.split()[1]) // 1024
    except (OSError, ValueError, IndexError):
        return None
    return None


async def _acquire_camoufox_slot(job_id: str) -> bool:
    """Acquire a fallback slot only when another browser fits in RAM.

    Waiting is the cheap outcome: the alternative is a certain failure. The wait
    is bounded by what this job can still afford, so a page near its budget
    deadline gives up instead of stalling past it.
    """
    queued_at = time.monotonic()
    wait_for_slot = CAMOUFOX_SLOT_WAIT_SECONDS
    remaining = _remaining_message_budget()
    if remaining is not None:
        wait_for_slot = min(wait_for_slot, max(5.0, remaining - 20.0))
    try:
        await asyncio.wait_for(_camoufox_slots.acquire(), timeout=wait_for_slot)
    except (asyncio.TimeoutError, TimeoutError):
        _credit_message_budget(time.monotonic() - queued_at)
        logger.warning(
            "[%s] No Camoufox slot free within %.0fs — returning the best "
            "Patchright content",
            job_id, wait_for_slot,
        )
        return False

    # Memory is measured with a bounded retry rather than once. A whole-site
    # crawl runs several browsers at the same time, so the first reading is
    # taken at the worst possible moment — right after a sibling browser was
    # launched — while the memory it is holding is released again when that
    # sibling closes. Measured on a depth-1 crawl of scrapingcourse.com:
    # `/login/cf-antibot` was refused at 1305 MiB (minimum 1400) and failed on
    # the interstitial, although the same page cleared in ~30s minutes earlier.
    # Waiting here is bounded and cheap; failing is not.
    available = _available_memory_mb()
    if (
        available is not None
        and CAMOUFOX_MIN_AVAILABLE_MEMORY_MB
        and available < CAMOUFOX_MIN_AVAILABLE_MEMORY_MB
    ):
        for _ in range(CAMOUFOX_MEMORY_WAIT_ATTEMPTS):
            await asyncio.sleep(CAMOUFOX_MEMORY_WAIT_INTERVAL)
            available = _available_memory_mb()
            if available is None or available >= CAMOUFOX_MIN_AVAILABLE_MEMORY_MB:
                break
    if (
        available is not None
        and CAMOUFOX_MIN_AVAILABLE_MEMORY_MB
        and available < CAMOUFOX_MIN_AVAILABLE_MEMORY_MB
    ):
        _camoufox_slots.release()
        _credit_message_budget(time.monotonic() - queued_at)
        logger.warning(
            "[%s] Camoufox fallback skipped at %d MiB available; "
            "minimum is %d MiB (waited %.0fs for siblings to release memory)",
            job_id, available, CAMOUFOX_MIN_AVAILABLE_MEMORY_MB,
            CAMOUFOX_MEMORY_WAIT_ATTEMPTS * CAMOUFOX_MEMORY_WAIT_INTERVAL,
        )
        return False
    # Waiting for RAM is queuing for the same shared browser, so it is credited
    # back too. Without this a page that waited 30s for a sibling browser to
    # close started its attempt with 30s less budget than a page that arrived
    # when memory was free — the difference between clearing and timing out.
    _credit_message_budget(time.monotonic() - queued_at)
    logger.info(
        "[%s] Camoufox slot acquired with %s MiB available",
        job_id, available if available is not None else "unknown",
    )
    return True

# ---------------------------------------------------------------------------
# Stealth: comprehensive JavaScript-level anti-detection overrides.
# Injected BEFORE any page scripts via context.add_init_script().
# Covers 6 detection vectors that Cloudflare Turnstile probes:
#   1. navigator / DOM API signals
#   2. WebGL / Canvas / AudioContext fingerprinting
#   3. Browser object structure (chrome, plugins, mimeTypes)
#   4. Permissions & API availability
#   5. Screen / viewport consistency
#   6. CDP / automation residual markers
# ---------------------------------------------------------------------------
STEALTH_INIT_SCRIPT: str = settings.DEEP_STEALTH_INIT_SCRIPT

# =========================================================================
# Camoufox Fingerprint Profiles — Cloudflare bypass fallback
# =========================================================================
# When Patchright fails to clear a Cloudflare managed challenge, we fall back
# to Camoufox (Firefox-based, anti-fingerprint) and rotate through these
# profiles to avoid repeated detection by the same fingerprint.
#
# Every profile pairs its locale with a timezone that a real machine using that
# locale would plausibly report. The pairing is the point, not decoration.
#
# Camoufox draws its fingerprint from BrowserForge, whose property set has no
# timezone, so unless a launch supplies one the browser falls back to the
# *process* timezone. In a container that is UTC, which produced a fingerprint
# claiming Windows + en-US while the JS clock said UTC - a combination no real
# Windows user has, and one Cloudflare answers with an interstitial that never
# resolves: the challenge engine starts, Turnstile loads, no widget is ever
# rendered, no cf_clearance is issued, and every retry burns its full budget.
#
# Measured against www.scrapingcourse.com/cloudflare-challenge, interleaved so
# IP-reputation drift cannot explain it: 0/3 passes with the implicit UTC
# default, 3/3 passes (~19s each) once each profile carried a timezone.
#
# These are the primary pairing. geoip (below) is an escalation, not a
# replacement: it derives the zone from the actual egress IP, which is what you
# want behind a proxy in another country, but it costs a network lookup, so
# DEEP_BROWSER_GEOIP="auto" only reaches for it after the first, network-free
# attempt has failed to clear a challenge.
CAMOUFOX_FINGERPRINT_PROFILES: list[dict[str, object]] = [
    {
        "os": "windows",
        "screen": (1920, 1080),
        "window": (1920, 1040),
        "locale": "en-US",
        "timezone": "America/New_York",
        "webgl": ("Intel", "Intel(R) UHD Graphics 630"),
    },
    {
        "os": "macos",
        "screen": (2560, 1440),
        "window": (2560, 1400),
        "locale": "en-GB",
        "timezone": "Europe/London",
        "webgl": ("Apple", "Apple M1"),
    },
    {
        "os": "linux",
        "screen": (1920, 1080),
        "window": (1920, 1040),
        "locale": "de-DE",
        "timezone": "Europe/Berlin",
        "webgl": ("Mesa", "Mesa OpenGL"),
    },
    {
        "os": "windows",
        "screen": (1366, 768),
        "window": (1366, 728),
        "locale": "fr-FR",
        "timezone": "Europe/Paris",
        "webgl": ("NVIDIA", "NVIDIA GeForce GTX 1050 Ti"),
    },
    {
        "os": "macos",
        "screen": (1440, 900),
        "window": (1440, 860),
        "locale": "es-ES",
        "timezone": "Europe/Madrid",
        "webgl": ("Apple", "Apple M2"),
    },
    {
        "os": "linux",
        "screen": (2560, 1440),
        "window": (2560, 1400),
        "locale": "ja-JP",
        "timezone": "Asia/Tokyo",
        "webgl": ("NVIDIA", "NVIDIA GeForce RTX 3060"),
    },
    {
        "os": "windows",
        "screen": (2560, 1440),
        "window": (2560, 1400),
        "locale": "pt-BR",
        "timezone": "America/Sao_Paulo",
        "webgl": ("AMD", "AMD Radeon RX 580"),
    },
]


def _get_camoufox_profile(attempt: int) -> dict[str, object]:
    """Select a fingerprint profile based on attempt number.

    Profiles rotate with wrap-around so repeated retries never use the
    same fingerprint twice in a row.
    """
    idx = attempt % len(CAMOUFOX_FINGERPRINT_PROFILES)
    return CAMOUFOX_FINGERPRINT_PROFILES[idx]


#: Cached result of the one-off geoip pre-flight. None means "not probed yet".
_geoip_probe_result: bool | None = None

#: The pre-flight's geolocation payload, kept so the timezone can be read
#: without a second lookup inside the solve path.
_geoip_geolocation: dict[str, object] | None = None


def camoufox_geoip_usable() -> bool:
    """One-off check that `geoip=True` will actually work in this process.

    `geoip=True` needs the `camoufox[geoip]` extra *and* a reachable public-IP
    service *and* the MaxMind database. Camoufox raises at launch when any of
    those is missing, which would burn one of the three challenge attempts and
    75 seconds of the page budget - so the whole lookup is done once here, up
    front, and the answer is cached.

    Doing the work rather than just checking imports is deliberate: an image
    built without network access to the MaxMind mirror has maxminddb installed
    and no database, and only the real call distinguishes the two.
    """
    global _geoip_probe_result, _geoip_geolocation
    if _geoip_probe_result is not None:
        return _geoip_probe_result
    try:
        from camoufox.geolocation import get_geolocation
        from camoufox.utils import public_ip

        geolocation = get_geolocation(public_ip())
        # Camoufox returns a `camoufox.locales.Geolocation` dataclass (fields,
        # not mapping entries), so normalize to the single field this worker
        # needs rather than assuming a dict shape.
        zone = (
            geolocation.get("timezone")
            if isinstance(geolocation, dict)
            else getattr(geolocation, "timezone", None)
        )
        _geoip_geolocation = {"timezone": str(zone)} if zone else None
        _geoip_probe_result = True
        logger.info("Camoufox geoip ready — browser timezone will follow the egress IP")
    except Exception as exc:
        _geoip_probe_result = False
        logger.warning(
            "Camoufox geoip unavailable (%s) — falling back to the per-profile "
            "timezone; install camoufox[geoip] and allow egress for IP-coherent zones",
            exc,
        )
    return _geoip_probe_result


def camoufox_geoip_timezone() -> str | None:
    """The egress IP's IANA timezone, from the cached geoip pre-flight.

    Returns None when nothing has been probed yet, or when geoip cannot resolve
    a zone (no database, no network, no timezone in the payload). Callers must
    keep their old behaviour in that case rather than guess — and, importantly,
    this never triggers the probe itself: the lookup belongs at startup, not
    inside a job's solve path.
    """
    if not _geoip_geolocation:
        return None
    zone = _geoip_geolocation.get("timezone")
    return str(zone) if zone else None


def _timezone_offset_minutes(zone: str) -> int | None:
    """Current UTC offset of *zone*, or None when it cannot be resolved."""
    try:
        from datetime import datetime
        from zoneinfo import ZoneInfo

        offset = datetime.now(ZoneInfo(zone)).utcoffset()
        return int(offset.total_seconds() // 60) if offset is not None else None
    except Exception:
        return None


def _profile_timezone_contradicts_egress(profile_timezone: str) -> bool:
    """Whether a profile's clock disagrees with the egress IP's own zone.

    Cloudflare fingerprints the pair. A window that reports a timezone the
    request's network does not belong to is one of the strongest bot signals
    there is — and that is exactly this deployment: the egress is in Ethiopia
    (Africa/Addis_Ababa, UTC+3) while the first Camoufox profile ships a
    Windows/en-US fingerprint with an America/New_York clock (UTC-4). `auto`
    mode used the profile's clock on attempt 1 and only reached for geoip on
    attempt 2, so the first — and most valuable — attempt was guaranteed to be
    rejected, then killed at the cap.

    Comparing *offsets* rather than names keeps the fast, network-free path for
    a deployment whose profiles already agree with its egress (the reason geoip
    was lazy in the first place).
    """
    egress_zone = camoufox_geoip_timezone()
    if not egress_zone:
        return False
    profile_offset = _timezone_offset_minutes(profile_timezone)
    egress_offset = _timezone_offset_minutes(egress_zone)
    if profile_offset is None or egress_offset is None:
        return profile_timezone.strip().lower() != egress_zone.strip().lower()
    return profile_offset != egress_offset


def _geoip_mode() -> str:
    """The configured geoip behavior, normalized to "auto"/"on"/"off".

    Prefers ``settings.browser_geoip_mode()`` but does not require it: the unit
    test harness replaces the settings module with a mock, so reading the raw
    attribute and normalizing here keeps the two paths in agreement.
    """
    resolver = getattr(settings, "browser_geoip_mode", None)
    if callable(resolver):
        mode = resolver()
        if isinstance(mode, str) and mode in {"auto", "on", "off"}:
            return mode
    raw = getattr(settings, "DEEP_BROWSER_GEOIP", "auto")
    if isinstance(raw, bool):
        return "on" if raw else "off"
    value = str(raw).strip().lower()
    if value in {"on", "true", "1", "yes"}:
        return "on"
    if value in {"off", "false", "0", "no"}:
        return "off"
    return "auto"


# Dark-network TLDs. A .onion page is only reachable through Tor, so the stealth
# fallback has to be told to use the same proxy the job's Chromium context does.
_DARK_WEB_SUFFIXES = (".onion", ".i2p", ".loki", ".zeronet")


def _dark_web_proxy_for(url: str) -> dict[str, str] | None:
    """Playwright/Camoufox proxy dict for a dark-web target, else None.

    Without this the Camoufox fallback launched a browser with no proxy and
    therefore could never load the page it was launched for: a .onion host does
    not resolve outside Tor. The dark worker escalates gate shells on .onion
    services to this worker (measured on the target in the docstring of
    ``_html_is_js_gate_shell``), so a proxy-less fallback there was a guaranteed
    failure dressed up as a challenge that could not be cleared.
    """
    try:
        from urllib.parse import urlparse

        hostname = (urlparse(url).hostname or "").lower()
    except Exception:
        return None
    if not hostname.endswith(_DARK_WEB_SUFFIXES):
        return None
    if not shared_proxy_manager.is_active:
        return None
    return shared_proxy_manager.get_browser_proxy()


def _camoufox_launch_kwargs(
    profile: dict[str, object],
    webgl_config: tuple[str, str] | None,
    attempt: int = 0,
    proxy: dict[str, str] | None = None,
) -> dict[str, object]:
    """Build the AsyncCamoufox kwargs that make the fingerprint self-consistent.

    The timezone is the part that matters. Camoufox's BrowserForge fingerprint
    has no timezone property, so an unset one silently becomes the container's
    UTC - see CAMOUFOX_FINGERPRINT_PROFILES for what that costs.

    geoip resolves the zone (and the locale) from the actual egress IP, which is
    the only way to stay coherent behind a proxy in another country, but it also
    costs a network lookup inside the solve path. The configured mode decides how
    eagerly it is used (see ``_geoip_mode``):

      * ``off``  - never; always the profile's own locale/timezone pair.
      * ``on``   - every attempt, when available.
      * ``auto`` - only from the *second* attempt onward, i.e. once the
        deterministic, network-free first attempt has already failed to clear
        the challenge. The common case stays offline; geoip is the escalation.

    Whatever the mode, when geoip is unavailable the profile's locale/timezone
    pair is applied explicitly - never left implicit.
    """
    os_name = str(profile["os"])
    screen_size = profile["screen"]
    window_size = profile["window"]

    kwargs: dict[str, object] = {
        "headless": False,
        "humanize": True,
        "os": os_name,
        "screen": Screen(max_width=screen_size[0], max_height=screen_size[1]),
        "window": (window_size[0], window_size[1]),
    }
    if webgl_config:
        kwargs["webgl_config"] = webgl_config
    if proxy:
        # Camoufox is Playwright-based and takes the same proxy dict shape as the
        # job's Chromium context. Required for .onion targets — see
        # _dark_web_proxy_for.
        kwargs["proxy"] = proxy

    mode = _geoip_mode()
    wants_geoip = mode == "on" or (mode == "auto" and attempt > 0)
    # Reads the *cached* pre-flight result (populated once at startup) instead
    # of calling camoufox_geoip_usable(), so a job's solve path never pays the
    # lookup: with nothing probed yet this is a no-op and the behaviour is
    # byte-for-byte the old one.
    if mode == "auto" and not wants_geoip and _geoip_probe_result and _geoip_geolocation:
        # `auto` keeps attempt 1 offline on the assumption that the profile's
        # own locale/timezone pair is coherent with the network. When it is not
        # — i.e. the profile's clock contradicts the egress IP's zone — that
        # attempt would be rejected on the fingerprint alone, so spend the
        # geoip lookup instead of spending the attempt.
        _profile_zone = str(
            settings.DEEP_BROWSER_TIMEZONE
            or profile.get("timezone")
            or settings.browser_timezone()
        )
        if _profile_timezone_contradicts_egress(_profile_zone):
            wants_geoip = True
            logger.info(
                "Camoufox geoip promoted on attempt %d: profile timezone %s "
                "contradicts the egress IP's zone (%s)",
                attempt + 1, _profile_zone, camoufox_geoip_timezone(),
            )
    if wants_geoip and camoufox_geoip_usable():
        # IP-derived zone/locale/geolocation; do not pass a conflicting locale
        # on top, or the two sources disagree and the mismatch is detectable.
        kwargs["geoip"] = True
        return kwargs

    kwargs["locale"] = str(profile["locale"])
    # DEEP_BROWSER_TIMEZONE wins over the profile when an operator pinned one.
    kwargs["config"] = {
        "timezone": str(
            settings.DEEP_BROWSER_TIMEZONE or profile.get("timezone") or settings.browser_timezone()
        ),
    }
    return kwargs


def _get_camoufox_webgl_config(
    os_name: str, screen_size: tuple[int, int]
) -> tuple[str, str] | None:
    """Get a WebGL pair known to Camoufox, if its sampler is available."""
    try:
        from camoufox.fingerprints import sample_webgl_for_screen

        sampler_os = {"windows": "win", "macos": "mac", "linux": "lin"}.get(os_name, os_name)
        sampled = sample_webgl_for_screen(sampler_os, screen_size[0], screen_size[1])
        vendor = sampled.get("webGl:vendor")
        renderer = sampled.get("webGl:renderer")
        if vendor and renderer:
            return vendor, renderer
    except Exception as exc:
        logger.debug("Camoufox WebGL sampling unavailable: %s", exc)
    return None


# =========================================================================
# Camoufox Browser Binary Readiness
# =========================================================================
# The `camoufox` Python package and its browser binary are fetched separately:
# installing the package downloads no browser. The browser is baked into the
# image (and repaired by docker-entrypoint.sh at container start), so the
# worker only has to *verify* it here. A missing browser must never be fixed by
# downloading one inside a job: the download takes minutes, it is charged to
# the job's page budget, and on a container that restarts mid-download it can
# never converge — which is exactly how a job ends up dying on
# "page budget exceeded" with no usable output.
CAMOUFOX_REPAIR_TIMEOUT_SECONDS: float = float(
    os.getenv("CAMOUFOX_REPAIR_TIMEOUT_SECONDS", "120")
)
_camoufox_probe_failed: bool = False
_camoufox_repair_attempted: bool = False
_camoufox_repair_lock: asyncio.Lock | None = None

class _PageBudget:
    """Wall-clock budget for one message, extendable while it waits in a queue.

    A page's budget should measure the work that page itself needs. Waiting in
    line for the one shared, memory-bound Camoufox browser is NOT that page's
    work: on a depth-1 crawl of scrapingcourse.com twelve pages arrived at
    once, four needed the stealth fallback, only two browsers fit in RAM, and
    the pages at the back of the queue died on "page budget exceeded" while
    their already-cleared content sat unused. Queue time is therefore credited
    back (see ``_credit_message_budget``) so every page still gets its full
    budget of actual browser work.
    """

    __slots__ = ("_deadline",)

    def __init__(self, budget_seconds: float) -> None:
        self._deadline = time.monotonic() + budget_seconds

    def remaining(self) -> float:
        return self._deadline - time.monotonic()

    def credit(self, seconds: float) -> None:
        """Hand *seconds* of shared-resource queue time back to this page."""
        if seconds > 0:
            self._deadline += seconds


# Budget of the message currently being processed, or None when called outside
# a message task. Used to keep optional work (such as a browser repair) from
# consuming the page budget the job still needs.
_message_deadline: contextvars.ContextVar[_PageBudget | None] = contextvars.ContextVar(
    "deep_message_deadline", default=None
)


def camoufox_browser_path() -> str | None:
    """Path to the installed Camoufox browser, or None when it is missing.

    Asks the package itself, with ``download_if_missing=False`` so the probe
    can never trigger an implicit multi-hundred-megabyte download. Any CLI
    based check is unreliable: `camoufox version` prints a rich table and
    `camoufox fetch` exits 0 even when it installs nothing.
    """
    global _camoufox_probe_failed
    if not HAS_CAMOUFOX:
        return None
    try:
        from camoufox.pkgman import camoufox_path

        return str(camoufox_path(download_if_missing=False))
    except FileNotFoundError as exc:
        logger.debug("Camoufox browser not installed: %s", exc)
        return None
    except Exception as exc:
        # Unlike "not installed", this is a broken install: log it once.
        if not _camoufox_probe_failed:
            _camoufox_probe_failed = True
            logger.warning("Camoufox browser probe failed: %s", exc)
        return None


async def ensure_camoufox_browser(job_id: str = "startup") -> bool:
    """Verify the Camoufox browser, repairing it at most once per process.

    Returns True when a usable browser is present. The repair is serialized
    behind a lock (concurrent jobs must not race two downloads), attempted only
    once per process, and hard-capped so it can never be the reason a job sits
    until its page budget expires.
    """
    global _camoufox_repair_attempted, _camoufox_repair_lock

    if camoufox_browser_path() is not None:
        return True
    if not HAS_CAMOUFOX:
        return False

    if _camoufox_repair_lock is None:
        _camoufox_repair_lock = asyncio.Lock()

    async with _camoufox_repair_lock:
        # Another task may have repaired it while we waited for the lock.
        if camoufox_browser_path() is not None:
            return True
        if _camoufox_repair_attempted:
            logger.warning(
                "[%s] Camoufox browser still missing — repair already attempted "
                "in this process; skipping",
                job_id,
            )
            return False
        _camoufox_repair_attempted = True

        logger.warning(
            "[%s] Camoufox browser binary missing — running `camoufox fetch` "
            "once (cap %.0fs). The image should bake this in; if this keeps "
            "happening, rebuild the deep-worker image",
            job_id,
            CAMOUFOX_REPAIR_TIMEOUT_SECONDS,
        )
        try:
            proc = await asyncio.create_subprocess_exec(
                "camoufox",
                "fetch",
                stdout=asyncio.subprocess.DEVNULL,
                stderr=asyncio.subprocess.PIPE,
            )
            try:
                _, fetch_stderr = await asyncio.wait_for(
                    proc.communicate(), timeout=CAMOUFOX_REPAIR_TIMEOUT_SECONDS
                )
            except TimeoutError:
                proc.kill()
                await proc.wait()
                logger.error(
                    "[%s] `camoufox fetch` exceeded %.0fs and was killed",
                    job_id,
                    CAMOUFOX_REPAIR_TIMEOUT_SECONDS,
                )
                return False
            if (fetch_stderr or b"").strip():
                logger.debug(
                    "[%s] camoufox fetch stderr: %s",
                    job_id,
                    fetch_stderr.decode(errors="replace")[:500],
                )
        except FileNotFoundError:
            logger.error(
                "[%s] camoufox CLI not found — the package is missing from this "
                "image; Cloudflare fallback stays disabled",
                job_id,
            )
            return False
        except Exception as exc:
            logger.error("[%s] camoufox fetch failed: %s", job_id, exc)
            return False

    # `camoufox fetch` exits 0 even when it installs nothing, so trust only the
    # probe — never the exit code.
    browser_path = camoufox_browser_path()
    if browser_path is None:
        logger.error(
            "[%s] Camoufox browser still missing after `camoufox fetch` — "
            "Cloudflare fallback stays disabled for this process",
            job_id,
        )
        return False
    logger.info("[%s] Camoufox browser ready at %s", job_id, browser_path)
    return True


def _remaining_message_budget() -> float | None:
    """Seconds left in the current message's page budget, or None if unknown."""
    budget = _message_deadline.get()
    if budget is None:
        return None
    return budget.remaining()


def _credit_message_budget(seconds: float) -> None:
    """Give *seconds* spent queueing for a shared resource back to this page.

    Called by the Camoufox slot gate: with several challenge pages in flight the
    browser is the bottleneck, and a page's own budget must not be spent waiting
    for a slot another page is holding.
    """
    budget = _message_deadline.get()
    if budget is not None:
        budget.credit(seconds)


# =========================================================================
# Cloudflare Challenge Detection
# =========================================================================

# Markers that indicate the page is a Cloudflare challenge (managed or interactive)
_CF_CHALLENGE_MARKERS: list[str] = [
    "Performing security verification",
    "Just a moment",
    "Checking your browser",
    "Verifying you are human",
    "Enable JavaScript and cookies to continue",
    "_cf_chl_opt",
    "challenges.cloudflare.com",
    "cf-chl-platform",
    "challenge-platform",
]

_CF_CHALLENGE_SUCCESS_MARKERS: list[str] = [
    "Verification successful",
    "Waiting for www.",
    "cf-chl-cc-t",  # Cloudflare sets this cookie after success
]

_CF_CHALLENGE_FAILURE_MARKERS: list[str] = [
    "Incompatible browser extension",
    "network configuration",
    "challenge-error-text",
]

# Markers that appear ONLY while the interstitial is being served, in every
# interface language. These are the ones safe to gate storage on.
#
# "challenges.cloudflare.com" is deliberately NOT here: it is also the Turnstile
# widget API host, so a perfectly real logged-in page that embeds a Turnstile
# box (scrapingcourse.com/dashboard does exactly this) matches it. Verified
# against both pages: the interstitial carries _cf_chl_opt (7x) and
# /cdn-cgi/challenge-platform/ (2x); the real dashboard carries neither, only
# the Turnstile host once.
_CF_CHALLENGE_STRONG_MARKERS: list[str] = [
    "_cf_chl_opt",
    "/cdn-cgi/challenge-platform/",
    "cf-chl-platform",
]


async def _is_cloudflare_challenge(page: Page) -> bool:
    """Returns True if the current page is a Cloudflare challenge page."""
    try:
        page_state = await page.evaluate(
            "() => ({title: document.title, text: (document.body?.innerText || '').substring(0, 2000)})"
        )
        # Backward compatibility: mocks/older shims may return a plain string
        # (the legacy "title + body" snippet). Treat it as the combined text.
        if isinstance(page_state, str):
            page_title = ""
            html_snippet = page_state
        else:
            if not isinstance(page_state, dict):
                page_state = {}
            page_title = str(page_state.get("title", ""))
            html_snippet = f"{page_title} {page_state.get('text', '')}"
        snippet_lower = html_snippet.lower()

        # The challenge <title> stays "Just a moment..." even on the
        # transitional "Verification successful. Waiting for … to respond"
        # screen, whose body text no longer matches the primary markers.
        # Treating the title as a signal prevents the solver from declaring
        # victory while the page is still mid-verification.
        #
        # Localized too: Camoufox randomizes the browser locale per attempt, so
        # an English-only check reports "no challenge" on a de-DE interstitial
        # and the solver waits out its whole budget on a page it never clears.
        if page_title:
            title_lower = page_title.lower()
            for marker in (
                "just a moment",
                "attention required",
                "nur einen moment",
                "un instant",
                "un momento",
                "attendi solo un momento",
                "een moment",
                "checking your site",
            ):
                if marker in title_lower:
                    return True

        for marker in _CF_CHALLENGE_MARKERS:
            if marker.lower() in snippet_lower:
                return True
        # NOTE: "widget present but token empty" used to return True here.
        # That made every REAL page embedding an unfilled Turnstile widget
        # (scrapingcourse.com/login/cf-turnstile is exactly that: a normal
        # login page whose form embeds Turnstile) read as an unsolved
        # Cloudflare challenge forever — the solver clicked, the auto-resolve
        # wait timed out, Camoufox loaded the real page in ~6s but its poll
        # never saw "cleared", and the job died on "page budget exceeded"
        # while sibling pages of the same crawl sat completed. A widget is a
        # login-form gate, not an interstitial; it is handled by
        # _ensure_turnstile_token() right before the form is submitted.
    except Exception:
        pass
    return False


async def _turnstile_state(page: Page) -> tuple[bool, bool]:
    """Return (widget_present, token_present) for an embedded Turnstile widget.

    Used to decide whether a login/signup form may be submitted yet — NOT
    whether the page is a Cloudflare challenge (see _is_cloudflare_challenge).
    """
    try:
        state = await page.evaluate(
            """() => {
                const widget = Boolean(
                    document.querySelector('.cf-turnstile') ||
                    document.querySelector('iframe[src*="challenges.cloudflare.com"]') ||
                    document.querySelector('iframe[src*="turnstile"]') ||
                    document.querySelector('input[name="cf-turnstile-response"]')
                );
                const token = Array.from(
                    document.querySelectorAll('input[name="cf-turnstile-response"]')
                ).some(input => Boolean(input.value && input.value.trim()));
                return {widget, token};
            }"""
        )
        if isinstance(state, dict):
            return bool(state.get("widget")), bool(state.get("token"))
    except Exception:
        pass
    return False, False


async def _page_has_unsolved_turnstile(page: Page) -> bool:
    """True when the page carries a Turnstile widget that holds no token.

    That is the quiet form of the interstitial: the page is a normal, useful
    page, but Cloudflare silently refuses to issue a token to this browser, so
    any form behind the widget can only be submitted for a 419 PAGE EXPIRED.
    Measured on scrapingcourse.com/login/cf-turnstile — Patchright Chromium
    produced zero tokens in 60s with window.turnstile never even defined, while
    Camoufox produced a 645-char token in 7.1s untouched.
    """
    try:
        widget, token = await _turnstile_state(page)
    except Exception:
        return False
    return bool(widget) and not token


def _html_has_cloudflare_challenge(html: str) -> bool:
    """Return whether captured HTML contains an active Cloudflare challenge."""
    if not html:
        return False
    lowered = html.lower()
    return any(marker.lower() in lowered for marker in _CF_CHALLENGE_MARKERS)


def _html_is_challenge_interstitial(html: str) -> bool:
    """Whether captured HTML is the interstitial itself — safe to fail on.

    Uses only the language-independent strong markers, so it is correct no
    matter which locale the browser presented, and does not fire on real pages
    that merely embed a Cloudflare Turnstile widget.
    """
    if not html:
        return False
    lowered = html.lower()
    return any(marker.lower() in lowered for marker in _CF_CHALLENGE_STRONG_MARKERS)


# Text that a JS anti-bot gate uses to say "there is no page until you run my
# script". Deliberately generic — the same shell family appears on clearnet
# sites and on .onion services (the dark worker escalates them here).
_JS_GATE_MARKERS: tuple[str, ...] = (
    "verify humanity",
    "verify you are human",
    "verifying you are human",
    "human verification",
    "prove you are human",
    "checking your browser",
    "just a moment",
    "attention required",
    "enable javascript",
)


# A gate shell carries almost no text: the real content only exists after the
# script runs. Below this many visible characters AND a gate marker means the
# document is the gate, not the page.
_JS_GATE_MAX_TEXT_CHARS = 120


def _html_is_js_gate_shell(html: str) -> bool:
    """True when the document is a JS anti-bot gate rather than a page.

    Measured live on
    exploitivzcm5dawzhe6c32bbylyggbjvh5dyvsvb5lkuz5ptmunkmqd.onion: every
    request is answered with a 13 KB ``/challenge/?return=/`` shell titled
    "Verify Humanity" whose whole visible text is 15 characters. The dark worker
    recognizes the gate and escalates the URL to this worker — which then stored
    the shell as a completed item (33 chars) and reported the job `completed`,
    so neither the gate nor the missing content was visible anywhere.

    Requires a gate marker AND near-zero visible text, so an article that
    quotes "just a moment" or ships a Turnstile widget on a real page is left
    alone.
    """
    if not html:
        return False
    lowered = html.lower()
    if not any(marker in lowered for marker in _JS_GATE_MARKERS):
        return False
    try:
        from bs4 import BeautifulSoup

        text = BeautifulSoup(html, "html.parser").get_text(" ", strip=True)
    except Exception:
        text = re.sub(r"<[^>]+>", " ", re.sub(
            r"<script.*?</script>|<style.*?</style>", " ", html, flags=re.S | re.I
        ))
    return len(re.sub(r"\s+", " ", text).strip()) < _JS_GATE_MAX_TEXT_CHARS


def _html_is_still_challenge_page(html: str) -> bool:
    """Return whether captured HTML is still a Cloudflare challenge
    interstitial — including the transitional post-verification screen
    ("Verification successful. Waiting for … to respond") that never
    reloads and must never be stored as page content.

    Uses only the *strong* interstitial markers, not the loose challenge
    detector. The loose detector matches ``challenges.cloudflare.com`` too, and
    a genuinely solved page can still embed the Turnstile widget: after Camoufox
    clears the challenge, the success page ("You bypassed the Cloudflare
    challenge!") carries the Turnstile script. Gating on the loose detector
    logged that success as "fallback FAILED — still the interstitial" even while
    the correct content was being stored. The strong markers identify the
    interstitial itself and leave the solved page alone.
    """
    if _html_is_challenge_interstitial(html):
        return True
    if not html:
        return False
    lowered = html.lower()
    # Only the two textual success markers — "cf-chl-cc-t" can appear in
    # scripts on normal pages.
    return any(
        marker.lower() in lowered
        for marker in _CF_CHALLENGE_SUCCESS_MARKERS[:2]
    )


# Phrases that only a *login failure* page carries. Matched against the head of
# the captured document (and the title), never deep inside a body, so an article
# that merely mentions them is not turned into a failed job.
_LOGIN_ERROR_PAGE_MARKERS: tuple[str, ...] = (
    "page expired",            # Laravel 419 after a token-less form submit
    "419 page expired",
    "csrf token mismatch",
    "token mismatch",
    "session has expired",
    "invalid credentials",
    "incorrect email or password",
    "authentication failed",
)


def _login_error_page_reason(
    html: str, text: str, title: str | None
) -> str | None:
    """Reason string when a captured page is a login-failure page, else None.

    Only consulted for pages where a login was actually requested. A framework
    answers a form post whose CSRF/Turnstile token never arrived with its own
    error document — a 7 KB `419 | Page Expired` page whose visible text is 16
    characters. Storing that publishes an empty article as a completed item and
    hides the fact that the protected content was never read. Observed live on
    scrapingcourse.com/login/cf-turnstile: the widget issued no token inside the
    fresh Camoufox profile, the form was submitted anyway, and the 419 page was
    stored as content.
    """
    haystacks = [title or ""]
    haystacks.append((text or "")[:4000])
    haystacks.append((html or "")[:4000])
    lowered = " ".join(haystacks).lower()
    for marker in _LOGIN_ERROR_PAGE_MARKERS:
        if marker in lowered:
            return marker
    return None


def _login_form_still_present(html: str, text: str) -> str | None:
    """Reason string when a captured page is still the login form itself.

    Only consulted for pages where a login was actually requested. A login
    that took effect navigates away from the form, so the captured document
    cannot still be that form with its submit button. When it is, the login
    did not happen and storing the form would publish "Email Address /
    Password / Login" as the page behind the login — invisible in every
    count, and exactly what a depth-1 crawl of scrapingcourse.com did to
    /login, /login/csrf and /login/cf-turnstile (173-char items).

    Requires all three signals together so a page that merely *contains* a
    password field (a settings screen, a signup form under an article) is not
    failed: a form element, a password input inside it, a submit control, and
    the page's own text mentioning a password or sign-in.
    """
    if not html:
        return None
    try:
        from bs4 import BeautifulSoup

        soup = BeautifulSoup(html, "html.parser")
    except Exception:
        return None
    for form in soup.find_all("form"):
        if not form.find("input", attrs={"type": "password"}):
            continue
        # A submit control is what turns a password field into a login form:
        # password inputs also live on change-password and signup screens.
        if not form.find_all(["button", "input"], attrs={"type": "submit"}):
            continue
        haystack = (text or "")[:4000].lower()
        if "password" in haystack or "sign in" in haystack or "log in" in haystack:
            return "still on login form"
    return None


async def _clearance_fetch(
    page: Page, url: str, job_id: str, timeout_ms: int
) -> str | None:
    """Fetch *url* through the browser's cleared cookie jar.

    Cloudflare's transition screen says "Verification successful. Waiting for
    <host> to respond" while the client-side redirect that would load the real
    page never fires (measured on scrapingcourse.com/cloudflare-challenge and
    /login/cf-antibot: Ray IDs a4918022bede8cf6 / a4917ff05ed48cf6, page still
    the interstitial after the worker's forced reload). The clearance cookie is
    already in the jar at that point — it is the cookie the origin honours, not
    the JS redirect — so issuing the request again through the same context
    returns the real page even though the rendered page never moved.

    Returns the HTML, or None when there is no clearance cookie to use or the
    response is still an interstitial.
    """
    try:
        cookies = await page.context.cookies()
    except Exception as exc:
        logger.debug("[%s] Could not read the cookie jar: %s", job_id, exc)
        return None
    if not any(
        (cookie or {}).get("name") in ("cf_clearance", "cf_chl_cc-t")
        for cookie in cookies or []
    ):
        return None
    try:
        response = await page.context.request.get(url, timeout=timeout_ms)
        html = await response.text()
    except Exception as exc:
        logger.warning(
            "[%s] Fetch through the clearance cookie failed: %s", job_id, exc
        )
        return None
    if not html or _html_is_still_challenge_page(html):
        return None
    logger.info(
        "[%s] Cloudflare clearance cookie honoured — fetched the real page "
        "(%d chars) although the interstitial never redirected",
        job_id, len(html),
    )
    return html


async def _cf_verification_success_stuck(page: Page) -> bool:
    """True when Cloudflare verification has already PASSED but the
    interstitial is stuck and never reloads itself.

    The managed challenge flow ends with "Verification successful.
    Waiting for <host> to respond" and a *client-side redirect*. Behind
    some proxies / HTTP configs that redirect never fires, so the page
    sits on the success screen forever. Detection lets us force a reload
    instead of polling a dead page until the patience budget expires.

    Two signals. The cookies are checked first because they are
    locale-independent: `cf_clearance` / `cf-chl-cc-t` are set by Cloudflare on
    a genuine pass regardless of the interface language, whereas the visible
    "Verification successful" banner is translated (a de-DE profile shows
    "Überprüfung erfolgreich") and the English text match silently misses it.
    """
    try:
        cookies = await page.context.cookies()
        for cookie in cookies or []:
            if cookie.get("name") in ("cf_clearance", "cf-chl-cc-t"):
                return True
    except Exception:
        # Cookie access can be denied on some contexts; fall through to text.
        pass
    try:
        text = await page.evaluate(
            "() => (document.body?.innerText || '').substring(0, 2000)"
        )
        lowered = (text or "").lower()
        return any(
            marker.lower() in lowered
            for marker in _CF_CHALLENGE_SUCCESS_MARKERS[:2]
        )
    except Exception:
        return False


async def _wait_for_challenge_resolution(
    page: Page, max_wait_seconds: float = 20.0, poll_interval: float = 1.0
) -> bool:
    """Polls the page until the Cloudflare challenge resolves or times out.

    Returns True if the challenge was solved (page navigated away from
    the challenge page), False if it timed out or failed.
    """
    elapsed: float = 0.0
    while elapsed < max_wait_seconds:
        await asyncio.sleep(poll_interval)
        elapsed += poll_interval

        still_challenge = await _is_cloudflare_challenge(page)
        if not still_challenge:
            # Page has navigated away from the challenge — success
            return True

        # Check for explicit failure markers
        try:
            failure_html: str = await page.evaluate(
                "() => (document.body?.innerText || '').substring(0, 3000)"
            )
            for marker in _CF_CHALLENGE_FAILURE_MARKERS:
                if marker.lower() in failure_html.lower():
                    logger.warning("Cloudflare challenge explicitly failed: %s", marker)
                    return False
        except Exception:
            pass

    logger.warning("Cloudflare challenge did not resolve within %.1fs", max_wait_seconds)
    return False


async def _click_turnstile_widget(page: Page) -> bool:
    """Click the Turnstile widget on the current page, if one is rendered.

    Selector click first, then a geometry-based coordinate click for widgets
    whose checkbox lives in a deeply nested iframe. Returns True when a click
    was performed — not when the challenge is solved (the token appears a few
    seconds later; poll `_turnstile_state` for that).
    """
    iframe_selectors = [
        "iframe[src*='challenges.cloudflare.com']",
        "iframe[src*='turnstile']",
        "iframe[src*='cf-chl']",
        "iframe[title*='Cloudflare']",
        "iframe[id*='cf-']",
    ]

    checkbox_selectors = [
        "input[type='checkbox']",
        "#challenge-stage",
        ".cb-i",
        "#cf-turnstile-response",
        "label.ctp-checkbox-label",
        "#challenge-form input",
    ]
    for sel in iframe_selectors:
        turnstile_frame_element = await page.query_selector(sel)
        if not turnstile_frame_element:
            continue
        try:
            frame = await turnstile_frame_element.content_frame()
            if frame is None:
                continue
            for csel in checkbox_selectors:
                checkbox = await frame.query_selector(csel)
                if checkbox:
                    await asyncio.sleep(0.5)
                    await checkbox.click()
                    logger.info("Turnstile checkbox clicked via selector: %s", csel)
                    return True
        except Exception as exc:
            logger.debug("Turnstile iframe interaction error (selector %s): %s", sel, exc)

    # Coordinate fallback: the checkbox often lives inside a nested iframe
    # whose internal selectors differ from the common ones.
    for sel in iframe_selectors:
        frame_element = await page.query_selector(sel)
        if not frame_element:
            continue
        try:
            box = await frame_element.bounding_box()
            if not box or box["width"] < 10 or box["height"] < 10:
                continue
            # The checkbox sits ~30px from the widget's left edge.
            target_x = box["x"] + min(30.0, box["width"] / 2)
            target_y = box["y"] + box["height"] / 2
            await page.mouse.move(target_x - 20, target_y - 10)
            await asyncio.sleep(0.2)
            await page.mouse.move(target_x, target_y, steps=8)
            await asyncio.sleep(0.3)
            await page.mouse.click(target_x, target_y)
            logger.info(
                "Turnstile widget clicked by coordinates (%.0f, %.0f)",
                target_x, target_y,
            )
            return True
        except Exception as exc:
            logger.debug("Turnstile coordinate click failed (selector %s): %s", sel, exc)
    return False


async def _poll_turnstile_token(page: Page, deadline: float) -> bool:
    """Poll ``_turnstile_state`` until a token shows up or *deadline* passes."""
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return False
        await asyncio.sleep(min(1.5, remaining))
        try:
            _, token = await _turnstile_state(page)
        except Exception:
            token = False
        if token:
            logger.info("Turnstile token acquired")
            return True


async def _ensure_turnstile_token(page: Page, timeout: float = 12.0) -> bool:
    """Make sure an embedded Turnstile widget holds a token before submit.

    Polls BEFORE clicking. Most real Turnstile widgets are *managed* mode:
    they have no checkbox at all and solve themselves within a few seconds
    once the browser is trusted, so clicking first is a wasted interaction
    that can land on an unrelated element. Measured on
    scrapingcourse.com/login/cf-turnstile: Camoufox produced a 645-char token
    in 7.1s with no interaction at all, while Patchright Chromium produced
    nothing in 60s — the widget was never the interaction problem, the
    fingerprint was.

    Returns True when the page has no widget (nothing to wait for) or a token
    is present. A False return means the form may be rejected server-side
    (419 PAGE EXPIRED); callers log it but still try, since some sites accept
    a submit without a visible token.
    """
    try:
        widget, token = await _turnstile_state(page)
    except Exception:
        return True
    if not widget or token:
        return True
    logger.info("Turnstile widget present without token — solving it before form submit")
    deadline = time.monotonic() + timeout
    # Phase 1 — passive. Managed/invisible widgets resolve on their own.
    if await _poll_turnstile_token(
        page, min(deadline, time.monotonic() + min(timeout * 0.5, 8.0))
    ):
        return True
    # Phase 2 — interactive: an explicit checkbox widget needs a click.
    await _click_turnstile_widget(page)
    if not await _poll_turnstile_token(page, deadline):
        logger.warning(
            "Turnstile token still missing after %.0fs — submitting anyway", timeout
        )
        return False
    return True


async def _visible_password_field(page: Page) -> bool:
    """True while a visible password input is on the page.

    The one site-independent signal that a login form is still what the browser
    is looking at, i.e. that a submitted login did NOT take. Config-free logins
    need it for the same reason the configured path does: on a depth-1 crawl of
    scrapingcourse.com every login step "succeeded" while the page stayed the
    form, and the form was stored as the authenticated content.
    """
    try:
        fields = await page.query_selector_all("input[type='password']")
    except Exception:
        return False
    for element in fields:
        try:
            if await element.is_visible():
                return True
        except Exception:
            continue
    return False


_LOGIN_USERNAME_SELECTORS: tuple[str, ...] = (
    "input[type='email']",
    "input[name='username']",
    "input[name='session_key']",
    "input[name='email']",
    "input[name='login']",
    "input[name='user']",
    "input[id='username']",
    "input[id='email']",
    "input[type='text']",
)

_LOGIN_SUBMIT_SELECTORS: tuple[str, ...] = (
    "button[type='submit']",
    "input[type='submit']",
    "button:has-text('Login')",
    "button:has-text('Sign in')",
    "button:has-text('Log in')",
    "button:has-text('Continue')",
)


async def _fill_and_submit_login_form(
    page: Page, credentials: dict[str, str]
) -> bool:
    """Fill the page's login form from *credentials* and click submit.

    Returns True when a submit control was clicked. Whether the login actually
    took is a separate question — ``_visible_password_field`` answers it — so
    this stays a pure "did the form get submitted" step and can be reused for
    the reload-and-retry that follows a rejected submit.
    """
    username_input = None
    for selector in _LOGIN_USERNAME_SELECTORS:
        username_input = await page.query_selector(selector)
        if username_input:
            break
    if username_input:
        await username_input.fill(credentials["username"])

    password_input = await page.query_selector("input[type='password']")
    if not password_input:
        return False
    await password_input.fill(credentials["password"])

    submit_btn = None
    for selector in _LOGIN_SUBMIT_SELECTORS:
        try:
            submit_btn = await page.query_selector(selector)
            if submit_btn:
                break
        except Exception:
            continue
    if not submit_btn:
        return False

    # The click has to actually happen, and the navigation it starts has to be
    # allowed to finish before the caller re-checks for the form.
    #
    # This used to gather the click together with a pyppeteer-style navigation
    # wait. That method does not exist on a Playwright/Patchright page, and
    # because the AttributeError is raised while
    # the gather() ARGUMENTS are being built, the coroutine never ran at all: the
    # click was never awaited, the form was never submitted, and the crawl then
    # "verified" the login against the untouched form and failed the page.
    # Measured on scrapingcourse.com/login with no site config:
    #   Authentication barrier detected — auto-filling credentials …
    #   Navigation wait timed out after login click: 'Page' object has no
    #     attribute 'wait_for_navigation'
    #   Login was rejected: the login form is still on the page after a retry.
    # (every step after the click was reacting to a page that had not moved).
    #
    # ``wait_for_load_state`` is the Playwright equivalent AND returns
    # immediately when the click does not navigate (an SPA login that only swaps
    # the DOM), so it bounds the wait without requiring a navigation.
    try:
        await submit_btn.click()
    except Exception as exc:
        logger.warning("Login submit click failed: %s", exc)
        return False
    try:
        await page.wait_for_load_state("domcontentloaded", timeout=15_000)
    except Exception as exc:
        logger.warning("Navigation wait timed out after login click: %s", exc)
    logger.info("Login credentials submitted.")
    return True


# How long to keep watching the page for the login form to disappear, and how
# often to look. Both are module constants rather than literals so a test can
# shorten them instead of sleeping for the real duration.
_LOGIN_FORM_CLEAR_TIMEOUT_SECONDS: float = 12.0
_LOGIN_FORM_CLEAR_POLL_SECONDS: float = 0.5


async def _wait_for_login_form_to_clear(
    page: Page, timeout: float | None = None
) -> bool:
    """Wait until no visible password field is left on *page*.

    Returns True when the form is gone (the login took), False when it is still
    there once ``timeout`` elapses.

    A single immediate check after the submit is a race: the POST and the
    server's redirect take time, and reading the pre-submit DOM called good
    logins rejected (observed on scrapingcourse.com, where the form was still
    the document 0.3s after a click that had landed correctly). Polling is the
    honest form of the question "did the form go away?" — it still answers
    False for a server that re-renders the form, just later.
    """
    if timeout is None:
        timeout = _LOGIN_FORM_CLEAR_TIMEOUT_SECONDS
    waited = 0.0
    while True:
        if not await _visible_password_field(page):
            return True
        if waited >= timeout:
            return False
        await asyncio.sleep(_LOGIN_FORM_CLEAR_POLL_SECONDS)
        waited += _LOGIN_FORM_CLEAR_POLL_SECONDS


async def _login_rejection_reason(
    page: Page, timeout: float | None = None
) -> str | None:
    """Why the login just submitted did NOT take, or None when it looks landed.

    Two shapes of the same rejection, and only one of them leaves a form:

      * the server re-renders (or fails to navigate away from) the login form
        -> "still on login form";
      * the server answers the post with its own error document — Laravel's
        `419 | Page Expired`, whose whole visible text is those 16 characters
        and which contains NO password field.

    The second shape is why this exists. Measured on scrapingcourse.com/login/csrf
    with no site config: the click landed, the server answered 419, the form was
    gone (it was never rendered), `handle_login` reported "Login verified — the
    login form is gone", and the page was failed one step later when the auth
    error page was detected. The recovery (reload the form, resubmit with a fresh
    token) never ran, because nothing had called the submit rejected.
    """
    if not await _wait_for_login_form_to_clear(page, timeout):
        return "still on login form"
    try:
        html = await page.content()
    except Exception:
        return None
    return _login_error_page_reason(html, "", None)


def _turnstile_gate_for(timeout: float = 12.0):
    """Build the pre-submit gate handed to ``PortalHandler``.

    The handler clicks submit the instant the form is filled. On a form behind
    an unsolved Turnstile widget that is a guaranteed 419 PAGE EXPIRED from the
    server, which the crawl then used to store as page content. The gate makes
    every click step wait for the token first (a no-op on pages with no widget).
    """

    async def _gate(page: Page) -> bool:
        return await _ensure_turnstile_token(page, timeout=timeout)

    return _gate


# Auth-shaped URL detection: login/signup pages and nothing else.
# Word-boundary style regex so /login, /users/sign_in, wp-login.php match
# while /author, /blog, /table-parsing do not.
_AUTH_PATH_RE = re.compile(
    r"(^|[/_.\-])(log[-_]?in|sign[-_]?in|sign[-_]?up|register(?:ation)?|"
    r"wp-login|authenticate|auth|account|join|session)(?=$|[/_.\-?&#])",
    re.IGNORECASE,
)


def _is_login_like_url(url: str) -> bool:
    """True when *url* looks like a login/signup page.

    Used to gate auto-login/auto-signup work — both the real attempt and the
    "logging in" progress stages — to the pages that can actually perform it,
    so a crawl does not announce authentication on every URL it visits.
    """
    try:
        from urllib.parse import urlparse

        parsed = urlparse(str(url))
        target = parsed.path or "/"
        if parsed.query:
            target = f"{target}?{parsed.query}"
        host = (parsed.hostname or "").lower()
    except Exception:
        target = str(url).lower()
        host = ""
    # Auth-hosted domains (login.example.com, accounts.google.com, …).
    if host.startswith(("login.", "log-in.", "auth.", "accounts.", "sso.")):
        return True
    return _AUTH_PATH_RE.search(target) is not None


# =========================================================================
# CAPTCHA Solver
# =========================================================================
class UniversalCaptchaSolver:
    """Detects and resolves interactive anti-bot barriers.

    Runs a sequential pipeline: Cloudflare Turnstile → reCAPTCHA v2 → Image
    OCR.  Stops at the first solver that matches the page DOM.
    """

    # -- Cloudflare Turnstile ------------------------------------------------

    @staticmethod
    async def solve_cloudflare_turnstile(page: Page) -> bool:
        """Handles Cloudflare Turnstile / Managed Challenge.

        Strategy:
          1. Wait for the Turnstile JS to hydrate and render the iframe.
          2. If a checkbox is visible inside the iframe, click it.
          3. Wait for the challenge to resolve (page redirect or success marker).
          4. If the challenge failed, return False so the caller can retry.
        """
        # Give the Turnstile JS time to hydrate
        await asyncio.sleep(3.0)

        # Check if this is actually a Cloudflare challenge page
        is_challenge = await _is_cloudflare_challenge(page)
        if not is_challenge:
            return False

        logger.info("Cloudflare challenge detected — attempting resolution …")

        clicked = await _click_turnstile_widget(page)

        if not clicked:
            # Managed challenge — the JS may auto-solve without a visible click.
            # Just wait for it.
            logger.info("No clickable Turnstile widget found — waiting for managed challenge auto-solve …")

        # Wait for the challenge to resolve (page navigates away)
        resolved = await _wait_for_challenge_resolution(page, max_wait_seconds=25.0)
        if resolved:
            logger.info("Cloudflare challenge resolved successfully.")
            # Wait for the redirected page to settle
            await asyncio.sleep(2.0)
            return True

        logger.warning("Cloudflare challenge did not resolve.")
        return False

    # -- Google reCAPTCHA v2 -------------------------------------------------

    @staticmethod
    async def solve_recaptcha(page: Page) -> bool:
        """Delegates reCAPTCHA v2 solving to ``playwright_recaptcha`` using
        the audio-challenge strategy (if the library is installed)."""
        if not HAS_RECAPTCHA_LIB:
            return False

        recaptcha_iframe = await page.query_selector("iframe[src*='recaptcha']")
        if not recaptcha_iframe:
            return False

        logger.info("reCAPTCHA v2 iframe detected — launching audio solver …")
        try:
            async with recaptchav2.AsyncSolver(page) as solver:
                await solver.solve_recaptcha()
            logger.info("reCAPTCHA solved successfully.")
            return True
        except Exception as exc:
            logger.error("reCAPTCHA solver error: %s", exc)

        return False

    # -- Static image CAPTCHA (OCR) ------------------------------------------

    @staticmethod
    async def solve_image_ocr(page: Page) -> bool:
        """Runs Tesseract OCR against a static ``<img>`` CAPTCHA element and
        fills the companion ``<input>`` (if both libraries are installed)."""
        if not HAS_OCR_LIB:
            return False

        img_selectors = [
            "img[src*='captcha']",
            "img[id*='captcha']",
            "img[alt*='captcha']",
            "img.captcha-img",
        ]
        input_selectors = [
            "input[name*='captcha']",
            "input[id*='captcha']",
            "input[placeholder*='captcha']",
            "input.captcha-input",
        ]

        img_elem = None
        for sel in img_selectors:
            img_elem = await page.query_selector(sel)
            if img_elem:
                break

        input_elem = None
        for sel in input_selectors:
            input_elem = await page.query_selector(sel)
            if input_elem:
                break

        if not img_elem or not input_elem:
            return False

        logger.info("Image CAPTCHA detected — running Tesseract OCR …")
        try:
            img_bytes: bytes = await img_elem.screenshot()
            image = Image.open(io.BytesIO(img_bytes))
            raw_text: str = pytesseract.image_to_string(image)
            clean_text: str = re.sub(r"[^a-zA-Z0-9]", "", raw_text)

            if clean_text:
                logger.info("Extracted OCR verification code: %s", clean_text)
                await input_elem.fill(clean_text)
                return True
        except Exception as exc:
            logger.error("Local OCR processing error: %s", exc)

        return False

    # -- Unified pipeline ----------------------------------------------------

    async def auto_resolve(self, page: Page) -> None:
        """Runs the sequential solver pipeline — stops at the first match."""
        if await self.solve_cloudflare_turnstile(page):
            return
        if await self.solve_recaptcha(page):
            return
        await self.solve_image_ocr(page)


# =========================================================================
# Deep Worker — Browser Rendering Engine
# =========================================================================
class DeepWorker:
    """Production rendering worker.

    Handles Cloudflare 403 blocks, HTTP 599 timeouts, CAPTCHA challenges,
    and dynamic login forms using Patchright (patched Playwright).
    """

    def __init__(self) -> None:
        self.captcha_solver: UniversalCaptchaSolver = UniversalCaptchaSolver()
        self.camoufox_authenticated = False
        # Outcome of a login performed inside the Camoufox fallback. Reported
        # back to the caller so a failed login fails the page instead of
        # publishing the error document it left behind.
        self.camoufox_login_result: dict[str, object] | None = None
        self.camoufox_portal_data: dict[str, object] = {}
        # Rendered text of the page the Camoufox portal login landed on. That
        # page is client-rendered, so its innerText is the only place the real
        # post-login text exists — serializing its HTML afterwards recovers
        # almost none of it. Kept so the authenticated page is not stored as a
        # few hundred characters of shell.
        self.camoufox_portal_text: str = ""
        # True once an unsolved Turnstile gate has been handed to the Camoufox
        # fallback. Re-waiting for a token on the Chromium page after that is
        # pure waste: Chromium never gets one.
        self.turnstile_handed_off = False
        # Most-recent navigation error per job_id. _navigate_and_solve has no
        # payload in scope, so it stashes the error here for process_job to
        # pick up; keyed so concurrent messages don't clobber each other.
        self._navigation_errors: dict[str, str] = {}

    # -- Camoufox launch hardening -------------------------------------------

    @staticmethod
    def _camoufox_env() -> dict[str, str]:
        """Extra environment for headful Camoufox inside a container.

        Two classic container failure modes:
          1. "Sandbox: CanCreateUserNamespace() clone() failure: EPERM" —
             Firefox's sandbox needs unprivileged user namespaces, which
             Docker's default seccomp/apparmor blocks. MOZ_DISABLE_CONTENT_SANDBOX
             disables that sandbox (the outer Docker isolation still applies).
          2. "Error: cannot open display: :99" — Xvfb is not ready, DISPLAY is
             wrong, or the Xauthority is missing. _xvfb_ensure() fixes all three
             before we ever launch the browser.
        """
        env = {
            "MOZ_DISABLE_CONTENT_SANDBOX": "1",
            "MOZ_DISABLE_RDD_SANDBOX": "1",
            "MOZ_DISABLE_GPU_SANDBOX": "1",
            "MOZ_HEADLESS": "0",
        }
        if not os.environ.get("DBUS_SESSION_BUS_ADDRESS"):
            env["DBUS_SESSION_BUS_ADDRESS"] = "unix:path=/run/user/0/bus"
        return env

    @staticmethod
    async def _xvfb_ensure(job_id: str) -> None:
        """Make sure an X server is reachable before a headful launch.

        If the container entrypoint's Xvfb died (or was never started because
        the process runs standalone), start a dedicated display for this
        worker process. This is idempotent and cheap when Xvfb is healthy.
        """
        display = os.environ.get("DISPLAY", ":99")
        x_socket = f"/tmp/.X11-unix/X{display.lstrip(':')}"
        x_lock = f"/tmp/.X{display.lstrip(':')}-lock"
        if os.path.exists(x_socket):
            return  # healthy
        logger.warning(
            "[%s] X socket %s missing — attempting Xvfb recovery …", job_id, x_socket,
        )
        try:
            os.makedirs("/tmp/.X11-unix", exist_ok=True)
            for stale in (x_lock, x_socket):
                try:
                    os.unlink(stale)
                except FileNotFoundError:
                    pass
            proc = await asyncio.create_subprocess_exec(
                "Xvfb", display, "-screen", "0", "1920x1080x24", "-ac",
                "+extension", "GLX", "+render", "-noreset",
                stdout=asyncio.subprocess.DEVNULL,
                stderr=asyncio.subprocess.DEVNULL,
            )
            # Give Xvfb a moment to create its socket.
            for _ in range(30):
                await asyncio.sleep(0.2)
                if os.path.exists(x_socket):
                    logger.info("[%s] Xvfb recovery OK on %s (pid=%d)", job_id, display, proc.pid)
                    return
            logger.error("[%s] Xvfb recovery FAILED — display %s still unavailable", job_id, display)
        except FileNotFoundError:
            logger.error("[%s] Xvfb binary not found — headful Camoufox cannot run", job_id)
        except Exception as exc:
            logger.warning("[%s] Xvfb recovery error: %s", job_id, exc)

    # -- Authentication ------------------------------------------------------

    @staticmethod
    async def handle_login(
        page: Page, credentials: dict[str, str] | None
    ) -> bool:
        """Detects common login forms, fills them, submits, and VERIFIES it took.

        Looks for ``<input type="password">`` and, if present alongside a
        valid credentials dict, fills the username/email field and submits.

        A submit that lands is not a login: the server can refuse the POST and
        re-render the form, which is how a crawler ends up storing a login page
        as the content behind the login. So the form is re-checked after the
        click, and a surviving form triggers one reload-and-retry with a fresh
        token before this reports failure. This is the config-free path, so it
        has to carry the same recovery the configured path has.

        Returns True only when the login form is gone after submitting, so
        callers can decide whether the "login" progress stage is real.
        """
        password_input = await page.query_selector("input[type='password']")
        if not password_input:
            return False

        if not credentials or "username" not in credentials or "password" not in credentials:
            logger.warning("Password field detected but valid credentials payload missing — skipping login.")
            return False

        logger.info("Authentication barrier detected — auto-filling credentials …")

        if not await _fill_and_submit_login_form(page, credentials):
            return False
        try:
            await page.wait_for_load_state("domcontentloaded", timeout=10_000)
        except Exception:
            pass
        await asyncio.sleep(2.0)
        rejection = await _login_rejection_reason(page)
        if rejection is None:
            logger.info("Login verified — the login form is gone.")
            return True

        # The submit was refused (stale CSRF/Turnstile token, or a session from
        # a sibling page). Reload the form and try once more with a fresh token
        # before giving up: this is exactly what makes a config-free login work
        # on sites where the configured path had to do the same retry.
        logger.warning(
            "Login was refused (%s) — reloading the form and retrying once with "
            "a fresh token.",
            rejection,
        )
        # A fresh NAVIGATION, not a reload, and a settle pause before the refill:
        # the CSRF cookie and the Turnstile widget are issued per page load, and
        # the configured retry path does exactly this (page.goto + 1.5s). A
        # reload reused the token that had just been rejected, so the retry
        # re-submitted the same rejected form and the login was lost even though
        # re-loading the page is what makes it work.
        try:
            await page.goto(page.url, wait_until="domcontentloaded", timeout=25_000)
            await asyncio.sleep(1.5)
        except Exception as exc:
            logger.warning("Fresh navigation before login retry failed: %s", exc)
        try:
            await _turnstile_gate_for(20.0)(page)
        except Exception:
            pass
        verified = await _fill_and_submit_login_form(page, credentials)
        if verified:
            verified = await _login_rejection_reason(page) is None
        if verified:
            logger.info("Login verified on retry with a fresh form.")
        else:
            logger.error(
                "Login was rejected: the login form is still on the page after a "
                "retry. The page is failed rather than stored."
            )
        return verified

    # -- Core Rendering Pipeline ---------------------------------------------

    @staticmethod
    async def _log_page_state(page: Page, job_id: str, stage: str) -> None:
        """Log the current page URL, title, and content sizes for debugging."""
        try:
            current_url = page.url
            title = await page.title()
            html_len = len(await page.content())
            rendered_len = 0
            try:
                rendered_len = len(
                    await page.evaluate(
                        "() => document.body ? document.body.innerText : ''"
                    )
                )
            except Exception:
                pass
            logger.info(
                "[%s] 🔍 [%s] url=%s title='%s' html=%d chars rendered=%d chars",
                job_id, stage, current_url, title, html_len, rendered_len,
            )
        except Exception as exc:
            logger.debug("[%s] Page state logging failed: %s", job_id, exc)

    @staticmethod
    async def _humanize(page: Page) -> None:
        """Simulate human-like mouse movements to pass behavioral analysis."""
        try:
            import random
            # Move mouse to a few random positions with realistic timing
            for _ in range(random.randint(2, 4)):
                x = random.randint(200, 1700)
                y = random.randint(100, 900)
                await page.mouse.move(x, y, steps=random.randint(5, 15))
                await asyncio.sleep(random.uniform(0.1, 0.4))
            # Small scroll to trigger scroll events
            await page.mouse.wheel(0, random.randint(50, 200))
            await asyncio.sleep(random.uniform(0.3, 0.8))
        except Exception:
            pass  # Non-critical

    async def _navigate_and_solve(
        self,
        page: Page,
        url: str,
        job_id: str,
        timeout_ms: int,
        credentials: dict[str, str] | None = None,
        portal_config: PortalConfig | None = None,
    ) -> tuple[Response | None, str]:
        """Navigate to *url*, wait for full page load, solve challenges,
        return (response, html).

        Load-state progression:
          1. goto(wait_until='commit') — capture initial response quickly;
             if this fails, retry with 'domcontentloaded'.
          2. Explicitly wait for DOM-ready if the commit path succeeded
             but the page hasn't finished parsing HTML yet.
          3. Detect & solve Cloudflare / CAPTCHA challenges.
          4. Wait for networkidle + visible text (SPA rendering).
        """
        response: Response | None = None

        # --- Stage 1: Navigate (commit-first, domcontentloaded fallback) ---
        try:
            response = await page.goto(url, wait_until="commit", timeout=timeout_ms)
        except Exception as nav_err:
            logger.warning(
                "[%s] commit navigation failed (%s) — retrying with domcontentloaded …",
                job_id, nav_err,
            )
            try:
                response = await page.goto(
                    url, wait_until="domcontentloaded", timeout=timeout_ms
                )
            except Exception as fallback_err:
                logger.error(
                    "[%s] fallback navigation also failed: %s", job_id, fallback_err
                )
                # Return empty — caller handles the failure. The nav error is
                # stashed on self (this method has no payload in scope) so
                # process_job can fail this site with a real reason instead of
                # reporting a fake HTTP 200.
                self._navigation_errors[job_id] = f"Navigation failed: {fallback_err}"
                return None, ""

        # --- Stage 2: Ensure the DOM is at least parsed ---
        # commit-only returns before DOM is ready; force wait for DOM-ready.
        try:
            await page.wait_for_load_state("domcontentloaded", timeout=timeout_ms)
        except Exception:
            logger.debug("[%s] domcontentloaded wait timed out — proceeding", job_id)

        # --- Stage 3: Human-like behavior + challenge hydration wait ---
        await self._humanize(page)
        await asyncio.sleep(3.0)

        await self._log_page_state(page, job_id, "after_dom_ready")

        # --- Stage 4: Detect & solve Cloudflare / CAPTCHA challenges ---
        is_challenge = await _is_cloudflare_challenge(page)
        if is_challenge:
            logger.info("[%s] Cloudflare challenge detected — running solver …", job_id)
            await publish_job_stage(job_id=job_id, url=url, stage="challenge_detected", state="active", detail="Cloudflare challenge detected — solving")
            await self._humanize(page)
            await self.captcha_solver.solve_cloudflare_turnstile(page)
            await asyncio.sleep(3.0)

            # Re-check after solver — challenge may have resolved during wait
            still_challenge = await _is_cloudflare_challenge(page)
            if not still_challenge:
                logger.info("[%s] Cloudflare challenge cleared after solver", job_id)
                await publish_job_stage(job_id=job_id, url=url, stage="challenge", state="passed", detail="Cloudflare challenge cleared")
            else:
                # Many sites (DDoS-guard wait screens, “Verification successful.
                # Waiting for … to respond” interstitials) resolve on their own
                # given a few seconds — a fixed 5s sleep gave up too early and
                # captured the interstitial as if it were the page. Poll until
                # the challenge clears (or the patience budget is spent).
                logger.info("[%s] Challenge still present after solver — waiting for auto-resolve", job_id)
                _resolve_deadline = time.monotonic() + 15.0
                _stuck_success_reloaded = False
                while time.monotonic() < _resolve_deadline:
                    await asyncio.sleep(3.0)
                    if not await _is_cloudflare_challenge(page):
                        logger.info("[%s] Challenge auto-resolved during wait", job_id)
                        await publish_job_stage(job_id=job_id, url=url, stage="challenge", state="passed", detail="Challenge cleared (auto-resolve)")
                        break
                    # Transitional success screen: the body shows "Verification
                    # successful. Waiting for … to respond" — verification has
                    # ALREADY passed, but the title stays "Just a moment..." so
                    # _is_cloudflare_challenge never turns False while the
                    # client-side redirect sits unfired. Polling a dead page is
                    # pointless: force one reload (cf_clearance is already in
                    # the jar, so the reload passes straight through).
                    if not _stuck_success_reloaded and await _cf_verification_success_stuck(page):
                        _stuck_success_reloaded = True
                        logger.info(
                            "[%s] Verification passed but redirect never fired — forcing reload",
                            job_id,
                        )
                        try:
                            await page.reload(wait_until="domcontentloaded", timeout=timeout_ms)
                            await asyncio.sleep(2.0)
                        except Exception as reload_err:
                            logger.warning("[%s] Stuck-success reload failed: %s", job_id, reload_err)
                        if not await _is_cloudflare_challenge(page):
                            logger.info("[%s] Challenge cleared after stuck-success reload", job_id)
                            await publish_job_stage(job_id=job_id, url=url, stage="challenge", state="passed", detail="Challenge cleared (stuck-success reload)")
                            break
                        # Reload did not move it either. The clearances are in the
                        # jar, so ask the origin directly instead of waiting on a
                        # redirect that will not fire.
                        _cleared_html = await _clearance_fetch(page, url, job_id, timeout_ms)
                        if _cleared_html:
                            content = _cleared_html
                            await publish_job_stage(
                                job_id=job_id, url=url, stage="challenge", state="passed",
                                detail="Challenge cleared (clearance cookie fetch)",
                            )
                            break
                else:
                    logger.info("[%s] Challenge did not auto-resolve within patience budget", job_id)

        # --- Stage 5: Wait for JS-rendered content to settle ---
        # Skip the long settle when we already know the page is a challenge
        # interstitial that never cleared — polling above already gave it time.
        _still_interstitial = await _is_cloudflare_challenge(page)
        if not _still_interstitial:
            try:
                await page.wait_for_load_state("networkidle", timeout=20_000)
            except Exception:
                logger.debug("[%s] networkidle timed out — proceeding with current DOM", job_id)

        # Wait for visible text to appear (catches SPAs that render after networkidle)
        try:
            await page.wait_for_function(
                "() => {\n"
                "  const text = document.body ? document.body.innerText.trim() : '';\n"
                "  return text.length > 20;\n"
                "}",
                timeout=20_000,
            )
            logger.info("[%s] Visible text appeared on page.", job_id)
        except Exception:
            logger.warning(
                "[%s] No visible text after 20s — page may be blank or JS-rendered.", job_id,
            )

        # Final settle for late-injected JS
        await asyncio.sleep(2.0)

        await self._log_page_state(page, job_id, "after_content_wait")

        content: str = await page.content()

        # --- Camoufox fallback: if Patchright couldn't clear Cloudflare ---
        still_challenge = await _is_cloudflare_challenge(page)
        # A JS anti-bot gate is the same problem wearing different words: the
        # document is a script that has to run before there is a page. Treating
        # it as a challenge is what puts a gate shell in front of the stealth
        # browser (and, for a .onion target, in front of the Tor-proxied one).
        if not still_challenge and _html_is_js_gate_shell(content):
            logger.warning(
                "[%s] Captured document is a JS anti-bot gate shell, not a page "
                "— treating it as a challenge",
                job_id,
            )
            still_challenge = True
        # Last-chance Patchright recovery: verification may have passed right
        # at the end of the patience window with cf_clearance already in the
        # jar, but the interstitial never navigated away. One re-navigation
        # is far cheaper than burning ~3 minutes of Camoufox fingerprint
        # attempts against a challenge we already solved.
        if still_challenge:
            try:
                _pr_cookies = await page.context.cookies()
            except Exception:
                _pr_cookies = []
            if any(c.get("name") == "cf_clearance" for c in _pr_cookies):
                logger.info(
                    "[%s] cf_clearance present in Patchright cookie jar — "
                    "re-navigating once before Camoufox fallback",
                    job_id,
                )
                try:
                    await page.goto(
                        url, wait_until="domcontentloaded", timeout=timeout_ms,
                    )
                    await asyncio.sleep(3.0)
                    still_challenge = await _is_cloudflare_challenge(page)
                    if not still_challenge:
                        logger.info(
                            "[%s] Challenge cleared via cf_clearance re-navigation",
                            job_id,
                        )
                        await publish_job_stage(
                            job_id=job_id, url=url, stage="challenge",
                            state="passed",
                            detail="Challenge cleared (cf_clearance re-navigation)",
                        )
                        content = await page.content()
                except Exception as renavig_err:
                    logger.warning(
                        "[%s] cf_clearance re-navigation failed: %s",
                        job_id, renavig_err,
                    )
                    still_challenge = await _is_cloudflare_challenge(page)
        # An embedded Turnstile widget that never produced a token is the same
        # problem as the interstitial, only quieter: Cloudflare silently refuses
        # to issue a token to this browser. Measured on
        # scrapingcourse.com/login/cf-turnstile — Patchright Chromium sat at zero
        # tokens for 60s with window.turnstile never even defined (five silent
        # widget retries), while Camoufox returned a 645-char token in 7.1s
        # untouched. The widget is managed mode, so there is no checkbox to click
        # and no click strategy can fix it; the fingerprint is what is rejected.
        # Hand the whole page — login form included — to the Camoufox fallback,
        # which is the only browser here that can hold a token.
        turnstile_gate = False
        if not still_challenge and HAS_CAMOUFOX:
            turnstile_gate = await _page_has_unsolved_turnstile(page)
            if turnstile_gate:
                self.turnstile_handed_off = True
                logger.info(
                    "[%s] Turnstile widget present without a token — Chromium "
                    "cannot solve this gate, handing the page to Camoufox",
                    job_id,
                )

        if (still_challenge or turnstile_gate) and HAS_CAMOUFOX:
            logger.info(
                "[%s] Patchright unable to clear Cloudflare — trying Camoufox fallback",
                job_id,
            )
            try:
                response, content = await self._try_camoufox_bypass(
                    page, url, job_id, timeout_ms, credentials, portal_config,
                    turnstile_gate=turnstile_gate,
                )
                # If the fallback also failed, the content is still the challenge
                # page — flag it loudly so downstream never mistakes it for a
                # successful Camoufox capture (response=None normally means
                # "Camoufox cleared the challenge").
                # _html_is_still_challenge_page also catches the transitional
                # "Verification successful. Waiting for … to respond" screen
                # that used to slip past the marker check and get stored.
                if response is None and _html_is_still_challenge_page(content):
                    logger.error(
                        "[%s] Camoufox fallback FAILED — content is still the "
                        "challenge interstitial; job will be failed, not stored.",
                        job_id,
                    )
            except Exception as cf_err:
                logger.error(
                    "[%s] Camoufox fallback error: %s — returning Patchright content",
                    job_id, cf_err,
                )

        return response, content

    async def _retry_login_after_auth_error(
        self,
        page: Page,
        url: str,
        job_id: str,
        timeout_ms: int,
        credentials: dict[str, str] | None,
        portal_config: PortalConfig | None,
    ) -> dict[str, object] | None:
        """Re-run a portal login once after a 419/auth-error page.

        A token/session pair that does not agree is the one login failure worth
        retrying, because the fix is a fresh form and that is what a person does
        when they see "Page Expired". Measured on
        scrapingcourse.com/login/csrf: the same credentials succeed when the
        `_token` and the session cookie come from the same cycle (200 ->
        /dashboard, "Success Page"), while the browser flow that had read the
        form before its cookies settled answered 419 — and what got stored was
        the error page instead of the authenticated dashboard.

        Returns the retry's portal result, or None when it could not run.
        """
        if not (credentials and portal_config and portal_config.login_steps):
            return None
        remaining = _remaining_message_budget()
        if remaining is not None and remaining < 45.0:
            logger.warning(
                "[%s] Login answered with an auth error page, but only %.0fs of "
                "page budget is left — not retrying.",
                job_id, remaining,
            )
            return None
        logger.info(
            "[%s] Login answered with an auth error page — reloading the form and "
            "retrying the login once with a fresh token",
            job_id,
        )
        await publish_job_stage(
            job_id=job_id, url=url, stage="login", state="active",
            detail="Auth error page — retrying login with a fresh form",
        )
        try:
            await page.goto(url, wait_until="domcontentloaded", timeout=timeout_ms)
            await asyncio.sleep(1.5)
            retry_result = await PortalHandler(
                page, portal_config,
                ensure_turnstile_token=_turnstile_gate_for(20.0),
            ).run(credentials)
        except Exception as exc:
            logger.warning("[%s] Login retry could not run: %s", job_id, exc)
            return None
        logger.info(
            "[%s] Login retry finished: login_successful=%s",
            job_id, retry_result.get("login_successful"),
        )
        return dict(retry_result)

    async def _escalate_login_to_camoufox(
        self,
        page: Page,
        url: str,
        job_id: str,
        timeout_ms: int,
        credentials: dict[str, str],
        portal_config: PortalConfig | None,
    ) -> tuple[str, str, dict[str, object]] | None:
        """Retry a refused login inside Camoufox and return its capture.

        Why this exists: the decision to hand a page to the stealth browser was
        taken ONCE, early, from a single DOM probe (`_page_has_unsolved_turnstile`).
        The widget is injected by JavaScript after load, so on a login page that
        renders faster in one run than another the probe sees no widget, the
        page stays on Chromium, and the login is submitted without a token and
        refused. Measured on scrapingcourse.com with no site config: `/login`
        was refused on Chromium, while the same page in an earlier run had been
        handed to Camoufox and authenticated successfully. A refused submit is
        the definitive signal that this browser cannot do it, so escalate then.

        Returns (html, rendered_text, structured_data) when the login took
        inside Camoufox, else None.
        """
        if not HAS_CAMOUFOX or not credentials:
            return None
        remaining = _remaining_message_budget()
        if remaining is not None and remaining < 60.0:
            logger.warning(
                "[%s] Login refused by Patchright, but only %.0fs of page budget "
                "is left — not escalating the login to Camoufox.",
                job_id, remaining,
            )
            return None
        logger.info(
            "[%s] Login refused by Patchright — retrying the login inside Camoufox",
            job_id,
        )
        await publish_job_stage(
            job_id=job_id, url=url, stage="login", state="active",
            detail="Login refused — retrying inside the stealth browser",
        )
        try:
            _, camoufox_html = await self._try_camoufox_bypass(
                page, url, job_id, timeout_ms, credentials, portal_config,
                turnstile_gate=True,
            )
        except Exception as exc:
            logger.warning("[%s] Camoufox login escalation failed: %s", job_id, exc)
            return None
        if not self.camoufox_authenticated or not camoufox_html:
            logger.warning(
                "[%s] Camoufox login escalation did not authenticate the page", job_id,
            )
            return None
        logger.info(
            "[%s] Login completed inside Camoufox after Patchright was refused", job_id,
        )
        return (
            camoufox_html,
            self.camoufox_portal_text or "",
            dict(self.camoufox_portal_data or {}),
        )

    async def _try_camoufox_bypass(
        self,
        patchright_page: Page,
        url: str,
        job_id: str,
        timeout_ms: int,
        credentials: dict[str, str] | None = None,
        portal_config: PortalConfig | None = None,
        turnstile_gate: bool = False,
    ) -> tuple[Response | None, str]:
        """Fall back to Camoufox (Firefox-based anti-fingerprint browser)
        when Patchright cannot clear a Cloudflare managed challenge.

        Strategy:
          1. Launch Camoufox with a rotating fingerprint profile.
          2. Navigate to the URL and wait for content to settle.
          3. If Camoufox gets past Cloudflare, transfer `cf_clearance` cookies
             back to the Patchright context and re-navigate.
          4. If re-navigation is still blocked, return Camoufox content directly.
          5. Retry with a different fingerprint profile on failure.

        *turnstile_gate* marks the quieter variant of the same problem: the page
        is not an interstitial but carries a Turnstile widget that Patchright
        can never satisfy. Authentication then has to happen inside Camoufox,
        because the Chromium page cannot hold a token to submit the form with.

        Returns (response, html_content). The html_content is always a string,
        even when all fallbacks fail.
        """
        if not HAS_CAMOUFOX:
            logger.warning(
                "[%s] Camoufox not installed — cannot fall back. "
                "Install with: pip install camoufox && python -m camoufox fetch",
                job_id,
            )
            return patchright_page.main_frame._redirected_url if hasattr(patchright_page, "main_frame") else None, await patchright_page.content()

        max_retries = min(len(CAMOUFOX_FINGERPRINT_PROFILES), 3)
        best_content: str = await patchright_page.content()
        best_response: Response | None = None

        for attempt in range(max_retries):
            profile = _get_camoufox_profile(attempt)
            os_name = profile["os"]
            screen_size = profile["screen"]
            locale = profile["locale"]
            webgl_vendor, webgl_renderer = profile["webgl"]
            webgl_config = _get_camoufox_webgl_config(os_name, screen_size)
            # Log the timezone too: an implicit UTC is invisible in the logs and
            # was the whole reason these attempts used to fail. Seeing the value
            # here is what makes a regression diagnosable at a glance.
            _launch_kwargs = _camoufox_launch_kwargs(
                profile, webgl_config, attempt, proxy=_dark_web_proxy_for(url)
            )
            _tz_shown = "geoip" if _launch_kwargs.get("geoip") else (
                _launch_kwargs.get("config") or {}).get("timezone", "?")

            logger.info(
                "[%s] 🦊 Camoufox fallback attempt %d/%d — os=%s screen=%s locale=%s timezone=%s",
                job_id, attempt + 1, max_retries, os_name, screen_size, locale, _tz_shown,
            )
            await publish_job_stage(
                job_id=job_id, url=url, stage="camoufox_fallback", state="active",
                detail=f"Camoufox stealth browser attempt {attempt + 1}/{max_retries}",
            )

            # Hard cap per attempt: 75s covers launch + 60s poll + settle.
            # Re-derive it from the message's remaining page budget on EVERY
            # attempt: a fixed 75s ignored what was left, so attempt 2 could
            # start with 70s on the clock, get cancelled mid-poll by the
            # 240s wrapper, and attempt 3 never got to run at all — the whole
            # site then died on "page budget exceeded" with attempts left.
            _remaining = _remaining_message_budget()
            if _remaining is not None:
                if _remaining < 45.0:
                    logger.warning(
                        "[%s] Only %.0fs of page budget left — skipping further "
                        "Camoufox attempts (best content so far: %d chars)",
                        job_id, _remaining, len(best_content),
                    )
                    break
                _attempt_cap = min(CAMOUFOX_ATTEMPT_CAP_SECONDS, _remaining - 5.0)
            else:
                _attempt_cap = CAMOUFOX_ATTEMPT_CAP_SECONDS
            # Hoisted so the finally block can always restore env vars,
            # even when asyncio.timeout fires before _cam_env is applied.
            _orig_environ: dict[str, str | None] = {}
            # Bound before the try so the finally block can always release it.
            _slot_acquired = False
            try:
                # Every in-flight fallback is a SECOND headful browser on top
                # of the job's Chromium context. Past a couple of them the
                # container runs out of memory and everything degrades at once,
                # so fallbacks queue for a slot instead of piling up.
                if not await _acquire_camoufox_slot(job_id):
                    break
                _slot_acquired = True
                async with asyncio.timeout(_attempt_cap):
                    # Access AsyncCamoufox via sys.modules at call time so
                    # monkeypatching in tests (and runtime hot-swap) takes effect.
                    import sys as _sys
                    _cam_mod = _sys.modules.get("camoufox.async_api")
                    _AsyncCamoufox = getattr(_cam_mod, "AsyncCamoufox") if _cam_mod else AsyncCamoufox

                    # Ensure a reachable X display before the headful launch —
                    # "Error: cannot open display: :99" means Xvfb died or was
                    # never started; recover instead of burning an attempt.
                    # The container entrypoint and Dockerfile both set
                    # DISPLAY=:99, so this guard only skips when a caller
                    # deliberately unset it (e.g. a headless-only environment).
                    if os.environ.get("DISPLAY"):
                        await self._xvfb_ensure(job_id)

                    _cam_env = self._camoufox_env()
                    for _env_key, _env_val in _cam_env.items():
                        _orig_environ[_env_key] = os.environ.get(_env_key)
                        os.environ[_env_key] = _env_val

                    # headless=False on purpose: Camoufox must run HEADFUL over the
                    # container's own Xvfb display (DISPLAY=:99) instead of native
                    # headless (headless=True), which is the mode anti-bot engines
                    # flag. The visible window paints into the virtual framebuffer,
                    # never onto the host screen. Camoufox's own headless="virtual"
                    # is NOT used either: it spawns its own Xvfb whose framebuffer is
                    # 1x1 px on Linux (daijro/camoufox#458), so the real
                    # window/compositor and GL surface are degenerate even though
                    # Camoufox still spoofs the JS-visible screen metrics. Our own
                    # Xvfb is a true 1920x1080 display. Sharing that one display across
                    # concurrent fallbacks was measured and found harmless (2/2
                    # logins on :99, 2/2 on private displays, same wall time) —
                    # the real ceiling is memory, which is what the semaphore
                    # above bounds.
                    async with _AsyncCamoufox(**_launch_kwargs) as cf_browser:
                        cf_page = await cf_browser.new_page()

                        try:
                            response = await cf_page.goto(
                                url, wait_until="domcontentloaded",
                                timeout=timeout_ms,
                            )
                        except Exception as nav_err:
                            logger.warning(
                                "[%s] Camoufox navigation failed (attempt %d): %s",
                                job_id, attempt + 1, nav_err,
                            )
                            continue

                        # Wait for Cloudflare to clear inside Camoufox
                        # Call _is_cloudflare_challenge directly (not via
                        # _wait_for_challenge_resolution) so that patched mocks
                        # and runtime hot-swaps are always respected.
                        #
                        # Stuck-success handling: when the interstitial shows
                        # "Verification successful. Waiting for … to respond"
                        # but its client-side redirect never fires, the poll
                        # would otherwise time out on a page that has ALREADY
                        # passed verification. Force a reload to trigger the
                        # redirect, and fall back to harvesting cf_clearance
                        # straight from the cookie jar.
                        cf_cleared = False
                        _poll_elapsed = 0.0
                        _poll_interval = 1.0
                        # The poll must fit inside the attempt cap with room
                        # for launch and close, or the cap fires while the
                        # browser is still waiting on the challenge.
                        # Leave real headroom for the launch: the outer cap
                        # covers launch + poll together, and a poll sized to the
                        # cap is what let a *cleared* challenge be thrown away
                        # two seconds before the timer fired.
                        _max_poll = max(25.0, min(75.0, _attempt_cap - 60.0))
                        _widget_clicked = False
                        # Bounded: the stuck-success screen repeats every poll,
                        # and reloading it once a second is a reload storm, not
                        # a solution.
                        _stuck_reloads = 0
                        while _poll_elapsed < _max_poll:
                            await asyncio.sleep(_poll_interval)
                            _poll_elapsed += _poll_interval
                            if not await _is_cloudflare_challenge(cf_page):
                                cf_cleared = True
                                break
                            # Interactive challenges need a click — polling
                            # alone times out on them (the Patchright path
                            # already clicks; this used to be the one path
                            # that never did).
                            if _poll_elapsed >= 8.0 and not _widget_clicked:
                                try:
                                    _widget_clicked = await _click_turnstile_widget(cf_page)
                                except Exception as click_err:
                                    # Mark as attempted so a page object without
                                    # the full API does not retry every second.
                                    _widget_clicked = True
                                    logger.debug(
                                        "[%s] Camoufox widget click failed: %s",
                                        job_id, click_err,
                                    )
                            if (
                                _poll_elapsed >= 10.0
                                and _stuck_reloads < 2
                                and await _cf_verification_success_stuck(cf_page)
                            ):
                                _stuck_reloads += 1
                                logger.info(
                                    "[%s] Camoufox attempt %d: verification passed but "
                                    "page stuck — forcing reload (%d/2)",
                                    job_id, attempt + 1, _stuck_reloads,
                                )
                                _reload_ok = False
                                try:
                                    await cf_page.reload(
                                        wait_until="domcontentloaded",
                                        timeout=timeout_ms,
                                    )
                                    await asyncio.sleep(2.0)
                                    _reload_ok = True
                                except Exception as reload_err:
                                    logger.warning(
                                        "[%s] Camoufox stuck-state reload failed: %s",
                                        job_id, reload_err,
                                    )
                                if not await _is_cloudflare_challenge(cf_page):
                                    cf_cleared = True
                                    break
                                # That screen means Cloudflare has ALREADY
                                # accepted this browser — the attempt is as
                                # close as it will get, so extend the poll for
                                # the redirect instead of ending it on a page
                                # we were let through. Only when the reload
                                # landed: a reload that failed (Firefox answers
                                # NS_BINDING_ABORTED when the interstitial's own
                                # navigation is still in flight) means no
                                # redirect is coming, and extending then just
                                # walks the poll into the attempt cap. Kept 20s
                                # clear of the cap so a cleared challenge is
                                # never cancelled by the timer.
                                if _reload_ok:
                                    _max_poll = min(
                                        max(_max_poll, _poll_elapsed + 15.0),
                                        max(25.0, _attempt_cap - 20.0),
                                    )

                        if not cf_cleared:
                            # Second chance: verification may have completed right
                            # at the end of the poll window — if cf_clearance is
                            # already in the cookie jar, treat the attempt as a
                            # success instead of burning it.
                            try:
                                camoufox_cookies = await cf_page.context.cookies()
                            except Exception:
                                camoufox_cookies = []
                            if any(
                                c.get("name") == "cf_clearance" for c in camoufox_cookies
                            ):
                                logger.info(
                                    "[%s] Camoufox attempt %d: cf_clearance present in "
                                    "cookie jar despite stuck page — treating as cleared",
                                    job_id, attempt + 1,
                                )
                                cf_cleared = True

                        if not cf_cleared:
                            _stuck = await _cf_verification_success_stuck(cf_page)
                            logger.warning(
                                "[%s] Camoufox attempt %d still on challenge page (stuck_success=%s)",
                                job_id, attempt + 1, _stuck,
                            )
                            thin_content = await cf_page.content()
                            if len(thin_content) > len(best_content):
                                best_content = thin_content
                                best_response = response
                            continue

                        logger.info(
                            "[%s] Camoufox cleared Cloudflare on attempt %d",
                            job_id, attempt + 1,
                        )
                        await publish_job_stage(job_id=job_id, url=url, stage="challenge", state="passed", detail="Cloudflare cleared via Camoufox")

                        if credentials and portal_config and portal_config.login_steps:
                            logger.info(
                                "[%s] Running configured portal login inside Camoufox",
                                job_id,
                            )
                            # The login form is often Turnstile-gated — that is
                            # frequently WHY we came through Camoufox. Both
                            # handlers below submit the form the instant it is
                            # filled, and a token-less submit is rejected
                            # server-side with 419 PAGE EXPIRED, so wait for the
                            # token first. It arrives on its own in Camoufox
                            # (7.1s measured on scrapingcourse.com).
                            await _ensure_turnstile_token(cf_page, timeout=20.0)
                            # The handler gets the same gate for every click step:
                            # a submit fired before the widget holds a token is
                            # refused server-side (419), which is a certain
                            # failure dressed up as a login attempt.
                            _turnstile_gate = _turnstile_gate_for(20.0)
                            portal_result = await PortalHandler(
                                cf_page, portal_config,
                                ensure_turnstile_token=_turnstile_gate,
                            ).run(credentials)
                            self.camoufox_login_result = dict(portal_result)
                            if portal_result.get("login_successful"):
                                self.camoufox_authenticated = True
                                self.camoufox_portal_data = dict(
                                    portal_result.get("extracted_data", {})
                                )
                                self.camoufox_portal_text = (
                                    portal_result.get("rendered_text") or ""
                                )
                                logger.info(
                                    "[%s] Camoufox portal login succeeded",
                                    job_id,
                                )
                            else:
                                logger.warning(
                                    "[%s] Camoufox portal login did not succeed",
                                    job_id,
                                )
                                # Same recoverable case as on the Chromium path:
                                # a 419 means the token/session pair disagreed, so
                                # reload the form inside this same browser and try
                                # once more before declaring the login lost.
                                try:
                                    _cf_login_html = await cf_page.content()
                                except Exception:
                                    _cf_login_html = ""
                                if _login_error_page_reason(_cf_login_html, "", None) or (
                                    portal_result.get("login_error") == "still on login form"
                                ):
                                    _cf_retry = await self._retry_login_after_auth_error(
                                        cf_page, url, job_id, timeout_ms,
                                        credentials, portal_config,
                                    )
                                    if _cf_retry is not None:
                                        self.camoufox_login_result = dict(_cf_retry)
                                        if _cf_retry.get("login_successful"):
                                            self.camoufox_authenticated = True
                                            self.camoufox_portal_data = dict(
                                                _cf_retry.get("extracted_data", {})
                                            )
                                            self.camoufox_portal_text = (
                                                _cf_retry.get("rendered_text") or ""
                                            )
                                            logger.info(
                                                "[%s] Camoufox portal login succeeded on "
                                                "retry with a fresh form",
                                                job_id,
                                            )
                        elif credentials:
                            # Two ways to arrive here with a login form and no
                            # portal config: the form is Turnstile-gated (this
                            # browser is the only one that can hold the token the
                            # submit needs), or Cloudflare's interstitial sits in
                            # FRONT of the login and only this browser can clear
                            # it — scrapingcourse.com/login/cf-antibot is exactly
                            # that, and a depth-1 crawl of the site failed it
                            # while the cleared page was one submit away.
                            #
                            # The second case used to be skipped outright: the
                            # caller reads `is_still_challenge` from the Chromium
                            # page, which stays parked on the interstitial even
                            # after Camoufox has cleared it, so the auth gate was
                            # evaluated as "still a challenge" and no login was
                            # ever attempted. Deciding it here, on the page the
                            # browser actually cleared, is what closes that gap.
                            try:
                                _cf_has_form = await _visible_password_field(cf_page)
                            except Exception:
                                _cf_has_form = False
                            if (
                                turnstile_gate
                                or _cf_has_form
                                or _is_login_like_url(url)
                            ):
                                await _ensure_turnstile_token(cf_page, timeout=20.0)
                                self.camoufox_login_result = {
                                    "attempted": True,
                                    "login_successful": bool(
                                        await self.handle_login(cf_page, credentials)
                                    ),
                                }
                                if self.camoufox_login_result["login_successful"]:
                                    self.camoufox_authenticated = True
                                    try:
                                        self.camoufox_portal_text = await cf_page.evaluate(
                                            "() => document.body ? "
                                            "document.body.innerText : ''"
                                        ) or ""
                                    except Exception:
                                        self.camoufox_portal_text = ""
                                    logger.info(
                                        "[%s] Camoufox generic login submitted after "
                                        "this browser cleared the challenge",
                                        job_id,
                                    )

                        # Wait for content to settle
                        try:
                            await cf_page.wait_for_load_state(
                                "networkidle", timeout=15_000,
                            )
                        except Exception:
                            pass
                        await asyncio.sleep(2.0)

                        # A capture taken while the document is still parsing has
                        # a <head> and NO BODY at all, and content() serializes
                        # whatever the DOM holds at that instant. Measured on
                        # scrapingcourse.com/login/cf-antibot: the stored "page"
                        # was 859 bytes — the head of the real login page with its
                        # title and scripts, an empty body, 62 characters of text
                        # — for a challenge that had been cleared and a page that
                        # had rendered. Waiting for the body is what makes the
                        # capture a page instead of a parse in progress.
                        try:
                            await cf_page.wait_for_selector("body", timeout=10_000)
                        except Exception as body_err:
                            logger.debug(
                                "[%s] Camoufox page has no body after 10s: %s",
                                job_id, body_err,
                            )
                        camoufox_content = await cf_page.content()
                        camoufox_cookies = await cf_page.context.cookies()

                        # Find cf_clearance cookie for transfer
                        clearance_cookie = next(
                            (cookie for cookie in camoufox_cookies if cookie.get("name") == "cf_clearance"),
                            None,
                        )

                        if clearance_cookie:
                            # Transfer cookies to Patchright and re-navigate
                            logger.info(
                                "[%s] Transferring cf_clearance cookie to Patchright",
                                job_id,
                            )
                            try:
                                await patchright_page.context.add_cookies(
                                    [clearance_cookie]
                                )
                            except Exception as cookie_err:
                                logger.warning(
                                    "[%s] Cookie transfer failed: %s — using Camoufox content",
                                    job_id, cookie_err,
                                )
                                best_content = camoufox_content
                                best_response = response
                                continue

                            # Re-navigate with Patchright using the transferred cookie
                            try:
                                renav_response = await patchright_page.goto(
                                    url, wait_until="domcontentloaded",
                                    timeout=timeout_ms,
                                )
                                await asyncio.sleep(3.0)
                                renav_content = await patchright_page.content()

                                still_challenge = await _is_cloudflare_challenge(
                                    patchright_page,
                                )
                                if not still_challenge and len(renav_content) > 500:
                                    logger.info(
                                        "[%s] Patchright re-navigation succeeded after cookie transfer",
                                        job_id,
                                    )
                                    return renav_response, renav_content
                                else:
                                    logger.warning(
                                        "[%s] Patchright re-nav still blocked — using Camoufox content",
                                        job_id,
                                    )
                            except Exception as renav_err:
                                logger.warning(
                                    "[%s] Patchright re-navigation failed: %s",
                                    job_id, renav_err,
                                )

                        # No clearance cookie or re-nav failed — use Camoufox content.
                        # Camoufox content is captured from a successful page;
                        # the initial Patchright response may still be 403.
                        best_content = camoufox_content
                        best_response = None
                        break

            except TimeoutError:
                logger.warning(
                    "[%s] Camoufox attempt %d exceeded %.0fs cap — moving to next attempt",
                    job_id, attempt + 1, _attempt_cap,
                )
                continue

            except Exception as cam_err:
                logger.error(
                    "[%s] Camoufox attempt %d error: %s",
                    job_id, attempt + 1, cam_err,
                )
                _cam_err = str(cam_err)

                # A missing browser binary is repaired at container/worker
                # start, never here: fetching a browser takes minutes and is
                # charged to THIS job's page budget, which is how a crawl ends
                # on "page budget exceeded" with nothing stored. Only repair
                # when the job can clearly afford it.
                if "not installed" in _cam_err or "not found in cache" in _cam_err:
                    remaining = _remaining_message_budget()
                    if remaining is not None and remaining <= (
                        CAMOUFOX_REPAIR_TIMEOUT_SECONDS + 30.0
                    ):
                        logger.error(
                            "[%s] Camoufox browser missing and only %.0fs of the "
                            "page budget left — skipping the stealth fallback "
                            "instead of spending the budget on a browser download",
                            job_id,
                            remaining,
                        )
                        break
                    if not await ensure_camoufox_browser(job_id):
                        break
                    logger.info(
                        "[%s] Camoufox browser repaired — retrying stealth fallback",
                        job_id,
                    )
                    continue

                # Environment failures (no X display, sandbox EPERM): retrying
                # with a fresh fingerprint cannot fix a broken container, but
                # the Xvfb/D-Bus recovery above may have healed it — allow ONE
                # retry, then stop.
                if "cannot open display" in _cam_err and attempt >= 1:
                    break
                continue

            finally:
                # Restore any env vars we overrode for the Camoufox launch.
                for _env_key, _env_val in _orig_environ.items():
                    if _env_val is None:
                        os.environ.pop(_env_key, None)
                    else:
                        os.environ[_env_key] = _env_val
                # Hand the memory slot back so a queued fallback can start.
                if _slot_acquired:
                    _camoufox_slots.release()

        return best_response, best_content

    async def process_job(
        self,
        context: BrowserContext,
        payload: dict[str, object],
    ) -> dict[str, object]:
        """Core rendering and extraction logic with dual-stage navigation
        and Cloudflare challenge retry.

        Returns a structured result dict suitable for publishing to the
        ``crawl.parsed`` topic.
        """
        url: str = str(payload["url"])
        job_id: str = str(payload.get("job_id", "UNKNOWN"))
        credentials: dict[str, str] | None = (
            payload.get("credentials")  # type: ignore[assignment]
        )
        timeout_ms: int = int(getattr(settings, "deep_timeout_seconds", 45) * 1000)
        depth: int = int(payload.get("depth", 0))  # type: ignore[arg-type]
        language: str = str(payload.get("language", "unknown"))
        start_time: float = time.monotonic()
        phase_time = start_time

        def log_phase(name: str) -> None:
            nonlocal phase_time
            now = time.monotonic()
            logger.debug(
                "[%s] %s took %.2fs (%.2fs total)",
                job_id, name.replace("_", " "), now - phase_time, now - start_time,
            )
            phase_time = now
        # Outcome of the auto-signup pre-step, if one ran for this job. When a
        # signup was requested but failed, the caller fails the job instead of
        # storing the (useless) form page as a parsed item.
        _last_signup_result: dict[str, object] | None = None
        # Set by whichever login path ran (portal handler here or inside
        # Camoufox, generic login otherwise). Its failure is what lets the
        # caller refuse to store an auth-error page as content.
        _last_login_result: dict[str, object] | None = self.camoufox_login_result

        page: Page = await context.new_page()

        try:
            logger.info("[%s] Navigating to: %s", job_id, url)
            await publish_job_stage(
                job_id=job_id, url=url, stage="fetching", state="active",
                detail=f"Loading {url}",
            )

            portal_config_dict = payload.get("portal_config")
            portal_config = (
                PortalConfig.from_dict(portal_config_dict)
                if isinstance(portal_config_dict, dict)
                else find_config_for_url(url)
            )
            if isinstance(portal_config, dict):
                portal_config = PortalConfig.from_dict(portal_config)

            response, content = await self._navigate_and_solve(
                page, url, job_id, timeout_ms, credentials, portal_config
            )
            # Pick up the navigation error (if any) stashed by
            # _navigate_and_solve BEFORE the retry loop below can overwrite it.
            navigation_error: str | None = self._navigation_errors.pop(job_id, None)
            # A None response with substantial content is the explicit signal
            # that the content came from the successful Camoufox fallback.
            used_camoufox_content = response is None and len(content) > 500
            # Track whether navigation actually succeeded. When every goto
            # attempt failed (ERR_TIMED_OUT / ERR_CONNECTION_REFUSED …),
            # _navigate_and_solve returns (response=None, content="") — that is
            # a FAILED fetch, not a success. Treating it as HTTP 200 made the
            # UI show the site as green "Passed" even though nothing was ever
            # loaded (the onion-link bug).
            if response is not None:
                status_code = int(response.status)
            elif used_camoufox_content:
                # Camoufox captured the page after Patchright was blocked — a
                # real successful render (response is None only because the
                # capture came from the fallback browser).
                status_code = 200
            elif content:
                # No response object but non-empty content (e.g. the
                # challenge-only capture path) — legacy permissive default.
                status_code = 200
            else:
                status_code = 599

            # --- Content retry: if first attempt yielded thin HTML, retry once ---
            # This handles cases where commit-only returns before the page renders
            # (e.g., The Guardian returns 39 bytes on initial load).
            _MIN_HTML_BYTES = 500
            for _retry in range(2):
                if len(content) >= _MIN_HTML_BYTES:
                    break
                logger.warning(
                    "[%s] Thin HTML after attempt %d (%d bytes < %d threshold) — retrying …",
                    job_id, _retry + 1, len(content), _MIN_HTML_BYTES,
                )
                await page.close()
                page = await context.new_page()
                # Second attempt: start with domcontentloaded to skip commit-only
                try:
                    response = await page.goto(
                        url, wait_until="domcontentloaded", timeout=timeout_ms
                    )
                except Exception as retry_err:
                    logger.error("[%s] Retry navigation failed: %s", job_id, retry_err)
                    self._navigation_errors[job_id] = (
                        f"Retry navigation failed: {retry_err}"
                    )
                    break
                await self._humanize(page)
                await asyncio.sleep(4.0)
                is_challenge = await _is_cloudflare_challenge(page)
                if is_challenge:
                    await self.captcha_solver.solve_cloudflare_turnstile(page)
                    await asyncio.sleep(3.0)
                try:
                    await page.wait_for_load_state("networkidle", timeout=20_000)
                except Exception:
                    pass
                try:
                    await page.wait_for_function(
                        "() => {\n"
                        "  const text = document.body ? document.body.innerText.trim() : '';\n"
                        "  return text.length > 20;\n"
                        "}",
                        timeout=15_000,
                    )
                except Exception:
                    pass
                await asyncio.sleep(2.0)
                content = await page.content()
                status_code = response.status if response else 200
                logger.info(
                    "[%s] Retry result: %d bytes, status=%d",
                    job_id, len(content), status_code,
                )

            # --- Cloudflare challenge check after attempts ---
            still_challenge = await _is_cloudflare_challenge(page)
            if still_challenge:
                logger.warning(
                    "[%s] Still on Cloudflare challenge page — proceeding with current content."
                    " The deep worker is the final handler; no further escalation.",
                    job_id,
                )            # --- Handle HTTP interstitial pages ("Continue" on HTTP sites) ---
            interstitial_cleared = await handle_http_interstitial(page)
            if interstitial_cleared:
                logger.info(
                    "[%s] HTTP interstitial cleared — page may have navigated."
                    " Re-fetching content.",
                    job_id,
                )
                content = await page.content()
                status_code = 200

            # --- Portal-aware login & data extraction ---
            portal_config_dict = payload.get("portal_config")  # type: ignore[assignment]
            if not portal_config_dict:
                portal_config_dict = find_config_for_url(url)
            if portal_config:
                logger.info(
                    "[%s] Auto-discovered portal config for %s",
                    job_id, portal_config.domain,
                )

            is_still_challenge = await _is_cloudflare_challenge(page)
            portal_structured_data: dict[str, object] = {}
            rendered_text: str = ""

            # --- Auth gating -------------------------------------------------------
            # Auto-login/auto-signup must only run (and only be announced) on
            # pages that are actually a login/signup page: a password field in
            # the DOM or an auth-shaped URL. Without this, every page of a
            # crawl re-ran portal login steps and published "logging in" /
            # "signing up" stages — including pages still sitting behind a
            # challenge — which is exactly what users saw in site progress.
            _has_auth_form = False
            try:
                _has_auth_form = (
                    await page.query_selector(
                        "input[type='password'], input[name='password']"
                    )
                    is not None
                )
            except Exception:
                pass
            _auth_page = _has_auth_form or _is_login_like_url(url)

            # --- Auto-signup handler (optional pre-crawl step) ---
            auto_signup_enabled = bool(payload.get("auto_signup"))  # type: ignore[arg-type]
            auto_signup_credential_email = payload.get("credential_email")  # type: ignore[arg-type]
            if auto_signup_enabled and _auth_page and not self.camoufox_authenticated:
                # If Cloudflare is still blocking, try one more aggressive solve attempt
                if is_still_challenge:
                    logger.info("[%s] Cloudflare still blocking — attempting pre-signup solve", job_id)
                    try:
                        await self.captcha_solver.solve_cloudflare_turnstile(page)
                        await asyncio.sleep(8.0)
                        is_still_challenge = await _is_cloudflare_challenge(page)
                        if not is_still_challenge:
                            logger.info("[%s] Cloudflare cleared after pre-signup solve!", job_id)
                    except Exception as cf_err:
                        logger.debug("[%s] Pre-signup CF solve failed: %s", job_id, cf_err)
                from urllib.parse import urlparse as _urlparse_signup
                _signup_domain = (_urlparse_signup(url).hostname or "").lower()

                # Auto-assign credential if not explicitly provided
                if not credentials or not auto_signup_credential_email:
                    # Prefer the generated signup identity (dukaXXXXX) from
                    # process_request when present.
                    _gen_email = payload.get("auto_signup_email")  # type: ignore[assignment]
                    if _gen_email and credentials:
                        auto_signup_credential_email = str(_gen_email)
                        logger.info(
                            "[%s] Using generated signup identity %s for %s",
                            job_id, _gen_email, _signup_domain,
                        )
                    else:
                        assigned = await credential_service.get_credential_for_domain(_signup_domain)
                        if assigned:
                            auto_signup_credential_email = assigned["email"]
                            # We need the plaintext password — it should be in job_params
                            _auto_password = payload.get("auto_password")  # type: ignore[arg-type]
                            if _auto_password:
                                credentials = {
                                    "username": assigned["email"],
                                    "password": str(_auto_password),
                                }
                                logger.info(
                                    "[%s] Auto-assigned credential %s for %s",
                                    job_id, assigned["email"], _signup_domain,
                                )

                if credentials and auto_signup_credential_email:
                    logger.info(
                        "[%s] Running auto-signup handler for %s …",
                        job_id, _signup_domain,
                    )
                    try:
                        # Signup forms need an EMAIL address in the email field;
                        # prefer the generated inbox alias, fall back to the
                        # username field value.
                        _signup_email = (
                            str(payload.get("auto_signup_email") or "").strip()
                            or str(credentials["username"])
                        )
                        _want_verification = bool(
                            payload.get("auto_email_verification")
                            or payload.get("allow_email_verification")
                        )
                        # Relay signup-handler logs (tagged with email/domain,
                        # not [JOBxxx]) to this job's UI console.
                        _job_tag_token = set_current_job_id(job_id)
                        try:
                            signup_result = await auto_signup_handler.handle(
                                page=page,
                                email=_signup_email,
                                password=credentials["password"],
                                domain=_signup_domain,
                                portal_config=portal_config_dict if isinstance(portal_config_dict, dict) else None,
                                perform_verification=_want_verification,
                            )
                        finally:
                            reset_current_job_id(_job_tag_token)
                        _last_signup_result = dict(signup_result)
                        logger.info(
                            "[%s] Auto-signup result: action=%s success=%s "
                            "needs_verification=%s verified=%s",
                            job_id,
                            signup_result.get("action"),
                            signup_result.get("success"),
                            signup_result.get("needs_verification"),
                            signup_result.get("verified"),
                        )
                        await publish_job_stage(
                            job_id=job_id, url=url,
                            stage="signup",
                            state="passed" if signup_result.get("success") else "failed",
                            detail=str(signup_result.get("message") or signup_result.get("action") or ""),
                        )
                        if signup_result.get("needs_verification"):
                            await publish_job_stage(
                                job_id=job_id, url=url, stage="verification", state="active",
                                detail="Email verification in progress",
                            )
                        if signup_result.get("verified"):
                            await publish_job_stage(
                                job_id=job_id, url=url, stage="verification", state="passed",
                                detail="Email verified",
                            )
                        # Refresh content after signup/login
                        if signup_result.get("success"):
                            content = await page.content()
                    except Exception as signup_err:
                        logger.warning(
                            "[%s] Auto-signup handler failed: %s",
                            job_id, signup_err,
                        )

            # Skip the generic login block when the signup handler already ran:
            # its result covers both signup and login, and re-running login on a
            # page with no form produced misleading "Login form submitted" stages.
            # Also skip it entirely on pages that are not login pages at all —
            # a crawl with credentials enabled must not attempt (or announce)
            # a login on every URL it visits.
            _signup_ran = _last_signup_result is not None
            _attempt_login = bool(
                not self.camoufox_authenticated
                and not is_still_challenge
                and credentials
                and not _signup_ran
                and _auth_page
            )
            if not _attempt_login:
                # Name the reason a login page is skipped. Without this a crawl
                # with credentials on a login page simply stores the form and
                # the reason is invisible: measured on a depth-1 crawl of
                # scrapingcourse.com, /login and /login/csrf were failed with
                # "still on login form" and no login was ever attempted, while
                # the log contained no explanation at all.
                logger.info(
                    "[%s] Auth gate skipped for %s: camoufox_authenticated=%s "
                    "still_challenge=%s credentials=%s signup_ran=%s auth_page=%s",
                    job_id, url, self.camoufox_authenticated, is_still_challenge,
                    bool(credentials), _signup_ran, _auth_page,
                )

            if _attempt_login:
                # A Turnstile-gated form is not a challenge interstitial —
                # nothing else solves it on this path, and submitting without
                # a token is rejected server-side. Skipped once the gate has
                # already been handed to Camoufox: this Chromium page never
                # gets a token, so waiting again would just burn the budget.
                if _has_auth_form and not self.turnstile_handed_off:
                    await _ensure_turnstile_token(page)
                if _has_auth_form:
                    await publish_job_stage(
                        job_id=job_id, url=url, stage="login", state="active",
                        detail="Login page found — logging in",
                    )

                if portal_config:
                    # Use portal handler for config-driven login + navigation + extraction
                    logger.info(
                        "[%s] Using portal handler for '%s' …",
                        job_id, portal_config.name,
                    )
                    handler = PortalHandler(
                        page, portal_config,
                        ensure_turnstile_token=_turnstile_gate_for(),
                    )
                    remaining = _remaining_message_budget()
                    portal_timeout = PORTAL_HANDLER_TIMEOUT_SECONDS
                    if remaining is not None:
                        portal_timeout = min(portal_timeout, max(1.0, remaining - 15.0))
                    try:
                        portal_result = await asyncio.wait_for(
                            handler.run(credentials), timeout=portal_timeout
                        )
                    except asyncio.TimeoutError as portal_timeout_error:
                        raise TimeoutError(
                            f"Portal handler exceeded {portal_timeout:.0f}s"
                        ) from portal_timeout_error
                    portal_structured_data = portal_result.get("extracted_data", {})  # type: ignore[assignment]
                    _last_login_result = dict(portal_result)
                    # Update content from post-login page
                    content = portal_result.get("html", content) or content
                    rendered_text_from_portal = portal_result.get("rendered_text", "")
                    if rendered_text_from_portal and len(rendered_text_from_portal) > len(rendered_text):
                        rendered_text = rendered_text_from_portal
                    logger.info(
                        "[%s] Portal handler completed: login=%s, extracted=%d targets, "
                        "pages_visited=%s",
                        job_id,
                        portal_result.get("login_successful"),
                        len(portal_structured_data),
                        portal_result.get("pages_visited"),
                    )
                    # A 419 (token/session mismatch) is recoverable: reload the
                    # form and try the same credentials once more. Anything
                    # else — wrong password, locked account — is left alone.
                    if not portal_result.get("login_successful"):
                        try:
                            _post_login_html = await page.content()
                        except Exception:
                            _post_login_html = ""
                        # Two shapes of the same recoverable failure: the server
                        # answered with its own 419 error document, or it simply
                        # re-rendered the form because the token/session pair
                        # disagreed. Both are fixed by reloading the form and
                        # submitting once more with a fresh token, and both were
                        # seen live on scrapingcourse.com (the /login/csrf form
                        # answers 419, the plain /login form silently re-renders).
                        if _login_error_page_reason(_post_login_html, "", None) or (
                            portal_result.get("login_error") == "still on login form"
                        ):
                            _retry_result = await self._retry_login_after_auth_error(
                                page, url, job_id, timeout_ms,
                                credentials, portal_config,
                            )
                            if _retry_result is not None:
                                portal_result = _retry_result
                                _last_login_result = dict(portal_result)
                                portal_structured_data = portal_result.get(
                                    "extracted_data", {}
                                ) or portal_structured_data  # type: ignore[assignment]
                                _retry_html = portal_result.get("html") or ""
                                if _retry_html:
                                    content = _retry_html
                                _retry_text = portal_result.get("rendered_text") or ""
                                if len(_retry_text) > len(rendered_text):
                                    rendered_text = _retry_text
                    if not portal_result.get("login_successful") and _has_auth_form:
                        # The Chromium login was refused twice (fresh form and
                        # all) — the same Turnstile gate Patchright cannot hold a
                        # token for. Escalate to Camoufox rather than storing the
                        # page as failed.
                        _cf_login = await self._escalate_login_to_camoufox(
                            page, url, job_id, timeout_ms, credentials, portal_config,
                        )
                        if _cf_login is not None:
                            content, _cf_login_text, _cf_login_data = _cf_login
                            if _cf_login_text and len(_cf_login_text) > len(rendered_text):
                                rendered_text = _cf_login_text
                            if _cf_login_data:
                                portal_structured_data = _cf_login_data
                            portal_result["login_successful"] = True
                            _last_login_result = dict(portal_result)
                            status_code = 200
                            used_camoufox_content = not _html_is_still_challenge_page(
                                content
                            )
                    log_phase("portal_handler_completed")
                    await publish_job_stage(
                        job_id=job_id, url=url,
                        stage="login",
                        state="passed" if portal_result.get("login_successful") else "failed",
                        detail="Portal login " + ("succeeded" if portal_result.get("login_successful") else "failed"),
                    )
                else:
                    # Fallback: generic login. handle_login reports whether it
                    # actually found a form and submitted it — publish the stage
                    # only then, so pages without a real login form (or with a
                    # form that could not be filled) never claim "Login form
                    # submitted" in site progress.
                    submitted = await self.handle_login(page, credentials)
                    _last_login_result = {
                        "attempted": True,
                        "login_successful": bool(submitted),
                    }
                    if not submitted and _has_auth_form:
                        # Patchright filled and submitted the form and the server
                        # refused it: on this site that is a Turnstile-gated form
                        # this browser cannot hold a token for. Retry the login
                        # inside Camoufox instead of declaring the page failed.
                        _cf_login = await self._escalate_login_to_camoufox(
                            page, url, job_id, timeout_ms, credentials, portal_config,
                        )
                        if _cf_login is not None:
                            content, _cf_login_text, _cf_login_data = _cf_login
                            if _cf_login_text and len(_cf_login_text) > len(rendered_text):
                                rendered_text = _cf_login_text
                            if _cf_login_data:
                                portal_structured_data = _cf_login_data
                            submitted = True
                            status_code = 200
                            used_camoufox_content = not _html_is_still_challenge_page(
                                content
                            )
                            _last_login_result = {
                                "attempted": True,
                                "login_successful": True,
                            }
                            logger.info(
                                "[%s] Login completed inside Camoufox after "
                                "Patchright was refused — using the authenticated "
                                "capture",
                                job_id,
                            )
                    if submitted:
                        await publish_job_stage(job_id=job_id, url=url, stage="login", state="passed", detail="Login form submitted")
                        # Wait for post-login JS rendering (SPA product pages)
                        try:
                            await page.wait_for_load_state("networkidle", timeout=20_000)
                        except Exception:
                            logger.debug("[%s] networkidle timed out after login", job_id)
                        # Extra settle time for dynamic content
                        await asyncio.sleep(3.0)
                        content = await page.content()

                # --- Diagnostic after login ---
                await self._log_page_state(page, job_id, "post_login")
                log_phase("post_login_page_state")

            elif self.camoufox_authenticated:
                logger.info(
                    "[%s] Login already completed inside Camoufox; using captured authenticated content",
                    job_id,
                )
                portal_structured_data = self.camoufox_portal_data
                # Prefer the text the portal handler read while it was still on
                # the rendered, authenticated page.
                if (
                    self.camoufox_portal_text
                    and len(self.camoufox_portal_text) > len(rendered_text)
                ):
                    rendered_text = self.camoufox_portal_text
            elif is_still_challenge:
                # `is_still_challenge` is read from the *Patchright* page, which
                # can remain on the interstitial even when Camoufox cleared the
                # challenge and supplied the content we are about to extract.
                # Only call it a failure when the captured content is itself the
                # interstitial; otherwise the job succeeded and a failed stage
                # here would show the challenge as failed in the UI.
                if _html_is_still_challenge_page(content):
                    logger.warning(
                        "[%s] Page is STILL a Cloudflare challenge after all retries — "
                        "skipping login.",
                        job_id,
                    )
                    await publish_job_stage(
                        job_id=job_id, url=url, stage="challenge", state="failed",
                        detail="Cloudflare challenge could not be cleared",
                    )
                else:
                    logger.info(
                        "[%s] Patchright page is still on the interstitial, but "
                        "cleared content was captured via Camoufox — using it "
                        "without login.",
                        job_id,
                    )

            # --- Extract JS-rendered visible text (for SPAs / dynamic content) ---
            rendered_text: str = ""
            if used_camoufox_content:
                # Whenever the Camoufox capture is the content we are going to
                # store, its text MUST come from that same HTML. Reading
                # document.body.innerText instead reads the live Chromium page,
                # which is still parked on whatever page Chromium could not get
                # past — so a Turnstile-gated login stored the 209-char login
                # form text while the real 13,198-char authenticated dashboard
                # was silently discarded. The `and still_challenge` guard that
                # used to be here only covered the interstitial case, leaving
                # every other Camoufox capture with stale, pre-auth text.
                try:
                    from bs4 import BeautifulSoup

                    rendered_text = BeautifulSoup(content, "html.parser").get_text(
                        "\n", strip=True
                    )
                except Exception as html_err:
                    logger.debug("[%s] Camoufox HTML text extraction failed: %s", job_id, html_err)
            else:
                try:
                    rendered_text = await page.evaluate(
                        "() => document.body ? document.body.innerText : ''"
                    )
                    rendered_text = (rendered_text or "").strip()
                except Exception as js_err:
                    logger.debug("[%s] JS text extraction failed: %s", job_id, js_err)

            logger.info(
                "[%s] 📊 Extraction results: html=%d chars, rendered_text=%d chars",
                job_id, len(content), len(rendered_text),
            )
            if rendered_text:
                logger.info(
                    "[%s] 📊 First 500 chars of rendered_text: %s",
                    job_id, rendered_text[:500],
                )
            else:
                logger.warning(
                    "[%s] ⚠️ rendered_text is EMPTY — page may be JS-rendered with no DOM text",
                    job_id,
                )
                # Fallback: try getting text from all frames
                try:
                    frames_text: list[str] = []
                    for frame in page.frames:
                        if frame != page.main_frame:
                            ft = await frame.evaluate(
                                "() => document.body ? document.body.innerText : ''"
                            )
                            if ft and ft.strip():
                                frames_text.append(ft.strip())
                    if frames_text:
                        rendered_text = "\n".join(frames_text)
                        logger.info(
                            "[%s] 📊 Found %d chars in %d iframes",
                            job_id, len(rendered_text), len(frames_text),
                        )
                except Exception as frame_err:
                    logger.debug("[%s] Frame text extraction failed: %s", job_id, frame_err)

            log_phase("rendered_text_extraction")

            # --- Page interaction: AJAX settle, dynamic expansion, nested
            # frames, search forms, pagination -------------------------------
            #
            # Everything here is ADDITIVE to the Cloudflare path and is skipped
            # outright while a challenge is live or when the content we are
            # keeping came from the Camoufox fallback (whose content was read
            # from a different browser; the Patchright page is still parked on
            # the interstitial, so interacting with it would read the wrong
            # page). ``is_still_challenge`` is the same signal the store/fail
            # decision below uses, so the two cannot disagree.
            interaction_tables: list[dict] = []
            interaction_pagination: dict = {}
            interaction_search_forms: list[dict] = []
            interaction_report: dict = {}
            interaction_frames = 0
            _skip_interaction = (
                not settings.PAGE_INTERACTION_ENABLED
                or is_still_challenge
                or used_camoufox_content
                or _html_is_still_challenge_page(content)
                or status_code >= 400
            )
            if _skip_interaction:
                logger.debug(
                    "[%s] Page interaction skipped (challenge=%s, camoufox=%s, status=%d)",
                    job_id, is_still_challenge, used_camoufox_content, status_code,
                )
            else:
                try:
                    await publish_job_stage(
                        job_id=job_id, url=url, stage="interaction", state="active",
                        detail="Settling AJAX, frames, tables and pagination",
                    )
                    search_query = str(payload.get("search_query") or "").strip() or None
                    # A restricted job (audio/PDF only) will not store the HTML
                    # this page produces, so following its pagination only burns
                    # requests. Frames, dynamic expansion and search still run:
                    # they are part of the page we already loaded, and they are
                    # how the extra links of a restricted job get discovered.
                    _wants_html = ContentIngestionService.accepts_datatype(
                        ContentKind.HTML, str(payload.get("datatype") or "all")
                    )
                    engine = BrowserInteractionEngine(
                        page,
                        job_id=job_id,
                        # Reuse the worker's own challenge detector: interaction
                        # must stop the instant a challenge appears, exactly as
                        # the rest of this worker does.
                        blocked_check=_is_cloudflare_challenge,
                    )
                    report = await engine.run(
                        url,
                        search_query=search_query,
                        follow_pagination=_wants_html,
                        main_html=content,
                    )
                    if report.html:
                        content = report.html
                    frame_text = report.frame_text
                    if frame_text and len(frame_text) > 40:
                        rendered_text = (
                            f"{rendered_text}\n{frame_text}" if rendered_text else frame_text
                        )
                    interaction_tables = report.tables
                    interaction_frames = report.frames_scraped
                    interaction_pagination = {
                        "kind": (
                            "next_links"
                            if report.pagination_pages
                            else "dynamic_append" if report.expand_steps else "none"
                        ),
                        "count": len(report.pagination_pages),
                        "pages": [
                            {
                                "url": str(page_info.get("url") or ""),
                                "status_code": int(page_info.get("status_code") or 0),
                                "table_count": len(page_info.get("tables") or []),
                            }
                            for page_info in report.pagination_pages
                        ],
                    }
                    try:
                        interaction_search_forms = [
                            form.as_dict()
                            for form in detect_search_forms(content, url)
                        ]
                    except Exception:
                        interaction_search_forms = []
                    interaction_report = report.as_dict()
                    logger.info(
                        "[%s] Interaction: settled=%s expand=%d frames=%d tables=%d "
                        "pages=%d search=%s",
                        job_id, report.settled, report.expand_steps,
                        report.frames_scraped, len(report.tables),
                        len(report.pagination_pages),
                        bool(interaction_report.get("search", {}).get("submitted")),
                    )
                    await publish_job_stage(
                        job_id=job_id, url=url, stage="interaction", state="passed",
                        detail=(
                            f"{report.frames_scraped} frame(s), {len(report.tables)} table(s), "
                            f"{len(report.pagination_pages)} next page(s)"
                        ),
                    )
                except Exception as interaction_err:
                    # Never fail a page whose content was already captured.
                    logger.warning(
                        "[%s] Page interaction failed (non-fatal): %s",
                        job_id, interaction_err,
                    )
            log_phase("page_interaction")

            cookies: list[dict[str, object]] = await context.cookies()
            fetch_duration: float = time.monotonic() - start_time

            if status_code in (403, 599):
                logger.error("[%s] Target returned HTTP %d", job_id, status_code)

            return {
                "job_id": job_id,
                "url": url,
                "html": content,
                "rendered_text": rendered_text,
                "status_code": status_code,
                "cookies": cookies,
                "depth": depth,
                "language": language,
                "fetch_duration": round(fetch_duration, 3),
                "error": (
                    navigation_error
                    or (f"HTTP {status_code}" if status_code >= 400 else None)
                ),
                "navigation_error": navigation_error,
                "portal_structured_data": portal_structured_data,
                "signup_result": _last_signup_result,
                "login_result": _last_login_result,
                "structured_tables": interaction_tables,
                "frames_scraped": interaction_frames,
                "pagination": interaction_pagination,
                "search_forms": interaction_search_forms,
                "interaction": interaction_report,
            }

        except Exception as exc:
            logger.error("[%s] Processing failure for %s: %s", job_id, url, exc)
            return {
                "job_id": job_id,
                "url": url,
                "html": "",
                "rendered_text": "",
                "status_code": 599,
                "cookies": [],
                "depth": depth,
                "language": language,
                "fetch_duration": round(time.monotonic() - start_time, 3),
                "error": str(exc),
                "navigation_error": str(exc),
                "portal_structured_data": {},
                "structured_tables": [],
                "frames_scraped": 0,
                "pagination": {},
                "search_forms": [],
                "interaction": {},
            }
        finally:
            await page.close()


# =========================================================================
# MinIO Upload (threaded to avoid blocking the event loop)
# =========================================================================

def _upload_to_minio_sync(
    bucket: str, object_name: str, payload_bytes: bytes, content_type: str
) -> None:
    """Synchronously uploads a payload to MinIO (called via ``to_thread``)."""
    try:
        if not _minio_client.bucket_exists(bucket):
            _minio_client.make_bucket(bucket)
        _minio_client.put_object(
            bucket_name=bucket,
            object_name=object_name,
            data=io.BytesIO(payload_bytes),
            length=len(payload_bytes),
            content_type=content_type,
        )
    except Exception as exc:
        logger.error("Failed to upload %s to MinIO: %s", object_name, exc)


async def save_to_minio(
    bucket: str, object_name: str, payload_bytes: bytes, content_type: str = "application/json"
) -> None:
    """Async wrapper — prevents blocking the event loop during MinIO uploads."""
    await asyncio.to_thread(_upload_to_minio_sync, bucket, object_name, payload_bytes, content_type)


# =========================================================================
# Message Processing
# =========================================================================

# =========================================================================
# Non-HTML content (PDF / DOCX / audio)
# =========================================================================

_DEEP_INGEST_HTTP: httpx.AsyncClient | None = None
_DEEP_INGEST_TOR: httpx.AsyncClient | None = None


def _ingest_client(is_onion: bool) -> httpx.AsyncClient:
    """Cached client for binary ingestion (Tor for .onion, plain otherwise).

    Reuses the shared Tor client builder so dark targets go through the same
    Tor configuration as the dark worker rather than a bespoke one.
    """
    global _DEEP_INGEST_HTTP, _DEEP_INGEST_TOR
    if is_onion:
        if _DEEP_INGEST_TOR is None:
            from app.services.tor_http_client import build_tor_http_client

            _DEEP_INGEST_TOR = build_tor_http_client(
                proxy_url=settings.tor_proxy_url,
                max_connections=4,
                connect_timeout=settings.INGESTION_FETCH_TIMEOUT_SECONDS,
                read_timeout=settings.INGESTION_FETCH_TIMEOUT_SECONDS,
                write_timeout=settings.INGESTION_FETCH_TIMEOUT_SECONDS,
                pool_timeout=settings.INGESTION_FETCH_TIMEOUT_SECONDS,
            )
        return _DEEP_INGEST_TOR
    if _DEEP_INGEST_HTTP is None:
        _DEEP_INGEST_HTTP = httpx.AsyncClient(
            headers=ContentIngestionService.ingestion_headers(),
            follow_redirects=True,
            timeout=settings.INGESTION_FETCH_TIMEOUT_SECONDS,
            trust_env=False,
        )
    return _DEEP_INGEST_HTTP


async def process_non_html_content(
    producer: AIOKafkaProducer,
    request: CrawlRequest,
    item_id: str,
    kind: ContentKind,
) -> None:
    """Ingest PDF/DOCX/audio without starting a browser.

    PDF/DOCX are converted by the shared ContentIngestionService and sent as
    CrawlResult messages through crawl.raw, like surface/dark. Audio is handed
    off to the transcribe-worker.
    """
    datatype = getattr(request, "datatype", "all")
    if not ContentIngestionService.accepts_datatype(kind, datatype):
        await pg_client.record_crawl_log(
            request.job_id, item_id, request.url, WORKER_TYPE,
            "datatype_filtered", "skipped", request.retry_count,
            details=f"{kind.value} not wanted for datatype '{datatype}'",
        )
        await publish_job_stage(
            job_id=request.job_id, url=request.url, stage="site_finished",
            state="passed", item_id=item_id, detail=f"skipped: not {datatype}",
        )
        logger.info(
            "[%s] Skipping %s (%s) — datatype=%s",
            request.job_id, request.url, kind.value, datatype,
        )
        return

    from urllib.parse import urlparse as _urlparse

    _host = (_urlparse(request.url).hostname or "").lower()
    is_onion = _host.endswith((".onion", ".i2p"))
    network = "dark" if is_onion else "surface"

    await publish_job_stage(
        job_id=request.job_id, url=request.url, stage="fetching", state="active",
        item_id=item_id, detail=f"non_html:{kind.value}",
    )

    if kind is ContentKind.AUDIO:
        handed_off = await ContentIngestionService.hand_off_audio(
            producer,
            job_id=request.job_id,
            item_id=item_id,
            url=request.url,
            language=request.language,
            worker_type=WORKER_TYPE,
            network=network,
        )
        await pg_client.record_crawl_log(
            request.job_id, item_id, request.url, WORKER_TYPE,
            "audio_handoff", "passed" if handed_off else "failed", request.retry_count,
        )
        await publish_job_stage(
            job_id=request.job_id, url=request.url, stage="site_finished",
            state="passed" if handed_off else "failed", item_id=item_id,
            detail="audio handed off for transcription",
        )
        return

    try:
        ingestion = await ContentIngestionService.fetch_and_extract(
            _ingest_client(is_onion), request.url
        )
    except Exception as exc:
        logger.warning("[%s] Non-HTML ingestion failed for %s: %s", request.job_id, request.url, exc)
        await pg_client.record_crawl_log(
            request.job_id, item_id, request.url, WORKER_TYPE,
            f"ingest_{kind.value}_failed", "failed", request.retry_count,
        )
        await publish_job_stage(
            job_id=request.job_id, url=request.url, stage="site_finished", state="failed",
            item_id=item_id, detail=f"{kind.value} ingestion failed",
        )
        return

    # Preserve the original binary and let the shared parser own parsed output.
    raw_ref = await RAW_STORE.store(
        job_id=request.job_id,
        item_id=item_id,
        url=ingestion.final_url,
        worker=WORKER_TYPE,
        payload=ingestion.raw_bytes,
        content_type=ingestion.content_type,
    )
    result = CrawlResult(
        job_id=request.job_id,
        task_id=request.task_id,
        url=ingestion.final_url,
        worker=WORKER_TYPE,
        item_id=item_id,
        html=ingestion.text,
        status_code=ingestion.status_code,
        language=request.language,
        network=network,
        depth=request.depth,
        content_kind=ingestion.kind.value,
        content_type=ingestion.content_type,
        raw_object_path=raw_ref.path if raw_ref else None,
        raw_content_type=raw_ref.content_type if raw_ref else None,
        raw_size_bytes=raw_ref.size_bytes if raw_ref else None,
        raw_sha256=raw_ref.sha256 if raw_ref else None,
    )
    await handoff_durable_task(
        producer, task_id=request.task_id, topic=CRAWL_RAW_TOPIC,
        worker_type="parser", message=result,
    )
    await pg_client.record_crawl_log(
        request.job_id, item_id, ingestion.final_url, WORKER_TYPE,
        f"{ingestion.kind.value}_extracted", "completed", request.retry_count,
    )
    await publish_job_stage(
        job_id=request.job_id, url=request.url, stage="parsing", state="passed",
        item_id=item_id,
        detail=f"{ingestion.kind.value} extracted ({ingestion.payload_size_bytes} bytes)",
    )
    await publish_job_stage(
        job_id=request.job_id, url=request.url, stage="site_finished", state="passed",
        item_id=item_id, detail=f"{ingestion.kind.value} extracted",
    )
    logger.info(
        "[%s] Extracted %s for %s (%d chars)",
        request.job_id, ingestion.kind.value, request.url, len(ingestion.text),
    )


async def process_request(producer: AIOKafkaProducer, message_value: bytes) -> None:
    """Processes a single crawl request through the browser rendering pipeline."""
    try:
        data: dict[str, object] = json.loads(message_value)
        request = CrawlRequest(**data)
    except ValidationError as exc:
        logger.error("Invalid message schema: %s", exc)
        return
    except json.JSONDecodeError:
        logger.error("Malformed JSON in Kafka message: %s", message_value[:200])
        return

    if request.worker_type != WORKER_TYPE:
        logger.debug(
            "Skipping job %s — worker_type='%s' != '%s'",
            request.job_id, request.worker_type, WORKER_TYPE,
        )
        return

    request_phase_time = time.monotonic()

    def log_request_phase(name: str) -> None:
        nonlocal request_phase_time
        now = time.monotonic()
        logger.debug(
            "[%s] %s took %.2fs",
            request.job_id, name.replace("_", " "), now - request_phase_time,
        )
        request_phase_time = now

    # --- Pause gate ---
    # Wait rather than skip: discarding the message would lose this page.
    await _wait_while_paused(request.job_id)

    # --- Dedup: skip jobs already completed (prevents re-processing on worker restart)
    # Mirrors surface/dark: with auto_offset_reset="earliest" a restarted worker
    # replays every message, so finished jobs must be skipped without re-rendering.
    try:
        existing_job = await pg_client.get_job(request.job_id)
        if existing_job and existing_job["status"] in ("completed", "failed", "skipped"):
            logger.info(
                "Skipping already-%s job %s for %s (depth=%d) — no re-render",
                existing_job["status"], request.job_id, request.url, request.depth,
            )
            return
    except Exception as dedup_err:
        logger.debug("Job status check failed (non-fatal): %s", dedup_err)

    if _browser_context is None:
        logger.error(
            "[%s] Browser context is None — failing job. "
            "The browser may have failed to launch at startup.",
            request.job_id,
        )
        # Close the site timeline BEFORE failing the job so no spinner remains.
        await publish_job_stage(
            job_id=request.job_id, url=request.url, stage="site_finished",
            state="failed", detail="Deep worker browser unavailable",
        )
        await pg_client.fail_job(
            request.job_id,
            worker_type=WORKER_TYPE,
            url=request.url,
            reason="Deep worker browser is unavailable — job could not be processed",
            event_type="browser_unavailable",
        )
        return

    logger.info(
        "Processing job %s [%s] depth=%d/%d via browser for URL: %s",
        request.job_id,
        request.language,
        request.depth,
        request.max_depth,
        request.url,
    )

    # Mark job as running in PostgreSQL
    await pg_client.update_job_status(request.job_id, "running")
    item_id: str = request.item_id or await pg_client.allocate_item_id()
    request.item_id = item_id

    # --- Per-job proxy routing ---
    # Only route dark-web (.onion/.i2p) through Tor.  Regular sites
    # (including HTTP university portals) connect directly to avoid
    # ERR_NO_SUPPORTED_PROXIES and unnecessary latency.
    from urllib.parse import urlparse as _urlparse
    _hostname = (_urlparse(request.url).hostname or "").lower()

    # Item-level progress: announce this site so the UI can list it with its
    # own live stage timeline (recursive jobs process many sites per job).
    await publish_job_stage(
        job_id=request.job_id, stage="site_started", state="active",
        url=request.url, item_id=item_id,
        detail=_hostname or request.url,
    )

    _is_dark_web = any(_hostname.endswith(s) for s in (".onion", ".i2p", ".loki", ".zeronet"))

    # --- Multi-format content: PDF / DOCX / audio are not rendered HTML ---
    # A browser is pointless for a binary payload, so this is handled by the
    # same shared ingestion service surface/dark use, before any browser work.
    _content_kind = ContentIngestionService.classify_url(request.url)
    if _content_kind is not ContentKind.HTML:
        await process_non_html_content(producer, request, item_id, _content_kind)
        return

    _job_context = _browser_context

    if _is_dark_web and shared_proxy_manager.is_active:
        _tor_proxy = shared_proxy_manager.get_browser_proxy()
        if _tor_proxy:
            logger.info(
                "[%s] Dark-web target — creating Tor-proxied context",
                request.job_id,
            )
            try:
                _job_context = await _browser.new_context(
                    **{**BROWSER_CONTEXT_KWARGS, "proxy": _tor_proxy},
                )
                await _job_context.add_init_script(STEALTH_INIT_SCRIPT)
            except Exception as ctx_err:
                logger.warning(
                    "[%s] Failed to create Tor context, using direct: %s",
                    request.job_id, ctx_err,
                )
                _job_context = _browser_context

    # Resolve an explicitly selected encrypted credential first, then reuse
    # the most recent successful credential for this domain.
    if (
        (request.job_params.get("allow_login") or request.job_params.get("allow_signup"))
        and not request.job_params.get("credentials")
    ):
        selected_email = request.job_params.get("credential_email")
        if selected_email:
            secrets = await credential_service.get_credential_secrets(str(selected_email))
            if secrets.get("password"):
                request.job_params["credentials"] = {
                    "username": str(selected_email),
                    "password": secrets["password"],
                }
                logger.info("[%s] Using selected credential profile", request.job_id)
        if not request.job_params.get("credentials") and request.job_params.get("allow_login"):
            stored = await credential_service.get_stored_credential_for_domain(_hostname)
            if stored and stored.get("password"):
                request.job_params["credentials"] = {
                    "username": stored.get("username") or stored.get("email"),
                    "password": stored["password"],
                }
                logger.info("[%s] Reusing stored credential for %s", request.job_id, _hostname)
                # Announce the login only when this URL is actually a login
                # page. Publishing it for every crawled URL made site progress
                # claim "logging in" across the whole crawl — including before
                # any challenge had been passed. Non-login URLs get their
                # "login" stage from process_job, at the moment the form on a
                # real login page is actually being filled.
                if _is_login_like_url(request.url):
                    await publish_job_stage(
                        job_id=request.job_id, url=request.url, item_id=item_id,
                        stage="login", state="active",
                        detail=f"Stored credential found for {_hostname} — logging in",
                    )
        if not request.job_params.get("credentials") and request.job_params.get("allow_signup"):
            # Full-auto signup: synthesize a new identity (dukaXXXXX / Duka@12345).
            # auto_signup_handler persists it to credential_usage after a
            # successful signup so the next crawl logs in instead.
            import random as _random
            _gen_user = f"duka{_random.randint(10000, 99999)}"
            request.job_params["credentials"] = {
                "username": _gen_user,
                "password": credential_service._DEFAULT_PASSWORD,
            }
            # Signup email: use the plain seed Gmail inbox when configured, so
            # verification emails land in a real, pollable inbox and every site
            # account is tied to the same address. (Previously we generated
            # Gmail plus-aliases like seed+dukaXXXXX@gmail.com — disabled so
            # sites store the exact seed address.) Otherwise fall back to a
            # placeholder that cannot receive verification mail.
            _seed_inbox = getattr(settings, "SEED_GMAIL_EMAIL", "")
            if _seed_inbox and "@" in _seed_inbox:
                request.job_params["auto_signup_email"] = _seed_inbox.strip()
            else:
                request.job_params["auto_signup_email"] = f"{_gen_user}@dukascraper.local"
            request.job_params["auto_password"] = credential_service._DEFAULT_PASSWORD
            # Whether the caller asked for automatic email verification.
            request.job_params.setdefault(
                "auto_email_verification",
                bool(request.job_params.get("allow_email_verification")),
            )
            logger.info(
                "[%s] No stored credential for %s — signup identity generated (user=%s, inbox=%s)",
                request.job_id, _hostname, _gen_user,
                request.job_params["auto_signup_email"],
            )
            # Same gating as login: only announce a signup on a signup- or
            # login-shaped URL — the attempt itself (in process_job) also
            # requires a real auth page, so other URLs stay silent.
            if _is_login_like_url(request.url):
                await publish_job_stage(
                    job_id=request.job_id, url=request.url, item_id=item_id,
                    stage="signup", state="active",
                    detail=f"No stored credential — signing up as {_gen_user}",
                )

    # Build the payload for the browser renderer
    #
    # ``search_query`` drives optional search-form interaction: when the caller
    # supplied a query, the browser pass fills the page's own search box (or
    # navigates the GET form's URL) and continues on the results page. Absent a
    # query nothing is submitted — crawling a site's search endpoint on every
    # page would be both surprising and expensive.
    _interaction_params = request.job_params.get("interaction")
    _search_query = (
        request.job_params.get("search_query")
        or request.job_params.get("interaction_query")
        or (
            _interaction_params.get("search_query")
            if isinstance(_interaction_params, dict)
            else None
        )
    )
    payload: dict[str, object] = {
        "job_id": request.job_id,
        "url": request.url,
        "language": request.language,
        "depth": request.depth,
        "max_depth": request.max_depth,
        "datatype": getattr(request, "datatype", "all"),
        "search_query": _search_query,
        "credentials": request.job_params.get("credentials"),
        "auto_signup": request.job_params.get("auto_signup") or request.job_params.get("allow_signup"),
        "auto_password": request.job_params.get("auto_password"),
        "credential_email": request.job_params.get("credential_email"),
        "auto_signup_email": request.job_params.get("auto_signup_email"),
        "auto_email_verification": request.job_params.get("auto_email_verification")
            or request.job_params.get("allow_email_verification"),
    }

    worker = DeepWorker()
    result_data = await worker.process_job(_job_context, payload)
    log_request_phase("browser_process_job_returned")

    # Clean up per-job Tor context (don't close the shared one)
    if _job_context is not _browser_context:
        try:
            await _job_context.close()
        except Exception:
            pass

    status_code: int = int(result_data.get("status_code", 599))
    html: str = str(result_data.get("html", ""))
    rendered_text_raw: str = str(result_data.get("rendered_text", ""))
    error: str | None = result_data.get("error")  # type: ignore[assignment]
    nav_error: str | None = result_data.get("navigation_error")  # type: ignore[assignment]
    fetch_duration: float = float(result_data.get("fetch_duration", 0.0))
    portal_structured_data: dict[str, object] = dict(result_data.get("portal_structured_data", {}))  # type: ignore[arg-type]
    interaction_tables: list[dict] = list(result_data.get("structured_tables") or [])  # type: ignore[arg-type]
    interaction_frames: int = int(result_data.get("frames_scraped") or 0)  # type: ignore[arg-type]
    interaction_pagination: dict = dict(result_data.get("pagination") or {})  # type: ignore[arg-type]
    interaction_search_forms: list[dict] = list(result_data.get("search_forms") or [])  # type: ignore[arg-type]
    interaction_report: dict = dict(result_data.get("interaction") or {})  # type: ignore[arg-type]

    # Per-attempt performance metric (mirrors surface/dark workers; non-fatal —
    # ClickHouse outages must never break the crawl pipeline).
    try:
        ch_client.write_crawler_performance(
            job_id=request.job_id,
            item_id=item_id,
            worker=WORKER_TYPE,
            status_code=status_code,
            latency_ms=int(fetch_duration * 1000),
            proxy_ip="tor" if _is_dark_web else "direct",
            retry_count=request.retry_count,
            payload_size_bytes=len(html.encode("utf-8")),
        )
    except Exception as perf_err:
        logger.warning("[%s] Unable to write crawler performance metric: %s", request.job_id, perf_err)

    # Log portal structured data if present
    if portal_structured_data:
        logger.info(
            "[%s] 🏫 Portal structured data keys: %s",
            request.job_id, list(portal_structured_data.keys()),
        )

    # --- Diagnostic: log what we actually got from the browser ---
    logger.info(
        "[%s] 📦 Browser returned: status=%d, html=%d chars, rendered=%d chars",
        request.job_id, status_code, len(html), len(rendered_text_raw),
    )
    if html:
        logger.info(
            "[%s] 📦 HTML first 800 chars: %s",
            request.job_id, html[:800],
        )
    if rendered_text_raw:
        logger.info(
            "[%s] 📦 Rendered text first 500 chars: %s",
            request.job_id, rendered_text_raw[:500],
        )

    # --- Record crawl_log (mirrors surface/dark worker behavior) ---
    if error:
        # Per-page failure: close THIS site's timeline as failed. The job status
        # is owned by the outstanding-task counter — one failed page must not
        # abort sibling pages still being processed by the recursive crawl.
        await pg_client.record_crawl_log(
            job_id=request.job_id,
            item_id=item_id,
            url=request.url,
            worker_type=WORKER_TYPE,
            event_type="browser_render",
            status="failed",
            retry_count=request.retry_count,
            details=error,
        )
        # Show the real navigation error in the UI when that's what happened
        # (e.g. "Page.goto: net::ERR_TIMED_OUT at …") instead of a bare status.
        _fail_detail = str(error)
        if nav_error and nav_error not in _fail_detail:
            _fail_detail = f"{nav_error} ({status_code})"
        await publish_job_stage(
            job_id=request.job_id, stage="site_finished", state="failed",
            url=request.url, item_id=item_id, detail=_fail_detail[:300],
        )
        return

    # A requested auto-signup that failed means the crawl cannot achieve its
    # goal — the captured page is just a registration/login form. Fail the job
    # instead of storing the form as a completed parsed item.
    # Exception: "no signup form found" is benign (the site simply has no
    # registration page, e.g. a news site) — log it, mark the signup stage as
    # skipped, and continue storing the page as normal content.
    _signup_outcome = result_data.get("signup_result")
    _signup_benign_skip = (
        isinstance(_signup_outcome, dict)
        and _signup_outcome
        and not _signup_outcome.get("success")
        and "no signup form found" in str(_signup_outcome.get("message", "")).lower()
    )
    if _signup_benign_skip:
        _skip_msg = str(_signup_outcome.get("message") or "no signup form")
        logger.info(
            "[%s] Auto-signup skipped: %s — site has no registration form; "
            "storing page as normal content.",
            request.job_id, _skip_msg,
        )
        await publish_job_stage(
            job_id=request.job_id, url=request.url, item_id=item_id,
            stage="signup", state="info",
            detail="Skipped — site has no signup form",
        )
        await pg_client.record_crawl_log(
            job_id=request.job_id,
            item_id=item_id,
            url=request.url,
            worker_type=WORKER_TYPE,
            event_type="auto_signup",
            status="skipped",
            retry_count=request.retry_count,
            details=f"Auto-signup skipped: {_skip_msg}",
        )
    elif isinstance(_signup_outcome, dict) and _signup_outcome and not _signup_outcome.get("success"):
        _signup_msg = str(
            _signup_outcome.get("message") or _signup_outcome.get("action") or "signup failed"
        )
        logger.error(
            "[%s] Auto-signup did not succeed (%s) — failing job instead of "
            "storing the registration page as content.",
            request.job_id, _signup_msg,
        )
        await publish_job_stage(
            job_id=request.job_id, url=request.url, item_id=item_id,
            stage="signup", state="failed",
            detail=_signup_msg,
        )
        await pg_client.record_crawl_log(
            job_id=request.job_id,
            item_id=item_id,
            url=request.url,
            worker_type=WORKER_TYPE,
            event_type="auto_signup",
            status="failed",
            retry_count=request.retry_count,
            details=f"Auto-signup failed: {_signup_msg}",
        )
        await publish_job_stage(
            job_id=request.job_id, stage="site_finished", state="failed",
            url=request.url, item_id=item_id,
            detail=f"Auto-signup failed: {_signup_msg}",
        )
        await pg_client.update_job_status(request.job_id, "failed")
        return

    # --- Parse the rendered HTML (inline — bypasses parser-worker) ---
    # Priority: rendered_text (from JS DOM innerText) > clean_and_extract_text (from raw HTML)
    requested_lang = (request.language or "en").lower()
    extracted_text = await asyncio.to_thread(clean_and_extract_text, html, requested_lang)

    # If HTML-based extraction is empty/sparse, the page is likely JS-rendered
    # and the rendered_text from page.evaluate('document.body.innerText') is
    # the actual visible content.
    if rendered_text_raw and len(rendered_text_raw) > len(extracted_text or ""):
        logger.info(
            "[%s] JS-rendered text (%d chars) is richer than HTML extraction (%d chars) — using rendered text.",
            request.job_id,
            len(rendered_text_raw),
            len(extracted_text or ""),
        )
        extracted_text = rendered_text_raw

    detection_text = extracted_text or await asyncio.to_thread(
        clean_and_extract_text, html, "other", preserve_amharic=False
    )
    detected_language = detect_language_from_text(detection_text or "", "unknown")
    if not extracted_text and detection_text:
        extracted_text = detection_text
    log_request_phase("text_clean_language_detection")

    # Fallback: honour the <html lang="..."> attribute when statistical detection is unsure
    if detected_language not in SUPPORTED_LANGUAGES:
        try:
            from bs4 import BeautifulSoup
            soup = BeautifulSoup(html, "html.parser")
            doc_lang = (soup.html.get("lang", "") if soup.html else "").lower().split("-", 1)[0]
            if doc_lang in SUPPORTED_LANGUAGES:
                detected_language = doc_lang
        except Exception:
            pass

    # --- Strict language gate ---
    language_result = filter_language(detection_text or extracted_text or "", requested_lang)
    datatype = getattr(request, "datatype", "all")
    if ContentIngestionService.should_skip_html_language_mismatch(
        language_result.matches, datatype
    ):
        await pg_client.record_crawl_log(
            request.job_id, item_id, request.url, WORKER_TYPE,
            language_result.rejection_reason or "language_mismatch", "skipped",
            request.retry_count,
            details=f"detected={language_result.detected_language}; requested={requested_lang}",
        )
        await publish_job_stage(
            job_id=request.job_id, url=request.url, stage="site_finished",
            state="passed", detail=f"skipped: {language_result.rejection_reason}",
        )
        logger.info(
            "[%s] Skipping language mismatch for %s (detected=%s, requested=%s)",
            request.job_id, request.url, language_result.detected_language, requested_lang,
        )
        return
    if not language_result.matches:
        logger.info(
            "[%s] Traversing %s-language HTML as a %s discovery page",
            request.job_id, language_result.detected_language, datatype,
        )
    detected_language = language_result.detected_language

    # Extract title from meta tags / <title> / first heading
    # (needed by the interstitial guard below AND stored on the parsed item)
    title: str | None = None
    try:
        from bs4 import BeautifulSoup as _BS
        _soup = _BS(html, "html.parser")
        for _attrs in [
            {"property": "og:title"},
            {"name": "twitter:title"},
            {"name": "title"},
        ]:
            _meta = _soup.find("meta", attrs=_attrs)
            if _meta and _meta.get("content") and _meta["content"].strip():
                title = _meta["content"].strip()
                break
        if not title and _soup.title and _soup.title.text.strip():
            title = _soup.title.text.strip()
        if not title:
            for _h in _soup.find_all(["h1", "h2"]):
                _ht = _h.get_text(" ", strip=True)
                if _ht and len(_ht) > 5:
                    title = _ht
                    break
    except Exception:
        pass

    # A requested login that ended on an authentication error page means the
    # content the job was pointed at was never reached. Failing the page is
    # strictly better than storing the error document: `419 | Page Expired`
    # carries ~16 characters of visible text, so it would be published as a
    # completed item with an empty article and the failure would be invisible.
    # The same rule the signup path above already follows.
    _login_outcome = result_data.get("login_result")
    _login_requested = bool(request.job_params.get("credentials")) or (
        isinstance(_login_outcome, dict) and bool(_login_outcome.get("attempted"))
    )
    if _login_requested:
        _login_error = _login_error_page_reason(html, extracted_text, title) or (
            _login_form_still_present(html, extracted_text)
        )
        if _login_error:
            logger.error(
                "[%s] Requested login failed — captured page is an auth error page "
                "(%s); failing the page instead of storing it as content.",
                request.job_id, _login_error,
            )
            await pg_client.record_crawl_log(
                job_id=request.job_id,
                item_id=item_id,
                url=request.url,
                worker_type=WORKER_TYPE,
                event_type="browser_render",
                status="failed",
                retry_count=request.retry_count,
                details=f"Login failed: {_login_error} (auth error page, not content)",
            )
            await publish_job_stage(
                job_id=request.job_id, stage="site_finished", state="failed",
                url=request.url, item_id=item_id,
                detail="Login failed — auth error page, not stored",
            )
            return

    # A captured challenge interstitial is NOT article content. Persisting it
    # would store "Just a moment..." as a parsed item, so fail the job instead.
    #
    # Two independent signals, because neither is sufficient alone:
    #
    #  - Structural (locale-independent). The challenge page ships the Turnstile
    #    runtime and the challenge-platform script. Those are present only while
    #    the challenge is actually running, in every language, which matters
    #    because Camoufox randomizes the browser locale: on a de-DE profile the
    #    interstitial is titled "Nur einen Moment…" and every English text
    #    marker can be absent or translated.
    #  - Textual (English). Used when the structural markers are gone but the
    #    visible text still reads like an interstitial.
    #
    # The English-only title veto below is deliberately NOT applied to the
    # structural signal: requiring an English challenge title let a localized
    # interstitial through and published it as a completed item.
    _structural_challenge = _html_is_challenge_interstitial(html)
    # Same family, different words. The gate shell is not a Cloudflare
    # interstitial, so it has no CF marker and no interstitial title of its own
    # (its title is the gate's name, e.g. "Verify Humanity") — which is exactly
    # how it slipped past every existing check and got stored.
    _gate_shell = _html_is_js_gate_shell(html)
    if _gate_shell:
        logger.error(
            "[%s] Captured document is a JS anti-bot gate shell (title %r) — this "
            "is a script that must run before there is a page, not content.",
            request.job_id, title,
        )

    # NOTE: no length cap on the text check. Challenge pages include long help
    # text ("Why is this verification taking longer?", ...) that pushes them well
    # past 500 chars — the earlier cap let an 813-char interstitial through.
    _text_lower = (extracted_text or "").lower()
    _interstitial = any(
        marker in _text_lower
        for marker in (
            "just a moment",
            "verifying you are human",
            "performing security verification",
            "checking your browser",
            "enable javascript and cookies to continue",
            "why is this verification taking longer",
            # Localized Cloudflare interstitial titles. Camoufox picks the
            # browser locale per attempt, so an English-only title check is not
            # a reliable "this is a real page" signal.
            "nur einen moment",
            "un instant",
            "un momento",
            "attendi solo un momento",
            "een moment",
            "只需片刻",
        )
    )
    if _interstitial and not _structural_challenge:
        _title_lower = (title or "").lower()
        _challenge_title = any(
            marker in _title_lower
            for marker in (
                "just a moment",
                "attention required",
                "one more step",
                "nur einen moment",
                "un instant",
                "un momento",
                "attendi solo un momento",
                "een moment",
            )
        )
        # The <title> on a challenge page is always the interstitial boilerplate
        # — require it to avoid misclassifying an article that merely quotes
        # these phrases in its body text.
        if not _challenge_title:
            logger.warning(
                "[%s] Interstitial marker found in text but page title %r is not "
                "challenge-like — treating as real content.",
                request.job_id, title,
            )
            _interstitial = False

    if _structural_challenge:
        # The challenge runtime is still on the page, whatever language it is
        # rendered in. This wins over the title veto above.
        _interstitial = True
        logger.error(
            "[%s] Captured HTML still carries the Cloudflare challenge runtime "
            "(_cf_chl_opt / challenges.cloudflare.com) — this is the interstitial, "
            "not article content (title was %r).",
            request.job_id, title,
        )

    if _interstitial or _gate_shell:
        _failure_detail = (
            "Anti-bot gate not cleared: page content is the JS challenge shell"
            if _gate_shell and not _interstitial
            else "Cloudflare challenge not solved: page content is the challenge interstitial"
        )
        logger.error(
            "[%s] Captured page is still a challenge after all solver attempts "
            "(Patchright + Camoufox) — failing job instead of storing challenge "
            "content (%s).",
            request.job_id, _failure_detail,
        )
        await pg_client.record_crawl_log(
            job_id=request.job_id,
            item_id=item_id,
            url=request.url,
            worker_type=WORKER_TYPE,
            event_type="browser_render",
            status="failed",
            retry_count=request.retry_count,
            details=_failure_detail,
        )
        await publish_job_stage(
            job_id=request.job_id, stage="site_finished", state="failed",
            url=request.url, item_id=item_id,
            detail="Challenge not solved — not stored",
        )
        return

    # --- Datatype enforcement ---
    # The rendered page is still walked for links that match the requested
    # content type, but an ordinary page is not stored as an article when the
    # job asked for something else (e.g. audio only).
    datatype = getattr(request, "datatype", "all")
    if not ContentIngestionService.accepts_datatype(ContentKind.HTML, datatype):
        try:
            await extract_and_queue_children(
                producer=producer,
                request=request,
                html=html,
                consume_topic=CONSUME_TOPIC,
                redis_url=settings.REDIS_URL,
            )
        except Exception:
            logger.exception(
                "[%s] Datatype-filtered link extraction failed — continuing without children",
                request.job_id,
            )
        await pg_client.record_crawl_log(
            request.job_id, item_id, request.url, WORKER_TYPE,
            "datatype_filtered", "skipped", request.retry_count,
            details=f"html not wanted for datatype '{datatype}'",
        )
        await publish_job_stage(
            job_id=request.job_id, stage="site_finished", state="passed",
            url=request.url, item_id=item_id, detail=f"skipped: not {datatype}",
        )
        logger.info(
            "[%s] Not capturing %s (html) — datatype=%s",
            request.job_id, request.url, datatype,
        )
        return

    canonical_url = LinkExtractionService.normalize_url(request.url)

    payload_size = len(html.encode("utf-8"))
    quality_score = score_text_quality(extracted_text or "")

    status = "completed"
    if not extracted_text or quality_score < 0.35:
        status = "needs_review"

    # --- Persist parsed_items metadata in PostgreSQL ---
    item_record = await pg_client.create_parsed_item(
        job_id=request.job_id,
        source_url=canonical_url,
        raw_html_path="",
        parsed_json_path="",
        language=detected_language,
        worker_type=WORKER_TYPE,
        item_id=item_id,
        title=title,
        character_count=len(extracted_text) if extracted_text else 0,
        word_count=len(extracted_text.split()) if extracted_text else 0,
    )
    resolved_item_id = item_record["item_id"]
    log_request_phase("postgres_create_parsed_item")

    # --- Content fingerprint + 3-tier dedup (parity with surface worker) ---
    # Deep items previously skipped fingerprinting entirely, so browser-tier
    # content was invisible to the exact/near-duplicate tiers. Mirror the
    # surface worker: record duplicate_of metadata but still publish (the
    # dedup APIs and parsed_items metadata surface the duplicate).
    if settings.DEDUP_ENABLED:
        try:
            fp = generate_fingerprint(request.url, extracted_text or "")
            dup_type: str | None = None
            dup_of: str | None = None

            # Tier 2: exact content hash
            content_match = await pg_client.check_content_duplicate(
                fp.content_fp, stale_hours=settings.DEDUP_STALE_HOURS,
            )
            if content_match and content_match.get("item_id") != resolved_item_id:
                dup_type = "content_exact"
                dup_of = content_match["item_id"]

            # Tier 3: near-duplicate (only if no exact match found)
            if not dup_type:
                near_match = await pg_client.check_near_duplicate(
                    fp.simhash_val,
                    threshold=settings.DEDUP_SIMHASH_THRESHOLD,
                    stale_hours=settings.DEDUP_STALE_HOURS,
                )
                if near_match and near_match.get("item_id") != resolved_item_id:
                    dup_type = "near_duplicate"
                    dup_of = near_match["item_id"]

            if dup_of:
                logger.info(
                    "[%s] Dedup hit (%s) for %s -> duplicate of %s",
                    request.job_id, dup_type, request.url, dup_of,
                )

            await pg_client.store_fingerprint(
                job_id=request.job_id,
                item_id=resolved_item_id,
                url=canonical_url,
                url_fingerprint=fp.url_fp,
                content_fingerprint=fp.content_fp,
                simhash_val=fp.simhash_val,
                word_count=fp.word_count,
                char_count=fp.char_count,
                text_preview=fp.text_preview,
                duplicate_of=dup_of,
                duplicate_type=dup_type,
            )
            log_request_phase("postgres_fingerprint_storage")
        except Exception as fp_err:
            logger.debug("Fingerprint storage failed (non-fatal): %s", fp_err)

    # --- Upload raw HTML and parsed JSON to MinIO (consistent naming) ---
    site = site_from_url(request.url)
    raw_object = raw_name(WORKER_TYPE, request.job_id, resolved_item_id, site)
    parsed_object = parsed_name(WORKER_TYPE, request.job_id, resolved_item_id, site)

    await save_to_minio(RAW_BUCKET, raw_object, html.encode("utf-8"), "text/html; charset=utf-8")
    log_request_phase("minio_raw_upload")

    parsed_data = ParsedItemData(
        extracted_text=extracted_text or "",
        character_count=len(extracted_text) if extracted_text else 0,
        original_status_code=status_code,
        title=title,
        detected_language=detected_language,
        fetch_duration=fetch_duration,
        payload_size_bytes=payload_size,
        portal_structured_data=portal_structured_data if portal_structured_data else None,
        # Tables/frames/pagination the browser pass found are carried on the
        # item, including tables that only ever existed inside a frame.
        structured_tables=interaction_tables,
        frames_scraped=interaction_frames,
        pagination=interaction_pagination,
        search_forms=interaction_search_forms,
        interaction=interaction_report,
        requested_language=requested_lang,
        language_mismatch=False,
        language_rejection_reason=None,
        # This tier scored the page above to decide its status, but never
        # carried the value into the payload: ParsedItemData defaulted it to
        # null, so every deep-tier item was stored without a quality score and
        # the UI silently dropped the quality bar for exactly those articles.
        content_quality_score=quality_score,
    )

    parsed_item = ParsedItem(
        job_id=request.job_id,
        item_id=resolved_item_id,
        url=canonical_url,
        worker=WORKER_TYPE,
        language=detected_language,
        data=parsed_data.model_dump(),
        status=status,
    )

    parsed_bytes = parsed_item.model_dump_json().encode("utf-8")
    await save_to_minio(PARSED_BUCKET, parsed_object, parsed_bytes)
    log_request_phase("minio_parsed_upload")

    # Update parsed_items with MinIO paths
    raw_html_path = f"s3://{RAW_BUCKET}/{raw_object}"
    parsed_json_path = f"s3://{PARSED_BUCKET}/{parsed_object}"
    await pg_client.system_pool.execute(
        "UPDATE parsed_items SET raw_html_path = $1, parsed_json_path = $2 WHERE item_id = $3",
        raw_html_path,
        parsed_json_path,
        resolved_item_id,
    )
    log_request_phase("postgres_path_update")

    # --- Publish to crawl.parsed ---
    await handoff_durable_task(
        producer,
        task_id=request.task_id,
        topic=PRODUCE_TOPIC,
        worker_type="outbox",
        message=parsed_item.model_dump(),
    )
    log_request_phase("kafka_publish")
    # Item-level progress: this site is done.
    await publish_job_stage(
        job_id=request.job_id, stage="site_finished", state="passed",
        url=request.url, item_id=item_id,
        detail=f"Stored {len(extracted_text or '')} chars ({status})",
    )
    # --- Recursive crawling: queue child links (same as surface/dark workers) ---
    # Runs only while the job is still within its depth budget and the crawl
    # asked for link extraction. Children inherit the job's recursive config so
    # depth accounting and domain scoping stay consistent across workers.
    try:
        _links, _queued, _skipped = await extract_and_queue_children(
            producer=producer,
            request=request,
            html=html,
            consume_topic=CONSUME_TOPIC,
            redis_url=settings.REDIS_URL,
        )
        if _queued:
            logger.info(
                "[%s] Recursive crawl queued %d child pages (%d duplicates skipped)",
                request.job_id, _queued, _skipped,
            )
        log_request_phase("recursive_child_extraction")
    except Exception:
        logger.exception(
            "[%s] Recursive link extraction failed — continuing without children",
            request.job_id,
        )

    await pg_client.record_crawl_log(
        request.job_id,
        resolved_item_id,
        request.url,
        WORKER_TYPE,
        "browser_render",
        "completed",
        request.retry_count,
    )
    log_request_phase("postgres_crawl_log")
    logger.info(
        "Published parsed result for %s (lang=%s, chars=%d, quality=%.2f)",
        request.url,
        detected_language,
        len(extracted_text) if extracted_text else 0,
        quality_score,
    )


async def _run_until_budget_exhausted(coro, budget: _PageBudget) -> None:
    """Await *coro* and cancel it when *budget* runs out.

    ``asyncio.wait_for`` takes one fixed timeout, so a page that spent time
    queued for the shared Camoufox browser still died at the original deadline
    even though ``_acquire_camoufox_slot`` credited that wait back. This waiter
    re-reads the budget instead, so credited time really does extend the page.
    """
    task = asyncio.ensure_future(coro)
    try:
        while True:
            left = budget.remaining()
            if left <= 0:
                raise TimeoutError
            done, _ = await asyncio.wait({task}, timeout=min(left, 1.0))
            if task in done:
                task.result()
                return
    except BaseException:
        if not task.done():
            task.cancel()
            try:
                await task
            except (asyncio.CancelledError, Exception):
                pass
        raise


async def process_message_safely(producer: AIOKafkaProducer, message_value: bytes) -> None:
    """Enforces concurrency limits + a hard wall-clock budget per message.

    Any exception that escapes ``process_request`` fails the job with the
    error as its failure reason, so a crash never leaves the job stuck in
    ``running`` forever (the API-side watchdog is the last resort). A page
    that hangs (dead browser socket, endless challenge loop) is cancelled at
    ``DEEP_MESSAGE_BUDGET_SECONDS`` and closed out as a PER-SITE failure —
    one slow site must not stall the whole job behind the semaphore, and it
    must not flip a partially-successful recursive crawl to ``failed`` either:
    the outcome rules in ``pg_client.complete_job_task`` decide the job's
    status from what actually completed.
    """
    task_id, lease_token = await claim_durable_task_from_message(message_value, WORKER_TYPE)
    if task_id and not lease_token:
        logger.debug("[%s] Skipping already-claimed durable task %s", WORKER_TYPE, task_id)
        return
    heartbeat = start_durable_task_heartbeat(task_id, lease_token)
    lease_context = bind_durable_task_lease(lease_token)
    failed_reason: str | None = None
    cancelled = False
    # True only when this message must take the whole job down with it (an
    # exception escaping process_request). A page that merely ran out of its
    # time budget is a per-page failure: its site timeline closes as failed,
    # the reason lands in crawl_log, and sibling pages keep their results.
    fatal = False
    async with _semaphore:
        # Publish this message's page-budget deadline so optional work (such as
        # a Camoufox browser repair) can tell how much time the job has left
        # instead of silently spending the whole budget on itself.
        budget = _PageBudget(settings.DEEP_MESSAGE_BUDGET_SECONDS)
        deadline_token = _message_deadline.set(budget)
        # Tag the async context with the job id so third-party/browser log lines
        # without an explicit [JOBxxx] marker still stream to that job's console
        # (mirrors surface/dark, which set the tag for the whole request).
        _ctx_job_id, _ = extract_job_context(message_value)
        job_tag_token = set_current_job_id(_ctx_job_id) if _ctx_job_id else None
        try:
            await _run_until_budget_exhausted(
                process_request(producer, message_value), budget
            )
        except asyncio.CancelledError:
            cancelled = True
            raise
        except TimeoutError:
            job_id, url = extract_job_context(message_value)
            failed_reason = (
                "Deep worker page budget exceeded "
                f"({settings.DEEP_MESSAGE_BUDGET_SECONDS:.0f}s) — site abandoned"
            )
            logger.error("[%s] %s (url=%s)", job_id or "?", failed_reason, url)
            if job_id:
                try:
                    from app.common.job_events import publish_job_stage

                    await publish_job_stage(
                        job_id=job_id, url=url or "", stage="site_finished",
                        state="failed", detail="Page budget exceeded — site abandoned",
                    )
                except Exception:
                    pass
                if owns_message(message_value, WORKER_TYPE):
                    # Record the per-page failure (with the reason) instead of
                    # failing the job: sibling pages of the same crawl are
                    # unaffected and the job can still complete. The job only
                    # ends up failed when NO page completed — decided by the
                    # last settling message in complete_job_task.
                    try:
                        await pg_client.record_crawl_log(
                            job_id,
                            None,
                            url or "",
                            WORKER_TYPE,
                            "browser_render",
                            "failed",
                            0,
                            details=failed_reason or "page budget exceeded",
                        )
                    except Exception as log_err:
                        logger.warning(
                            "[%s] Could not record budget failure: %s",
                            job_id, log_err,
                        )
        except Exception as exc:
            logger.exception("Deep-worker message task failed")
            fatal = True
            failed_reason = f"Deep worker crashed while processing: {exc}"
            if owns_message(message_value, WORKER_TYPE):
                await fail_job_from_message(
                    WORKER_TYPE,
                    message_value,
                    failed_reason,
                )
        finally:
            _message_deadline.reset(deadline_token)
            if job_tag_token is not None:
                reset_current_job_id(job_tag_token)
            unbind_durable_task_lease(lease_context)
            await stop_durable_task_heartbeat(heartbeat)
            if not cancelled:
                await complete_job_task_from_message(
                    message_value,
                    worker_type=WORKER_TYPE,
                    failed=fatal,
                    fail_reason=failed_reason,
                    lease_token=lease_token,
                )


# =========================================================================
# Browser Lifecycle (module-level, shared across messages)
# =========================================================================

_browser_context: BrowserContext | None = None
_playwright_instance = None
_browser = None


async def launch_browser(proxy: dict[str, str] | None = None) -> BrowserContext:
    """Launches Patchright Chromium with anti-detection flags.

    If *proxy* is provided (a Playwright-compatible dict with ``server`` key),
    all requests from this context will be routed through that proxy.
    """
    global _browser_context, _playwright_instance, _browser

    logger.info("Starting Patchright Chromium browser …")
    try:
        _playwright_instance = await async_playwright().start()
    except Exception as exc:
        logger.error(
            "Failed to start Patchright. Is 'patchright' installed? "
            "Run: pip install patchright && python -m patchright install chromium\n"
            "Error: %s",
            exc,
        )
        raise

    try:
        launch_args: dict[str, object] = {"headless": True, "args": CHROMIUM_ARGS}
        if proxy:
            launch_args["proxy"] = proxy
            logger.info("Browser proxy: %s", proxy.get("server", "?"))
        _browser = await _playwright_instance.chromium.launch(**launch_args)
    except Exception as exc:
        logger.error(
            "Failed to launch Chromium. Is the browser binary installed? "
            "Run: python -m patchright install chromium\n"
            "Error: %s",
            exc,
        )
        raise

    _browser_context = await _browser.new_context(**BROWSER_CONTEXT_KWARGS)
    await _browser_context.add_init_script(STEALTH_INIT_SCRIPT)
    logger.info("Patchright Chromium launched (stealth injected, proxy=%s).", bool(proxy))
    return _browser_context


async def _create_new_context(proxy: dict[str, str] | None = None) -> BrowserContext:
    """Relaunch the browser with a new proxy and return a fresh context."""
    global _browser, _browser_context, _playwright_instance

    launch_args: dict[str, object] = {"headless": True, "args": CHROMIUM_ARGS}
    if proxy:
        launch_args["proxy"] = proxy
    # Close existing resources
    try:
        await _browser_context.close()
    except Exception:
        pass
    try:
        await _browser.close()
    except Exception:
        pass
    try:
        await _playwright_instance.stop()
    except Exception:
        pass
    _playwright_instance = await async_playwright().start()
    _browser = await _playwright_instance.chromium.launch(**launch_args)
    _browser_context = await _browser.new_context(**BROWSER_CONTEXT_KWARGS)
    await _browser_context.add_init_script(STEALTH_INIT_SCRIPT)
    logger.info("Browser relaunched with new proxy=%s", bool(proxy))
    return _browser_context


async def shutdown_browser() -> None:
    """Gracefully tears down browser context, browser, and Playwright."""
    global _browser_context, _browser, _playwright_instance

    if _browser_context:
        try:
            await _browser_context.close()
        except Exception:
            pass
        _browser_context = None

    if _browser:
        try:
            await _browser.close()
        except Exception:
            pass
        _browser = None

    if _playwright_instance:
        try:
            await _playwright_instance.stop()
        except Exception:
            pass
        _playwright_instance = None

    logger.info("Browser resources released.")


# =========================================================================
# Main Consumer Loop
# =========================================================================

async def main() -> None:
    """Main worker lifecycle — consumes from Kafka, renders via Patchright,
    and publishes structured results."""

    health_server = HealthServer(
        worker_name="deep",
        port=int(os.getenv("HEALTH_PORT", "8080")),
    )
    await health_server.start()
    # Metrics server matching surface/dark: exposes consumed-count so the
    # monitoring dashboard sees the deep worker like every other worker.
    metrics = WorkerMetrics(worker_name="deep", topic=CONSUME_TOPIC)
    await metrics.start()

    # Stream any [JOBxxx]-tagged log line to the UI console over Redis pub/sub.
    install_job_log_relay()

    # --- Step 1: Connect to PostgreSQL ---
    logger.info("Connecting to PostgreSQL …")
    try:
        await pg_client.connect()
        logger.info("PostgreSQL connected successfully.")
    except Exception as exc:
        logger.error("Failed to connect to PostgreSQL: %s", exc)
        raise

    # --- Step 2: Start Kafka producer & consumer ---
    consumer = AIOKafkaConsumer(
        CONSUME_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        group_id="deep-worker-group",
        auto_offset_reset="earliest",
    )
    producer = AIOKafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda v: v,  # already encoded bytes
    )

    try:
        await producer.start()
        logger.info("Kafka producer started.")
    except Exception as exc:
        logger.error("Failed to start Kafka producer: %s", exc)
        raise

    try:
        await consumer.start()
        logger.info("Kafka consumer started on topic '%s' (group=deep-worker-group).", CONSUME_TOPIC)
    except Exception as exc:
        logger.error("Failed to start Kafka consumer: %s", exc)
        raise

    # --- Step 3: Launch Patchright browser ---
    # Always launch without proxy at the context level; proxy routing is
    # decided per-job so dark-web targets go through Tor while regular
    # sites connect directly (avoids ERR_NO_SUPPORTED_PROXIES for HTTP).
    try:
        await launch_browser(proxy=None)
    except Exception as exc:
        logger.error("Browser launch failed — worker cannot process jobs. Error: %s", exc)
        raise

    # --- Step 4: Camoufox fallback browser ---
    # Verified before the worker accepts traffic so a missing browser is
    # reported once at startup instead of surfacing inside a job as an opaque
    # "page budget exceeded" after a doomed download.
    if HAS_CAMOUFOX:
        if await ensure_camoufox_browser("startup"):
            logger.info("Camoufox stealth fallback ready (%s).", camoufox_browser_path())
        else:
            logger.warning(
                "Camoufox stealth fallback UNAVAILABLE — Cloudflare challenges "
                "Patchright cannot clear will fail. Rebuild the deep-worker image "
                "so the browser is baked in."
            )
        # Geoip pre-flight, done once here rather than inside a job's solve path.
        # It is what tells `auto` mode whether a profile's hardcoded clock
        # contradicts the egress IP: an egress in one zone presenting a window
        # in another is exactly the fingerprint Cloudflare never lets through,
        # and paying one lookup at startup is what lets that decision be made
        # without spending a challenge attempt on it.
        try:
            if await asyncio.to_thread(camoufox_geoip_usable):
                logger.info(
                    "Camoufox egress timezone: %s — profiles that contradict it "
                    "will use geoip instead of their own clock.",
                    camoufox_geoip_timezone() or "unknown",
                )
        except Exception as exc:
            logger.warning("Camoufox geoip pre-flight failed (non-fatal): %s", exc)
    else:
        logger.warning("Camoufox package not importable — stealth fallback disabled.")

    logger.info(
        "Deep worker ONLINE — listening on topic '%s' (group=%s, concurrency=%d).",
        CONSUME_TOPIC,
        "deep-worker-group",
        MAX_CONCURRENT_JOBS,
    )
    health_server.mark_ready()

    # --- Graceful shutdown on SIGTERM / SIGINT ---
    loop = asyncio.get_running_loop()
    current_task = asyncio.current_task()

    def _request_stop() -> None:
        if current_task:
            current_task.cancel()

    for sig_name in ("SIGTERM", "SIGINT"):
        sig = getattr(signal, sig_name, None)
        if sig is not None:
            try:
                loop.add_signal_handler(sig, _request_stop)
            except NotImplementedError:
                # Windows does not support add_signal_handler
                pass

    tasks: set[asyncio.Task] = set()

    def _task_done(task: asyncio.Task) -> None:
        tasks.discard(task)
        if task.cancelled():
            return
        exception = task.exception()
        if exception:
            logger.error("Deep-worker task exited with error: %s", exception)

    try:
        async for msg in consumer:
            metrics.record_consumed()
            task_ctx = contextvars.copy_context()
            task = health_server.track_task(
                asyncio.create_task(process_message_safely(producer, msg.value), context=task_ctx)
            )
            tasks.add(task)
            task.add_done_callback(_task_done)
    except asyncio.CancelledError:
        logger.info("Deep worker cancellation requested.")
    finally:
        logger.info("Shutting down deep worker gracefully …")
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        await metrics.stop()
        await consumer.stop()
        await producer.stop()
        await shutdown_browser()
        await pg_client.close()
        await health_server.stop()
        logger.info("Deep worker shutdown complete.")


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logger.info("Worker execution interrupted by user.")
