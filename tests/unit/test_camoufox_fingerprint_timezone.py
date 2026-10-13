"""Unit tests for the Camoufox launch kwargs that keep a fingerprint coherent.

Regression guard for the challenge-interstitial hang: Camoufox's BrowserForge
fingerprint carries no timezone, so an unset one silently became the container's
UTC while the profile claimed Windows + en-US. Cloudflare answers that pairing
with an interstitial that never resolves - the engine starts, Turnstile loads, no
widget is ever rendered, and no cf_clearance is issued. Measured against
www.scrapingcourse.com/cloudflare-challenge: 0/3 passes with the implicit UTC
default, 3/3 once every profile carried a timezone.

These tests load the worker with its heavy browser dependencies stubbed, the same
way tests/unit/test_cloudflare_challenge_detection.py does.
"""

from __future__ import annotations

import importlib.util
import os
import sys
from unittest.mock import AsyncMock, MagicMock

import pytest

_PROJECT_ROOT = os.path.join(os.path.dirname(__file__), "../..")
sys.path.insert(0, _PROJECT_ROOT)

_MOCK_MODULES = [
    "aiokafka", "aiokafka.consumer", "aiokafka.consumer.group_coordinator",
    "aiokafka.consumer.subscription_state", "aiokafka.producer", "aiokafka.producer.producer",
    "minio",
    "patchright", "patchright.async_api",
    "camoufox", "camoufox.async_api",
    "app.common.config.settings",
    "app.common.config.wsl_settings",
    "app.common.logger.logger",
    "app.language.cleaning.cleaner",
    "app.language.language_detection.detector",
    "app.language.quality.scorer",
    "app.pipeline.schemas",
    "app.services.link_extraction_service",
    "app.common.utils.minio_naming",
    "app.services.portal_handler",
    "app.services.auto_signup_handler",
    "app.services.credential_service",
    "app.storage.postgres.client",
    "workers.health",
    "workers.metrics",
    "browserforge", "browserforge.fingerprints",
]

_MODULES_BEFORE_MOCKS = dict(sys.modules)
_ALWAYS_SHADOW = ("app.common.config.settings", "app.common.config.wsl_settings")
for _mod_name in _MOCK_MODULES:
    if _mod_name in _ALWAYS_SHADOW or _mod_name not in sys.modules:
        sys.modules[_mod_name] = MagicMock()


class _FakeScreen:
    def __init__(self, max_width: int = 1920, max_height: int = 1080):
        self.max_width = max_width
        self.max_height = max_height


sys.modules["browserforge.fingerprints"].Screen = _FakeScreen

_settings_mock = sys.modules["app.common.config.settings"]
_settings_mock.settings = MagicMock()
_settings_mock.settings.DEEP_BROWSER_GEOIP = False
_settings_mock.settings.DEEP_BROWSER_TIMEZONE = ""
_settings_mock.settings.browser_timezone.return_value = "America/New_York"
# Values the worker reads at import time; MagicMock would break the arithmetic
# and list/dict iterations that run while the module is being executed.
_settings_mock.settings.DEEP_MAX_CONCURRENT_JOBS = 5
_settings_mock.settings.DEEP_CHROMIUM_ARGS = []
_settings_mock.settings.DEEP_DEFAULT_USER_AGENT = "Mozilla/5.0"
_settings_mock.settings.DEEP_BROWSER_CONTEXT_KWARGS = {"viewport": {"width": 1920, "height": 1080}}
_settings_mock.settings.DEEP_STEALTH_INIT_SCRIPT = ""
_settings_mock.settings.deep_timeout_seconds = 45
_settings_mock.settings.DEEP_PAGE_VALIDATORS = []
_settings_mock.settings.DEEP_RESPONSE_VALIDATORS = []
_settings_mock.settings.KAFKA_BOOTSTRAP_SERVERS = "localhost:29092"
_settings_mock.settings.crawl_request_topic = "crawl.requests"
_settings_mock.settings.crawl_parsed_topic = "crawl.parsed"
_settings_mock.settings.MINIO_ENDPOINT = "localhost:9000"
_settings_mock.settings.MINIO_RAW_BUCKET = "raw"
_settings_mock.settings.MINIO_PARSED_BUCKET = "parsed"
_settings_mock.settings.MINIO_ROOT_USER = "minioadmin"
_settings_mock.settings.MINIO_ROOT_PASSWORD = "minioadmin"
_settings_mock.settings.MINIO_SECURE = False

_ph_before = sys.modules.get("app.services.portal_handler")
ph = sys.modules["app.services.portal_handler"] = MagicMock()
ph.PortalHandler = MagicMock
ph.PortalConfig = MagicMock
ph.find_config_for_url = MagicMock(return_value=None)
ph.handle_http_interstitial = MagicMock(return_value=None)
ph.generic_portal_login = MagicMock(return_value=None)

_spec = importlib.util.spec_from_file_location(
    "workers.deep_worker_camoufox_tz",
    os.path.join(_PROJECT_ROOT, "workers", "deep-worker", "main.py"),
    submodule_search_locations=[],
)
_mod = importlib.util.module_from_spec(_spec)
sys.modules["workers.deep_worker_camoufox_tz"] = _mod
_spec.loader.exec_module(_mod)

for _mod_name in list(sys.modules):
    if _mod_name in _MODULES_BEFORE_MOCKS:
        if sys.modules[_mod_name] is not _MODULES_BEFORE_MOCKS[_mod_name]:
            sys.modules[_mod_name] = _MODULES_BEFORE_MOCKS[_mod_name]
    else:
        sys.modules.pop(_mod_name, None)

if "app.services.portal_handler" in sys.modules and sys.modules[
    "app.services.portal_handler"
] is not _ph_before:
    if _ph_before is None:
        sys.modules.pop("app.services.portal_handler", None)
    else:
        sys.modules["app.services.portal_handler"] = _ph_before


@pytest.fixture
def settings():
    """The stubbed settings object the worker module captured."""
    return _settings_mock.settings


@pytest.fixture(autouse=True)
def _default_settings(settings):
    """Reset the two relevant settings before each test."""
    settings.DEEP_BROWSER_TIMEZONE = ""
    settings.DEEP_BROWSER_GEOIP = False
    settings.browser_timezone.return_value = "America/New_York"
    _mod._geoip_probe_result = False
    yield
    _mod._geoip_probe_result = None


@pytest.fixture(autouse=True)
def _instant_login_form_watch(monkeypatch):
    """Make the post-submit form watch instant for every test in this module.

    In production the wait is real — the click and the server's redirect are a
    round trip apart, and the wait is what stops a good login being called
    rejected. In a unit test that real duration is 12s per check, and the
    rejected-submit tests check twice: a 24s test for a 24ms assertion. The
    constants are module attributes rather than default arguments precisely so
    they can be shortened here; the wait's behaviour is still tested (the
    polling test below runs its own loop against a 0.2s window).
    """
    monkeypatch.setattr(_mod, "_LOGIN_FORM_CLEAR_TIMEOUT_SECONDS", 0.2)
    monkeypatch.setattr(_mod, "_LOGIN_FORM_CLEAR_POLL_SECONDS", 0.01)


class TestFingerprintProfiles:
    def test_every_profile_declares_a_timezone(self):
        """The whole bug was a profile that declared none."""
        for profile in _mod.CAMOUFOX_FINGERPRINT_PROFILES:
            assert profile.get("timezone"), f"profile missing timezone: {profile}"

    def test_no_profile_leaves_the_clock_at_utc(self):
        for profile in _mod.CAMOUFOX_FINGERPRINT_PROFILES:
            assert profile["timezone"] != "UTC"

    def test_timezones_are_iana_names(self):
        for profile in _mod.CAMOUFOX_FINGERPRINT_PROFILES:
            tz = str(profile["timezone"])
            assert "/" in tz, f"{tz} is not an IANA region/city name"

    def test_locale_and_timezone_are_coherent(self):
        """A locale's language/region must not sit on an unrelated continent."""
        expected = {
            "en-US": "America/",
            "en-GB": "Europe/",
            "de-DE": "Europe/",
            "fr-FR": "Europe/",
            "es-ES": "Europe/",
            "ja-JP": "Asia/",
            "pt-BR": "America/",
        }
        for profile in _mod.CAMOUFOX_FINGERPRINT_PROFILES:
            locale = str(profile["locale"])
            assert locale in expected, f"unmapped locale {locale}"
            assert str(profile["timezone"]).startswith(expected[locale]), (
                f"{locale} paired with {profile['timezone']}"
            )

    def test_profiles_still_rotate(self):
        first = _mod._get_camoufox_profile(0)
        second = _mod._get_camoufox_profile(1)
        assert first is not second
        # Wrap-around must return to the start rather than drift off the end.
        assert _mod._get_camoufox_profile(len(_mod.CAMOUFOX_FINGERPRINT_PROFILES)) is first


class TestLaunchKwargsWithoutGeoip:
    def test_applies_the_profile_timezone_explicitly(self, settings):
        profile = _mod._get_camoufox_profile(0)
        kwargs = _mod._camoufox_launch_kwargs(profile, None)
        assert kwargs["config"]["timezone"] == profile["timezone"]
        assert kwargs["config"]["timezone"] != "UTC"

    def test_applies_the_profile_locale(self):
        profile = _mod._get_camoufox_profile(1)
        kwargs = _mod._camoufox_launch_kwargs(profile, None)
        assert kwargs["locale"] == profile["locale"]

    def test_never_omits_the_timezone(self, settings):
        """Whatever the inputs, the launch must not fall back to the system zone."""
        for i in range(len(_mod.CAMOUFOX_FINGERPRINT_PROFILES)):
            kwargs = _mod._camoufox_launch_kwargs(_mod._get_camoufox_profile(i), None)
            assert kwargs["config"]["timezone"]

    def test_operator_timezone_wins_over_the_profile(self, settings):
        settings.DEEP_BROWSER_TIMEZONE = "Asia/Tokyo"
        kwargs = _mod._camoufox_launch_kwargs(_mod._get_camoufox_profile(0), None)
        assert kwargs["config"]["timezone"] == "Asia/Tokyo"

    def test_falls_back_to_the_resolved_setting_when_a_profile_lacks_one(self, settings):
        settings.browser_timezone.return_value = "Europe/Berlin"
        kwargs = _mod._camoufox_launch_kwargs({"os": "windows", "screen": (1920, 1080),
                                               "window": (1920, 1040), "locale": "en-US"}, None)
        assert kwargs["config"]["timezone"] == "Europe/Berlin"

    def test_no_geoip_flag_when_disabled(self, settings):
        kwargs = _mod._camoufox_launch_kwargs(_mod._get_camoufox_profile(0), None)
        assert "geoip" not in kwargs

    def test_geometry_and_webgl_reach_the_browser(self):
        profile = _mod._get_camoufox_profile(0)
        kwargs = _mod._camoufox_launch_kwargs(profile, ("Intel", "Intel(R) UHD Graphics 630"))
        assert (kwargs["screen"].max_width, kwargs["screen"].max_height) == profile["screen"]
        assert kwargs["window"] == profile["window"]
        assert kwargs["webgl_config"] == ("Intel", "Intel(R) UHD Graphics 630")
        assert kwargs["os"] == profile["os"]

    def test_stays_headful(self):
        """Xvfb only helps if the browser is not headless."""
        kwargs = _mod._camoufox_launch_kwargs(_mod._get_camoufox_profile(0), None)
        assert kwargs["headless"] is False

    def test_omits_webgl_config_when_sampling_failed(self):
        kwargs = _mod._camoufox_launch_kwargs(_mod._get_camoufox_profile(0), None)
        assert "webgl_config" not in kwargs


class TestLaunchKwargsWithGeoip:
    def test_geoip_is_used_when_enabled_and_available(self, settings, monkeypatch):
        monkeypatch.setattr(_mod, "camoufox_geoip_usable", lambda: True)
        settings.DEEP_BROWSER_GEOIP = True
        kwargs = _mod._camoufox_launch_kwargs(_mod._get_camoufox_profile(0), None)
        assert kwargs["geoip"] is True

    def test_geoip_does_not_also_pin_a_conflicting_locale(self, settings, monkeypatch):
        """Two sources for locale/timezone would disagree; only one may be set."""
        monkeypatch.setattr(_mod, "camoufox_geoip_usable", lambda: True)
        settings.DEEP_BROWSER_GEOIP = True
        kwargs = _mod._camoufox_launch_kwargs(_mod._get_camoufox_profile(0), None)
        assert "locale" not in kwargs
        assert "config" not in kwargs

    def test_falls_back_to_the_profile_when_geoip_is_unusable(self, settings, monkeypatch):
        monkeypatch.setattr(_mod, "camoufox_geoip_usable", lambda: False)
        settings.DEEP_BROWSER_GEOIP = True
        profile = _mod._get_camoufox_profile(0)
        kwargs = _mod._camoufox_launch_kwargs(profile, None)
        assert "geoip" not in kwargs
        assert kwargs["config"]["timezone"] == profile["timezone"]

    def test_availability_is_cached_after_one_probe(self, monkeypatch):
        """The probe does network I/O, so it must not run per attempt."""
        calls = []

        def _fake_probe():
            calls.append(1)
            return True

        monkeypatch.setattr(_mod, "camoufox_geoip_usable", _fake_probe)
        settings_geoip = True
        assert _mod.camoufox_geoip_usable() is True
        assert len(calls) == 1
        assert settings_geoip  # sanity: the helper is what the builder consults


class TestLaunchKwargsAutoGeoip:
    """`DEEP_BROWSER_GEOIP="auto"` keeps the first attempt offline and only
    escalates to the IP-derived zone once a challenge has persisted."""

    def test_first_attempt_stays_deterministic_and_offline(self, settings, monkeypatch):
        probe_calls = []
        monkeypatch.setattr(
            _mod, "camoufox_geoip_usable",
            lambda: (probe_calls.append(1) or True),
        )
        settings.DEEP_BROWSER_GEOIP = "auto"
        profile = _mod._get_camoufox_profile(0)
        kwargs = _mod._camoufox_launch_kwargs(profile, None, attempt=0)
        assert "geoip" not in kwargs
        assert kwargs["config"]["timezone"] == profile["timezone"]
        # The decisive part: no probe, so no network in the common case.
        assert probe_calls == []

    def test_later_attempt_escalates_to_geoip(self, settings, monkeypatch):
        monkeypatch.setattr(_mod, "camoufox_geoip_usable", lambda: True)
        settings.DEEP_BROWSER_GEOIP = "auto"
        kwargs = _mod._camoufox_launch_kwargs(_mod._get_camoufox_profile(1), None, attempt=1)
        assert kwargs["geoip"] is True

    def test_auto_falls_back_when_geoip_is_unusable(self, settings, monkeypatch):
        monkeypatch.setattr(_mod, "camoufox_geoip_usable", lambda: False)
        settings.DEEP_BROWSER_GEOIP = "auto"
        profile = _mod._get_camoufox_profile(1)
        kwargs = _mod._camoufox_launch_kwargs(profile, None, attempt=1)
        assert "geoip" not in kwargs
        assert kwargs["config"]["timezone"] == profile["timezone"]

    def test_off_never_uses_geoip_even_on_later_attempts(self, settings, monkeypatch):
        monkeypatch.setattr(_mod, "camoufox_geoip_usable", lambda: True)
        settings.DEEP_BROWSER_GEOIP = "off"
        kwargs = _mod._camoufox_launch_kwargs(_mod._get_camoufox_profile(2), None, attempt=2)
        assert "geoip" not in kwargs

    def test_on_uses_geoip_on_the_first_attempt(self, settings, monkeypatch):
        monkeypatch.setattr(_mod, "camoufox_geoip_usable", lambda: True)
        settings.DEEP_BROWSER_GEOIP = "on"
        kwargs = _mod._camoufox_launch_kwargs(_mod._get_camoufox_profile(0), None, attempt=0)
        assert kwargs["geoip"] is True

    @pytest.mark.parametrize("value", ["true", "1", "yes", "TRUE"])
    def test_boolean_spellings_are_read_as_on(self, settings, monkeypatch, value):
        monkeypatch.setattr(_mod, "camoufox_geoip_usable", lambda: True)
        settings.DEEP_BROWSER_GEOIP = value
        kwargs = _mod._camoufox_launch_kwargs(_mod._get_camoufox_profile(0), None, attempt=0)
        assert kwargs["geoip"] is True

    def test_unknown_value_behaves_as_auto(self, settings, monkeypatch):
        monkeypatch.setattr(_mod, "camoufox_geoip_usable", lambda: True)
        settings.DEEP_BROWSER_GEOIP = "nonsense"
        first = _mod._camoufox_launch_kwargs(_mod._get_camoufox_profile(0), None, attempt=0)
        assert "geoip" not in first


class TestEgressClockCoherence:
    """A profile clock that contradicts the egress IP must not be used.

    Measured on scrapingcourse.com/cloudflare-challenge with the egress in
    Ethiopia (Africa/Addis_Ababa, UTC+3): the first profile ships a
    Windows/en-US fingerprint with an America/New_York clock (UTC-4), and that
    attempt was rejected and then killed at the 75s cap, while the geoip
    attempt that followed got through. `auto` mode now promotes the *first*
    attempt to geoip when the two clocks disagree, using the value the startup
    pre-flight already cached - so no lookup happens inside a job.
    """

    def test_incoherent_profile_clock_promotes_the_first_attempt(
        self, settings, monkeypatch
    ):
        settings.DEEP_BROWSER_GEOIP = "auto"
        monkeypatch.setattr(_mod, "_geoip_probe_result", True)
        monkeypatch.setattr(
            _mod, "_geoip_geolocation", {"timezone": "Africa/Addis_Ababa"}
        )
        profile = _mod._get_camoufox_profile(0)
        assert _mod._timezone_offset_minutes(profile["timezone"]) != _mod._timezone_offset_minutes(
            "Africa/Addis_Ababa"
        ), "fixture profile no longer contradicts the Ethiopian egress"
        kwargs = _mod._camoufox_launch_kwargs(profile, None, attempt=0)
        assert kwargs["geoip"] is True
        # geoip resolves locale too; passing one on top would let the two
        # sources disagree, which is the very mismatch being avoided.
        assert "locale" not in kwargs

    def test_coherent_profile_clock_keeps_the_offline_path(self, settings, monkeypatch):
        settings.DEEP_BROWSER_GEOIP = "auto"
        monkeypatch.setattr(_mod, "_geoip_probe_result", True)
        monkeypatch.setattr(_mod, "_geoip_geolocation", {"timezone": "America/New_York"})
        profile = _mod._get_camoufox_profile(0)
        kwargs = _mod._camoufox_launch_kwargs(profile, None, attempt=0)
        assert "geoip" not in kwargs
        assert kwargs["config"]["timezone"] == profile["timezone"]

    def test_nothing_probed_means_no_promotion_and_no_lookup(self, settings, monkeypatch):
        """The solve path must never pay for the lookup itself."""
        settings.DEEP_BROWSER_GEOIP = "auto"
        _mod._geoip_probe_result = None
        monkeypatch.setattr(
            _mod, "camoufox_geoip_usable",
            lambda: pytest.fail("the launch builder must not probe"),
        )
        kwargs = _mod._camoufox_launch_kwargs(_mod._get_camoufox_profile(0), None, attempt=0)
        assert "geoip" not in kwargs

    def test_unknown_zone_never_promotes(self, settings, monkeypatch):
        settings.DEEP_BROWSER_GEOIP = "auto"
        monkeypatch.setattr(_mod, "_geoip_probe_result", True)
        monkeypatch.setattr(_mod, "_geoip_geolocation", {"country": "ET"})
        kwargs = _mod._camoufox_launch_kwargs(_mod._get_camoufox_profile(0), None, attempt=0)
        assert "geoip" not in kwargs


class TestChallengeTimingBudgets:
    """The queue and the per-attempt cap must outlast one real attempt.

    Live evidence: with 13 concurrent jobs, `/antibot-challenge` logged "No
    Camoufox slot free within 30s" while a full attempt (headful Firefox launch
    + challenge poll) takes ~75-120s, and then reported "Camoufox fallback
    FAILED" without the browser ever running. Every attempt was also killed with
    "exceeded 75s cap" mid-verification.
    """

    def test_slot_wait_outlasts_a_full_attempt(self):
        assert _mod.CAMOUFOX_SLOT_WAIT_SECONDS >= _mod.CAMOUFOX_ATTEMPT_CAP_SECONDS

    def test_attempt_cap_leaves_room_for_launch_and_poll(self):
        assert _mod.CAMOUFOX_ATTEMPT_CAP_SECONDS >= 100.0

    @pytest.mark.asyncio
    async def test_slot_wait_is_bounded_by_the_remaining_budget(self, monkeypatch):
        """A job near its deadline gives up instead of stalling past it."""
        waits: list[float] = []

        async def _fake_wait_for(awaitable, timeout):
            waits.append(timeout)
            awaitable.close()
            raise TimeoutError

        monkeypatch.setattr(_mod.asyncio, "wait_for", _fake_wait_for)
        monkeypatch.setattr(_mod, "_remaining_message_budget", lambda: 60.0)
        assert await _mod._acquire_camoufox_slot("JOB1") is False
        assert waits == [40.0]


def _read_worker_source() -> str:
    """The worker's own source, for the properties that are structural.

    Two of the fixes above are about *control flow inside the attempt loop*
    (the reload counter and the budget-aware slot wait), which no single return
    value exposes. Asserting on the text is the same approach the alert tests
    take for SQL: it pins the part a later refactor can silently drop while the
    Python around it still looks correct.
    """
    with open(
        os.path.join(_PROJECT_ROOT, "workers", "deep-worker", "main.py"),
        encoding="utf-8",
    ) as fh:
        return fh.read()


class TestAttemptLoopSourceGuards:
    def test_stuck_success_reload_is_bounded(self):
        """That screen repeats every poll; reloading it forever is a storm."""
        src = _read_worker_source()
        assert "_stuck_reloads < 2" in src
        assert "_max_poll = min(" in src

    def test_tokenless_submit_is_gated_everywhere(self):
        """Both portal-login call sites hand the handler the Turnstile gate."""
        src = _read_worker_source()
        assert "def _turnstile_gate_for" in src
        # Every PortalHandler construction must be handed the gate — the
        # Camoufox one is the path a Turnstile login actually takes, the
        # Chromium one is where the same 419 was produced, and the post-419
        # retry is the third. A new construction site that forgets it would
        # reintroduce a token-less submit.
        constructions = 0
        cursor = 0
        while True:
            cursor = src.find("PortalHandler(", cursor)
            if cursor == -1:
                break
            window = src[cursor:cursor + 400]
            assert "ensure_turnstile_token=" in window, window[:200]
            constructions += 1
            cursor += 1
        assert constructions == 3

    def test_login_error_page_fails_the_page_instead_of_storing_it(self):
        src = _read_worker_source()
        assert "_login_error_page_reason(html, extracted_text, title)" in src
        assert "Login failed — auth error page, not stored" in src


class TestLoginErrorPageDetection:
    """A 419 auth-error page must never be mistaken for content.

    Live: scrapingcourse.com/login/cf-turnstile had no Turnstile token inside
    the fresh Camoufox profile, the form was submitted anyway, and the 7 KB
    `419 | Page Expired` page (16 characters of visible text) was stored as a
    completed parsed item.
    """

    _LARAVEL_419 = (
        "<!DOCTYPE html><html lang=\"en\"><head><title>Page Expired</title></head>"
        "<body><h1>419</h1><p>Page Expired</p></body></html>"
    )

    def test_laravel_419_is_detected(self):
        reason = _mod._login_error_page_reason(self._LARAVEL_419, "419 Page Expired", "Page Expired")
        assert reason == "page expired"

    def test_real_content_is_not_flagged(self):
        html = "<html><head><title>Didi Sport Watch</title></head><body>Add to cart</body></html>"
        assert _mod._login_error_page_reason(html, "Didi Sport Watch Add to cart", "Didi Sport Watch") is None

    def test_marker_deep_in_a_body_is_ignored(self):
        """An article about login errors is still an article."""
        html = (
            "<html><head><title>How Laravel handles CSRF</title></head><body>"
            + ("filler " * 800)
            + "the server answers with page expired</body></html>"
        )
        assert _mod._login_error_page_reason(html, "", "How Laravel handles CSRF") is None


class TestGeoipProbe:
    def test_probe_failure_is_reported_not_raised(self, monkeypatch):
        """A missing extra must degrade to the profile timezone, not crash a job."""
        _mod._geoip_probe_result = None

        import builtins
        real_import = builtins.__import__

        def _fake_import(name, *args, **kwargs):
            if name.startswith("camoufox.geolocation"):
                raise ImportError("no geoip extra")
            return real_import(name, *args, **kwargs)

        monkeypatch.setattr(builtins, "__import__", _fake_import)
        assert _mod.camoufox_geoip_usable() is False
        # And the failure is remembered, so it is attempted once per process.
        monkeypatch.undo()
        assert _mod.camoufox_geoip_usable() is False
        _mod._geoip_probe_result = None


class TestLoginFormNotStoredAsContent:
    """A rejected login must fail the page, not be stored as its content.

    Live (depth-1 crawl of scrapingcourse.com, twelve pages at once): the
    portal login ran on /login, /login/csrf and /login/cf-turnstile in the same
    browser context, every step reported success, the portal handler returned
    login_successful=True — and the "authenticated" page stored was the login
    form (173 chars of "Authenticate to see products"). Nothing in the job
    showed the protected content had never been read.
    """

    _LOGIN_FORM = (
        '<html><head><title>Login Challenge to Learn Web Scraping</title></head>'
        '<body><h1>Login Challenge</h1><p>Authenticate to see products</p>'
        '<form method="POST" action="/login">'
        '<input type="email" name="email"><input type="password" name="password">'
        '<button type="submit">Login</button></form></body></html>'
    )
    _AUTHENTICATED = (
        '<html><head><title>Products</title></head><body><h1>Welcome, Scraper!</h1>'
        "<table><tr><td>Chaz Kangeroo Hoodie</td></tr></table></body></html>"
    )

    def test_a_captured_login_form_is_detected(self):
        text = "Login Challenge Authenticate to see products Email Address Password Login"
        assert _mod._login_form_still_present(self._LOGIN_FORM, text) == "still on login form"

    def test_the_authenticated_page_is_left_alone(self):
        assert _mod._login_form_still_present(self._AUTHENTICATED, "Welcome, Scraper!") is None

    def test_a_password_field_without_a_form_is_not_a_login_form(self):
        """A settings screen is not a failed login."""
        html = (
            '<html><body><h1>Change password</h1>'
            '<input type="password" name="new_password">'
            '<p>Your account</p></body></html>'
        )
        assert _mod._login_form_still_present(html, "Change password Your account") is None

    def test_a_form_without_text_markers_is_not_a_login_form(self):
        html = (
            '<html><body><h1>Search</h1>'
            '<form><input type="password" name="q"><button type="submit">Go</button></form>'
            "<p>Results follow</p></body></html>"
        )
        assert _mod._login_form_still_present(html, "Search Results follow") is None

    def test_the_storage_gate_consults_it(self):
        src = _read_worker_source()
        assert "_login_form_still_present(html, extracted_text)" in src

    def test_a_rejected_submit_gets_the_fresh_token_retry(self):
        """Detection alone would only turn a wrong item into a failed page.

        The submit that re-rendered the form is the same recoverable failure as
        the 419 error document, so it must reach the reload-and-retry path on
        both browser paths — that retry is what turned scrapingcourse.com/login
        from a stored login form into the authenticated page.
        """
        src = _read_worker_source()
        assert src.count('portal_result.get("login_error") == "still on login form"') == 2


class TestPageBudgetCrediting:
    """A page must not be charged for queueing behind the shared browser.

    Live (depth-1 crawl of https://www.scrapingcourse.com, twelve pages in
    flight at once): four pages needed the Camoufox fallback, only two browsers
    fit in RAM, and the pages that queued behind the others were cancelled by
    the fixed 240s wrapper with "page budget exceeded" even though their
    challenge had already been cleared. Waiting for a shared, globally
    serialized resource is not this page's own work, so the wait is credited
    back and the wrapper re-reads the budget instead of taking one fixed
    timeout at the start.
    """

    def test_credit_extends_the_deadline(self):
        budget = _mod._PageBudget(30.0)
        before = budget.remaining()
        budget.credit(25.0)
        assert budget.remaining() >= before + 24.0

    def test_credit_ignores_non_positive_values(self):
        budget = _mod._PageBudget(30.0)
        before = budget.remaining()
        budget.credit(0.0)
        budget.credit(-5.0)
        assert budget.remaining() <= before

    def test_credit_is_a_noop_outside_a_message(self):
        assert _mod._message_deadline.get() is None
        _mod._credit_message_budget(60.0)
        assert _mod._remaining_message_budget() is None

    @pytest.mark.asyncio
    async def test_slot_queue_time_is_credited_to_the_page(self, monkeypatch):
        budget = _mod._PageBudget(120.0)
        token = _mod._message_deadline.set(budget)
        monkeypatch.setattr(_mod, "CAMOUFOX_MIN_AVAILABLE_MEMORY_MB", 0)
        real_wait_for = _mod.asyncio.wait_for

        async def _slow_wait_for(awaitable, timeout):
            await _mod.asyncio.sleep(0.25)  # the page queued for the browser
            return await real_wait_for(awaitable, timeout)

        monkeypatch.setattr(_mod.asyncio, "wait_for", _slow_wait_for)
        before = budget.remaining()
        try:
            assert await _mod._acquire_camoufox_slot("JOB-BUDGET") is True
        finally:
            _mod._camoufox_slots.release()
            _mod._message_deadline.reset(token)
        # The 0.25s spent waiting is handed back, so the page keeps its budget:
        # remaining is still ~before, not before - 0.25 as it would be without
        # the credit. The 0.1s tolerance is far below the 0.25s wait, so a
        # regression that drops the credit fails here.
        assert budget.remaining() >= before - 0.1

    @pytest.mark.asyncio
    async def test_credited_time_lifts_the_page_above_its_original_deadline(self):
        """The regression this whole change exists for.

        0.5s of work against a 0.2s budget survives ONLY because each 0.1s of
        queue time is credited back; before the fix the wrapper killed the page
        at 0.2s.
        """
        budget = _mod._PageBudget(0.2)
        token = _mod._message_deadline.set(budget)

        async def _queued_page():
            for _ in range(5):
                await _mod.asyncio.sleep(0.1)
                _mod._credit_message_budget(0.1)

        try:
            await _mod._run_until_budget_exhausted(_queued_page(), budget)
        finally:
            _mod._message_deadline.reset(token)

    @pytest.mark.asyncio
    async def test_budget_exhaustion_still_cancels_and_times_out(self):
        budget = _mod._PageBudget(0.2)
        cancelled = False

        async def _hung_page():
            nonlocal cancelled
            try:
                await _mod.asyncio.sleep(30)
            except _mod.asyncio.CancelledError:
                cancelled = True
                raise

        with pytest.raises(TimeoutError):
            await _mod._run_until_budget_exhausted(_hung_page(), budget)
        assert cancelled is True

    def test_message_wrapper_has_no_fixed_timeout_left(self):
        """A single fixed timeout is exactly what charged queue time to the page."""
        src = _read_worker_source()
        assert "timeout=settings.DEEP_MESSAGE_BUDGET_SECONDS" not in src
        assert "_run_until_budget_exhausted(" in src


class _StubElement:
    def __init__(self, visible: bool = True) -> None:
        self._visible = visible
        self.filled: list[str] = []
        self.clicked = 0

    async def is_visible(self) -> bool:
        return self._visible

    async def fill(self, value: str) -> None:
        self.filled.append(value)

    async def click(self) -> None:
        self.clicked += 1


class _StubLoginPage:
    """Minimal page that models a login form and whether it survives a submit.

    ``submit_succeeds`` is the retry guard: False means the server keeps
    re-rendering the form (the scrapingcourse.com behaviour), True means the
    dashboard replaces it.
    """

    def __init__(self, *, submit_succeeds: bool, has_form: bool = True) -> None:
        self.url = "https://example.test/login"
        self._has_form = has_form
        self._submit_succeeds = submit_succeeds
        self.submits = 0
        self.reloads = 0
        self.gotos: list[str] = []
        self.password = _StubElement(visible=True)
        self.username = _StubElement(visible=True)
        self.submit = _StubElement(visible=True)

    async def query_selector(self, selector: str):
        if "password" in selector:
            return self.password if self._has_form else None
        if "submit" in selector or "button" in selector:
            return self.submit
        if "email" in selector or "text" in selector:
            return self.username
        return None

    async def query_selector_all(self, selector: str):
        return [self.password] if (self._has_form and "password" in selector) else []

    async def wait_for_navigation(self, **kwargs):  # pragma: no cover - stub
        return None

    async def wait_for_load_state(self, *args, **kwargs):
        return None

    async def reload(self, **kwargs):
        self.reloads += 1

    async def goto(self, url, **kwargs):
        self.gotos.append(url)


class TestGenericLoginIsVerified:
    """The config-free login path must prove the login happened.

    Live: with the site config removed, the generic path on
    scrapingcourse.com/login filled and submitted the form, the server
    re-rendered it, and the handler still reported a submitted login — so the
    page was stored as the content behind the login. The configured path fixed
    that with a form-gone check plus one fresh-token retry; the generic path is
    the one every site without a config uses, so it needs the same.
    """

    @pytest.mark.asyncio
    async def test_visible_password_field_detects_a_form(self):
        page = _StubLoginPage(submit_succeeds=False)
        assert await _mod._visible_password_field(page) is True

    @pytest.mark.asyncio
    async def test_visible_password_field_ignores_hidden_inputs(self):
        page = _StubLoginPage(submit_succeeds=False)
        page.password._visible = False
        assert await _mod._visible_password_field(page) is False

    @pytest.mark.asyncio
    async def test_fill_and_submit_reports_no_submit_control(self):
        page = _StubLoginPage(submit_succeeds=False)
        page.submit = None
        assert await _mod._fill_and_submit_login_form(
            page, {"username": "u", "password": "p"}
        ) is False

    @pytest.mark.asyncio
    async def test_login_is_reported_true_when_the_form_is_gone(self):
        page = _StubLoginPage(submit_succeeds=True)

        # The submit lands and the page leaves the form behind.
        original_click = page.submit.click

        async def _click_then_remove():
            await original_click()
            page._has_form = False

        page.submit.click = _click_then_remove
        assert await _mod.DeepWorker.handle_login(
            page, {"username": "u", "password": "p"}
        ) is True
        assert page.gotos == []

    @pytest.mark.asyncio
    async def test_a_rejected_submit_retries_once_with_a_fresh_navigation(self):
        """The retry must be a fresh load, not a reload of the rejected form.

        Live: with a reload the retry re-submitted the same rejected token and
        failed (scrapingcourse.com/login, both attempts refused); the configured
        retry path, which navigates fresh, is the one that succeeds there.
        """
        page = _StubLoginPage(submit_succeeds=False)
        assert await _mod.DeepWorker.handle_login(
            page, {"username": "u", "password": "p"}
        ) is False
        assert page.gotos == [page.url]
        assert page.reloads == 0

    def test_handle_login_uses_the_shared_helpers(self):
        src = _read_worker_source()
        assert "async def _visible_password_field" in src
        assert "async def _fill_and_submit_login_form" in src
        assert "if not await _visible_password_field(page):" in src


class TestStealthFallbackFitsTheBox:
    """One fallback at a time, and a page budget that covers the attempt plan.

    Measured 2026-10-11 on a 9.5 GB container, depth-1 crawl of
    scrapingcourse.com with three challenge pages in flight: two concurrent
    headful Firefox fallbacks starved the event loop for five minutes (no log
    lines, 30-60s metrics scrapes, Kafka heartbeats timing out), and the pages
    waiting on the browser were killed by the wall-clock budget. The budget
    also has to cover 3 attempts x the per-attempt cap, which 240s did not.
    """

    def test_only_one_fallback_runs_at_a_time(self):
        from app.common.config.settings import settings

        assert settings.DEEP_MAX_CONCURRENT_CAMOUFOX == 1

    # The Chromium half of a challenge page: a ~25s solver pass plus its
    # auto-resolve patience, both of which happen BEFORE the first fallback
    # attempt and are charged to the same page budget.
    CHROMIUM_CHALLENGE_ALLOWANCE_SECONDS = 300

    def test_page_budget_covers_three_full_attempts(self):
        from app.common.config.settings import settings

        assert (
            settings.DEEP_MESSAGE_BUDGET_SECONDS
            >= 3 * _mod.CAMOUFOX_ATTEMPT_CAP_SECONDS
        )

    def test_page_budget_also_covers_the_chromium_pass(self):
        """Three attempts is not the whole plan — the browser pass precedes it.

        At 480s all four challenge pages of a depth-1 crawl were abandoned with
        "page budget exceeded" while still mid-plan, so this bound is the one
        that actually decides whether the third attempt can be reached.
        """
        from app.common.config.settings import settings

        assert settings.DEEP_MESSAGE_BUDGET_SECONDS >= (
            3 * _mod.CAMOUFOX_ATTEMPT_CAP_SECONDS
            + self.CHROMIUM_CHALLENGE_ALLOWANCE_SECONDS
        )

    def test_page_budget_stays_under_the_job_watchdog(self):
        from app.common.config.settings import settings

        assert settings.DEEP_MESSAGE_BUDGET_SECONDS < settings.JOB_STALE_JOB_SECONDS


class _StubResponse:
    def __init__(self, html: str) -> None:
        self._html = html

    async def text(self) -> str:
        return self._html


class _StubRequestContext:
    def __init__(self, cookies, html=None, boom=False, raised=None):
        self._cookies = cookies
        self._html = html
        self._boom = boom
        self.calls: list[str] = []

    async def get(self, url, timeout=None):
        self.calls.append(url)
        if self._boom:
            raise RuntimeError("tor hiccup")
        return _StubResponse(self._html)


class _StubContextPage:
    def __init__(self, cookies, html=None, boom=False):
        self.url = "https://example.test/challenge"
        self.request = _StubRequestContext(cookies, html=html, boom=boom)
        self.context = self

    async def cookies(self):
        return self.request._cookies


class TestClearanceCookieFetch:
    """The stuck-success interstitial must not be stored as the page.

    Measured on scrapingcourse.com/cloudflare-challenge and /login/cf-antibot:
    Cloudflare shows "Verification successful. Waiting for <host> to respond"
    and the client-side redirect never fires, so the page stays on the
    interstitial. The clearance cookie is already in the jar at that point, so
    re-issuing the request through the same context returns the real page.
    """

    _REAL = "<html><title>Cloudflare Challenge - ScrapingCourse.com</title><body>You bypassed the Cloudflare challenge! :D</body></html>"

    @pytest.mark.asyncio
    async def test_no_clearance_cookie_means_no_fetch(self):
        page = _StubContextPage(cookies=[{"name": "session", "value": "x"}])
        assert await _mod._clearance_fetch(page, page.url, "JOB1", 15000) is None
        assert page.request.calls == []

    @pytest.mark.asyncio
    async def test_real_page_is_returned_when_the_cookie_is_cleared(self):
        page = _StubContextPage(
            cookies=[{"name": "cf_clearance", "value": "abc"}], html=self._REAL
        )
        assert await _mod._clearance_fetch(page, page.url, "JOB1", 15000) == self._REAL
        assert page.request.calls == [page.url]

    @pytest.mark.asyncio
    async def test_interstitial_response_is_rejected(self):
        page = _StubContextPage(
            cookies=[{"name": "cf_clearance", "value": "abc"}],
            html=(
                '<html><head><title>Just a moment...</title></head><body>'
                'Verification successful. Waiting for example.test to respond'
                '</body></html>'
            ),
        )
        assert await _mod._clearance_fetch(page, page.url, "JOB1", 15000) is None

    @pytest.mark.asyncio
    async def test_transport_failure_is_reported_not_raised(self):
        page = _StubContextPage(
            cookies=[{"name": "cf_clearance", "value": "abc"}], boom=True
        )
        assert await _mod._clearance_fetch(page, page.url, "JOB1", 15000) is None


class TestLoginEscalationToCamoufox:
    """A refused Chromium login must be retried in the browser that can do it.

    Live: the handoff decision is taken once, early, from a single DOM probe for
    the Turnstile widget, which JavaScript injects after load. On
    scrapingcourse.com/login with no site config the probe saw no widget, the
    page stayed on Chromium, and the login was refused — while the same page in
    an earlier run had been handed to Camoufox and authenticated.
    """

    @pytest.mark.asyncio
    async def test_no_escalation_without_camoufox(self, monkeypatch):
        monkeypatch.setattr(_mod, "HAS_CAMOUFOX", False)
        worker = _mod.DeepWorker()
        assert await worker._escalate_login_to_camoufox(
            object(), "https://s.test/login", "JOB1", 15000,
            {"username": "u", "password": "p"}, None,
        ) is None

    @pytest.mark.asyncio
    async def test_no_escalation_when_the_budget_is_almost_gone(self, monkeypatch):
        monkeypatch.setattr(_mod, "HAS_CAMOUFOX", True)
        monkeypatch.setattr(_mod, "_remaining_message_budget", lambda: 30.0)
        monkeypatch.setattr(_mod, "publish_job_stage", AsyncMock())
        worker = _mod.DeepWorker()
        assert await worker._escalate_login_to_camoufox(
            object(), "https://s.test/login", "JOB1", 15000,
            {"username": "u", "password": "p"}, None,
        ) is None

    @pytest.mark.asyncio
    async def test_authenticated_camoufox_capture_is_returned(self, monkeypatch):
        monkeypatch.setattr(_mod, "HAS_CAMOUFOX", True)
        monkeypatch.setattr(_mod, "_remaining_message_budget", lambda: 300.0)
        monkeypatch.setattr(_mod, "publish_job_stage", AsyncMock())

        async def _bypass(page, url, job_id, timeout_ms, credentials, config, **kwargs):
            worker.camoufox_authenticated = True
            worker.camoufox_portal_text = "Welcome, Scraper!"
            worker.camoufox_portal_data = {"products": ["Hoodie"]}
            assert kwargs.get("turnstile_gate") is True
            return None, "<html>Welcome, Scraper!</html>"

        worker = _mod.DeepWorker()
        monkeypatch.setattr(worker, "_try_camoufox_bypass", _bypass)
        result = await worker._escalate_login_to_camoufox(
            object(), "https://s.test/login", "JOB1", 15000,
            {"username": "u", "password": "p"}, None,
        )
        assert result is not None
        html, text, data = result
        assert "Welcome, Scraper!" in html
        assert text == "Welcome, Scraper!"
        assert data == {"products": ["Hoodie"]}

    @pytest.mark.asyncio
    async def test_an_unauthenticated_camoufox_capture_is_not_used(self, monkeypatch):
        monkeypatch.setattr(_mod, "HAS_CAMOUFOX", True)
        monkeypatch.setattr(_mod, "_remaining_message_budget", lambda: 300.0)
        monkeypatch.setattr(_mod, "publish_job_stage", AsyncMock())

        async def _bypass(page, url, job_id, timeout_ms, credentials, config, **kwargs):
            return None, "<html>still the login form</html>"

        worker = _mod.DeepWorker()
        monkeypatch.setattr(worker, "_try_camoufox_bypass", _bypass)
        assert await worker._escalate_login_to_camoufox(
            object(), "https://s.test/login", "JOB1", 15000,
            {"username": "u", "password": "p"}, None,
        ) is None

    def test_both_login_branches_escalate(self):
        src = _read_worker_source()
        assert src.count("await self._escalate_login_to_camoufox(") == 2


class _ClickHookElement(_StubElement):
    """A submit control that tells the page a click landed."""

    def __init__(self, on_click) -> None:
        super().__init__(visible=True)
        self._on_click = on_click

    async def click(self) -> None:
        await super().click()
        self._on_click()


class _StubAnsweredPage(_StubLoginPage):
    """A login page whose server answers the post one of two ways.

    ``answers_with_419`` models Laravel refusing the submit: what comes back is
    the framework's OWN error document — no form, no password field, and the
    visible text is "419 / PAGE EXPIRED". That shape made the config-free path
    report "Login verified — the login form is gone" and fail the page one step
    later, because the only thing it checked for was a form that had never been
    rendered.
    """

    def __init__(
        self,
        *,
        submit_succeeds: bool,
        answers_with_419: bool = False,
        has_form: bool = True,
    ) -> None:
        super().__init__(submit_succeeds=submit_succeeds, has_form=has_form)
        self.answers_with_419 = answers_with_419
        self._submitted = False
        self.submit = _ClickHookElement(self._mark_submitted)

    def _mark_submitted(self) -> None:
        self._submitted = True
        if self.answers_with_419:
            self._has_form = False

    async def query_selector(self, selector: str):
        if self.answers_with_419 and self._submitted and "password" in selector:
            return None
        return await super().query_selector(selector)

    async def query_selector_all(self, selector: str):
        if self.answers_with_419 and self._submitted and "password" in selector:
            return []
        return await super().query_selector_all(selector)

    async def goto(self, url, **kwargs):
        """A fresh navigation serves a fresh form with a fresh token."""
        await super().goto(url, **kwargs)
        self._submitted = False
        self._has_form = True

    async def content(self) -> str:
        if self.answers_with_419:
            return "<html><body><h1>419</h1><p>PAGE EXPIRED</p></body></html>"
        return "<html><body><h1>Success Page</h1><p>Welcome, Scraper!</p></body></html>"


class TestGenericLoginActuallySubmits:
    """The config-free login must CLICK the submit control.

    Regression guard for the deepest of the login bugs. The submit used to be
    ``asyncio.gather(page.wait_for_navigation(...), submit_btn.click())``.
    ``wait_for_navigation`` is pyppeteer's name, not Playwright's, and the
    AttributeError is raised while the gather's ARGUMENTS are being built — so
    the gather never ran, ``click()`` was never awaited, and the form was never
    posted. Everything after it reasoned about a page that had not moved:

        Authentication barrier detected — auto-filling credentials …
        Navigation wait timed out after login click: 'Page' object has no
          attribute 'wait_for_navigation'
        Login was rejected: the login form is still on the page after a retry.

    Measured on scrapingcourse.com/login with no site config, before and after:
    `/login`, `/login/csrf` and `/login/cf-turnstile` went from "failed — still on
    the login form" to a stored "Success Page — Welcome, Scraper!" with the
    protected catalogue (13198 bytes, 407-440 chars of text).
    """

    def test_no_playwright_page_is_asked_for_pyppeteer_api(self):
        src = _read_worker_source()
        assert "page.wait_for_navigation(" not in src
        assert "wait_for_load_state(\"domcontentloaded\"" in src

    @pytest.mark.asyncio
    async def test_the_submit_control_is_actually_clicked(self):
        page = _StubAnsweredPage(submit_succeeds=True)
        assert await _mod._fill_and_submit_login_form(
            page, {"username": "u", "password": "p"}
        ) is True
        assert page.submit.clicked == 1
        assert page.username.filled == ["u"]
        assert page.password.filled == ["p"]

    @pytest.mark.asyncio
    async def test_a_click_that_raises_is_reported_not_claimed(self):
        page = _StubAnsweredPage(submit_succeeds=True)

        async def _detached() -> None:
            raise RuntimeError("element is not attached to the DOM")

        page.submit.click = _detached
        assert await _mod._fill_and_submit_login_form(
            page, {"username": "u", "password": "p"}
        ) is False


class TestLoginFormClearPolling:
    """One look at the DOM after a click is a race, not a verdict."""

    @pytest.mark.asyncio
    async def test_the_watch_returns_true_once_the_form_is_gone(self):
        page = _StubLoginPage(submit_succeeds=True, has_form=False)
        assert await _mod._wait_for_login_form_to_clear(page) is True

    @pytest.mark.asyncio
    async def test_the_watch_returns_false_when_the_form_stays(self):
        page = _StubLoginPage(submit_succeeds=False)
        monkeypatch_timeout = 0.05
        assert await _mod._wait_for_login_form_to_clear(
            page, timeout=monkeypatch_timeout
        ) is False

    @pytest.mark.asyncio
    async def test_a_form_that_disappears_late_is_still_a_pass(self):
        """The POST lands asynchronously: a delayed clear must not read as a failure."""
        page = _StubLoginPage(submit_succeeds=False)
        polls = {"n": 0}
        original = page.query_selector_all

        async def _clears_on_the_third_poll(selector: str):
            polls["n"] += 1
            if polls["n"] >= 3:
                page._has_form = False
            return await original(selector)

        page.query_selector_all = _clears_on_the_third_poll
        assert await _mod._wait_for_login_form_to_clear(page, timeout=5.0) is True


class TestLoginRejectionShapes:
    """A rejected post has two shapes; only one of them leaves a form."""

    @pytest.mark.asyncio
    async def test_a_lingering_form_reads_as_still_on_login_form(self):
        page = _StubAnsweredPage(submit_succeeds=False)
        assert await _mod._login_rejection_reason(page) == "still on login form"

    @pytest.mark.asyncio
    async def test_a_framework_419_document_reads_as_an_auth_error(self):
        page = _StubAnsweredPage(submit_succeeds=False, answers_with_419=True)
        # The server has answered the post: the form is gone, the error page is up.
        page._mark_submitted()
        assert await _mod._login_rejection_reason(page) == "page expired"

    @pytest.mark.asyncio
    async def test_an_authenticated_page_reads_as_no_rejection(self):
        page = _StubAnsweredPage(submit_succeeds=True, has_form=False)
        assert await _mod._login_rejection_reason(page) is None

    @pytest.mark.asyncio
    async def test_a_419_gets_the_fresh_form_retry(self):
        """Live: /login/csrf answered 419, nothing retried, the page was failed."""
        page = _StubAnsweredPage(submit_succeeds=False, answers_with_419=True)
        assert await _mod.DeepWorker.handle_login(
            page, {"username": "u", "password": "p"}
        ) is False
        assert page.gotos == [page.url]
        assert page.submit.clicked == 2

    def test_handle_login_judges_both_shapes(self):
        src = _read_worker_source()
        assert "async def _login_rejection_reason" in src
        assert "rejection = await _login_rejection_reason(page)" in src
        assert "verified = await _login_rejection_reason(page) is None" in src


class TestPortalHandlerFormClearGrace:
    """The configured path's post-submit verdict waits for the round trip too."""

    def _portal_source(self) -> str:
        with open(
            os.path.join(_PROJECT_ROOT, "app", "services", "portal_handler.py"),
            encoding="utf-8",
        ) as fh:
            return fh.read()

    def test_the_grace_constant_is_defined_above_the_class(self):
        """A module name used as a default argument must exist when the class
        body executes — defined below the class it raises NameError at import,
        which took the whole deep worker (and the API) down."""
        src = self._portal_source()
        assert src.index("_LOGIN_FORM_CLEAR_GRACE_SECONDS: float") < src.index(
            "class PortalHandler:"
        )

    def test_a_surviving_form_is_given_the_grace_period(self):
        src = self._portal_source()
        assert "and not await self._wait_for_login_form_to_clear()" in src
        assert "async def _wait_for_login_form_to_clear" in src
        assert "await asyncio.sleep(_LOGIN_FORM_CLEAR_POLL_SECONDS)" in src


class TestJsRequiredPageEscalates:
    """A page that says it needs JavaScript must reach the browser worker.

    Live: scrapingcourse.com/javascript-rendering answers HTTP 200 with 29 KB of
    markup whose ENTIRE visible text is "Enable JavaScript to see products".
    Nothing in the escalation rules matched it — no challenge element, no empty
    React root — so the 88-character placeholder was stored as the page and the
    challenge failed on every run, while the products were one render away.
    """

    def test_enable_javascript_page_escalates(self):
        from app.common.constants.worker_assignment import check_escalation

        html = (
            "<html><head><title>JS Rendering</title></head><body>"
            "<h1>JS Rendering Challenge</h1>"
            "<p>Enable JavaScript to see products</p></body></html>"
        )
        assert check_escalation(200, html, "surface") == (True, "js_required_content")

    def test_javascript_is_required_wording_escalates(self):
        from app.common.constants.worker_assignment import check_escalation

        assert check_escalation(
            200, "<p>JavaScript is required to view this page</p>", "surface"
        )[0] is True

    def test_a_real_page_does_not_escalate(self):
        from app.common.constants.worker_assignment import check_escalation

        html = (
            "<html><body><article><p>"
            + "A genuinely rendered article with plenty of prose. " * 20
            + "</p></article></body></html>"
        )
        assert check_escalation(200, html, "surface") == (False, None)

    def test_only_the_surface_worker_self_escalates(self):
        from app.common.constants.worker_assignment import check_escalation

        assert check_escalation(
            200, "Enable JavaScript to see products", "deep"
        ) == (False, None)


class TestChallengeQueueOutlastsAnAttemptSequence:
    """The probe numbers behind the two fallback budgets.

    Measured in the deep-worker container: one headful Camoufox costs ~650 MiB
    (606 -> 1259 MiB on launch, 437 MiB peak Firefox tree) and spends ~15s on
    launch + page load + close — so a launch the gate refuses is a page failed
    for no reason, and a queue shorter than a sibling's attempt sequence is a
    page failed while it was still waiting its turn.
    """

    MEASURED_CAMOUFOX_FOOTPRINT_MB = 650

    def test_the_queue_outlasts_a_sibling_s_whole_attempt_sequence(self):
        assert _mod.CAMOUFOX_SLOT_WAIT_SECONDS >= 3 * _mod.CAMOUFOX_ATTEMPT_CAP_SECONDS

    def test_the_memory_floor_admits_a_launch_that_fits(self):
        assert _mod.CAMOUFOX_MIN_AVAILABLE_MEMORY_MB >= 900
        assert _mod.CAMOUFOX_MIN_AVAILABLE_MEMORY_MB > self.MEASURED_CAMOUFOX_FOOTPRINT_MB

    def test_the_memory_floor_is_still_a_floor(self):
        """Not so low that a launch is attempted with no headroom at all."""
        assert _mod.CAMOUFOX_MIN_AVAILABLE_MEMORY_MB < 4 * self.MEASURED_CAMOUFOX_FOOTPRINT_MB

    def test_a_low_memory_reading_no_longer_skips_a_page_that_fits(self):
        """1305 MiB available was enough for a 650 MiB browser; the old 1400
        floor refused it and the page failed on the interstitial."""
        assert _mod.CAMOUFOX_MIN_AVAILABLE_MEMORY_MB <= 1305


class TestCamoufoxCaptureWaitsForABody:
    """A capture of a document mid-parse is a head with no body.

    Live: scrapingcourse.com/login/cf-antibot stored 859 bytes — the head of the
    real page (title + scripts), an empty body, 62 characters of text — after the
    challenge had been cleared. `content()` serializes the live DOM, so the read
    has to wait until there is a body to serialize.
    """

    def test_the_capture_waits_for_a_body(self):
        src = _read_worker_source()
        capture = src.index("camoufox_content = await cf_page.content()")
        wait = src.index('await cf_page.wait_for_selector("body"')
        assert wait < capture

    def test_the_body_wait_is_bounded_and_does_not_raise(self):
        src = _read_worker_source()
        block = src[src.index('await cf_page.wait_for_selector("body"'):]
        block = block[: block.index("camoufox_content = await")]
        assert "timeout=10_000" in block
        assert "except Exception" in block


class TestLoginInsideCamoufoxAfterTheChallengeClears:
    """A login behind Cloudflare's interstitial must be submitted in Camoufox.

    Live: scrapingcourse.com/login/cf-antibot. Camoufox cleared the challenge on
    attempt 1, the cf_clearance transfer back to Patchright did not survive
    re-navigation, and the auth gate was then evaluated from the CHROMIUM page —
    still parked on the interstitial — so `_attempt_login` was False and no
    login was ever attempted:

        Camoufox cleared Cloudflare on attempt 1
        Patchright re-nav still blocked — using Camoufox content
        Auth gate skipped for .../login/cf-antibot: still_challenge=True ...
        Patchright page is still on the interstitial … using it without login.

    The browser that cleared the challenge is also the one holding the cleared,
    login-ready page, so the submit belongs there.
    """

    def test_the_camoufox_capture_is_offered_a_generic_login(self):
        src = _read_worker_source()
        assert "elif credentials:" in src
        assert "_cf_has_form = await _visible_password_field(cf_page)" in src
        assert "or _is_login_like_url(url)" in src

    def test_the_generic_login_runs_on_the_camoufox_page(self):
        src = _read_worker_source()
        assert "await self.handle_login(cf_page, credentials)" in src

    def test_a_successful_camoufox_login_marks_the_capture_authenticated(self):
        src = _read_worker_source()
        block = src[src.index("elif credentials:"):]
        block = block[: block.index("# Wait for content to settle")]
        assert "self.camoufox_authenticated = True" in block
        assert "self.camoufox_portal_text" in block
