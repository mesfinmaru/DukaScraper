"""Shared test fixtures."""

import os
import sys


def pytest_configure(config):
    """Set APP_ENV to test to avoid Docker-specific logging activation."""
    os.environ.setdefault("APP_ENV", "test")


# ---------------------------------------------------------------------------
# sys.modules pollution guard
# ---------------------------------------------------------------------------
# tests/integration/test_cloudflare_bypass.py imports the deep worker with
# MagicMocks installed for its heavy dependencies, then "restores" sys.modules.
# App modules that were NOT yet imported at that point get popped, and pop()
# triggers Python's fallback: a failed import is recorded as None so subsequent
# ``import app.services.portal_handler`` resolves to None instead of retrying
# (Python 3.8+ behaviour for circular-import/dead-module protection).
# Any later test file that wants the REAL module would then see None/MagicMock.
# Evicting the poisoned names makes the next import load them for real.

_POISONED_APP_MODULES = (
    "app.services.portal_handler",
    "app.services.auto_signup_handler",
    "app.services.credential_service",
    "app.services.gmail_verification",
    "app.services.link_extraction_service",
    "app.services.content_ingestion_service",
    "app.common.utils.minio_naming",
    # Worker-loading tests shadow app.pipeline.schemas with a MagicMock before
    # importing the deep worker. Anything imported during that window binds a
    # mock CrawlRequest and keeps it after sys.modules is restored - including
    # these modules, whose `CrawlRequest` attribute is the tell-tale mock.
    "app.pipeline.schemas",
    "app.pipeline.main",
    "app.services.recursive_crawl_service",
    "app.services.discovery_service",
)


def _looks_poisoned(module: object) -> bool:
    """True when a module carries a mock-typed schema bound at import time."""
    if module is None or type(module).__name__ == "MagicMock":
        return True
    crawl_request = getattr(module, "CrawlRequest", None)
    if crawl_request is not None and type(crawl_request).__name__ == "MagicMock":
        return True
    return False


def pytest_collection_finish(session):
    """Drop None/stub entries for app modules before any test imports them."""
    for name in _POISONED_APP_MODULES:
        if _looks_poisoned(sys.modules.get(name)):
            sys.modules.pop(name, None)