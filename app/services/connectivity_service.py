"""Outbound internet reachability for the crawler host.

A crawl cannot succeed without an uplink, yet a job queued on a host that has
none still lands on Kafka and spins in ``running`` until the watchdog fails it
(30 min). This module answers one question — *can this host open a connection
to the public internet right now?* — cheaply enough to check before every
submission (the result is cached for a few seconds) and often enough to notice
a reconnect.

The probe is a raw TCP connect (stdlib only): no third-party client, no TLS
handshake, and no DNS for the default targets, so it reports the same thing
whether or not the probed host answers HTTP.
"""

from __future__ import annotations

import asyncio
import time
from dataclasses import asdict, dataclass

from app.common.config.settings import settings
from app.common.logger.logger import logger


@dataclass(frozen=True)
class ConnectivityResult:
    """Snapshot of outbound reachability, safe to serialize for the API."""

    online: bool
    latency_ms: int | None
    checked_target: str | None
    checked_at: int
    error: str | None

    def as_dict(self) -> dict:
        return asdict(self)


def _now_ms() -> int:
    return int(time.time() * 1000)


def _parse_target(raw: str) -> tuple[str, int] | None:
    """Parse ``host:port`` with an optional ``scheme://`` prefix and path.

    ``tcp://1.1.1.1:443/path`` and ``1.1.1.1:443`` both yield
    ``("1.1.1.1", 443)``; anything without a numeric port returns ``None`` so a
    malformed entry is skipped rather than read as an outage.
    """
    target = (raw or "").strip()
    if not target:
        return None
    if "://" in target:
        _, _, target = target.partition("://")
    target = target.split("/", 1)[0]
    host, sep, port = target.rpartition(":")
    if not sep or not host or not port.isdigit():
        return None
    return host, int(port)


async def _tcp_probe(host: str, port: int, timeout: float) -> float | None:
    """Return the connect latency in milliseconds, or None when it failed."""
    started = time.perf_counter()
    try:
        _, writer = await asyncio.wait_for(
            asyncio.open_connection(host, port), timeout=timeout
        )
    except (TimeoutError, OSError, ConnectionError):
        return None
    try:
        writer.close()
        await writer.wait_closed()
    except Exception:  # noqa: BLE001 - closing the socket is best-effort
        pass
    return (time.perf_counter() - started) * 1000.0


_cache: ConnectivityResult | None = None
_cache_lock = asyncio.Lock()


def reset_connectivity_cache() -> None:
    """Drop the cached result so the next check probes for real (tests use this)."""
    global _cache
    _cache = None


def _cache_fresh(result: ConnectivityResult | None) -> bool:
    if result is None:
        return False
    age = (_now_ms() - result.checked_at) / 1000.0
    return age < settings.CONNECTIVITY_CACHE_TTL_SECONDS


async def check_outbound_connectivity(*, force: bool = False) -> ConnectivityResult:
    """Report whether the crawler host can reach the public internet.

    Results are cached for ``CONNECTIVITY_CACHE_TTL_SECONDS``; pass
    ``force=True`` to probe again immediately (e.g. when the user re-clicks
    Start crawl after reconnecting). When ``CONNECTIVITY_CHECK_ENABLED`` is
    false the check is a no-op that always reports online, so a deployment can
    opt out; the same applies when no valid probe target is configured, since
    that is a configuration error rather than a detected outage.
    """
    if not settings.CONNECTIVITY_CHECK_ENABLED:
        return ConnectivityResult(
            online=True,
            latency_ms=None,
            checked_target=None,
            checked_at=_now_ms(),
            error=None,
        )

    global _cache
    if not force and _cache_fresh(_cache):
        return _cache  # type: ignore[return-value]

    async with _cache_lock:
        # A concurrent caller may have refreshed while we waited for the lock.
        if not force and _cache_fresh(_cache):
            return _cache  # type: ignore[return-value]

        targets = [
            parsed
            for parsed in (
                _parse_target(t) for t in settings.CONNECTIVITY_PROBE_TARGETS
            )
            if parsed
        ]
        if not targets:
            logger.warning(
                "No valid connectivity probe targets configured; reporting online"
            )
            result = ConnectivityResult(
                online=True,
                latency_ms=None,
                checked_target=None,
                checked_at=_now_ms(),
                error="No connectivity probe targets configured",
            )
            _cache = result
            return result

        timeout = settings.CONNECTIVITY_PROBE_TIMEOUT_SECONDS
        latencies = await asyncio.gather(
            *(_tcp_probe(host, port, timeout) for host, port in targets),
            return_exceptions=True,
        )

        best: tuple[str, float] | None = None
        for target, latency in zip(targets, latencies):
            if isinstance(latency, BaseException) or latency is None:
                continue
            label = f"{target[0]}:{target[1]}"
            if best is None or latency < best[1]:
                best = (label, latency)

        if best is not None:
            result = ConnectivityResult(
                online=True,
                latency_ms=int(round(best[1])),
                checked_target=best[0],
                checked_at=_now_ms(),
                error=None,
            )
        else:
            result = ConnectivityResult(
                online=False,
                latency_ms=None,
                checked_target=None,
                checked_at=_now_ms(),
                error=(
                    "No outbound internet connection detected "
                    f"(probed {len(targets)} target(s))."
                ),
            )
            logger.warning("Outbound connectivity probe failed: %s", result.error)

        _cache = result
        return result
