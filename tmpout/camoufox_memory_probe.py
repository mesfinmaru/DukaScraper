"""Measure what ONE headful Camoufox actually costs in this container.

Run inside deep-worker (docker exec) so the numbers are the ones the fallback
gate reads. Prints MemAvailable before launch, the minimum seen while the
browser is up, the peak RSS of the camoufox/Firefox process tree, and the
memory the container itself accounts for.

Usage (inside the container): python /app/tmpout/camoufox_memory_probe.py
"""
from __future__ import annotations

import asyncio
import os
import subprocess
import sys
import time

sys.path.insert(0, "/app")

from camoufox.async_api import AsyncCamoufox  # noqa: E402

TARGET = "https://www.scrapingcourse.com/"


def meminfo_available_mb() -> int | None:
    try:
        with open("/proc/meminfo", encoding="ascii") as fh:
            for line in fh:
                if line.startswith("MemAvailable:"):
                    return int(line.split()[1]) // 1024
    except OSError:
        return None
    return None


def container_used_mb() -> float | None:
    """Container memory usage from cgroup v2, if it is exposed."""
    for path in (
        "/sys/fs/cgroup/memory.current",
        "/sys/fs/cgroup/memory/memory.usage_in_bytes",
    ):
        try:
            with open(path, encoding="ascii") as fh:
                return int(fh.read().strip()) / (1024 * 1024)
        except OSError:
            continue
    return None


def firefox_rss_kb() -> int:
    """Sum of RSS across every camoufox/Firefox process in this container."""
    try:
        out = subprocess.run(
            ["ps", "-eo", "rss,comm"], capture_output=True, text=True, timeout=10
        ).stdout
    except Exception:
        return 0
    total = 0
    for line in out.splitlines()[1:]:
        parts = line.split(None, 1)
        if len(parts) != 2:
            continue
        rss, comm = parts
        low = comm.lower()
        if "camoufox" in low or "firefox" in low or "updater" in low:
            try:
                total += int(rss)
            except ValueError:
                continue
    return total


async def main() -> None:
    print(f"DISPLAY={os.environ.get('DISPLAY')!r}")
    before = meminfo_available_mb()
    used_before = container_used_mb()
    print(f"before: MemAvailable={before} MiB  container_used={used_before} MiB")

    min_available = before or 0
    peak_rss_kb = 0
    stop = asyncio.Event()

    async def watch() -> None:
        nonlocal min_available, peak_rss_kb
        while not stop.is_set():
            avail = meminfo_available_mb()
            if avail is not None and min_available:
                min_available = min(min_available, avail)
            peak_rss_kb = max(peak_rss_kb, firefox_rss_kb())
            await asyncio.sleep(0.5)

    watcher = asyncio.create_task(watch())
    t0 = time.perf_counter()
    # The same shape the fallback uses: headful over the container's Xvfb (a
    # native headless Camoufox is what anti-bot engines flag, and Camoufox's own
    # headless="virtual" is 1x1 px on Linux).
    kwargs = {
        "headless": False,
        "humanize": True,
        "locale": "en-US",
    }
    print(f"launch kwargs keys: {sorted(kwargs)}")

    async with AsyncCamoufox(**kwargs) as browser:
        page = await browser.new_page()
        launch_s = time.perf_counter() - t0
        lauched_avail = meminfo_available_mb()
        print(
            f"launched in {launch_s:.1f}s  MemAvailable={lauched_avail} MiB  "
            f"container_used={container_used_mb()} MiB"
        )
        resp = await page.goto(TARGET, wait_until="domcontentloaded", timeout=60_000)
        await asyncio.sleep(3.0)
        title = await page.title()
        print(
            f"goto status={getattr(resp, 'status', None)} title={title!r} "
            f"MemAvailable={meminfo_available_mb()} MiB  "
            f"firefox_rss={firefox_rss_kb() / 1024:.0f} MiB"
        )
        await asyncio.sleep(4.0)
    stop.set()
    await watcher
    after = meminfo_available_mb()
    print(
        f"after close: MemAvailable={after} MiB  "
        f"peak_firefox_rss={peak_rss_kb / 1024:.0f} MiB  "
        f"lowest_MemAvailable={min_available} MiB  "
        f"total={time.perf_counter() - t0:.1f}s"
    )


if __name__ == "__main__":
    asyncio.run(main())
