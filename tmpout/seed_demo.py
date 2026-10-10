"""Seed a demo crash card so the UI can be inspected with realistic data."""
import asyncio, sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from app.services.alert_service import crash_signature
from app.storage.postgres.client import PostgreSQLClient

async def main():
    c = PostgreSQLClient()
    await c.connect()
    seeds = [
        ("worker_error", "deep-worker", "TimeoutError: page budget exceeded (240s)", "job_failure", 5, 12),
        ("watchdog_timeout", "watchdog", "Watchdog: no crawl activity for 900s", "job_failure", 5, 3),
        ("export_failed", "exporter", "MinIO unreachable while writing archive", "export_failure", 5, 5),
        ("infra_outage", "platform", "elasticsearch is not responding", "infrastructure", 5, 1),
    ]
    for et, wt, reason, cat, sev, times in seeds:
        sig = crash_signature(et, wt, reason)
        await c.upsert_system_alert(
            signature=sig, title=("Crawl job crashed" if cat == "job_failure" else
                                 "Export failed" if cat == "export_failure" else
                                 "Elasticsearch is unreachable"),
            summary=reason, category=cat, severity=sev, entities=[wt], job_id="JOBDEMO1",
        )
        for _ in range(times - 1):
            await c.upsert_system_alert(
                signature=sig, title="x", summary=reason, category=cat,
                severity=sev, entities=[wt], job_id="JOBDEMO1",
            )
        print(f"seeded x{times}  {sig}")
    await c.close()

asyncio.run(main())
