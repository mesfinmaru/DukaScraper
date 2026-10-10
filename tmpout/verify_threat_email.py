"""Prove the threat-alert upsert reports creation vs re-confirmation correctly.

The new CTE decides whether an operator gets emailed. Mocked tests cannot show
that the SQL parses, that `previous` reads the pre-upsert severity, or that
`xmax = 0` distinguishes the insert arm from the update arm — all of which are
exactly the parts that silently return the wrong thing if wrong.
"""
import asyncio, sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from app.services.alert_service import record_alert
from app.storage.postgres.client import PostgreSQLClient

FAILS = []
def check(label, ok, detail=""):
    print(f"{'PASS' if ok else 'FAIL'}  {label}{(' — ' + detail) if detail else ''}")
    if not ok:
        FAILS.append(label)

async def main():
    c = PostgreSQLClient(); await c.connect()
    job = "JOBEMAILVERIFY"; item = f"ITEMEMAIL{int(asyncio.get_running_loop().time()*1000) % 10**9}"
    try:
        a = await record_alert(job_id=job, item_id=item, url="https://e.test/a",
                               category="cyber_threat", severity=4, summary="first pass")
        check("first pass is a creation", a.created is True, str(a))
        check("first pass notifies", a.escalated is True)
        check("first pass has no previous severity", a.previous_severity is None)

        b = await record_alert(job_id=job, item_id=item, url="https://e.test/a",
                               category="cyber_threat", severity=4, summary="redelivered")
        check("redelivery is not a creation", b.created is False, str(b))
        check("redelivery reuses the same alert id", b.alert_id == a.alert_id)
        check("redelivery does NOT notify", b.escalated is False)
        check("redelivery sees the previous severity", b.previous_severity == 4, str(b))

        d = await record_alert(job_id=job, item_id=item, url="https://e.test/a",
                               category="cyber_threat", severity=5, summary="got worse")
        check("escalation is not a creation", d.created is False, str(d))
        check("escalation DOES notify", d.escalated is True)
        check("escalation reports the prior severity", d.previous_severity == 4, str(d))

        e = await record_alert(job_id=job, item_id=item, url="https://e.test/a",
                               category="cyber_threat", severity=4, summary="softer")
        check("downgrade does NOT notify", e.escalated is False, str(e))

        async with c.system_pool.acquire() as conn:
            n = await conn.fetchval("SELECT COUNT(*) FROM alerts WHERE item_id = $1", item)
            sev = await conn.fetchval("SELECT severity FROM alerts WHERE item_id = $1", item)
        check("one row despite five writes", n == 1, f"rows={n}")
        check("severity reflects the latest write", sev == 4, f"severity={sev}")

        low = await record_alert(job_id=job, item_id=f"{item}-low", url="u", severity=3)
        check("severity 3 still never alerts", low is None)
    finally:
        async with c.system_pool.acquire() as conn:
            await conn.execute("DELETE FROM alerts WHERE item_id LIKE $1", f"{item}%")
        await c.close()
    print()
    print(f"{len(FAILS)} CHECK(S) FAILED: {FAILS}" if FAILS else "ALL CHECKS PASSED")
    return 1 if FAILS else 0

raise SystemExit(asyncio.run(main()))
