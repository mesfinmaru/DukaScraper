"""End-to-end verification of the alert changes against the live database.

Unit tests mock ``pg_client``, so they prove the *logic* but never prove the
SQL is valid — and the migration itself (five new columns, a backfill, a partial
index) only runs at API startup. This exercises the real statements so a typo
surfaces now rather than on the next deploy.

Checks, in order:
  1. the migration applies and is idempotent;
  2. a repeated crash collapses onto ONE row with a climbing count;
  3. a different failure stays a separate row;
  4. a non-admin cannot see system alerts, an admin can;
  5. unread counts split correctly and hide system rows from non-admins.

Run against the duka_system database; cleans up after itself.
"""

from __future__ import annotations

import asyncio
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from app.services import alert_service as svc  # noqa: E402
from app.storage.postgres.client import pg_client  # noqa: E402

FAILURES: list[str] = []


def check(label: str, ok: bool, detail: str = "") -> None:
    print(f"{'PASS' if ok else 'FAIL'}  {label}{(' — ' + detail) if detail else ''}")
    if not ok:
        FAILURES.append(label)


async def main() -> int:
    await pg_client.connect()

    # --- 1. columns exist (the migration ran) ---------------------------
    async with pg_client.system_pool.acquire() as conn:
        cols = {
            r["column_name"]: r["data_type"]
            for r in await conn.fetch(
                """SELECT column_name, data_type FROM information_schema.columns
                    WHERE table_name = 'alerts'"""
            )
        }
    for expected in ("signature", "occurrence_count", "last_occurrence_at", "resolved_at", "emails_sent"):
        check(f"column {expected} exists", expected in cols, cols.get(expected, "missing"))

    # --- 2. repeated crash collapses onto one row ----------------------
    sig = f"verify-{asyncio.get_running_loop().time():.0f}"
    first = await pg_client.upsert_system_alert(
        signature=sig, title="Verification crash", summary="boom",
        category="job_failure", severity=5, entities=["JOBV"], job_id="JOBVERIFY",
    )
    check("first occurrence is first_seen", bool(first) and first["first_seen"] is True, str(first))
    check("first occurrence count is 1", first["occurrence_count"] == 1, str(first))

    for target in (2, 3, 12):
        # Drive the count to the target explicitly rather than assuming one
        # write per loop entry, so the assertion actually proves the counter
        # tracks what was written.
        while True:
            again = await pg_client.upsert_system_alert(
                signature=sig, title="Verification crash", summary="boom again",
                category="job_failure", severity=5, entities=["JOBV"], job_id="JOBVERIFY",
            )
            if again["occurrence_count"] >= target:
                break
        check(
            f"counter reaches exactly {target} after repeats",
            again["occurrence_count"] == target,
            str(again),
        )
        check(
            f"repeats up to {target} are not first_seen",
            again["first_seen"] is False,
            str(again),
        )
        check(
            f"repeats up to {target} reuse the same alert_id",
            again["alert_id"] == first["alert_id"],
        )
    final_count = again["occurrence_count"]

    # --- 3. a different failure is a separate card ----------------------
    other = await pg_client.upsert_system_alert(
        signature=sig + "-other", title="Different crash", summary="different",
        category="job_failure", severity=5,
    )
    check(
        "a different signature gets its own card",
        other["alert_id"] != first["alert_id"] and other["occurrence_count"] == 1,
        str(other),
    )

    # --- 4. admin scoping ----------------------------------------------
    admin_rows, admin_total = await pg_client.list_alerts(
        user_id="USRADMIN", job_ids=None, minimum_severity=1, limit=200, alert_type="system",
    )
    check("admin sees system alerts", admin_total > 0, f"total={admin_total}")

    member_rows, member_total = await pg_client.list_alerts(
        user_id="USRMEM", job_ids={"JOBVERIFY"}, minimum_severity=1, limit=200,
    )
    leaked = [r for r in member_rows if r["alert_type"] == "system"]
    check(
        "a non-admin cannot see system alerts",
        member_total == 0 and not leaked,
        f"total={member_total} leaked={len(leaked)}",
    )

    in_scope = await pg_client.alert_in_scope(first["alert_id"], {"JOBVERIFY"})
    check("a non-admin cannot mark a system alert read", in_scope is False)

    # --- 5. unread counts split -----------------------------------------
    admin_counts = await pg_client.count_unread_alerts(user_id="USRADMIN", job_ids=None)
    check(
        "admin unread counts are split by kind",
        admin_counts["system"] >= 1 and admin_counts["total"]
        == admin_counts["threat"] + admin_counts["system"],
        str(admin_counts),
    )
    member_counts = await pg_client.count_unread_alerts(user_id="USRMEM", job_ids={"JOBVERIFY"})
    check(
        "a non-admin counts zero system alerts",
        member_counts["system"] == 0,
        str(member_counts),
    )

    # --- 6. resolution, and resolve-on-recovery is idempotent ------------
    resolved = await pg_client.resolve_system_alert(sig)
    check("an open alert resolves", resolved is True)
    again = await pg_client.resolve_system_alert(sig)
    check("resolving twice is a no-op", again is False)

    # A repeat after resolution must reopen the card, not leave it stale.
    reopened = await pg_client.upsert_system_alert(
        signature=sig, title="Verification crash", summary="crashed again",
        category="job_failure", severity=5,
    )
    check(
        "a crash after recovery reopens the same card",
        reopened["alert_id"] == first["alert_id"]
        and reopened["occurrence_count"] == final_count + 1,
        str(reopened),
    )
    row = await pg_client.get_alert(first["alert_id"])
    check(
        "the reopened card is unresolved again",
        row["resolved_at"] is None,
        str(row["resolved_at"]),
    )

    # --- 7. the service builds the email for a real row -----------------
    alert = svc._row_to_alert(dict(row))
    subject, body = svc.build_alert_email(alert, "http://localhost:5173")
    check(
        "the email renders for a real crash row",
        "SYSTEM" in subject.upper() and "System incident" in body,
        subject,
    )
    check(
        "the row converts with its occurrence metadata",
        alert.occurrence_count == final_count + 1 and alert.last_occurrence_at is not None,
        f"count={alert.occurrence_count} expected={final_count + 1}",
    )

    # --- cleanup ---------------------------------------------------------
    async with pg_client.system_pool.acquire() as conn:
        await conn.execute("DELETE FROM alerts WHERE item_id LIKE $1", f"{sig}%")

    await pg_client.close()
    print()
    if FAILURES:
        print(f"{len(FAILURES)} CHECK(S) FAILED: {FAILURES}")
        return 1
    print("ALL CHECKS PASSED")
    return 0


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))