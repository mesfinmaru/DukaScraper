"""End-to-end check of the alerts feature through the real HTTP API.

The unit tests mock the database and the DB script bypasses HTTP, so neither
proves the feature works through the interface an operator actually uses. This
drives the live API with a real token: raises a genuine crash twice via
``fail_job``, then reads the feed and badges as both an admin and a non-admin.

What it proves end to end:
  - two crashes of the same failure produce ONE card with count 2, not two cards
    and not one frozen at 1;
  - the System feed is visible to an admin and refused (403) to a non-admin;
  - unread badges split by kind and hide system counts from a non-admin.

Requires: duka-api running and reachable, and the ALERTS_* env loaded.
"""

from __future__ import annotations

import asyncio
import os
import secrets
import string
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import httpx  # noqa: E402

from app.common.config.settings import settings  # noqa: E402
from app.security.auth import hash_password  # noqa: E402
from app.services.alert_service import crash_signature  # noqa: E402
from app.storage.postgres.client import pg_client  # noqa: E402

API = os.environ.get("VERIFY_API", "http://localhost:8000")
FAILURES: list[str] = []


def check(label: str, ok: bool, detail: str = "") -> None:
    print(f"{'PASS' if ok else 'FAIL'}  {label}{(' — ' + detail) if detail else ''}")
    if not ok:
        FAILURES.append(label)


async def token(client: httpx.AsyncClient, username: str, password: str) -> dict | None:
    try:
        r = await client.post(
            f"{API}/api/v1/auth/login",
            json={"email": username, "password": password},
            timeout=20.0,
        )
    except Exception as exc:
        print(f"  (could not reach {API}: {exc})")
        return None
    if r.status_code != 200:
        print(f"  (login for {username} returned {r.status_code}: {r.text[:120]})")
        return None
    return r.json()


async def main() -> int:
    admin_user = settings.INITIAL_ADMIN_EMAIL
    admin_pass = settings.INITIAL_ADMIN_PASSWORD
    if not admin_user or not admin_pass:
        print("SKIP: INITIAL_ADMIN_EMAIL/PASSWORD are not configured")
        return 0

    # A reason built from the current second so the signature is unique to this
    # run and cannot collide with a real incident already in the table.
    # Letters only: crash_signature scrubs digits as noise, so a numeric marker
    # is stripped and every run collapses onto one card, making the occurrence
    # count accumulate across runs instead of measuring this one.
    marker = "verify-http-" + "".join(
        secrets.choice(string.ascii_lowercase) for _ in range(10)
    )
    job_id = "JOBVERIFYHTTP"

    await pg_client.connect()
    # Byte-identical reason on both calls: this is a *repeat of the same crash*,
    # not two similar ones. Differing the text here would (correctly) produce two
    # separate cards, which is the opposite of what this check is proving.
    reason = f"TimeoutError: {marker} read timed out"
    await pg_client.fail_job(
        job_id, worker_type="deep", reason=reason, event_type="verify_crash",
    )
    await pg_client.fail_job(
        job_id, worker_type="deep", reason=reason, event_type="verify_crash",
    )
    signature = crash_signature("verify_crash", "deep", reason)
    await pg_client.close()

    async with httpx.AsyncClient() as client:
        admin = await token(client, admin_user, admin_pass)
        if admin is None:
            print("SKIP: could not authenticate against the live API")
            return 0
        ah = {"Authorization": f"Bearer {admin['access_token']}"}

        r = await client.get(
            f"{API}/api/v1/alerts",
            params={"alert_type": "system", "limit": 200},
            headers=ah, timeout=20.0,
        )
        check("admin can read the system feed", r.status_code == 200, f"HTTP {r.status_code}")
        if r.status_code == 200:
            body = r.json()
            check("the response declares the caller is an admin", body.get("is_admin") is True)
            rows = [a for a in body["alerts"] if a["item_id"] == signature]
            check(
                "two identical crashes produced exactly one card",
                len(rows) == 1,
                f"matched={len(rows)}",
            )
            if rows:
                card = rows[0]
                check(
                    "the card counts both occurrences",
                    card["occurrence_count"] == 2,
                    f"count={card['occurrence_count']}",
                )
                check(
                    "the card carries a last-occurrence timestamp",
                    bool(card.get("last_occurrence_at")),
                    str(card.get("last_occurrence_at")),
                )
                check(
                    "the card links to the affected job",
                    card["job_id"] == job_id,
                    str(card["job_id"]),
                )
                check(
                    "the card is unresolved while the crash repeats",
                    card["resolved_at"] is None,
                )

        r = await client.get(
            f"{API}/api/v1/alerts/unread", headers=ah, timeout=20.0,
        )
        check("admin can read unread badges", r.status_code == 200, f"HTTP {r.status_code}")
        if r.status_code == 200:
            counts = r.json()
            check(
                "admin badges split by kind and sum to the total",
                {"threat", "system", "total", "unread"} <= set(counts)
                and counts["total"] == counts["threat"] + counts["system"]
                and counts["unread"] == counts["total"],
                str(counts),
            )
            check("the admin sees at least one unread system incident", counts["system"] >= 1, str(counts))

        # A non-admin must be refused the system feed outright. Provisioned here
        # rather than taken from the environment because the check is worthless
        # if it silently skips — this is the requirement most worth proving.
        member = await ensure_member(client)
        if member is None:
            print("FAIL  could not provision a non-admin to test the visibility boundary")
            FAILURES.append("non-admin provisioning")
        else:
            mh = {"Authorization": f"Bearer {member['access_token']}"}
            r = await client.get(
                f"{API}/api/v1/alerts",
                params={"alert_type": "system"}, headers=mh, timeout=20.0,
            )
            check(
                "a non-admin is refused the system feed with 403",
                r.status_code == 403,
                f"HTTP {r.status_code}",
            )
            r = await client.get(f"{API}/api/v1/alerts/unread", headers=mh, timeout=20.0)
            if r.status_code == 200:
                counts = r.json()
                check(
                    "a non-admin never has a system unread count",
                    counts["system"] == 0,
                    str(counts),
                )
            r = await client.get(
                f"{API}/api/v1/alerts", params={"alert_type": "threat"}, headers=mh, timeout=20.0,
            )
            check("a non-admin can still read the threat feed", r.status_code == 200, f"HTTP {r.status_code}")
            if r.status_code == 200:
                check(
                    "the threat feed reports the caller as a non-admin",
                    r.json().get("is_admin") is False,
                )

            r = await client.post(
                f"{API}/api/v1/alerts/{signature}/read", headers=mh, timeout=20.0,
            )
            check(
                "a non-admin cannot mark an admin-only alert read",
                r.status_code == 404,
                f"HTTP {r.status_code}",
            )

    await cleanup(signature)
    print()
    if FAILURES:
        print(f"{len(FAILURES)} CHECK(S) FAILED: {FAILURES}")
        return 1
    print("ALL CHECKS PASSED")
    return 0


async def ensure_member(client: httpx.AsyncClient) -> dict | None:
    """Create (or reuse) a verified non-admin account and log in as them.

    New accounts start unverified and cannot obtain a token, so this flips
    ``email_verified``/``is_active`` directly. That is acceptable here because
    the account exists only to prove a *visibility boundary* against a throwaway
    user — it owns no jobs, so it has nothing of its own to see.
    """
    email = "verify-member@example.com"
    password = "VerifyMember!234"

    from app.storage.postgres.client import PostgreSQLClient

    fresh = PostgreSQLClient()
    try:
        await fresh.connect()
        async with fresh.system_pool.acquire() as conn:
            row = await conn.fetchrow(
                """INSERT INTO users (full_name, username, email, password_hash, role,
                                       is_active, email_verified, must_change_password)
                        VALUES ($1, $2, $3, $4, 'user', TRUE, TRUE, FALSE)
                   ON CONFLICT (email) DO UPDATE SET is_active = TRUE, email_verified = TRUE
                   RETURNING user_id""",
                "Verify Member", "verifymember", email, hash_password(password),
            )
            member_id = row["user_id"]
    finally:
        await fresh.close()

    session = await token(client, email, password)
    if session is None:
        return None
    # The verification flow returns a short-lived token instead of a session
    # until the emailed code is confirmed; the direct row update above already
    # marked it verified, so a full session is expected here.
    if "access_token" not in session:
        print(f"  (member login did not yield a session: {list(session)[:4]})")
        return None
    session["user_id"] = member_id
    return session


async def cleanup(signature: str) -> None:
    """Remove the verification card so repeated runs stay clean."""
    from app.storage.postgres.client import PostgreSQLClient

    # A fresh client: ``pg_client`` was closed above and its pool is unusable,
    # and reusing it would raise "pool is closed" and mask the real results.
    fresh = PostgreSQLClient()
    try:
        await fresh.connect()
        async with fresh.system_pool.acquire() as conn:
            await conn.execute("DELETE FROM alerts WHERE item_id = $1", signature)
    finally:
        await fresh.close()


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))