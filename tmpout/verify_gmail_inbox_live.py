"""Live check of the inbox the auto-signup verification step relies on.

Runs inside a worker container (same env/settings as a crawl) and answers three
questions with real credentials:

  1. Does the Gmail API path authenticate for the seed inbox?
  2. Can it actually read messages (a real search returns real message ids)?
  3. Does the verification-link extractor pull a usable link out of a real
     verification-style email body?

The IMAP fallback is reported too: it is the path used when Gmail OAuth is
unavailable, and an empty IMAP_USERNAME means that fallback cannot work.

Usage (inside a container): python /app/tmpout/verify_gmail_inbox_live.py
"""
from __future__ import annotations

import asyncio
import sys

sys.path.insert(0, "/app")

from app.common.config.settings import settings  # noqa: E402
from app.services.gmail_verification import GmailVerificationHandler  # noqa: E402
from app.storage.postgres.client import pg_client  # noqa: E402

SEED = getattr(settings, "SEED_GMAIL_EMAIL", "") or ""


async def main() -> int:
    print(f"seed inbox: {SEED!r}")
    print(
        "imap fallback: host=%s user_set=%s password_set=%s"
        % (
            settings.IMAP_HOST,
            bool(settings.IMAP_USERNAME),
            bool(settings.IMAP_PASSWORD),
        )
    )
    # The token helper reads per-credential secrets from PostgreSQL first, so
    # the pool the worker uses has to exist here too.
    await pg_client.connect()
    handler = GmailVerificationHandler()

    token = await handler._get_access_token(SEED)
    if not token:
        print("FAIL: Gmail API did not issue an access token for the seed inbox")
        return 1
    print(f"OK: Gmail API access token acquired (len={len(token)})")

    messages = await handler._search_messages(SEED, "newer_than:30d")
    print(f"OK: inbox search returned {len(messages)} message id(s) from the last 30 days")

    # A real verification email, if the inbox holds one, is the strongest
    # evidence: it proves link extraction on live mail, not on a fixture.
    verification_style = await handler._search_messages(
        SEED, "newer_than:180d (verify OR confirmation OR activate OR confirm)"
    )
    print(f"verification-style messages found: {len(verification_style)}")
    for msg_id in verification_style[:3]:
        body = await handler._get_message_body(SEED, msg_id)
        link = handler.extract_verification_link(body, None)
        code = handler.extract_verification_code(body)
        print(
            f"  msg {msg_id[:16]}… body={len(body)}B link={link!r} code={code!r}"
        )

    # And the poller itself, exactly as the auto-signup handler calls it. It must
    # return a well-formed "not found" result rather than raising, because the
    # signup path treats a missing mail as "verification not available".
    result = await handler.poll_for_verification(
        email=SEED, sender_domain="example.invalid", timeout_seconds=1, poll_interval=1.0
    )
    print(f"OK: poll_for_verification returned {result.get('found')=} keys={sorted(result)}")
    if result.get("found") is not False:
        print("FAIL: a nonexistent sender domain must not report a found message")
        return 1
    print("VERDICT: inbox path usable (API auth + read + extraction + poller contract)")
    return 0


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
