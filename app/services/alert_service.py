"""High-severity alerting: materialise severity 4/5 findings and track reads.

The intelligence rows live in ClickHouse, which has no notion of "this user has
already read this". Alerting needs three things ClickHouse cannot give us:

* a durable per-item record so an alert is raised **once** even though the
  llm-worker can re-analyse an item (Kafka redelivery, a queue retry, a second
  pass after a fallback label);
* per-user read state, so two operators of the same job each get their own
  unread badge;
* an ordered, filterable feed that does not scan ClickHouse on every poll.

So this service mirrors qualifying intelligence into ``duka_system.alerts`` and
keeps ``duka_system.alert_reads`` for the read markers.

Why severity 4 and 5 only: at 3 and below the feed is dominated by routine
conflict/news reporting and nobody reads it, so the badge becomes noise and
operators stop looking. ``MIN_ALERT_SEVERITY`` is the single knob.
"""

from __future__ import annotations

import hashlib
import re
from dataclasses import dataclass

from app.common.logger.logger import logger
from app.services.email_service import send_alert_email

#: Only severity at or above this becomes an alert.
MIN_ALERT_SEVERITY = 4

#: Severity of the most urgent alert, used for the badge/"critical" styling.
MAX_SEVERITY = 5
SYSTEM_ALERT_SEVERITY = 3

#: Base of the exponential backoff between repeat notifications.
#: One email when a crash starts is right; one email per repeat during a crash
#: loop is how an alert system gets muted, which is the same outcome as having
#: no alerts. So the first occurrence emails, and each later email has to wait
#: for the incident to have grown another order of magnitude.
SYSTEM_ALERT_EMAIL_BACKOFF_BASE = 10


def should_email_occurrence(occurrence_count: int, emails_sent: int) -> bool:
    """True when this occurrence count warrants emailing administrators.

    Exponential rather than a fixed set of milestones, and keyed on how many
    emails the alert has *already* sent (tracked on the row) rather than on the
    count alone. Both details matter:

    * Milestone matching is fragile because the count is whatever the database
      held when the check ran. An incident that goes from 9 straight to 150
      between two checks never equals 10 or 100, so a milestone test leaves
      that operator in silence for the rest of the outage — exactly when a
      repeat notification is most valuable.
    * Backoff from ``emails_sent`` makes the sequence monotonic: once an alert
      has mailed twice, it will not mail again until it reaches x100, however
      many counts were skipped in between. A sustained loop therefore costs
      log(count) emails instead of one per decade boundary it happened to land
      on.
    """
    try:
        count = int(occurrence_count)
        sent = int(emails_sent)
    except (TypeError, ValueError):
        return False
    if count <= 1:
        return True
    return count >= SYSTEM_ALERT_EMAIL_BACKOFF_BASE ** (sent + 1)

# Fragments that identify *which* failure occurred, stripped before hashing.
# Two crashes that differ only in a job id, a memory address or a timestamp are
# the same crash: grouping them is the entire point of a signature.
_NOISE_PATTERNS = (
    re.compile(r"0x[0-9a-f]+", re.I),
    re.compile(r"\b[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\b", re.I),
    re.compile(r"\b(?:JOB|USR|ALR|ITEM|EXP)[A-Z0-9]{4,}\b", re.I),
    re.compile(r"https?://\S+"),
    re.compile(r"/[\w./-]{6,}"),
    re.compile(r"\b\d+(?:\.\d+)?(?:ms|s|MB|GB|KB|%|)\b"),
)


def crash_signature(event_type: str, worker_type: str, reason: str) -> str:
    """Fingerprint a crash so repeats collapse onto one alert card.

    A raw message is unusable as a key — ``KeyError: 'https://site-a/p/12'``
    and ``KeyError: 'https://site-b/p/98765'`` are the same bug, but they
    differ character-for-character, so keying on the message produces a new card
    per occurrence and the feed becomes noise during exactly the incident it
    exists to report.

    So: take the exception class (the most reliable part of a traceback tail),
    scrub the volatile substrings that differ between two instances of the same
    failure, and hash the result. The digest is the storage key, so it has to be
    short and fixed-width; the human-readable parts are kept on the alert row
    itself for display.
    """
    text = (reason or "").strip()
    # Prefer the exception class from the tail of a traceback ("...KeyError: x"
    # -> "KeyError"); fall back to the whole message when there is no class.
    tail = text.rsplit("\n", 1)[-1]
    exc_match = re.search(r"([A-Za-z_][\w.]*(?:Error|Exception|Exit|Interrupt|Timeout))\b", tail)
    exc_class = exc_match.group(1) if exc_match else ""

    scrubbed = exc_class + "|" + text
    for pattern in _NOISE_PATTERNS:
        scrubbed = pattern.sub(" ", scrubbed)
    scrubbed = " ".join(scrubbed.split())[:400].lower()

    # The digest covers the event and worker too, not just the message. Without
    # that, two events with long names that truncate to the same visible prefix
    # would hash identically and share a card — the truncated prefix is a
    # readability aid, so correctness has to come from the hash.
    material = f"{event_type}\x00{worker_type}\x00{scrubbed}".lower()
    digest = hashlib.blake2s(material.encode("utf-8"), digest_size=8).hexdigest()
    # Bounded to the storage width, and the digest is what absorbs the
    # truncation — never the prefix. Cutting a fixed-length hash is harmless;
    # cutting a long event_type or worker_type would leave two different events
    # sharing a visible prefix, so the readable part is capped and everything
    # that was dropped is folded back in through the hash of the full text.
    def _cap(value: str, limit: int) -> str:
        return value if len(value) <= limit else value[: limit - 9] + "..."

    prefix = f"{_cap(event_type, 24)}:{_cap(worker_type, 16)}:"
    return (prefix + digest)[:64]


#: The platform-level diagnosis an export failure is filed under when the
#: exporter reports no cause of its own.
EXPORT_FAILURE_DETAIL = "MinIO unreachable or out of disk while writing the archive"


def export_failure_signature(reason: str = "") -> str:
    """Grouping key for failed exports.

    ``export_failed`` was the one incident kind whose key was derived from its
    own summary — and that summary names the export (``Export EXP1791745915333
    failed …``), which is unique per failure. Every failed export therefore
    opened a *new* card: twelve of them, each reading x1, for what is one MinIO
    problem, which is the duplicate flooding the admin feed all over again on
    the system side.

    The key is now built from the cause, scrubbed of the volatile substrings by
    ``crash_signature``, so a sustained outage counts up on a single card while
    a genuinely different failure (an access denial is not a full disk) still
    gets its own. ``reason`` is the exporter's own failure text; the export id
    stays on the card for display and is deliberately not part of the key.
    """
    detail = (reason or "").strip() or EXPORT_FAILURE_DETAIL
    return crash_signature("export_failed", "exporter", detail)


@dataclass(frozen=True)
class Alert:
    """One high-severity intelligence finding awaiting operator attention."""

    alert_id: str
    job_id: str | None
    item_id: str
    url: str
    title: str
    category: str
    severity: int
    language: str
    summary: str
    entities: list[str]
    analysis_source: str
    llm_model: str
    created_at: str | None
    read: bool = False
    alert_type: str = "threat"
    #: How many times this crash has fired. Always 1 for threat alerts, which
    #: are per-item and therefore already unique.
    occurrence_count: int = 1
    #: When the crash last fired — the same as ``created_at`` for a threat.
    last_occurrence_at: str | None = None
    #: Set once an infrastructure outage recovers; None while it is still open.
    resolved_at: str | None = None

    def to_dict(self) -> dict:
        return {
            "alert_id": self.alert_id,
            "job_id": self.job_id,
            "item_id": self.item_id,
            "url": self.url,
            "title": self.title,
            "category": self.category,
            "severity": self.severity,
            "language": self.language,
            "summary": self.summary,
            "entities": self.entities,
            "analysis_source": self.analysis_source,
            "llm_model": self.llm_model,
            "created_at": self.created_at,
            "read": self.read,
            "alert_type": self.alert_type,
            "occurrence_count": self.occurrence_count,
            "last_occurrence_at": self.last_occurrence_at or self.created_at,
            "resolved_at": self.resolved_at,
        }


def qualifies_as_alert(severity: int, minimum: int = MIN_ALERT_SEVERITY) -> bool:
    """True when a finding is severe enough to surface.

    Guards the ``>= 4`` rule in one place so the worker's writer and the API's
    reader can never disagree about what an alert is.
    """
    try:
        value = int(severity)
    except (TypeError, ValueError):
        return False
    return minimum <= value <= MAX_SEVERITY


def alert_priority(severity: int, alert_type: str = "threat") -> str:
    """Human label for a severity value: critical / high / low."""
    if alert_type == "system":
        return "system"
    try:
        value = int(severity)
    except (TypeError, ValueError):
        return "low"
    if value >= 5:
        return "critical"
    if value == 4:
        return "high"
    return "low"


#: Professional incident-priority scale (ITIL / PagerDuty convention) shown on
#: cards and emails instead of a bare "4/5" rank. A numeric n-of-max rank
#: reads like a score; an incident priority is what operators actually triage
#: against, and it maps cleanly onto escalation policy.
PRIORITY_SCALE: dict[int, tuple[str, str]] = {
    5: ("P1", "Critical"),
    4: ("P2", "High"),
    3: ("P3", "Moderate"),
}


def alert_priority_code(severity: int, alert_type: str = "threat") -> tuple[str, str]:
    """``(code, label)`` on the P1–P4 incident-priority scale.

    Severity 5 → P1 Critical, 4 → P2 High, 3 → P3 Moderate, anything lower →
    P4 Low. System incidents keep their own INC marker: they are triaged into
    the platform-incident queue, not the threat-escalation ladder.
    """
    if alert_type == "system":
        return ("INC", "System incident")
    try:
        value = int(severity)
    except (TypeError, ValueError):
        return ("P4", "Low")
    return PRIORITY_SCALE.get(value, ("P4", "Low"))


def summarize_alert(alert: Alert, max_chars: int = 240) -> str:
    """One-line summary for the list view and the email subject line.

    Falls back to the URL when the LLM produced no summary — an alert with a
    blank body is not actionable, and hiding that is worse than showing the
    source link.
    """
    text = (alert.summary or "").strip()
    if not text:
        text = alert.url
    text = " ".join(text.split())
    if len(text) <= max_chars:
        return text
    return text[: max_chars - 1].rstrip() + "…"


def build_alert_email(alert: Alert, base_url: str = "") -> tuple[str, str]:
    """Return ``(subject, body)`` for the alert email.

    Deliberately short. The email is a nudge that pulls the operator into the
    app; the full finding, its entities and its source article live on the
    Alerts page. A wall of pasted text in an inbox gets ignored, which is the
    same outcome as not sending it.
    """
    label = alert_priority(alert.severity, alert.alert_type).upper()
    code, priority_label = alert_priority_code(alert.severity, alert.alert_type)
    category = (alert.category or "uncategorised").replace("_", " ")
    subject = f"[DukaScraper {label}] {category} — {alert.title or alert.url}"

    lines = [
        # A system incident reports the severity it was filed at, but is
        # labelled SYSTEM rather than CRITICAL: an operator triaging the inbox
        # needs to know *which queue* they are in before *how bad* it is, and
        # filing platform failures at severity 5 would otherwise make every
        # dependency outage look identical to a critical threat finding.
        f"Type     : {'System incident' if alert.alert_type == 'system' else 'Threat alert'}",
        # Professional incident priority (P1–P4) instead of a raw n/5 rank:
        # the scale operators escalate against, with the plain-language label
        # right next to it.
        f"Priority : {code} — {priority_label}",
        f"Category : {category}",
        f"Job      : {alert.job_id or 'platform'}",
        f"Language : {alert.language or 'unknown'}",
        "",
        summarize_alert(alert),
    ]
    if alert.entities:
        shown = ", ".join(alert.entities[:8])
        more = f" (+{len(alert.entities) - 8} more)" if len(alert.entities) > 8 else ""
        lines += ["", f"Entities : {shown}{more}"]
    if alert.analysis_source and alert.analysis_source != "llm":
        # A heuristic label presented as a threat finding is misleading; say so
        # in the email exactly as the Analytics page does.
        lines += ["", f"Note: classified by heuristic ({alert.analysis_source}), not by the model."]
    if base_url:
        lines += ["", f"Open: {base_url.rstrip('/')}/#/alerts?alert={alert.alert_id}"]
    return subject, "\n".join(lines)


def alert_recipients(owner_email: str, admin_emails: list[str]) -> list[str]:
    """The threat-alert audience: the job's owner first, then every admin.

    De-duplicated case-insensitively while preserving order, because the common
    case is an administrator running their own crawl — one person, and one
    email. Addresses are compared case-folded but sent as given: an SMTP server
    is entitled to treat the local part exactly as it is written.
    """
    seen: set[str] = set()
    recipients: list[str] = []
    for address in [owner_email, *(admin_emails or [])]:
        clean = (address or "").strip()
        if not clean:
            continue
        key = clean.lower()
        if key in seen:
            continue
        seen.add(key)
        recipients.append(clean)
    return recipients


async def notify_alert_email(job_id: str, alert_id: str) -> list[str]:
    """Email a threat alert to the job's owner **and** every active admin.

    Both audiences are told, for different reasons: the owner is the person
    running the crawl and can act on the finding, and the administrators triage
    the platform's threats. Alerting only the owner left an administrator's feed
    showing findings nobody had been mailed about; alerting only the admins is
    the same mistake in the other direction — the user whose crawl produced the
    evidence would never be told. System incidents are deliberately not sent
    this way: ``notify_system_alert_email`` keeps those administrator-only,
    because a dependency outage is not a user's business.

    Reuses the SMTP settings that already deliver password resets, so no new
    credentials are introduced. Gated on ``ALERT_EMAILS_ENABLED`` because the
    account this runs against may not be able to send mail in every
    environment; when it is off this is a no-op and the alert still lands in the
    feed and the badge.

    Returns the addresses actually delivered to, which is what the tests and the
    logs need to tell "nobody to notify" apart from "every send failed".
    """
    from app.common.config.settings import settings
    from app.storage.postgres.client import pg_client

    if not getattr(settings, "ALERT_EMAILS_ENABLED", False):
        logger.info(
            "Alert %s raised; email notification disabled (ALERT_EMAILS_ENABLED=false)",
            alert_id,
        )
        return []

    row = await pg_client.get_alert(alert_id)
    if row is None:
        logger.warning("Alert %s has no row to email; skipping", alert_id)
        return []
    # Membership, not ``alerts.job_id``: a threat card is shared by every job
    # that found the site and ``job_id`` only tracks the newest sighting, so a
    # concurrent crawl refreshing the row could make this job's own alert look
    # like it belonged to someone else and silently drop the email.
    if not await pg_client.alert_raised_by_job(alert_id, job_id):
        logger.warning(
            "Alert %s was not raised by job %s; skipping email", alert_id, job_id
        )
        return []
    alert = _row_to_alert(row)

    owner_email = ""
    job = await pg_client.get_job(job_id)
    if job:
        owner = await pg_client.get_user(job["user_id"])
        owner_email = ((owner["email"] if owner else "") or "").strip()
    else:
        logger.warning("Job %s is gone; alert %s goes to the administrators only", job_id, alert_id)

    try:
        admin_emails = list(await pg_client.list_admin_emails())
    except Exception:
        # A failed admin lookup must not cost the owner their notification.
        logger.exception("Could not load administrator addresses for alert %s", alert_id)
        admin_emails = []

    recipients = alert_recipients(owner_email, admin_emails)
    if not recipients:
        logger.warning(
            "Alert %s has no recipients — job %s has no owner email and no administrators exist",
            alert_id, job_id,
        )
        return []

    subject, body = build_alert_email(alert, getattr(settings, "UI_BASE_URL", ""))
    delivered: list[str] = []
    for address in recipients:
        try:
            await send_alert_email(address, subject, body)
            delivered.append(address)
        except Exception:
            # One unreachable mailbox must not cost the other recipients a
            # threat alert — the same rule the system-incident path follows.
            logger.exception("Could not email alert %s to %s", alert_id, address)
    logger.info(
        "Emailed threat alert %s to %s of %s recipient(s)",
        alert_id, len(delivered), len(recipients),
    )
    return delivered


# ── Persistence ───────────────────────────────────────────────


@dataclass(frozen=True)
class ThreatAlert:
    """The outcome of mirroring one intelligence row into the alert feed."""

    alert_id: str
    #: Severity as now stored.
    severity: int
    #: True when this is the first time this item has produced an alert.
    created: bool
    #: Severity before this write, or None when the row is new. Lets a
    #: re-analysis that escalated a finding be told apart from one that merely
    #: re-stated it.
    previous_severity: int | None = None

    #: True when the job named on this write had never raised this alert
    #: before. A threat card is shared by every job that finds the site, so a
    #: re-sighting by a *different* job is not "the same finding arriving
    #: twice" — it is the first time that operator's crawl has seen it.
    first_for_job: bool = False

    #: How many sightings of the site this card has collected. 1 on first
    #: sighting; higher means several crawls found the same thing.
    occurrence_count: int = 1

    @property
    def escalated(self) -> bool:
        """True when this write made the finding materially worse.

        The two cases worth emailing *everyone*: a brand-new alert, or an
        existing one whose severity has gone *up*. Everything else — a Kafka
        redelivery, a retry, a second pass producing the same label — is the
        same finding arriving twice, and emailing for it trains recipients to
        filter the channel rather than read it.
        """
        return self.created or (
            self.previous_severity is not None and self.severity > self.previous_severity
        )

    @property
    def should_notify(self) -> bool:
        """True when this write is news to at least one recipient.

        Broader than ``escalated`` by exactly one case, and the difference is
        the point: when another job has already collected the same site card, a
        severity-unchanged sighting is still the *first* time the operator whose
        crawl produced it hears about it. The alert is not duplicated — the
        card is reused and marked unread — but the notification is not dropped
        either. A re-analysis of the same item is news to nobody and stays
        silent.
        """
        return self.escalated or self.first_for_job


async def record_alert(
    *,
    job_id: str,
    item_id: str,
    url: str,
    title: str = "",
    category: str = "",
    severity: int = MIN_ALERT_SEVERITY,
    language: str = "",
    summary: str = "",
    entities: list[str] | None = None,
    analysis_source: str = "llm",
    llm_model: str = "",
) -> ThreatAlert | None:
    """Mirror one intelligence row into ``alerts``.

    Returns None when the finding does not qualify. Collapsed onto one card per
    **site**: a re-analysis of the same item only refreshes the row, while the
    same URL reached by a different job re-uses that card, counts the extra
    sighting and clears its read state instead of appending a near-identical
    second one.

    The return value carries whether this was genuinely new — to the platform
    (``created``/``escalated``) and to the job that produced it
    (``first_for_job``) — so the caller can email on a first sighting rather
    than on every delivery.
    """
    from app.storage.postgres.client import pg_client

    if not qualifies_as_alert(severity):
        return None

    row = await pg_client.upsert_alert(
        job_id=job_id,
        item_id=item_id,
        url=url,
        title=title or "",
        category=category or "",
        severity=int(severity),
        language=language or "",
        summary=summary or "",
        entities=entities or [],
        analysis_source=analysis_source or "llm",
        llm_model=llm_model or "",
    )
    if not row:
        return None
    previous = row.get("previous_severity")
    result = ThreatAlert(
        alert_id=row["alert_id"],
        severity=int(severity),
        created=bool(row.get("created")),
        previous_severity=int(previous) if previous is not None else None,
        # Absent on a caller that stubs the database out; treating "unknown" as
        # "not new" keeps a stub from inventing a notification.
        first_for_job=bool(row.get("job_linked")),
        occurrence_count=int(row.get("occurrence_count") or 1),
    )
    if result.created:
        logger.info(
            "Raised alert %s (severity=%s, job=%s, item=%s)",
            result.alert_id, severity, job_id, item_id,
        )
    elif result.escalated:
        logger.warning(
            "Alert %s escalated %s -> %s (job=%s, item=%s)",
            result.alert_id, result.previous_severity, severity, job_id, item_id,
        )
    elif result.first_for_job:
        logger.info(
            "Alert %s re-sighted by job %s (x%s, severity=%s) — reused, marked unread",
            result.alert_id, job_id, result.occurrence_count, severity,
        )
    else:
        logger.info(
            "Alert %s re-confirmed at severity=%s (job=%s, item=%s)",
            result.alert_id, severity, job_id, item_id,
        )
    return result


@dataclass(frozen=True)
class SystemAlert:
    """The outcome of recording one operational event."""

    alert_id: str
    occurrence_count: int
    #: True only for the very first time this signature was seen. Drives
    #: whether an email is warranted, so a crash loop alerts once.
    first_seen: bool
    #: How many notification rounds this alert has already had. Fed to
    #: ``should_email_occurrence`` so the backoff is per-incident rather than
    #: per-count.
    emails_sent: int = 0


async def record_system_incident(
    *,
    event_type: str,
    title: str,
    summary: str,
    category: str = "system",
    severity: int = SYSTEM_ALERT_SEVERITY,
    entities: list[str] | None = None,
    signature: str | None = None,
    job_id: str | None = None,
) -> SystemAlert | None:
    """Persist one operational event, folding repeats onto a single card.

    ``signature`` is the grouping key; callers that describe a crash use
    ``record_crash_alert`` to derive it from the failure itself. Returns None
    only when the write fails.
    """
    from app.storage.postgres.client import pg_client

    key = signature or f"{event_type}:{hashlib.blake2s(summary.encode('utf-8'), digest_size=8).hexdigest()}"
    row = await pg_client.upsert_system_alert(
        signature=key,
        title=title,
        summary=summary,
        category=category,
        severity=severity,
        entities=entities or [],
        job_id=job_id,
    )
    if not row:
        return None
    result = SystemAlert(
        alert_id=row["alert_id"],
        occurrence_count=int(row["occurrence_count"]),
        first_seen=bool(row["first_seen"]),
        emails_sent=int(row.get("emails_sent") or 0),
    )
    if result.first_seen:
        logger.warning("Raised system alert %s (%s)", result.alert_id, title)
    else:
        logger.error(
            "System alert %s repeated (%sx): %s",
            result.alert_id, result.occurrence_count, title,
        )
    return result


async def record_crash_alert(
    *,
    event_type: str,
    worker_type: str,
    reason: str,
    job_id: str | None = None,
    url: str = "",
) -> SystemAlert | None:
    """Record a crash, grouped by failure signature rather than by job.

    The old key was ``job-failed:{job_id}:{event_type}``, which had the defect
    the user reported from both ends: a second failure of the same job was
    silently discarded (the card froze at one occurrence), while a new job
    failing the same way produced a fresh identical card. Keying on the failure
    itself fixes both — repeats increment a counter, and genuinely different
    failures stay separate cards.
    """
    text = (reason or "No failure reason was recorded").strip()
    # Built from parts rather than one f-string so an absent URL cannot leave a
    # dangling ", " in the summary the operator reads.
    where = ", ".join(part for part in (job_id, url) if part)
    return await record_system_incident(
        event_type=event_type,
        title="Crawl job crashed",
        summary=(
            f"{worker_type} failed{': ' + text if text else '.'}"
            + (f" (job {where})" if job_id else "")
        )[:2000],
        category="job_failure",
        entities=[e for e in (job_id, worker_type, url) if e],
        signature=crash_signature(event_type, worker_type, reason),
        job_id=job_id,
    )


async def notify_system_alert_email(
    alert_id: str, occurrence_count: int = 1, emails_sent: int = 0
) -> int:
    """Email a system alert to every active administrator.

    Rate-limited by ``should_email_occurrence``: the first occurrence always
    notifies, and after that the incident has to grow another order of
    magnitude before it is mailed again. A crash that fires a hundred times is
    one problem, not a hundred emails — and an inbox that fills with the same
    alert is an inbox whose alerts get filtered.
    """
    from app.common.config.settings import settings
    from app.storage.postgres.client import pg_client

    if not getattr(settings, "ALERT_EMAILS_ENABLED", False):
        return 0
    if not should_email_occurrence(occurrence_count, emails_sent):
        logger.info(
            "System alert %s at %sx — within rate limit, not emailing",
            alert_id, occurrence_count,
        )
        return 0
    row = await pg_client.get_alert(alert_id)
    if row is None:
        return 0
    alert = _row_to_alert(row)
    subject, body = build_alert_email(alert, getattr(settings, "UI_BASE_URL", ""))
    if alert.occurrence_count > 1:
        subject = f"[DukaScraper SYSTEM x{alert.occurrence_count}] {alert.title}"
    sent = 0
    for email in await pg_client.list_admin_emails():
        try:
            await send_alert_email(email, subject, body)
            sent += 1
        except Exception:
            logger.exception("System alert %s email delivery failed for %s", alert_id, email)
    if sent:
        # Counted per *notification*, not per recipient: one attempt that
        # reached every admin is one escalation step, and per-recipient counting
        # would let a wide admin list shorten the backoff for everyone.
        try:
            await pg_client.record_system_alert_email(alert_id)
        except Exception:
            logger.warning("Could not record email count for system alert %s", alert_id)
    return sent


async def list_alerts(
    *,
    user_id: str,
    job_ids: set[str] | None,
    unread_only: bool = False,
    minimum_severity: int = MIN_ALERT_SEVERITY,
    limit: int = 50,
    offset: int = 0,
    alert_type: str = "all",
) -> tuple[list[Alert], int]:
    """Return ``(alerts, total)`` for one user, newest first.

    ``job_ids=None`` means unrestricted (admin); an empty set means "no jobs",
    which the query treats as matching nothing rather than everything.
    """
    from app.storage.postgres.client import pg_client

    rows, total = await pg_client.list_alerts(
        user_id=user_id,
        job_ids=job_ids,
        unread_only=unread_only,
        minimum_severity=minimum_severity,
        limit=limit,
        offset=offset,
        alert_type=alert_type,
    )
    return [_row_to_alert(r) for r in rows], total


async def unread_count(user_id: str, job_ids: set[str] | None) -> dict[str, int]:
    """Unread counts split by kind; see ``count_unread_alerts`` for why."""
    from app.storage.postgres.client import pg_client

    return await pg_client.count_unread_alerts(user_id=user_id, job_ids=job_ids)


async def alert_visible_to(alert_id: str, job_ids: set[str] | None) -> bool:
    """True when the alert exists and belongs to a job in the caller's scope.

    Guards the single-alert read endpoint: without it, any authenticated user
    could clear any alert by guessing its id, because the read marker is keyed
    on the caller and would succeed for an alert they cannot see.
    """
    from app.storage.postgres.client import pg_client

    return await pg_client.alert_in_scope(alert_id, job_ids)


async def mark_read(user_id: str, alert_id: str) -> bool:
    from app.storage.postgres.client import pg_client

    return await pg_client.mark_alert_read(user_id, alert_id)


async def mark_all_read(user_id: str, job_ids: set[str] | None) -> int:
    from app.storage.postgres.client import pg_client

    return await pg_client.mark_all_alerts_read(user_id, job_ids)


def _row_to_alert(row) -> Alert:
    data = dict(row)
    entities = data.get("entities") or []
    if isinstance(entities, str):
        import json

        try:
            entities = json.loads(entities)
        except (TypeError, ValueError):
            entities = []
    created = data.get("created_at")
    created_iso = created.isoformat() if created else None
    return Alert(
        alert_id=data["alert_id"],
        job_id=data["job_id"],
        item_id=data["item_id"],
        url=data.get("url") or "",
        title=data.get("title") or "",
        category=data.get("category") or "",
        severity=int(data.get("severity") or 0),
        language=data.get("language") or "",
        summary=data.get("summary") or "",
        entities=list(entities),
        analysis_source=data.get("analysis_source") or "llm",
        llm_model=data.get("llm_model") or "",
        created_at=created_iso,
        read=bool(data.get("is_read")),
        alert_type=data.get("alert_type") or "threat",
        occurrence_count=int(data.get("occurrence_count") or 1),
        last_occurrence_at=_iso(data.get("last_occurrence_at")) or created_iso,
        resolved_at=_iso(data.get("resolved_at")),
    )


def _iso(value) -> str | None:
    if value is None:
        return None
    return value.isoformat() if hasattr(value, "isoformat") else str(value)