"""Strict language filtering shared by crawl and transcription workers."""

from __future__ import annotations

from dataclasses import dataclass

from app.language.language_detection.detector import (
    ETHIOPIC_LANGUAGES,
    detect_language_from_text,
)


@dataclass(frozen=True)
class LanguageFilterResult:
    """Detected language and whether the content matches the requested language."""

    detected_language: str
    matches: bool
    rejection_reason: str | None = None


#: Values the pipeline uses to mean "the caller did not ask for a language".
#: They are not requests the content can fail. "unknown" is passed by workers
#: that derive the request from an unset job field; treating it as a concrete
#: request rejected every page as `unsupported_language` — measured on a depth-1
#: crawl of scrapingcourse.com (homepage and /javascript-rendering dropped) and
#: on a dark-web target whose only fetched page was dropped with
#: `requested=unknown, detected=en, reason=unsupported_language`.
_NO_LANGUAGE_REQUEST: frozenset[str] = frozenset({"", "all", "any", "auto", "unknown"})


def filter_language(text: str, requested_language: str) -> LanguageFilterResult:
    """Return whether text satisfies an exact language request.

    ``all`` is intentionally permissive. For a concrete request, only the
    detected language matching that request is accepted; mixed-language text
    is rejected when the detector identifies a different dominant language.
    """
    requested = (requested_language or "all").strip().lower()
    source = text or ""
    detected = detect_language_from_text(source, "unknown")

    if requested in _NO_LANGUAGE_REQUEST:
        return LanguageFilterResult(detected, True)

    supported_languages = ETHIOPIC_LANGUAGES | {"en"}
    if requested not in supported_languages:
        return LanguageFilterResult(
            detected,
            False,
            "unsupported_language",
        )

    # Navigation, dates, and names can add a few Latin letters to an otherwise
    # Amharic page. Reject genuinely mixed pages, but allow a clear script majority.
    ethiopic_letters = sum(
        1 for character in source if 0x1200 <= ord(character) <= 0x139F
    )
    latin_letters = sum(
        1 for character in source if character.isascii() and character.isalpha()
    )
    if ethiopic_letters and latin_letters:
        requested_script_letters = (
            ethiopic_letters if requested == "am" else latin_letters
        )
        script_ratio = requested_script_letters / (ethiopic_letters + latin_letters)
        if script_ratio < 0.80:
            return LanguageFilterResult("unknown", False, "language_mismatch")

    if detected != requested:
        return LanguageFilterResult(
            detected,
            False,
            "language_mismatch",
        )

    return LanguageFilterResult(detected, True)
