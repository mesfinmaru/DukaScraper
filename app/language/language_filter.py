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


def filter_language(text: str, requested_language: str) -> LanguageFilterResult:
    """Return whether text satisfies an exact language request.

    ``all`` is intentionally permissive. For a concrete request, only the
    detected language matching that request is accepted; mixed-language text
    is rejected when the detector identifies a different dominant language.
    """
    requested = (requested_language or "all").strip().lower()
    source = text or ""
    detected = detect_language_from_text(source, "unknown")

    if requested == "all":
        return LanguageFilterResult(detected, True)

    supported_languages = ETHIOPIC_LANGUAGES | {"en"}
    if requested not in supported_languages:
        return LanguageFilterResult(
            detected,
            False,
            "unsupported_language",
        )

    # The detector is language-statistical and can choose one dominant script
    # for mixed-language text. A concrete request must not accept that partial
    # result, because mixed content would otherwise leak into the result page.
    ethiopic_letters = sum(
        1 for character in source if 0x1200 <= ord(character) <= 0x139F
    )
    latin_letters = sum(
        1 for character in source if character.isascii() and character.isalpha()
    )
    if ethiopic_letters and latin_letters:
        return LanguageFilterResult(
            "unknown",
            False,
            "language_mismatch",
        )

    if detected != requested:
        return LanguageFilterResult(
            detected,
            False,
            "language_mismatch",
        )

    return LanguageFilterResult(detected, True)
