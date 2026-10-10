"""Regression tests for strict requested-language filtering."""

from app.language.language_filter import LanguageFilterResult, filter_language
from app.services.page_validation_service import PageValidationService


def test_english_request_rejects_amharic_content():
    result = filter_language("English page content with no Amharic words", "en")

    assert result == LanguageFilterResult(
        detected_language="en",
        matches=True,
        rejection_reason=None,
    )


def test_english_request_rejects_mixed_amharic_content():
    result = filter_language("This is an English page. አማርኛ ማርች የልሶ", "en")

    assert result.detected_language == "unknown"
    assert result.matches is False
    assert result.rejection_reason == "language_mismatch"


def test_amharic_request_rejects_english_content():
    result = filter_language("This is an English page with mixed language", "am")

    assert result.detected_language == "en"
    assert result.matches is False
    assert result.rejection_reason == "language_mismatch"


def test_all_language_keeps_existing_permissive_behavior():
    result = filter_language("This is an English page. አማርኛ ማርች የልሶ", "all")

    assert result.matches is True
    assert result.rejection_reason is None


def test_page_validator_discards_language_mismatch():
    english_text = "This is an English page with enough content to pass the page quality threshold. " * 10
    html = f"<html><body><p>{english_text}</p></body></html>"

    validation = PageValidationService.validate(
        "https://example.test/article",
        html,
        200,
        "am",
    )

    assert validation.status == "language_mismatch"
    assert validation.reason == "language_mismatch"
    assert validation.language == "en"
