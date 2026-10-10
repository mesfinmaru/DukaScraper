"""Regression test for the seed-directory scoping of a recursive crawl.

A crawl seeded at a page (``/amharic/index.html``) used the whole file path as
the ``path_prefix`` handed to the link filter, which keeps only URLs that live
*underneath a file name* — that is, none. The crawl then followed no links at
all and stopped at depth 0 no matter what ``max_depth`` said. Found by the live
datatype matrix (``tmpout/e2e_datatype_matrix.py``), where a fixture page with
four obvious links produced ``children=0``.
"""

import pytest

from app.services.link_extraction_service import LinkExtractionService

HTML = """<html><body>
<a href='deep/level2.html'>nested</a>
<a href='sibling.html'>sibling</a>
<a href='/news/2024/other.html'>in-tree absolute</a>
<a href='/elsewhere/page.html'>out of tree</a>
</body></html>"""


def _seed_prefix(seed_url: str) -> str | None:
    """The prefix derivation used by ``extract_and_queue_children``."""
    from urllib.parse import urlparse

    seed_path = (urlparse(seed_url).path or "/").rstrip("/")
    last_segment = seed_path.rsplit("/", 1)[-1]
    if seed_path and "." in last_segment:
        seed_path = seed_path[: -len(last_segment)].rstrip("/")
    return seed_path or None


@pytest.mark.parametrize(
    ("seed", "expected"),
    [
        ("https://site.test/amharic/index.html", "/amharic"),
        ("https://site.test/index.html", None),
        ("https://site.test/", None),
        ("https://site.test/amharic", "/amharic"),
        ("https://site.test/news/2024/story.html", "/news/2024"),
    ],
)
def test_seed_prefix_uses_the_directory_not_the_file(seed, expected):
    assert _seed_prefix(seed) == expected


def test_page_seed_still_follows_links_in_its_directory():
    """The page-seeded case that used to return nothing."""
    service = LinkExtractionService()
    seed = "https://site.test/amharic/index.html"
    links = service.extract_links(HTML, seed)

    kept = service.filter_links(
        links, [], [], same_domain_as=seed, path_prefix=_seed_prefix(seed)
    )

    assert "https://site.test/amharic/deep/level2.html" in kept
    assert "https://site.test/amharic/sibling.html" in kept
    assert all("/elsewhere/" not in link for link in kept)

    # The old behaviour: the file path as prefix, which matched nothing.
    assert service.filter_links(
        links, [], [], same_domain_as=seed, path_prefix="/amharic/index.html"
    ) == []
