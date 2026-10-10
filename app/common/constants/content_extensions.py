"""Single source of truth for which URL extensions are fetchable content.

Kept dependency-free (no httpx/kafka/db imports) so both
``app.services.link_extraction_service`` (the crawl front door) and
``app.services.content_ingestion_service`` (the conversion gate) can import it
without pulling in heavyweight modules or creating an import cycle.

HTML, PDF, DOCX/ODT and audio are fetchable. Images, scripts, archives,
executables, video and fonts are not. Audio is fetchable but is handed off for
transcription rather than converted inline.

Also home to the crawl *datatype* (the UI's "Content type" selector): a user
who picks ``audio`` wants an audio-only crawl, not an ordinary page crawl whose
selection was silently ignored. ``datatype_matches_url`` is the predicate the
crawl front door and the recursive link filter share so a restricted crawl
only follows links of the requested type.
"""

from urllib.parse import urlparse

HTML_EXTENSIONS = {
    "", ".html", ".htm", ".xhtml", ".shtml", ".php", ".asp", ".aspx", ".jsp", ".cgi",
}
PDF_EXTENSIONS = {".pdf"}
DOCX_EXTENSIONS = {".docx", ".doc", ".odt", ".rtf"}
AUDIO_EXTENSIONS = {
    ".mp3", ".wav", ".m4a", ".flac", ".ogg", ".oga", ".opus", ".aac", ".weba", ".wma",
}

#: Everything that is NOT an article-bearing payload.
NON_CONTENT_EXTENSIONS = {
    # images
    ".png", ".jpg", ".jpeg", ".gif", ".svg", ".webp", ".ico", ".bmp",
    ".tiff", ".avif", ".heic", ".heif",
    # markup-adjacent / code
    ".css", ".js", ".json", ".map", ".wasm", ".xml", ".rss",
    # archives
    ".zip", ".rar", ".7z", ".tar", ".gz", ".tgz", ".bz2", ".xz",
    # executables
    ".exe", ".msi", ".dll", ".bin", ".apk", ".dmg", ".iso", ".torrent",
    # video
    ".mp4", ".avi", ".mov", ".mkv", ".webm", ".m4v",
    # fonts
    ".woff", ".woff2", ".ttf", ".eot", ".otf",
}

#: Extensions whose payload can be turned into text or handed off for transcription.
FETCHABLE_EXTENSIONS = (
    HTML_EXTENSIONS | PDF_EXTENSIONS | DOCX_EXTENSIONS | AUDIO_EXTENSIONS
)

#: The content types a crawl may request (mirrors the UI selector and the
#: ``datatype`` field on CrawlRequest/SearchRequest).
CRAWL_DATATYPES = ("all", "html", "pdf", "document", "audio")

#: Extensions that satisfy each non-"all" datatype. "document" is the UI label
#: for Word/OpenDocument files, i.e. DOCX_EXTENSIONS.
DATATYPE_EXTENSIONS: dict[str, set[str]] = {
    "html": HTML_EXTENSIONS,
    "pdf": PDF_EXTENSIONS,
    "document": DOCX_EXTENSIONS,
    "audio": AUDIO_EXTENSIONS,
}


def datatype_matches_url(url: str, datatype: str | None) -> bool:
    """True when *url* looks like the kind of content *datatype* asked for.

    ``all`` (or an unrecognised value) accepts everything, which is the
    historical behaviour. A specific type is restrictive: only URLs whose path
    ends in one of that type's extensions pass. HTML is the exception - it has
    no single extension - so it accepts anything that is not an explicit
    PDF/DOCX/audio file.
    """
    dt = (datatype or "all").lower()
    if dt == "all":
        return True
    allowed = DATATYPE_EXTENSIONS.get(dt)
    if allowed is None:
        return True
    path = (urlparse(url).path or "").lower()
    if dt == "html":
        others = PDF_EXTENSIONS | DOCX_EXTENSIONS | AUDIO_EXTENSIONS
        return not any(path.endswith(ext) for ext in others)
    return any(path.endswith(ext) for ext in allowed)
