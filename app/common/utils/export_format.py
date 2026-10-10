"""Choose readable, loss-aware formats for per-item exports."""

from __future__ import annotations

import csv
import io
import json
import re
from typing import Any

from bs4 import BeautifulSoup, FeatureNotFound


def extract_structured_tables(raw_html: str) -> list[dict[str, Any]]:
    """Extract headed HTML tables as consistent rows for CSV export."""
    if not raw_html or "<table" not in raw_html.lower():
        return []
    try:
        soup = BeautifulSoup(raw_html, "lxml")
    except FeatureNotFound:
        soup = BeautifulSoup(raw_html, "html.parser")

    tables: list[dict[str, Any]] = []
    for table in soup.find_all("table"):
        rows: list[tuple[bool, list[str]]] = []
        for tr in table.find_all("tr"):
            if tr.find_parent("table") is not table:
                continue
            cells = tr.find_all(["th", "td"], recursive=False)
            if not cells:
                continue
            values = [re.sub(r"\s+", " ", cell.get_text(" ", strip=True)) for cell in cells]
            rows.append((any(cell.name == "th" for cell in cells), values))

        header_index = next(
            (index for index, (has_header, values) in enumerate(rows)
             if has_header and len(values) >= 2),
            None,
        )
        if header_index is None:
            continue

        headers: list[str] = []
        for index, value in enumerate(rows[header_index][1]):
            base = value or f"column_{index + 1}"
            header = base
            suffix = 2
            while header in headers:
                header = f"{base}_{suffix}"
                suffix += 1
            headers.append(header)

        data_rows = [
            values
            for _has_header, values in rows[header_index + 1:]
            if len(values) == len(headers) and any(values)
        ]
        if not data_rows:
            continue

        caption = table.find("caption")
        tables.append({
            "title": re.sub(r"\s+", " ", caption.get_text(" ", strip=True)) if caption else "",
            "headers": headers,
            "rows": data_rows,
        })
    return tables


def table_signature(table: dict[str, Any]) -> str:
    """Stable identity for a parsed table: headers plus its first data row.

    Two workers can legitimately report the same table — the crawler reads it
    out of a frame or a paginated listing, the parser reads it out of the HTML
    it was handed — and the item must not carry it twice.
    """
    if not isinstance(table, dict):
        return ""
    headers = table.get("headers") or []
    rows = table.get("rows") or []
    first = rows[0] if rows else []
    if not isinstance(first, list):
        first = []
    return "|".join(str(value) for value in headers) + "##" + "|".join(
        str(value) for value in first
    )


def merge_structured_tables(
    primary: list[dict[str, Any]] | None,
    extra: list[dict[str, Any]] | None,
) -> list[dict[str, Any]]:
    """Union of two table lists, de-duplicated, primary order preserved."""
    merged: list[dict[str, Any]] = []
    seen: set[str] = set()
    for table in list(primary or []) + list(extra or []):
        if not isinstance(table, dict):
            continue
        signature = table_signature(table)
        if signature and signature in seen:
            continue
        if signature:
            seen.add(signature)
        merged.append(table)
    return merged


def _csv_bytes_for_tables(item: dict[str, Any]) -> bytes | None:
    tables = item.get("structured_tables")
    if not isinstance(tables, list) or not tables:
        return None
    headers = tables[0].get("headers")
    if not isinstance(headers, list) or len(headers) < 2:
        return None
    if any(table.get("headers") != headers for table in tables):
        return None

    buffer = io.StringIO(newline="")
    writer = csv.DictWriter(buffer, fieldnames=headers, extrasaction="ignore")
    writer.writeheader()
    for table in tables:
        for values in table.get("rows", []):
            if not isinstance(values, list) or len(values) != len(headers):
                return None
            writer.writerow(dict(zip(headers, values)))
    return buffer.getvalue().encode("utf-8")


def serialize_export_item(item: dict[str, Any]) -> tuple[str, bytes, str]:
    """Return exactly one export representation for an item: CSV table or JSON."""
    csv_bytes = _csv_bytes_for_tables(item)
    if csv_bytes is not None:
        return "csv", csv_bytes, "text/csv"
    return (
        "json",
        json.dumps(item, ensure_ascii=False, separators=(",", ":")).encode("utf-8"),
        "application/json",
    )