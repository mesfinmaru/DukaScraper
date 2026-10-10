import csv
import io
import json

from app.common.utils.export_format import extract_structured_tables, serialize_export_item


def test_article_content_is_compact_json():
    item = {
        "item_id": "ITEM1",
        "title": "News article",
        "extracted_text": "An article with prices mentioned in prose, not a table.",
        "structured_tables": [],
    }

    format_name, payload, content_type = serialize_export_item(item)

    assert format_name == "json"
    assert content_type == "application/json"
    assert not payload.startswith(b"\x1f\x8b")
    assert json.loads(payload) == item
    assert b": " not in payload


def test_price_table_is_exported_as_csv_rows():
    html = """
    <html><body>
      <article><p>Seasonal coffee prices</p></article>
      <table>
        <caption>Current price list</caption>
        <thead><tr><th>Product</th><th>Price</th></tr></thead>
        <tbody>
          <tr><td>Sidamo</td><td>$12.50</td></tr>
          <tr><td>Harar</td><td>$14.00</td></tr>
        </tbody>
      </table>
    </body></html>
    """
    tables = extract_structured_tables(html)
    item = {
        "job_id": "JOB1",
        "item_id": "ITEM1",
        "url": "https://example.com/prices",
        "title": "Seasonal coffee prices",
        "extracted_text": "Seasonal coffee prices",
        "structured_tables": tables,
    }

    format_name, payload, content_type = serialize_export_item(item)
    rows = list(csv.DictReader(io.StringIO(payload.decode("utf-8"))))

    assert format_name == "csv"
    assert content_type == "text/csv"
    assert not payload.startswith(b"\x1f\x8b")
    assert tables[0]["title"] == "Current price list"
    assert list(rows[0]) == ["Product", "Price"]
    assert [row["Product"] for row in rows] == ["Sidamo", "Harar"]
    assert [row["Price"] for row in rows] == ["$12.50", "$14.00"]


def test_unheaded_layout_table_stays_json():
    item = {
        "item_id": "ITEM2",
        "extracted_text": "Layout text",
        "structured_tables": extract_structured_tables(
            "<table><tr><td>Left</td><td>Right</td></tr></table>"
        ),
    }

    format_name, payload, _ = serialize_export_item(item)

    assert format_name == "json"
    assert json.loads(payload) == item