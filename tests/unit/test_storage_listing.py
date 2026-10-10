import io
import gzip
import json
import zipfile
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from app.api.routes import storage


class FakeObjects:
    def __init__(self, objects):
        self.objects = objects

    def list_objects(self, bucket_name, recursive):
        return self.objects


@pytest.mark.asyncio
async def test_storage_listing_sorts_recent_and_oldest_with_exact_total(monkeypatch):
    older = datetime(2026, 1, 1, tzinfo=timezone.utc)
    newer = datetime(2026, 1, 2, tzinfo=timezone.utc)
    objects = [
        SimpleNamespace(object_name="site/old.json", last_modified=older, size=10),
        SimpleNamespace(object_name="site/new.json", last_modified=newer, size=20),
    ]
    monkeypatch.setattr(storage.minio_client.client, "list_objects", lambda *args, **kwargs: objects)
    async def allow_all(user):
        return None
    monkeypatch.setattr(storage, "_allowed_job_ids", allow_all)

    recent = await storage.list_storage_items("parsed", limit=200, offset=0, sort_order="recent")
    oldest = await storage.list_storage_items("parsed", limit=200, offset=0, sort_order="oldest")

    assert [item["object_name"] for item in recent["items"]] == ["site/new.json", "site/old.json"]
    assert [item["object_name"] for item in oldest["items"]] == ["site/old.json", "site/new.json"]
    assert recent["total"] == 2
    assert oldest["total"] == 2


@pytest.mark.asyncio
async def test_storage_listing_handles_missing_timestamps(monkeypatch):
    objects = [
        SimpleNamespace(object_name="site/unknown.json", last_modified=None, size=10),
        SimpleNamespace(object_name="site/new.json", last_modified=datetime(2026, 1, 2, tzinfo=timezone.utc), size=20),
    ]
    monkeypatch.setattr(storage.minio_client.client, "list_objects", lambda *args, **kwargs: objects)
    async def allow_all(user):
        return None
    monkeypatch.setattr(storage, "_allowed_job_ids", allow_all)

    result = await storage.list_storage_items("parsed", limit=200, offset=0, sort_order="recent")

    assert result["total"] == 2
    assert [item["object_name"] for item in result["items"]] == ["site/new.json", "site/unknown.json"]


def _object(name, size=10, modified=None):
    return SimpleNamespace(object_name=name, size=size, last_modified=modified)


def _patch_bucket(monkeypatch, objects):
    monkeypatch.setattr(
        storage.minio_client.client, "list_objects", lambda *args, **kwargs: objects
    )

    async def allow_all(user):
        return None

    monkeypatch.setattr(storage, "_allowed_job_ids", allow_all)


@pytest.mark.asyncio
async def test_llm_context_is_hidden_unless_requested(monkeypatch):
    # One parsed article plus its audit snapshot: the snapshot is the noise that
    # doubled the listing, so it must not appear by default.
    _patch_bucket(
        monkeypatch,
        [
            _object("site/JOB1/ITEM1.json"),
            _object("site/JOB1/ITEM1_llm_context.json"),
        ],
    )

    default = await storage.list_storage_items("parsed", limit=200, offset=0)
    assert [item["object_name"] for item in default["items"]] == ["site/JOB1/ITEM1.json"]
    assert default["total"] == 1

    with_context = await storage.list_storage_items(
        "parsed", limit=200, offset=0, include_context=True
    )
    assert with_context["total"] == 2


@pytest.mark.asyncio
async def test_parsed_listing_excludes_raw_and_text_formats(monkeypatch):
    _patch_bucket(
        monkeypatch,
        [
            _object("site/JOB00000001/ITEM00000001.json"),
            _object("site/JOB00000001/ITEM00000002.csv"),
            _object("site/JOB00000001/ITEM00000003.html"),
            _object("site/JOB00000001/ITEM00000004.txt"),
        ],
    )

    result = await storage.list_storage_items("parsed", limit=200, offset=0)

    assert {item["object_name"] for item in result["items"]} == {
        "site/JOB00000001/ITEM00000001.json",
        "site/JOB00000001/ITEM00000002.csv",
    }
    assert result["total"] == 2


@pytest.mark.asyncio
async def test_browse_groups_into_site_then_job_then_item(monkeypatch):
    older = datetime(2026, 1, 1, tzinfo=timezone.utc)
    newer = datetime(2026, 1, 2, tzinfo=timezone.utc)
    _patch_bucket(
        monkeypatch,
        [
            _object("bbc.com/JOB00000001/ITEM00000001.csv.gz", size=100, modified=older),
            _object("bbc.com/JOB00000001/ITEM00000002.csv.gz", size=200, modified=newer),
            _object("bbc.com/JOB00000002/ITEM00000003.csv.gz", size=50),
            _object("cnn.com/JOB00000003/ITEM00000004.csv.gz", size=25),
        ],
    )

    # Root: one folder per site, each carrying its object count and total size.
    root = await storage.browse_storage_items("exports")
    assert [f["name"] for f in root["folders"]] == ["bbc.com", "cnn.com"]
    bbc = next(f for f in root["folders"] if f["name"] == "bbc.com")
    assert bbc["count"] == 3
    assert bbc["size_bytes"] == 350
    assert bbc["last_modified"] == newer.isoformat()
    assert root["total_files"] == 4

    # Into bbc.com: one folder per job, and the item files only appear a level
    # further down.
    site_level = await storage.browse_storage_items("exports", prefix="bbc.com/")
    assert [f["name"] for f in site_level["folders"]] == ["JOB00000001", "JOB00000002"]
    assert site_level["total_files"] == 3

    job_level = await storage.browse_storage_items("exports", prefix="bbc.com/JOB00000001/")
    assert job_level["total_folders"] == 0
    assert [f["name"] for f in job_level["files"]] == ["ITEM00000001.csv.gz", "ITEM00000002.csv.gz"]
    assert job_level["files"][0]["object_name"] == "bbc.com/JOB00000001/ITEM00000001.csv.gz"


@pytest.mark.asyncio
async def test_browse_keeps_single_job_as_a_folder(monkeypatch):
    _patch_bucket(
        monkeypatch,
        [_object("bbc.com/JOB00000001/ITEM00000001.csv.gz", size=100)],
    )

    site_level = await storage.browse_storage_items("exports", prefix="bbc.com/")

    assert [folder["name"] for folder in site_level["folders"]] == ["JOB00000001"]
    assert site_level["files"] == []


@pytest.mark.asyncio
async def test_browse_virtualizes_legacy_export_under_owning_job(monkeypatch):
    object_name = "bbc.com/ITEM00000001.csv.gz"
    _patch_bucket(monkeypatch, [_object(object_name, size=100)])

    class FakePool:
        async def fetch(self, _query, item_ids):
            assert item_ids == ["ITEM00000001"]
            return [{"item_id": "ITEM00000001", "job_id": "JOB00000001"}]

    monkeypatch.setattr(storage.pg_client, "system_pool", FakePool(), raising=False)

    site_level = await storage.browse_storage_items("exports", prefix="bbc.com/")
    job_level = await storage.browse_storage_items(
        "exports", prefix="bbc.com/JOB00000001/"
    )

    assert [folder["name"] for folder in site_level["folders"]] == ["JOB00000001"]
    assert site_level["files"] == []
    assert [file["object_name"] for file in job_level["files"]] == [object_name]


@pytest.mark.asyncio
async def test_object_listing_cache_avoids_repeating_minio_scan(monkeypatch):
    calls = 0

    def list_objects(bucket, prefix="", recursive=True):
        nonlocal calls
        calls += 1
        return [_object(f"{bucket}/ITEM1.json")]

    monkeypatch.setattr(storage.minio_client.client, "list_objects", list_objects)

    first = await storage._list_objects("cache-test-bucket")
    second = await storage._list_objects("cache-test-bucket")

    assert len(first) == len(second) == 1
    assert calls == 1


def test_export_download_raw_preserves_gzip_and_csv_unpacks_it():
    source = b"item_id,title\nITEM1,Example\n"
    compressed = gzip.compress(source)

    raw_name, _, raw_data = storage._convert_object(
        "bbc.com/JOB00000001/ITEM00000001.csv.gz", compressed, "raw"
    )
    csv_name, _, csv_data = storage._convert_object(
        "bbc.com/JOB00000001/ITEM00000001.csv.gz", compressed, "csv"
    )
    json_name, _, json_data = storage._convert_object(
        "bbc.com/JOB00000001/ITEM00000001.csv.gz", compressed, "json"
    )

    assert raw_name == "ITEM00000001.csv.gz"
    assert raw_data == compressed
    assert csv_name == "ITEM00000001.csv"
    assert csv_data == source
    assert json_name == "ITEM00000001.json"
    assert json.loads(json_data) == [{"item_id": "ITEM1", "title": "Example"}]


def test_json_gzip_export_is_readable_by_storage_converters():
    parsed = {
        "job_id": "JOB00000001",
        "item_id": "ITEM00000001",
        "title": "Story",
        "extracted_text": "Story body",
        "structured_tables": [],
    }
    name = "bbc.com/JOB00000001/ITEM00000001.json.gz"
    compressed = gzip.compress(json.dumps(parsed).encode("utf-8"))

    raw_name, _, raw_bytes = storage._convert_object(name, compressed, "raw")
    json_name, _, json_bytes = storage._convert_object(name, compressed, "json")
    txt_name, _, txt_bytes = storage._convert_object(name, compressed, "txt")

    assert raw_name == "ITEM00000001.json.gz"
    assert raw_bytes == compressed
    assert json_name == "ITEM00000001.json"
    assert json.loads(json_bytes) == parsed
    assert txt_name == "ITEM00000001.txt"
    assert txt_bytes.decode("utf-8") == "Story body"


@pytest.mark.asyncio
async def test_bulk_download_expands_selected_job_folder(monkeypatch):
    object_name = "bbc.com/JOB00000001/ITEM00000001.csv.gz"
    source = b"item_id,title\nITEM1,Example\n"
    compressed = gzip.compress(source)
    monkeypatch.setattr(
        storage.minio_client.client,
        "list_objects",
        lambda bucket, prefix, recursive: [_object(object_name)]
        if prefix == "bbc.com/JOB00000001/"
        else [],
    )
    monkeypatch.setattr(storage, "_read_object", lambda bucket, name: compressed)

    response = await storage.download_many_objects(
        "exports",
        storage.DownloadManyRequest(
            prefixes=["bbc.com/JOB00000001/"], format="csv"
        ),
        user={"role": "admin"},
    )

    with zipfile.ZipFile(io.BytesIO(response.body)) as archive:
        assert archive.namelist() == ["bbc.com/JOB00000001/ITEM00000001.csv"]
        assert archive.read(archive.namelist()[0]) == source


@pytest.mark.asyncio
async def test_job_folder_zip_compresses_uncompressed_json_items(monkeypatch):
    object_name = "bbc.com/JOB00000001/ITEM00000001.json"
    payload = b'{"item_id":"ITEM00000001","extracted_text":"Article"}'
    monkeypatch.setattr(
        storage.minio_client.client,
        "list_objects",
        lambda bucket, prefix, recursive: [_object(object_name)]
        if prefix == "bbc.com/JOB00000001/"
        else [],
    )
    monkeypatch.setattr(storage, "_read_object", lambda bucket, name: payload)

    response = await storage.download_many_objects(
        "exports",
        storage.DownloadManyRequest(prefixes=["bbc.com/JOB00000001/"], format="raw"),
        user={"role": "admin"},
    )

    with zipfile.ZipFile(io.BytesIO(response.body)) as archive:
        info = archive.getinfo(object_name)
        assert info.compress_type == zipfile.ZIP_DEFLATED
        assert archive.read(object_name) == payload


def test_folder_only_download_request_passes_api_validation(monkeypatch):
    from fastapi.testclient import TestClient
    from app.main import app

    object_name = "bbc.com/JOB00000001/ITEM00000001.csv.gz"
    monkeypatch.setattr(
        storage.minio_client.client,
        "list_objects",
        lambda bucket, prefix="", recursive=True: [_object(object_name)]
        if prefix == "bbc.com/JOB00000001/"
        else [],
    )
    monkeypatch.setattr(storage, "_read_object", lambda bucket, name: b"raw export")

    async def admin_user():
        return {"role": "admin", "user_id": "USR00001"}

    app.dependency_overrides[storage.get_current_user_flexible] = admin_user
    try:
        response = TestClient(app, raise_server_exceptions=False).post(
            "/api/v1/storage/exports/download-many",
            json={
                "names": [],
                "prefixes": ["bbc.com/JOB00000001/"],
                "format": "raw",
            },
        )
    finally:
        app.dependency_overrides.pop(storage.get_current_user_flexible, None)

    assert response.status_code == 200
    assert response.headers["content-disposition"] == (
        'attachment; filename="duka-exported_bbc.com_JOB00000001.zip"'
    )


@pytest.mark.asyncio
async def test_single_storage_download_sets_canonical_raw_filename(monkeypatch):
    monkeypatch.setattr(storage, "_read_object", lambda bucket, name: b"original")

    response = await storage.download_storage_object(
        "raw",
        "www.example.com/JOB1791534636989/ITEM1791534637001.html",
        user={"role": "admin"},
    )

    assert response.headers["content-disposition"] == (
        'attachment; filename="duka-raw_www.example.com_ITEM1791534637001.html"'
    )


@pytest.mark.asyncio
async def test_bulk_download_expands_virtual_legacy_job_folder(monkeypatch):
    object_name = "bbc.com/ITEM00000001.csv.gz"
    source = b"item_id,title\nITEM1,Example\n"
    compressed = gzip.compress(source)

    def list_objects(bucket, prefix, recursive):
        if prefix == "bbc.com/":
            return [_object(object_name)]
        return []

    class FakePool:
        async def fetch(self, _query, item_ids):
            assert item_ids == ["ITEM00000001"]
            return [{"item_id": "ITEM00000001", "job_id": "JOB00000001"}]

    monkeypatch.setattr(storage.minio_client.client, "list_objects", list_objects)
    monkeypatch.setattr(storage.pg_client, "system_pool", FakePool(), raising=False)
    monkeypatch.setattr(storage, "_read_object", lambda bucket, name: compressed)

    response = await storage.download_many_objects(
        "exports",
        storage.DownloadManyRequest(
            prefixes=["bbc.com/JOB00000001/"], format="csv"
        ),
        user={"role": "admin"},
    )

    with zipfile.ZipFile(io.BytesIO(response.body)) as archive:
        assert archive.namelist() == ["bbc.com/JOB00000001/ITEM00000001.csv"]
        assert archive.read(archive.namelist()[0]) == source


@pytest.mark.asyncio
async def test_legacy_export_download_checks_owning_job_access(monkeypatch):
    class FakePool:
        async def fetchrow(self, _query, item_id):
            assert item_id == "ITEM00000001"
            return {"job_id": "JOB00000001"}

    monkeypatch.setattr(storage.pg_client, "system_pool", FakePool(), raising=False)
    get_owners = AsyncMock(return_value={"JOB00000001": "USR00001"})
    monkeypatch.setattr(storage.pg_client, "get_job_owners", get_owners)

    await storage._ensure_object_access(
        "bbc.com/ITEM00000001.csv.gz",
        {"role": "user", "user_id": "USR00001"},
    )

    get_owners.assert_awaited_once_with(["JOB00000001"])


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("bucket", "name", "output_name", "expected"),
    [
        (
            "raw",
            "www.example.com/JOB1791534636989/ITEM1791534637001.html",
            None,
            "duka-raw_www.example.com_ITEM1791534637001.html",
        ),
        (
            "parsed",
            "www.example.com/JOB1791534636989/ITEM1791534637001.json",
            None,
            "duka-parsed_www.example.com_ITEM1791534637001.json",
        ),
        (
            "exports",
            "www.example.com/JOB1791534636989/ITEM1791534637001.csv.gz",
            None,
            "duka-exported_www.example.com_JOB1791534636989_ITEM1791534637001.csv.gz",
        ),
    ],
)
async def test_single_download_filenames_follow_bucket_convention(
    monkeypatch, bucket, name, output_name, expected
):
    filename = await storage._download_filename(bucket, name, output_name)
    assert filename == expected


@pytest.mark.asyncio
async def test_bulk_download_filename_uses_site_and_item(monkeypatch):
    filename = await storage._bulk_download_filename(
        "raw",
        ["www.example.com/JOB1791534636989/ITEM1791534637001.html"],
    )
    assert filename == "duka-raw_www.example.com_ITEM1791534637001.zip"


@pytest.mark.asyncio
async def test_export_folder_zip_uses_site_and_job_filename():
    filename = await storage._bulk_download_filename(
        "exports",
        ["www.example.com/JOB1791534636989/ITEM1791534637001.csv.gz"],
    )
    assert filename == "duka-exported_www.example.com_JOB1791534636989.zip"
