"""Regression coverage for job detail pages whose jobs have no parsed items yet."""

from __future__ import annotations

from app.api.routes import articles


async def test_paused_job_with_no_items_returns_empty_result(monkeypatch):
    """A paused job is valid even when no work has produced parsed items."""

    async def allow_access(job_id, user):
        return None

    monkeypatch.setattr(articles, "_require_job_access", allow_access)

    async def get_items(job_id):
        assert job_id == "JOB_PAUSED"
        return []

    monkeypatch.setattr(articles.pg_client, "get_parsed_items_by_job", get_items)

    result = await articles.get_articles_for_job(
        "JOB_PAUSED", user={"user_id": "user-1", "role": "user"}
    )

    assert result == {
        "job_id": "JOB_PAUSED",
        "total": 0,
        "items": [],
    }
