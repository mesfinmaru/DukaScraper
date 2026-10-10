"""Regression coverage for semantic-search relevance and result sizing."""

from __future__ import annotations

from app.api.routes import articles


async def test_keyword_search_returns_offset_and_has_more(monkeypatch):
    class _SearchClient:
        async def search(self, **kwargs):
            assert kwargs["from_"] == 1
            assert kwargs["size"] == 1
            return {
                "hits": {
                    "total": {"value": 3},
                    "hits": [{"_source": {"item_id": "ITEM-2"}}],
                }
            }

    monkeypatch.setattr(
        articles,
        "es_client",
        type("Client", (), {"client": _SearchClient()})(),
    )

    async def visible_job_ids(user):
        return {"JOB-1"}

    monkeypatch.setattr(articles, "visible_job_ids", visible_job_ids)

    result = await articles.search_articles(
        q="inflation",
        size=1,
        offset=1,
        user={"user_id": "user-1", "role": "user"},
    )

    assert result["offset"] == 1
    assert result["has_more"] is True
    assert result["results"] == [{"item_id": "ITEM-2"}]


class _FakeResponse:
    def __init__(self, *, status_code=200, payload=None):
        self.status_code = status_code
        self._payload = payload or {}

    def json(self):
        return self._payload


class _FakeAsyncClient:
    """Return a canned embedding and vector response for the route."""

    def __init__(self, response):
        self.response = response
        self.requests = []

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        return False

    async def post(self, url, json):
        self.requests.append((url, json))
        if "/api/embed" in url:
            return _FakeResponse(payload={"embeddings": [[0.1, 0.2, 0.3]]})
        return _FakeResponse(
            payload={
                "result": [
                    {
                        "score": 0.54,
                        "payload": {
                            "item_id": "GENERIC",
                            "job_id": "JOB-1",
                            "title": "Generic snapshot",
                            "url": "https://example.test/generic",
                            "language": "en",
                            "category": "other",
                            "text_summary": "A generic snapshot of the news homepage with navigation links and headlines across various topics.",
                        },
                    },
                    {
                        "score": 0.74,
                        "payload": {
                            "item_id": "STRONG",
                            "job_id": "JOB-1",
                            "title": "Strong article",
                            "url": "https://example.test/strong",
                            "language": "en",
                            "category": "other",
                            "text_summary": "Directly related article with the requested topic.",
                        },
                    },
                ]
            }
        )


async def test_semantic_search_excludes_weak_matches_and_honors_requested_size(monkeypatch):
    """Only clearly relevant results should fill the selected result count."""
    client = _FakeAsyncClient(None)
    monkeypatch.setattr(articles.httpx, "AsyncClient", lambda **kwargs: client)

    async def visible_job_ids(user):
        return {"JOB-1"}

    monkeypatch.setattr(articles, "visible_job_ids", visible_job_ids)

    result = await articles.semantic_search_articles(
        q="directly related article",
        user={"user_id": "user-1", "role": "user"},
        size=1,
    )

    vector_request = next(request for request in client.requests if "/points/search" in request[0])
    assert vector_request[1]["limit"] == 3
    assert result["total"] == 1
    assert result["understood"] is True
    assert [item["item_id"] for item in result["results"]] == ["STRONG"]


async def test_semantic_search_keeps_multilingual_story_with_generic_score(monkeypatch):
    """Amharic BBC stories must not be rejected solely because the query is English."""
    class _MultilingualClient:
        async def __aenter__(self):
            return self

        async def __aexit__(self, exc_type, exc, tb):
            return False

        async def post(self, url, json):
            if "/api/embed" in url:
                return _FakeResponse(payload={"embeddings": [[0.1]]})
            return _FakeResponse(
                payload={
                    "result": [
                        {
                            "score": 0.55,
                            "payload": {
                                "item_id": "BBC-ETHIOPIA",
                                "job_id": "JOB-1",
                                "title": "Ethiopian news",
                                "url": "https://www.bbc.com/amharic/articles/example",
                                "language": "am",
                                "category": "other",
                                "text_summary": "ኢራን የአሜሪካ የኑርስባን ጦርነት የአማርኛ የኵረስሰተ ዜመት ተከትሎ የተፈጠሩ ስጋቶች.",
                            },
                        }
                    ]
                }
            )

    monkeypatch.setattr(articles.httpx, "AsyncClient", lambda **kwargs: _MultilingualClient())

    async def visible_job_ids(user):
        return {"JOB-1"}

    monkeypatch.setattr(articles, "visible_job_ids", visible_job_ids)

    result = await articles.semantic_search_articles(
        q="ethiopia news",
        user={"user_id": "user-1", "role": "user"},
        size=10,
    )

    assert result["total"] == 1
    assert result["results"][0]["item_id"] == "BBC-ETHIOPIA"
    assert result["results"][0]["job_id"] == "JOB-1"
    assert result["results"][0]["full_content_url"] == "/jobs/JOB-1/articles?itemId=BBC-ETHIOPIA"


async def test_single_word_semantic_query_uses_actual_vector_score(monkeypatch):
    """A one-word semantic query must not receive a fabricated 100% score."""
    client = _FakeAsyncClient(None)
    monkeypatch.setattr(articles.httpx, "AsyncClient", lambda **kwargs: client)

    async def visible_job_ids(user):
        return {"JOB-1"}

    monkeypatch.setattr(articles, "visible_job_ids", visible_job_ids)

    result = await articles.semantic_search_articles(
        q="inflation",
        user={"user_id": "user-1", "role": "user"},
        size=10,
    )

    assert result["mode"] == "semantic"
    assert any("/api/embed" in url for url, _ in client.requests)
    assert any("/points/search" in url for url, _ in client.requests)
    assert result["results"][0]["score"] == 0.74
    assert result["results"][0]["score"] != 1.0


async def test_semantic_search_supports_500_results(monkeypatch):
    client = _FakeAsyncClient(None)
    monkeypatch.setattr(articles.httpx, "AsyncClient", lambda **kwargs: client)

    async def visible_job_ids(user):
        return {"JOB-1"}

    monkeypatch.setattr(articles, "visible_job_ids", visible_job_ids)

    await articles.semantic_search_articles(
        q="inflation rates",
        user={"user_id": "user-1", "role": "user"},
        size=500,
    )

    vector_request = next(request for request in client.requests if "/points/search" in request[0])
    assert vector_request[1]["limit"] == 500 * articles.SEMANTIC_OVERFETCH


async def test_semantic_search_rejects_single_character_as_not_understood(monkeypatch):
    class _NoEmbeddingClient:
        async def __aenter__(self):
            return self

        async def __aexit__(self, exc_type, exc, tb):
            return False

        async def post(self, url, json):
            raise AssertionError("Too-short semantic queries must not be embedded")

    monkeypatch.setattr(articles.httpx, "AsyncClient", lambda **kwargs: _NoEmbeddingClient())

    result = await articles.semantic_search_articles(
        q="j",
        user={"user_id": "user-1", "role": "user"},
        size=50,
    )

    assert result["understood"] is False
    assert result["total"] == 0
    assert result["results"] == []
    assert result["has_more"] is False


async def test_semantic_search_prioritizes_query_language_without_dropping_other_language(monkeypatch):
    class _LanguageClient:
        def __init__(self):
            self.search_filters = []

        async def __aenter__(self):
            return self

        async def __aexit__(self, exc_type, exc, tb):
            return False

        async def post(self, url, json):
            if "/api/embed" in url:
                return _FakeResponse(payload={"embeddings": [[0.1]]})
            self.search_filters.append(json["filter"])
            if any(
                condition.get("key") == "language"
                for condition in json["filter"]["must"]
            ):
                results = [{
                    "score": 0.58,
                    "payload": {
                        "item_id": "AMHARIC",
                        "job_id": "JOB-2",
                        "language": "am",
                        "text_summary": "የኑሮ ውድነት እና የዋጋ ግሽበት።",
                    },
                }]
            else:
                results = [{
                    "score": 0.91,
                    "payload": {
                        "item_id": "ENGLISH",
                        "job_id": "JOB-1",
                        "language": "en",
                        "text_summary": "English article about living costs.",
                    },
                }]
            return _FakeResponse(payload={
                "result": results
            })

    client = _LanguageClient()
    monkeypatch.setattr(articles.httpx, "AsyncClient", lambda **kwargs: client)

    async def visible_job_ids(user):
        return {"JOB-1", "JOB-2"}

    monkeypatch.setattr(articles, "visible_job_ids", visible_job_ids)

    result = await articles.semantic_search_articles(
        q="ዋጋ መጨመር",
        user={"user_id": "user-1", "role": "user"},
        size=1,
    )

    assert [item["item_id"] for item in result["results"]] == ["AMHARIC"]
    assert result["has_more"] is True
    assert any(
        condition.get("key") == "language"
        for search_filter in client.search_filters
        for condition in search_filter["must"]
    )
    assert any(
        condition.get("key") == "language"
        for search_filter in client.search_filters
        for condition in search_filter["must_not"]
    )

    next_page = await articles.semantic_search_articles(
        q="ዋጋ መጨመር",
        user={"user_id": "user-1", "role": "user"},
        size=1,
        offset=1,
    )
    assert [item["item_id"] for item in next_page["results"]] == ["ENGLISH"]


async def test_semantic_search_returns_no_results_below_strict_threshold(monkeypatch):
    """A query with no clearly related candidates must not return noise."""
    class _OnlyWeakClient:
        async def __aenter__(self):
            return self

        async def __aexit__(self, exc_type, exc, tb):
            return False

        async def post(self, url, json):
            if "/api/embed" in url:
                return _FakeResponse(payload={"embeddings": [[0.1]]})
            return _FakeResponse(
                payload={
                    "result": [
                        {
                            "score": 0.69,
                            "payload": {
                                "item_id": "WEAK",
                                "job_id": "JOB-1",
                                "title": "Weak article",
                                "url": "https://example.test/weak",
                                "language": "en",
                                "category": "other",
                                "text_summary": "A generic snapshot of the news homepage with navigation links and headlines across various topics.",
                            },
                        }
                    ]
                }
            )

    monkeypatch.setattr(articles.httpx, "AsyncClient", lambda **kwargs: _OnlyWeakClient())

    async def visible_job_ids(user):
        return {"JOB-1"}

    monkeypatch.setattr(articles, "visible_job_ids", visible_job_ids)

    result = await articles.semantic_search_articles(
        q="directly related article",
        user={"user_id": "user-1", "role": "user"},
        size=10,
    )

    assert result["total"] == 0
    assert result["understood"] is False
    assert result["results"] == []
