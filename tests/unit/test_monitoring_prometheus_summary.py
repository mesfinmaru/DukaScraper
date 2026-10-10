"""Latency percentiles in the /monitoring/prometheus summary must stay finite.

Regression: the API's histogram tops out at a 10s finite bound, and slow
requests (Prometheus scrapes, Grafana dashboards proxied through the API) fall
into the ``+Inf`` bucket. When every observation for a route landed there, the
percentile search returned ``inf``, and Starlette's JSONResponse - which
serialises with ``allow_nan=False`` - raised, so GET /monitoring/prometheus
returned 500 on every poll of the Monitoring page.
"""

import json
import math

import pytest

from app.api.routes.monitoring import _histogram_percentiles
from app.api.routes import monitoring as monitoring_routes

#: Cumulative counts as Prometheus reports them: the app's own bucket bounds
#: followed by the +Inf catch-all, all counts still zero.
EMPTY_BUCKETS = [(le, 0.0) for le in
                 (0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0)]
EMPTY_BUCKETS.append((float("inf"), 0.0))


def _buckets(cumulative_by_bound: dict[float, float]) -> list[tuple[float, float]]:
    """Build a bucket list, filling the bounds the test did not name with 0."""
    last = 0.0
    out = []
    for le, _ in EMPTY_BUCKETS:
        last = cumulative_by_bound.get(le, last)
        out.append((le, last))
    return out


class TestHistogramPercentiles:
    def test_no_buckets(self):
        assert _histogram_percentiles([], 0) == {}

    def test_zero_total(self):
        assert _histogram_percentiles(EMPTY_BUCKETS, 0) == {}

    def test_picks_first_bucket_reaching_target(self):
        # 100 requests: 90 at <=0.1s, 100 at <=1.0s. p50/p90 land on 0.1,
        # p95/p99 have to reach the 1.0 bucket.
        buckets = _buckets({0.1: 90, 1.0: 100})
        assert _histogram_percentiles(buckets, 100) == {50: 0.1, 90: 0.1, 95: 1.0, 99: 1.0}

    def test_observations_above_top_bucket_report_the_bound(self):
        """The bug: one 30s request puts every percentile in the +Inf bucket."""
        buckets = _buckets({float("inf"): 1})
        result = _histogram_percentiles(buckets, 1)
        # Falls back to the largest finite bound rather than inf.
        assert result == {50: 10.0, 90: 10.0, 95: 10.0, 99: 10.0}

    def test_partly_above_top_bucket(self):
        # 50 fast (<=0.1s), 50 slow (all in +Inf). p50 resolves at 0.1; the
        # upper percentiles exceed every finite bucket.
        buckets = _buckets({0.1: 50, float("inf"): 100})
        assert _histogram_percentiles(buckets, 100) == {
            50: 0.1,
            90: 10.0,
            95: 10.0,
            99: 10.0,
        }

    def test_never_returns_a_non_finite_value(self):
        """Whatever the distribution, nothing may be inf or NaN."""
        cases = [
            _buckets({}),
            _buckets({float("inf"): 1}),
            _buckets({0.005: 1, float("inf"): 7}),
            _buckets({10.0: 3, float("inf"): 4}),
        ]
        for buckets in cases:
            total = max((c for _, c in buckets), default=0.0)
            for value in _histogram_percentiles(buckets, total).values():
                assert math.isfinite(value), f"non-finite percentile {value}"

    def test_result_is_json_serialisable(self):
        """What Starlette actually does: serialise with allow_nan=False."""
        buckets = _buckets({float("inf"): 1})
        total = max((c for _, c in buckets), default=0.0)
        durations = {
            f"GET /x (p{pct})": round(value, 4)
            for pct, value in _histogram_percentiles(buckets, total).items()
        }
        # Plain json.dumps tolerates inf; the response path does not. Mirror it.
        json.dumps(durations, allow_nan=False)


class TestPercentilePercentages:
    @pytest.mark.parametrize("pct", [50, 90, 95, 99])
    def test_all_percentiles_reported(self, pct):
        buckets = _buckets({0.1: 10, 1.0: 20})
        assert pct in _histogram_percentiles(buckets, 20)


@pytest.mark.asyncio
async def test_monitoring_health_returns_all_worker_services(monkeypatch):
    async def tcp_ok(*_args, **_kwargs):
        return True

    async def worker_ready(_client, name):
        return {"name": name, "status": "healthy", "url": f"http://{name}:8080/ready"}

    monkeypatch.setattr(monitoring_routes, "_tcp_ok", tcp_ok)
    monkeypatch.setattr(monitoring_routes, "_worker_readiness", worker_ready)

    response = await monitoring_routes.monitoring_health({})

    assert {worker["name"] for worker in response["workers"]} == set(
        monitoring_routes.WORKER_SERVICES
    )
    assert len(response["workers"]) == 8


@pytest.mark.asyncio
async def test_prometheus_alerts_uses_configured_route_prefix(monkeypatch):
    requested_urls = []

    class FakeResponse:
        def raise_for_status(self):
            pass

        def json(self):
            return {"data": {"alerts": []}}

    class FakeClient:
        def __init__(self, timeout):
            assert timeout == 10

        async def __aenter__(self):
            return self

        async def __aexit__(self, *_args):
            pass

        async def get(self, url):
            requested_urls.append(url)
            return FakeResponse()

    monkeypatch.setattr(
        monitoring_routes,
        "PROMETHEUS_API_URL",
        "http://prometheus:9090/prometheus",
    )
    monkeypatch.setattr(monitoring_routes.httpx, "AsyncClient", FakeClient)

    result = await monitoring_routes.prometheus_alerts({})

    assert requested_urls == [
        "http://prometheus:9090/prometheus/api/v1/alerts"
    ]
    assert result["available"] is True


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("active_tasks", "expected_status"),
    [(0, "healthy"), (2, "working")],
)
async def test_worker_status_reflects_live_activity(active_tasks, expected_status):
    class FakeResponse:
        status_code = 200

        def json(self):
            return {"status": "ready", "active_tasks": active_tasks}

    class FakeClient:
        async def get(self, _url):
            return FakeResponse()

    worker = await monitoring_routes._worker_readiness(FakeClient(), "surface-worker")

    assert worker["status"] == expected_status
    assert worker["active_tasks"] == active_tasks