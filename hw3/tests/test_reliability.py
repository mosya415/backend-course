import asyncio
import logging
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from fastapi.testclient import TestClient
from httpx import ASGITransport, AsyncClient
from prometheus_client import REGISTRY
from redis.exceptions import ConnectionError

from main import ModerationAPI, app
from observability.metrics import MetricsMiddleware
from observability.tracing import JsonLogFormatter, trace_id, traced
from services import moderation
from settings import ModelSettings

PREDICTION = {
    "item_id": 42, "seller_id": 1, "is_verified_seller": False,
    "name": "Desk", "description": "", "category": 1, "images_qty": 0,
}


def sample(name, **labels):
    return REGISTRY.get_sample_value(name, labels or None) or 0


async def test_middleware_counts_templates_unmatched_and_exception(db_client_without_database):
    isolated = ModerationAPI()
    isolated.add_middleware(MetricsMiddleware)

    @isolated.get("/test-failure")
    async def failure():
        raise RuntimeError("internal error")

    template = {"method": "GET", "path": "/moderation_result/{task_id}", "status": "400"}
    unmatched = {"method": "GET", "path": "unmatched", "status": "404"}
    error = {"method": "GET", "path": "/test-failure", "status": "500"}
    expected = [(template, 2), (unmatched, 1), (error, 1)]
    before = [sample("http_requests_total", **labels) for labels, _ in expected]
    in_flight = sample("http_in_flight_requests")

    for task_id in (0, -2):
        assert (await db_client_without_database.get(f"/moderation_result/{task_id}")).status_code == 400
    async with AsyncClient(transport=ASGITransport(app=isolated, raise_app_exceptions=False),
                           base_url="http://test") as client:
        assert (await client.get("/missing")).status_code == 404
        response = await client.get("/test-failure", headers={"X-Request-ID": "failure-test"})
        assert response.status_code == 500
        assert response.headers["X-Request-ID"] == "failure-test"
    for (labels, delta), original in zip(expected, before, strict=True):
        assert sample("http_requests_total", **labels) - original == delta
    assert sample("http_in_flight_requests") == in_flight


def test_model_timeout_is_observed(monkeypatch):
    monkeypatch.setattr(moderation, "model_settings", ModelSettings(timeout=0.001))
    monkeypatch.setattr(moderation, "prediction_delay", lambda: 0.02)
    before = sample("model_predictions_total", result="timeout")
    with TestClient(app) as client:
        response = client.post("/predict", json=PREDICTION)
    assert response.status_code == 503
    assert "/async_predict" in response.json()["detail"]
    assert sample("model_predictions_total", result="timeout") - before == 1


@pytest.mark.parametrize(("db_error", "redis_error", "code", "status"), [
    (None, None, 200, "ok"),
    (None, ConnectionError("offline"), 200, "degraded"),
    (TimeoutError(), None, 503, "unavailable"),
])
def test_health_does_not_affect_http_sli(monkeypatch, db_error, redis_error, code, status):
    @asynccontextmanager
    async def acquire(**_):
        if db_error:
            raise db_error
        yield SimpleNamespace(fetchval=AsyncMock(return_value=1))

    ping = AsyncMock(return_value=True, side_effect=redis_error)
    with TestClient(app) as client:
        monkeypatch.setattr(app.state, "db_pool", SimpleNamespace(acquire=acquire))
        monkeypatch.setattr(app.state, "redis", SimpleNamespace(ping=ping))
        assert client.get("/health/live").json() == {"status": "ok"}
        ping.assert_not_awaited()
        response = client.get("/health/ready")
        assert response.status_code == code and response.json()["status"] == status
        assert 'path="/health/' not in client.get("/metrics").text


async def test_simple_predict_during_redis_outage(monkeypatch, listing_cache_stub):
    @asynccontextmanager
    async def transaction():
        yield

    connection = SimpleNamespace(fetchrow=AsyncMock(return_value=PREDICTION),
                                 fetchval=AsyncMock(return_value=42), transaction=transaction)
    held = False

    @asynccontextmanager
    async def acquire(**_):
        nonlocal held
        held = True
        try:
            yield connection
        finally:
            held = False

    async def evaluate(_):
        assert not held
        return True

    monkeypatch.setattr(moderation, "evaluate", evaluate)
    monkeypatch.setattr(app.state, "db_pool", SimpleNamespace(acquire=acquire), raising=False)
    monkeypatch.setattr(app.state, "listing_cache", listing_cache_stub, raising=False)
    monkeypatch.setattr(app.state, "sync_model", moderation.SyncModel(ModelSettings()), raising=False)
    listing_cache_stub.get.side_effect = ConnectionError("offline")
    listing_cache_stub.set.side_effect = ConnectionError("offline")
    before = sample("cache_requests_total", result="error")
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.post("/simple_predict?item_id=42")
    assert response.status_code == 200 and response.json() is True
    assert sample("cache_requests_total", result="error") - before == 2


async def test_bulkhead_rejects_and_recovers(monkeypatch):
    started = asyncio.Event()
    release = asyncio.Event()

    async def evaluate(_):
        started.set()
        await release.wait()
        return False

    monkeypatch.setattr(moderation, "evaluate", evaluate)
    monkeypatch.setattr(app.state, "sync_model",
                        moderation.SyncModel(ModelSettings(max_concurrency=1, queue_timeout=0.001)),
                        raising=False)
    before = sample("model_rejected_total")
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        pending = asyncio.create_task(client.post("/predict", json=PREDICTION))
        await asyncio.wait_for(started.wait(), 2)
        try:
            assert sample("model_in_flight") == 1
            response = await client.post("/predict", json=PREDICTION)
            assert response.status_code == 503 and response.headers["Retry-After"] == "1"
        finally:
            release.set()
            assert (await pending).status_code == 200
        assert (await client.post("/predict", json=PREDICTION)).status_code == 200
    assert sample("model_in_flight") == 0
    assert sample("model_rejected_total") - before == 1


def test_json_log_context_resets():
    formatter = JsonLogFormatter()
    record = logging.LogRecord("test", logging.INFO, __file__, 1, "event", (), None)
    with traced("request-42"):
        assert trace_id.get() == "request-42"
        assert '"trace_id": "request-42"' in formatter.format(record)
    assert trace_id.get() is None
