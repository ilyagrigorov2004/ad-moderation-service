import asyncio
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest
from fastapi.testclient import TestClient
from prometheus_client import REGISTRY
from redis.exceptions import ConnectionError

from db.connection import POOL_ACQUIRE_TIMEOUT_S, get_connection_factory
from db.prediction_cache import PredictionCache
from main import app
from routers.predict import get_repository
from services import moderation


def sample(metric, **labels):
    return REGISTRY.get_sample_value(metric, labels) or 0


def test_http_metrics_use_route_templates_and_count_exceptions(monkeypatch):
    repository = SimpleNamespace(get=AsyncMock(side_effect=[None, None, RuntimeError("handler failed")]))
    monkeypatch.setitem(app.dependency_overrides, get_repository, lambda: repository)
    path = "/moderation_result/{task_id}"
    before_route = sample("http_requests_total", method="GET", path=path, status="404")
    before_unknown = sample("http_requests_total", method="GET", path="unmatched", status="404")
    before_exception = sample("http_requests_total", method="GET", path=path, status="500")
    before_duration = sample("http_request_duration_seconds_count", method="GET", path=path)
    before_in_flight = sample("http_in_flight_requests")
    before_openapi = sample("http_requests_total", method="GET", path="/openapi.json", status="200")

    with TestClient(app, raise_server_exceptions=False) as client:
        assert client.get("/moderation_result/1").status_code == 404
        assert client.get("/moderation_result/2").status_code == 404
        assert client.get("/missing").status_code == 404
        failed = client.get("/moderation_result/3", headers={"X-Request-ID": "error-trace"})
        assert failed.status_code == 500
        assert failed.headers["X-Request-ID"] == "error-trace"
        assert client.get("/openapi.json").status_code == 200
        assert client.get("/metrics").status_code == 200

    assert sample("http_requests_total", method="GET", path=path, status="404") - before_route == 2
    assert sample("http_requests_total", method="GET", path="unmatched", status="404") - before_unknown == 1
    assert sample("http_requests_total", method="GET", path=path, status="500") - before_exception == 1
    assert sample("http_request_duration_seconds_count", method="GET", path=path) - before_duration == 3
    assert sample("http_requests_total", method="GET", path="/openapi.json", status="200") - before_openapi == 1
    assert sample("http_in_flight_requests") == before_in_flight


@pytest.mark.parametrize("endpoint", ["/predict", "/simple_predict"])
def test_model_timeout_returns_503(monkeypatch, valid_payload, endpoint):
    monkeypatch.setattr(moderation, "sleep", asyncio.sleep)
    monkeypatch.setattr(moderation, "MODEL_DELAY_MIN_S", 0.05)
    monkeypatch.setattr(moderation, "MODEL_DELAY_MAX_S", 0.05)
    monkeypatch.setattr(moderation, "MODEL_TIMEOUT_S", 0.005)

    @asynccontextmanager
    async def connect():
        yield SimpleNamespace(fetchrow=AsyncMock(return_value=valid_payload))

    monkeypatch.setitem(app.dependency_overrides, get_connection_factory, lambda: connect)
    before = sample("model_predictions_total", result="timeout")
    with TestClient(app) as client:
        app.state.prediction_cache = PredictionCache(SimpleNamespace(get=AsyncMock(return_value=None)))
        response = (
            client.post(endpoint, json=valid_payload) if endpoint == "/predict"
            else client.post(endpoint, params={"item_id": valid_payload["item_id"]})
        )
    assert response.status_code == 503
    assert "/async_predict" in response.json()["detail"]
    assert sample("model_predictions_total", result="timeout") - before == 1


def test_model_failure_returns_500_and_counts_error(monkeypatch, valid_payload):
    monkeypatch.setattr(moderation, "MODEL_FAILURE_RATE", 1.0)
    before = sample("model_predictions_total", result="error")
    with TestClient(app) as client:
        assert client.post("/predict", json=valid_payload).status_code == 500
    assert sample("model_predictions_total", result="error") - before == 1


def test_redis_failure_falls_back_to_db(monkeypatch, valid_payload):
    redis = SimpleNamespace(
        get=AsyncMock(side_effect=ConnectionError),
        set=AsyncMock(side_effect=ConnectionError),
    )

    @asynccontextmanager
    async def connect():
        yield SimpleNamespace(
            fetchrow=AsyncMock(return_value=valid_payload),
            fetchval=AsyncMock(return_value=valid_payload["item_id"]),
            transaction=MagicMock(),
        )

    monkeypatch.setitem(app.dependency_overrides, get_connection_factory, lambda: connect)
    before = sample("cache_requests_total", result="error")
    with TestClient(app) as client:
        app.state.prediction_cache = PredictionCache(redis)
        response = client.post("/simple_predict", params={"item_id": valid_payload["item_id"]})
    assert response.status_code == 200
    assert response.json() == {"is_violation": False}
    assert sample("cache_requests_total", result="error") - before == 2


@pytest.mark.parametrize(
    "db_down,redis_down,status,body",
    [
        (False, False, 200, {"status": "ok"}),
        (True, False, 503, {"status": "unavailable", "failed_dependency": "postgresql"}),
        (False, True, 200, {"status": "degraded", "failed_dependency": "redis"}),
    ],
)
def test_health_checks(monkeypatch, db_down, redis_down, status, body):
    query = AsyncMock(side_effect=TimeoutError if db_down else None, return_value=1)
    ping = AsyncMock(side_effect=ConnectionError if redis_down else None)

    @asynccontextmanager
    async def connect():
        yield SimpleNamespace(fetchval=query)

    monkeypatch.setitem(app.dependency_overrides, get_connection_factory, lambda: connect)
    metric = "http_request_duration_seconds_count"
    before_ready = sample(metric, method="GET", path="/health/ready")
    before_live = sample(metric, method="GET", path="/health/live")
    with TestClient(app) as client:
        app.state.prediction_cache = PredictionCache(SimpleNamespace(ping=ping))
        assert client.get("/health/live").status_code == 200
        query.assert_not_awaited()
        ping.assert_not_awaited()
        response = client.get("/health/ready")
    assert response.status_code == status
    assert response.json() == body
    query.assert_awaited_once_with("SELECT 1")
    assert ping.await_count == int(not db_down)
    assert sample(metric, method="GET", path="/health/live") == before_live
    assert sample(metric, method="GET", path="/health/ready") == before_ready


def test_pool_acquire_timeout_returns_503(monkeypatch):
    acquire = MagicMock()
    acquire.return_value.__aenter__.side_effect = TimeoutError
    before = sample("db_pool_acquire_timeouts_total")
    with TestClient(app) as client:
        monkeypatch.setattr(app.state, "db_pool", SimpleNamespace(acquire=acquire))
        response = client.post("/async_predict", json={"item_id": 1})
    assert response.status_code == 503
    acquire.assert_called_once_with(timeout=POOL_ACQUIRE_TIMEOUT_S)
    assert sample("db_pool_acquire_timeouts_total") - before == 1
