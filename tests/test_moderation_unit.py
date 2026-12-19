import asyncio
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, call

import pytest
from fastapi.testclient import TestClient
from redis.exceptions import ConnectionError

from db.prediction_cache import PENDING_TTL, RESULT_TTL, PredictionCache
from jobs import moderation_worker as worker
from jobs.kafka import DLQ_TOPIC, REQUESTS_TOPIC, encode_json
from main import app
from routers.predict import get_moderation_service, get_repository
from schemas.moderation_tasks import ModerationResultResponse
from schemas.predict import PredictRequest, PredictResponse
from services import moderation


@pytest.mark.parametrize(
    "verified,images,violation", [(True, 0, False), (False, 1, False), (False, 0, True)]
)
def test_moderation_rule(valid_payload, monkeypatch, verified, images, violation):
    monkeypatch.setattr(moderation, "MODEL_FAILURE_RATE", 0)
    payload = PredictRequest.model_validate(
        {**valid_payload, "is_verified_seller": verified, "images_qty": images}
    )
    service = get_moderation_service()
    assert asyncio.run(service.predict_violation(payload)) is violation


def test_simple_predict_audits_only_successful_responses(monkeypatch, audit_path):
    repository = SimpleNamespace(
        get_prediction=AsyncMock(side_effect=[None, PredictResponse(is_violation=True)])
    )
    monkeypatch.setitem(app.dependency_overrides, get_repository, lambda: repository)

    with TestClient(app) as client:
        assert client.post("/simple_predict?item_id=1").status_code == 404
        response = client.post("/simple_predict?item_id=2", headers={"X-Request-ID": "audit-2"})

    assert response.status_code == 200
    assert response.json() == {"is_violation": True}
    record = json.loads(audit_path.read_text(encoding="utf-8"))
    assert record["trace_id"] == "audit-2"
    assert record["item_id"] == 2
    assert record["is_violation"] is True
    assert record["endpoint"] == "/simple_predict"


def test_redis_uses_separate_keys_and_shorter_ttl_for_pending_tasks():
    redis = AsyncMock()
    cache = PredictionCache(redis, prefix="unit")
    prediction = PredictResponse(is_violation=False)
    pending = ModerationResultResponse(
        task_id=5, status="pending", is_violation=None, error_message=None,
    )
    redis.get.side_effect = [prediction.model_dump_json().encode(), None]

    async def check():
        await cache.set_item(5, prediction)
        await cache.set_task(pending)
        assert await cache.get_item(5) == prediction
        assert await cache.get_task(5) is None
        await cache.invalidate(5, [5, 6])

    asyncio.run(check())
    assert PENDING_TTL < RESULT_TTL
    assert redis.set.await_args_list == [
        call("unit:item:5", prediction.model_dump_json(), ex=RESULT_TTL),
        call("unit:task:5", pending.model_dump_json(), ex=PENDING_TTL),
    ]
    assert redis.get.await_args_list == [call("unit:item:5"), call("unit:task:5")]
    redis.delete.assert_awaited_once_with("unit:item:5", "unit:task:5", "unit:task:6")


def test_cache_delete_failure_reaches_transaction_owner():
    redis = AsyncMock()
    redis.delete.side_effect = ConnectionError("Redis unavailable")
    with pytest.raises(ConnectionError):
        asyncio.run(PredictionCache(redis).invalidate(42, []))


def test_worker_backs_off_then_preserves_trace_in_dlq(monkeypatch):
    message = SimpleNamespace(
        topic=REQUESTS_TOPIC, partition=1, offset=8, key=b"13",
        headers=[("trace_id", b"retry-trace")],
        value=encode_json({
            "event_id": "bd955582-1213-4446-b5e5-ce92666090ca",
            "item_id": 13, "task_id": 4, "created_at": "2026-01-01T00:00:00Z",
        }),
    )
    tasks = MagicMock(finish=AsyncMock(return_value=None))
    connection = MagicMock(fetchval=AsyncMock(return_value=True))
    tasks.connect.return_value.__aenter__.return_value = connection
    producer = SimpleNamespace(send_and_wait=AsyncMock())
    handle = AsyncMock(side_effect=worker.TemporaryModerationError("Model busy"))
    pause = AsyncMock()
    monkeypatch.setattr(worker, "handle_event", handle)
    monkeypatch.setattr(worker.random, "uniform", lambda start, end: 0.1)
    monkeypatch.setattr(worker, "sleep", pause)

    asyncio.run(worker.process_message(tasks, producer, message))

    assert handle.await_count == 3
    assert pause.await_args_list == [call(0.6), call(1.1)]
    producer.send_and_wait.assert_awaited_once()
    sent = producer.send_and_wait.await_args
    topic, data = sent.args
    assert topic == DLQ_TOPIC
    assert sent.kwargs["headers"] == message.headers
    payload = json.loads(data)
    assert payload["attempts"] == 3
    assert payload["original"] == message.value.decode()
