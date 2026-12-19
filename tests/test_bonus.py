import asyncio
import json
import logging
from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
import pytest
from aiokafka import ConsumerRecord
from prometheus_client import REGISTRY

from db.prediction_cache import PredictionCache
from jobs import moderation_worker, outbox_relay
from main import app
from repositories.moderation_tasks import ModerationTaskRepository
from request_trace import JsonFormatter, trace_id
from routers.predict import get_moderation_service, get_repository
from schemas.predict import PredictRequest, PredictResponse


@pytest.mark.parametrize("endpoint", ["/predict", "/simple_predict"])
def test_full_model_rejects_both_routes_and_spares_cache(monkeypatch, valid_payload, endpoint):
    monkeypatch.setenv("MODEL_MAX_CONCURRENCY", "1")
    monkeypatch.setenv("MODEL_QUEUE_TIMEOUT_S", "0.01")

    async def check():
        running = asyncio.Event()
        release = asyncio.Event()

        async def predict(payload):
            running.set()
            await release.wait()
            return False

        async def get_prediction(item_id, run):
            if item_id == 2:
                return PredictResponse(is_violation=True)
            return PredictResponse(is_violation=await run(PredictRequest(**valid_payload)))

        model = SimpleNamespace(predict_violation=AsyncMock(side_effect=predict))
        repo = SimpleNamespace(get_prediction=get_prediction)
        monkeypatch.setitem(app.dependency_overrides, get_moderation_service, lambda: model)
        monkeypatch.setitem(app.dependency_overrides, get_repository, lambda: repo)
        before = REGISTRY.get_sample_value("model_rejected_total")
        transport = httpx.ASGITransport(app=app)
        async with (
            app.router.lifespan_context(app),
            httpx.AsyncClient(transport=transport, base_url="http://testserver") as client,
        ):
            async with asyncio.TaskGroup() as group:
                first = group.create_task(client.post("/predict", json=valid_payload))
                try:
                    async with asyncio.timeout(1):
                        await running.wait()
                    assert REGISTRY.get_sample_value("model_in_flight") == 1
                    if endpoint == "/predict":
                        response = await client.post(endpoint, json=valid_payload)
                    else:
                        response = await client.post(endpoint, params={"item_id": 1})
                    assert response.status_code == 503
                    assert response.headers["Retry-After"] == "1"
                    hit = await client.post("/simple_predict", params={"item_id": 2})
                    assert hit.status_code == 200 and hit.json()["is_violation"]
                    assert model.predict_violation.await_count == 1
                finally:
                    release.set()
            assert first.result().status_code == 200
            assert (await client.post("/predict", json=valid_payload)).status_code == 200
        assert REGISTRY.get_sample_value("model_rejected_total") - before == 1
        assert REGISTRY.get_sample_value("model_in_flight") == 0

    asyncio.run(check())


def test_request_trace_is_isolated_and_echoed(monkeypatch, valid_payload):
    seen = {}

    async def predict(payload):
        await asyncio.sleep(0)
        seen[payload.item_id] = trace_id.get()
        return False

    model = SimpleNamespace(predict_violation=predict)
    monkeypatch.setitem(app.dependency_overrides, get_moderation_service, lambda: model)

    async def check():
        transport = httpx.ASGITransport(app=app)
        async with (
            app.router.lifespan_context(app),
            httpx.AsyncClient(transport=transport, base_url="http://testserver") as client,
        ):
            first, second = await asyncio.gather(
                client.post("/predict", json=valid_payload, headers={"X-Request-ID": "caller-id"}),
                client.post("/predict", json={**valid_payload, "item_id": 2}),
            )
        assert first.headers["X-Request-ID"] == seen[valid_payload["item_id"]] == "caller-id"
        assert second.headers["X-Request-ID"] == seen[2]
        assert len(seen[2]) == 32
        assert trace_id.get() is None

    asyncio.run(check())


@pytest.mark.integration
def test_trace_crosses_outbox_and_kafka_headers(api_client, ads, connect):
    log_entries = []

    class CaptureJson(logging.Handler):
        def emit(self, record):
            log_entries.append(json.loads(self.format(record)))

    handler = CaptureJson()
    handler.setFormatter(JsonFormatter())
    loggers = [logging.getLogger(name) for name in (
        "routers.predict", "moderation.relay", "moderation.worker",
    )]
    original_levels = [logger.level for logger in loggers]
    for logger in loggers:
        logger.addHandler(handler)
        logger.setLevel(logging.INFO)

    async def handle():
        producer = SimpleNamespace(send_and_wait=AsyncMock())
        async with connect() as connection:
            assert await connection.fetchval("SELECT trace_id FROM outbox") == "test-trace"
            assert await outbox_relay.publish_one(connection, producer)
        sent = producer.send_and_wait.await_args
        assert sent.kwargs["headers"] == [("trace_id", b"test-trace")]
        message = ConsumerRecord(
            topic=sent.args[0], partition=0, offset=0, timestamp=0, timestamp_type=0,
            key=sent.kwargs["key"], value=sent.kwargs["value"], checksum=None,
            serialized_key_size=len(sent.kwargs["key"]), serialized_value_size=len(sent.kwargs["value"]),
            headers=sent.kwargs["headers"],
        )
        tasks = ModerationTaskRepository(connect, AsyncMock(spec=PredictionCache))
        await moderation_worker.process_message(tasks, producer, message)
        assert trace_id.get() is None

    try:
        response = api_client.post(
            "/async_predict", json={"item_id": ads["no_images"]},
            headers={"X-Request-ID": "test-trace"},
        )
        assert response.status_code == 202
        assert response.headers["X-Request-ID"] == "test-trace"
        asyncio.run(handle())
    finally:
        for logger, level in zip(loggers, original_levels):
            logger.removeHandler(handler)
            logger.setLevel(level)

    assert [entry["event"] for entry in log_entries] == [
        "moderation_enqueued", "outbox_published", "moderation_completed",
    ]
    assert all(entry["trace_id"] == "test-trace" for entry in log_entries)
