import asyncio
import json
import signal
from dataclasses import replace
from datetime import datetime, timezone
from unittest.mock import AsyncMock, MagicMock, call
from uuid import uuid4

import pytest
from aiokafka import ConsumerRecord, TopicPartition
from aiokafka.errors import CommitFailedError, KafkaConnectionError
from prometheus_client import REGISTRY

from db.prediction_cache import PredictionCache, redis_client
from jobs import moderation_worker as worker
from jobs.kafka import DLQ_TOPIC, REQUESTS_TOPIC, encode_json
from repositories.moderation_tasks import ModerationTaskRepository


@pytest.fixture
def tasks(connect):
    return ModerationTaskRepository(connect, AsyncMock(spec=PredictionCache))


@pytest.fixture
def pending_request(connect, ads):
    async def setup():
        item_id = ads["no_images"]
        async with connect() as connection:
            task_id = await connection.fetchval(
                "INSERT INTO moderation_results (item_id) VALUES ($1) RETURNING id",
                item_id,
            )
        event = {
            "event_id": str(uuid4()),
            "task_id": task_id,
            "item_id": item_id,
            "created_at": datetime.now(timezone.utc).isoformat(),
        }
        key = str(item_id).encode()
        raw = encode_json(event)
        return event, ConsumerRecord(
            topic=REQUESTS_TOPIC,
            partition=2,
            offset=11,
            timestamp=0,
            timestamp_type=0,
            key=key,
            value=raw,
            checksum=None,
            serialized_key_size=len(key),
            serialized_value_size=len(raw),
            headers=[],
        )

    return asyncio.run(setup())


@pytest.fixture
def producer():
    return MagicMock(send_and_wait=AsyncMock())


@pytest.fixture
def pause(monkeypatch):
    sleep = AsyncMock()
    monkeypatch.setattr(worker, "sleep", sleep)
    return sleep


def make_consumer(*messages):
    consumer = MagicMock(commit=AsyncMock())
    consumer.__aiter__.return_value = messages
    return consumer


async def task_state(connect, event):
    async with connect() as connection:
        task = await connection.fetchrow(
            "SELECT * FROM moderation_results WHERE id = $1", event["task_id"]
        )
        events_count = await connection.fetchval("SELECT count(*) FROM processed_events")
    return task, events_count


def check_dlq(producer, message, error_type, attempts):
    producer.send_and_wait.assert_awaited_once()
    topic, body = producer.send_and_wait.await_args.args
    assert topic == DLQ_TOPIC
    assert producer.send_and_wait.await_args.kwargs == {"key": message.key}
    payload = json.loads(body)
    assert payload["error_type"] == error_type
    assert payload["error"]
    assert payload["attempts"] == attempts
    assert datetime.fromisoformat(payload["failed_at"]).tzinfo is not None
    assert payload["source"] == {
        "topic": message.topic,
        "partition": message.partition,
        "offset": message.offset,
    }
    return payload


@pytest.mark.integration
def test_duplicate_is_predicted_once(connect, tasks, pending_request, producer, monkeypatch):
    event, message = pending_request
    prediction = AsyncMock(return_value=True)
    monkeypatch.setattr(worker.ModerationService, "predict_violation", prediction)
    consumer = make_consumer(message, replace(message, offset=message.offset + 1))

    async def check():
        await worker.consume(tasks, consumer, producer)
        task, count = await task_state(connect, event)
        assert count == 1
        assert task["status"] == "completed"
        assert task["is_violation"] is True
        assert task["error_message"] is None
        assert task["processed_at"] is not None

    asyncio.run(check())
    prediction.assert_awaited_once()
    producer.send_and_wait.assert_not_awaited()
    partition = TopicPartition(REQUESTS_TOPIC, message.partition)
    assert consumer.commit.await_args_list == [
        call({partition: message.offset + 1}),
        call({partition: message.offset + 2}),
    ]


@pytest.mark.integration
def test_temporary_error_retried_until_success(
    connect, tasks, pending_request, producer, pause, monkeypatch
):
    event, message = pending_request
    prediction = AsyncMock(side_effect=[TimeoutError(), TimeoutError(), True])
    monkeypatch.setattr(worker.ModerationService, "predict_violation", prediction)
    metric = "moderation_retries_total"
    before = REGISTRY.get_sample_value(metric)

    async def check():
        await worker.process_message(tasks, producer, message)
        task, count = await task_state(connect, event)
        assert count == 1
        assert task["status"] == "completed"
        assert task["is_violation"] is True

    asyncio.run(check())
    assert prediction.await_count == 3
    assert pause.await_count == 2
    assert REGISTRY.get_sample_value(metric) - before == 2
    producer.send_and_wait.assert_not_awaited()


@pytest.mark.integration
def test_deleted_ad_is_permanent_error_and_committed_after_dlq(
    connect, tasks, pending_request, producer, pause
):
    event, message = pending_request
    consumer = make_consumer(message, replace(message, offset=message.offset + 1))

    async def check_commit(offsets):
        task, count = await task_state(connect, event)
        payload = check_dlq(producer, message, "PermanentModerationError", attempts=1)
        assert task["status"] == "failed"
        assert task["is_violation"] is None
        assert task["error_message"] == payload["error"]
        assert task["processed_at"] is not None
        assert count == 1
        assert json.loads(payload["original"]) == event

    async def check():
        async with connect() as connection:
            await connection.execute("DELETE FROM ads WHERE id = $1", event["item_id"])
        await worker.consume(tasks, consumer, producer)

    consumer.commit.side_effect = check_commit
    asyncio.run(check())
    pause.assert_not_awaited()
    assert consumer.commit.await_count == 2


@pytest.mark.integration
@pytest.mark.parametrize("dlq_unavailable", [False, True])
def test_exhausted_retries_require_confirmed_dlq_before_commit(
    connect, tasks, pending_request, producer, pause, monkeypatch, dlq_unavailable
):
    event, message = pending_request
    prediction = AsyncMock(side_effect=worker.TemporaryModerationError("Model busy"))
    monkeypatch.setattr(worker.ModerationService, "predict_violation", prediction)
    consumer = make_consumer(message)
    if dlq_unavailable:
        producer.send_and_wait.side_effect = KafkaConnectionError("DLQ unavailable")
    retries = REGISTRY.get_sample_value("moderation_retries_total")
    dlq = REGISTRY.get_sample_value("moderation_dlq_total")

    async def check():
        if dlq_unavailable:
            with pytest.raises(KafkaConnectionError):
                await worker.consume(tasks, consumer, producer)
            task, count = await task_state(connect, event)
            assert task["status"] == "pending"
            assert count == 0
            consumer.commit.assert_not_awaited()
        else:
            await worker.consume(tasks, consumer, producer)
            task, count = await task_state(connect, event)
            assert task["status"] == "failed"
            assert task["error_message"] == "Model busy"
            assert count == 1
            partition = TopicPartition(REQUESTS_TOPIC, message.partition)
            consumer.commit.assert_awaited_once_with({partition: message.offset + 1})

    asyncio.run(check())
    assert prediction.await_count == 3
    assert pause.await_count == 2
    assert REGISTRY.get_sample_value("moderation_retries_total") - retries == 2
    assert REGISTRY.get_sample_value("moderation_dlq_total") - dlq == int(not dlq_unavailable)
    check_dlq(producer, message, "TemporaryModerationError", attempts=3)


def test_invalid_message_is_sent_to_dlq_without_touching_db(producer):
    message = ConsumerRecord(
        topic=REQUESTS_TOPIC,
        partition=2,
        offset=11,
        timestamp=0,
        timestamp_type=0,
        key=b"1",
        value=b"\xff",
        checksum=None,
        serialized_key_size=1,
        serialized_value_size=1,
        headers=[],
    )
    tasks = MagicMock()
    consumer = make_consumer(message)
    asyncio.run(worker.consume(tasks, consumer, producer))

    payload = check_dlq(producer, message, "PermanentModerationError", attempts=1)
    assert payload["original"] == {"base64": "/w=="}
    tasks.connect.assert_not_called()
    consumer.commit.assert_awaited_once_with(
        {TopicPartition(REQUESTS_TOPIC, message.partition): message.offset + 1}
    )


@pytest.mark.parametrize("attempt,base_delay", [(0, 0.5), (1, 1.0), (2, 2.0), (7, 10.0)])
@pytest.mark.parametrize("jitter", [0.0, worker.BACKOFF_JITTER_S])
def test_backoff_delay(attempt, base_delay, jitter, monkeypatch):
    uniform = MagicMock(return_value=jitter)
    monkeypatch.setattr(worker.random, "uniform", uniform)
    assert worker.backoff_delay(attempt) == pytest.approx(base_delay + jitter)
    uniform.assert_called_once_with(0, worker.BACKOFF_JITTER_S)


@pytest.mark.integration
def test_invalid_event_resolves_task_from_outbox(connect, tasks, pending_request, producer):
    event, message = pending_request
    invalid_body = encode_json({**event, "task_id": "invalid"})
    invalid_message = replace(
        message, value=invalid_body, serialized_value_size=len(invalid_body)
    )
    consumer = make_consumer(invalid_message)

    async def check():
        async with connect() as connection:
            await connection.execute(
                "INSERT INTO outbox (event_id, topic, key, payload) VALUES ($1, $2, $3, $4)",
                worker.parse_event(message.value).event_id,
                message.topic,
                message.key.decode(),
                message.value.decode(),
            )
        await worker.consume(tasks, consumer, producer)
        task, count = await task_state(connect, event)
        assert count == 1
        assert task["status"] == "failed"
        assert task["error_message"]

    asyncio.run(check())
    payload = check_dlq(producer, message, "PermanentModerationError", attempts=1)
    assert payload["original"] == invalid_body.decode()


def test_worker_reconnects_after_infrastructure_errors(pause, monkeypatch):
    run_consumer = AsyncMock(
        side_effect=[
            CommitFailedError(),
            OSError("Database unavailable"),
            *(KafkaConnectionError() for _ in range(6)),
            None,
        ],
    )
    monkeypatch.setattr(worker, "run_consumer", run_consumer)
    asyncio.run(worker.run_worker())

    assert run_consumer.await_count == 9
    assert pause.await_args_list == [
        call(delay) for delay in (0.5, 1, 2, 4, 8, 10, 10, 10)
    ]


def intercept_signals(monkeypatch):
    callbacks = {}
    loop = asyncio.get_running_loop()
    monkeypatch.setattr(loop, "add_signal_handler", callbacks.__setitem__)
    monkeypatch.setattr(loop, "remove_signal_handler", callbacks.pop)
    return callbacks


@pytest.mark.parametrize("outcome", ["completed", "failed", "dlq_unavailable"])
def test_shutdown_drains_retries_and_commits_only_after_success(monkeypatch, producer, outcome):
    body = encode_json({
        "event_id": str(uuid4()), "task_id": 7, "item_id": 2,
        "created_at": datetime.now(timezone.utc).isoformat(),
    })
    message = ConsumerRecord(
        topic=REQUESTS_TOPIC, partition=1, offset=4, timestamp=0, timestamp_type=0,
        key=b"2", value=body, checksum=None, serialized_key_size=1,
        serialized_value_size=len(body), headers=[],
    )
    consumer = make_consumer(message, replace(message, offset=5))
    tasks = MagicMock(finish=AsyncMock(return_value=None))
    tasks.connect.return_value.__aenter__.return_value = MagicMock()
    monkeypatch.setattr(worker, "claim_event", AsyncMock(return_value=True))
    busy = worker.TemporaryModerationError("Model busy")
    handle = AsyncMock(side_effect=[busy, busy, None if outcome == "completed" else busy])
    monkeypatch.setattr(worker, "handle_event", handle)
    if outcome == "dlq_unavailable":
        producer.send_and_wait.side_effect = KafkaConnectionError("DLQ offline")

    async def check():
        callbacks = intercept_signals(monkeypatch)

        async def shutdown_during_backoff(delay):
            callbacks[signal.SIGTERM]()
            await asyncio.sleep(0)
            callbacks[signal.SIGINT]()

        monkeypatch.setattr(worker, "sleep", shutdown_during_backoff)
        monkeypatch.setattr(worker, "run_consumer", lambda: worker.consume(tasks, consumer, producer))
        async with asyncio.timeout(1):
            await worker.main()
        assert not callbacks

    asyncio.run(check())
    assert handle.await_count == 3
    if outcome == "completed":
        producer.send_and_wait.assert_not_awaited()
    else:
        check_dlq(producer, message, "TemporaryModerationError", attempts=3)
    if outcome == "dlq_unavailable":
        consumer.commit.assert_not_awaited()
    else:
        consumer.commit.assert_awaited_once_with({TopicPartition(REQUESTS_TOPIC, 1): 5})


def test_idle_shutdown_closes_clients_without_committing(monkeypatch):
    pool, redis = MagicMock(), MagicMock()
    producer = MagicMock(start=AsyncMock(), stop=AsyncMock())
    consumer = MagicMock(start=AsyncMock(), stop=AsyncMock(), commit=AsyncMock())
    monkeypatch.setattr(worker.asyncpg, "create_pool", lambda *args, **kwargs: pool)
    monkeypatch.setattr(worker, "redis_client", lambda: redis)
    monkeypatch.setattr("jobs.kafka.AIOKafkaProducer", lambda **kwargs: producer)
    factory = MagicMock(return_value=consumer)
    monkeypatch.setattr("jobs.kafka.AIOKafkaConsumer", factory)

    async def check():
        callbacks = intercept_signals(monkeypatch)

        async def idle_consumer():
            callbacks[signal.SIGINT]()
            await asyncio.Event().wait()
            yield

        consumer.__aiter__.side_effect = idle_consumer
        async with asyncio.timeout(1):
            await worker.main()

    asyncio.run(check())
    assert factory.call_args.kwargs["group_id"] == worker.CONSUMER_GROUP
    assert factory.call_args.kwargs["enable_auto_commit"] is False
    consumer.commit.assert_not_awaited()
    consumer.stop.assert_awaited_once()
    producer.stop.assert_awaited_once()
    pool.__aexit__.assert_awaited_once()
    redis.__aexit__.assert_awaited_once()


def test_shutdown_interrupts_reconnect_wait(monkeypatch):
    start = AsyncMock(side_effect=KafkaConnectionError("broker unavailable"))
    monkeypatch.setattr(worker, "run_consumer", start)

    async def check():
        callbacks = intercept_signals(monkeypatch)

        async def reconnect_wait(delay):
            callbacks[signal.SIGTERM]()
            await asyncio.Event().wait()

        monkeypatch.setattr(worker, "sleep", reconnect_wait)
        async with asyncio.timeout(1):
            await worker.main()

    asyncio.run(check())
    start.assert_awaited_once()


@pytest.mark.integration
@pytest.mark.parametrize("deleted, expected", [(False, "completed"), (True, "failed")])
def test_worker_invalidates_cached_status(
    connect, pending_request, producer, api_client, redis_prefix, deleted, expected
):
    event, message = pending_request
    item_id, task_id = event["item_id"], event["task_id"]
    path = f"/moderation_result/{task_id}"
    assert api_client.get(path).json()["status"] == "pending"
    assert api_client.post("/simple_predict", params={"item_id": item_id}).status_code == 200

    async def process():
        async with redis_client() as redis:
            cache = PredictionCache(redis, redis_prefix)
            assert (await cache.get_task(task_id)).status == "pending"
            if deleted:
                async with connect() as connection:
                    await connection.execute("DELETE FROM ads WHERE id = $1", item_id)
            tasks = ModerationTaskRepository(connect, cache)
            await worker.process_message(tasks, producer, message)
            assert await cache.get_task(task_id) is None
            assert await cache.get_item(item_id) is None

    asyncio.run(process())
    assert api_client.get(path).json()["status"] == expected


@pytest.mark.integration
def test_worker_skips_published_request_after_close(
    api_client, tasks, pending_request, producer, model_sleep
):
    event, message = pending_request
    response = api_client.post("/close", params={"item_id": event["item_id"]})
    assert response.status_code == 200
    consumer = make_consumer(message)
    asyncio.run(worker.consume(tasks, consumer, producer))
    model_sleep.assert_not_awaited()
    producer.send_and_wait.assert_not_awaited()
    consumer.commit.assert_awaited_once()
    assert api_client.get(f"/moderation_result/{event['task_id']}").status_code == 404
