import asyncio
import json
from contextlib import asynccontextmanager
from dataclasses import replace
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, call
from uuid import uuid4

import pytest
from aiokafka import ConsumerRecord, TopicPartition
from aiokafka.errors import CommitFailedError, KafkaConnectionError

from jobs import moderation_worker as worker
from jobs.kafka import DLQ_TOPIC, REQUESTS_TOPIC, encode_json


@pytest.fixture
def connect(test_connection):
    @asynccontextmanager
    async def open_connection():
        connection = await test_connection()
        try:
            yield connection
        finally:
            await connection.close()

    return open_connection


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
    monkeypatch.setattr(
        worker, "asyncio", SimpleNamespace(sleep=sleep, timeout=asyncio.timeout)
    )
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


def test_duplicate_is_predicted_once(connect, pending_request, producer, monkeypatch):
    event, message = pending_request
    prediction = AsyncMock(return_value=True)
    monkeypatch.setattr(worker.ModerationService, "predict_violation", prediction)
    consumer = make_consumer(message, replace(message, offset=message.offset + 1))

    async def check():
        await worker.consume(connect, consumer, producer)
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


def test_temporary_error_retried_until_success(
    connect, pending_request, producer, pause, monkeypatch
):
    event, message = pending_request
    prediction = AsyncMock(side_effect=[TimeoutError(), TimeoutError(), True])
    monkeypatch.setattr(worker.ModerationService, "predict_violation", prediction)

    async def check():
        await worker.process_message(connect, producer, message)
        task, count = await task_state(connect, event)
        assert count == 1
        assert task["status"] == "completed"
        assert task["is_violation"] is True

    asyncio.run(check())
    assert prediction.await_count == 3
    assert pause.await_count == 2
    producer.send_and_wait.assert_not_awaited()


def test_deleted_ad_is_permanent_error_and_committed_after_dlq(
    connect, pending_request, producer, pause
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
        await worker.consume(connect, consumer, producer)

    consumer.commit.side_effect = check_commit
    asyncio.run(check())
    pause.assert_not_awaited()
    assert consumer.commit.await_count == 2


@pytest.mark.parametrize("dlq_unavailable", [False, True])
def test_exhausted_retries_require_confirmed_dlq_before_commit(
    connect, pending_request, producer, pause, monkeypatch, dlq_unavailable
):
    event, message = pending_request
    prediction = AsyncMock(side_effect=worker.TemporaryModerationError("Model busy"))
    monkeypatch.setattr(worker.ModerationService, "predict_violation", prediction)
    consumer = make_consumer(message)
    if dlq_unavailable:
        producer.send_and_wait.side_effect = KafkaConnectionError("DLQ unavailable")

    async def check():
        if dlq_unavailable:
            with pytest.raises(KafkaConnectionError):
                await worker.consume(connect, consumer, producer)
            task, count = await task_state(connect, event)
            assert task["status"] == "pending"
            assert count == 0
            consumer.commit.assert_not_awaited()
        else:
            await worker.consume(connect, consumer, producer)
            task, count = await task_state(connect, event)
            assert task["status"] == "failed"
            assert task["error_message"] == "Model busy"
            assert count == 1
            partition = TopicPartition(REQUESTS_TOPIC, message.partition)
            consumer.commit.assert_awaited_once_with({partition: message.offset + 1})

    asyncio.run(check())
    assert prediction.await_count == 3
    assert pause.await_count == 2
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
    connect = MagicMock()
    consumer = make_consumer(message)
    asyncio.run(worker.consume(connect, consumer, producer))

    payload = check_dlq(producer, message, "PermanentModerationError", attempts=1)
    assert payload["original"] == {"base64": "/w=="}
    connect.assert_not_called()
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


def test_invalid_event_resolves_task_from_outbox(connect, pending_request, producer):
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
        await worker.consume(connect, consumer, producer)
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
    asyncio.run(worker.main())

    assert run_consumer.await_count == 9
    assert pause.await_args_list == [
        call(delay) for delay in (0.5, 1, 2, 4, 8, 10, 10, 10)
    ]
