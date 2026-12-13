import asyncio
import json
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from aiokafka.errors import KafkaConnectionError

from jobs import outbox_relay
from jobs.kafka import REQUESTS_TOPIC
from jobs.outbox_relay import publish_one


async def add_event(connection, item_id: int, published: bool = False):
    event_id = uuid4()
    await connection.execute(
        """
        INSERT INTO outbox (event_id, topic, key, payload, published_at)
        VALUES ($1, $2, $3, $4::jsonb, CASE WHEN $5 THEN now() END)
        """,
        event_id,
        REQUESTS_TOPIC,
        str(item_id),
        json.dumps({"event_id": str(event_id), "item_id": item_id}),
        published,
    )
    return event_id


@pytest.mark.integration
def test_relay_publishes_only_unsent_events(test_connection):
    async def check():
        connection = await test_connection()
        try:
            published_id = await add_event(connection, item_id=1, published=True)
            published_at = await connection.fetchval(
                "SELECT published_at FROM outbox WHERE event_id = $1", published_id
            )
            event_id = await add_event(connection, item_id=2)
            producer = AsyncMock()

            assert await publish_one(connection, producer) is True
            assert await publish_one(connection, producer) is False

            producer.send_and_wait.assert_awaited_once()
            sent = producer.send_and_wait.await_args
            assert sent.args == (REQUESTS_TOPIC,)
            assert sent.kwargs["key"] == b"2"
            assert json.loads(sent.kwargs["value"]) == {
                "event_id": str(event_id), "item_id": 2
            }
            assert await connection.fetchval(
                "SELECT count(*) FROM outbox WHERE published_at IS NULL"
            ) == 0
            assert await connection.fetchval(
                "SELECT published_at FROM outbox WHERE event_id = $1", published_id
            ) == published_at
        finally:
            await connection.close()

    asyncio.run(check())


@pytest.mark.integration
def test_relay_does_not_mark_failed_publish(test_connection):
    async def check():
        connection = await test_connection()
        try:
            event_id = await add_event(connection, item_id=1)
            producer = AsyncMock()
            producer.send_and_wait.side_effect = KafkaConnectionError("offline")

            with pytest.raises(KafkaConnectionError):
                await publish_one(connection, producer)

            assert await connection.fetchval(
                "SELECT published_at FROM outbox WHERE event_id = $1", event_id
            ) is None

            producer.send_and_wait.side_effect = None
            assert await publish_one(connection, producer) is True
            assert await connection.fetchval(
                "SELECT published_at FROM outbox WHERE event_id = $1", event_id
            ) is not None
        finally:
            await connection.close()

    asyncio.run(check())


@pytest.mark.integration
def test_relay_skips_event_locked_by_another_relay(test_connection):
    async def check():
        first = await test_connection()
        try:
            locked_event = await add_event(first, item_id=1)
            other_event = await add_event(first, item_id=2)
            await first.execute(
                "UPDATE outbox SET created_at = now() - interval '1 minute' WHERE event_id = $1",
                locked_event,
            )
            second = await test_connection()
            try:
                async with first.transaction():
                    await first.fetchval(
                        "SELECT event_id FROM outbox WHERE event_id = $1 FOR UPDATE",
                        locked_event,
                    )
                    producer = AsyncMock()

                    assert await asyncio.wait_for(publish_one(second, producer), 2)
                    assert producer.send_and_wait.await_args.kwargs["key"] == b"2"
                    assert await second.fetchval(
                        "SELECT published_at FROM outbox WHERE event_id = $1", other_event
                    ) is not None
            finally:
                await second.close()
        finally:
            await first.close()

    asyncio.run(check())


def test_relay_reconnects_after_failed_start(monkeypatch):
    unavailable = AsyncMock()
    unavailable.start.side_effect = KafkaConnectionError("offline")
    next_producer = AsyncMock()
    next_producer.start.side_effect = asyncio.CancelledError
    producers = iter((unavailable, next_producer))
    pause = AsyncMock()
    monkeypatch.setattr(outbox_relay, "AIOKafkaProducer", lambda **_: next(producers))
    monkeypatch.setattr(outbox_relay.asyncio, "sleep", pause)

    with pytest.raises(asyncio.CancelledError):
        asyncio.run(outbox_relay.run_relay())

    unavailable.stop.assert_awaited_once()
    next_producer.start.assert_awaited_once()
    pause.assert_awaited_once_with(outbox_relay.RECONNECT_DELAY)
