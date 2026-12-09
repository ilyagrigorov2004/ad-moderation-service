"""Публикация событий outbox в Kafka."""

import asyncio
import logging
from contextlib import AsyncExitStack

import asyncpg
from aiokafka import AIOKafkaProducer
from aiokafka.errors import KafkaError

from db.connection import database_url
from jobs.kafka import bootstrap_servers

POLL_INTERVAL = 1.0
RECONNECT_DELAY = 5.0

logger = logging.getLogger(__name__)


async def publish_one(
    connection: asyncpg.Connection, producer: AIOKafkaProducer
) -> bool:
    """Перенести одно событие с подтверждением от брокера."""
    async with connection.transaction():
        row = await connection.fetchrow(
            """
            SELECT event_id, topic, key, payload::text AS payload
            FROM outbox
            WHERE published_at IS NULL
            ORDER BY created_at, event_id
            LIMIT 1
            FOR UPDATE SKIP LOCKED
            """
        )
        if row is None:
            return False

        await producer.send_and_wait(
            row["topic"], key=row["key"].encode(), value=row["payload"].encode()
        )
        # При сбое после подтверждения Kafka, но до коммита БД,
        # следующая попытка отправит событие с тем же event_id.
        await connection.execute(
            "UPDATE outbox SET published_at = now() WHERE event_id = $1",
            row["event_id"],
        )
    return True


async def run_relay() -> None:
    while True:
        try:
            async with AsyncExitStack() as stack:
                producer = AIOKafkaProducer(
                    bootstrap_servers=bootstrap_servers(), acks="all"
                )
                stack.push_async_callback(producer.stop)
                await producer.start()
                connection = await asyncpg.connect(database_url(), timeout=10)
                stack.push_async_callback(connection.close)
                logger.info("Outbox relay запущен")
                while True:
                    if not await publish_one(connection, producer):
                        await asyncio.sleep(POLL_INTERVAL)
        except (KafkaError, asyncpg.PostgresError, asyncpg.InterfaceError, OSError) as exc:
            logger.warning(
                "Outbox relay: %s. Повтор через %s с", exc, RECONNECT_DELAY
            )
            await asyncio.sleep(RECONNECT_DELAY)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    try:
        asyncio.run(run_relay())
    except KeyboardInterrupt:
        pass
