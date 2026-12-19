"""Публикация событий outbox в Kafka."""

import asyncio
import logging
import os
from contextlib import AsyncExitStack

import asyncpg
from aiokafka import AIOKafkaProducer
from aiokafka.errors import KafkaError
from prometheus_client import start_http_server

from db.connection import POOL_ACQUIRE_TIMEOUT_S, database_url
from jobs.kafka import bootstrap_servers
from metrics import OUTBOX_OLDEST, OUTBOX_UNPUBLISHED
from request_trace import bind_trace, configure_json_logging, kafka_trace_headers

POLL_INTERVAL = 1.0
RECONNECT_DELAY = 5.0

logger = logging.getLogger("moderation.relay")


async def publish_one(
    connection: asyncpg.Connection, producer: AIOKafkaProducer
) -> bool:
    """Перенести одно событие с подтверждением от брокера."""
    async with connection.transaction():
        row = await connection.fetchrow(
            """
            SELECT event_id, topic, key, payload::text AS payload, trace_id
            FROM outbox
            WHERE published_at IS NULL
            ORDER BY created_at, event_id
            LIMIT 1
            FOR UPDATE SKIP LOCKED
            """
        )
        if row is None:
            return False

        with bind_trace(row["trace_id"]):
            try:
                await producer.send_and_wait(
                    row["topic"], key=row["key"].encode(), value=row["payload"].encode(),
                    **kafka_trace_headers(),
                )
            except KafkaError:
                logger.warning(
                    "Не удалось опубликовать событие outbox",
                    extra={"event_id": str(row["event_id"])}, exc_info=True,
                )
                raise
            # При сбое после подтверждения Kafka, но до коммита БД,
            # следующая попытка отправит событие с тем же event_id.
            await connection.execute(
                "UPDATE outbox SET published_at = now() WHERE event_id = $1",
                row["event_id"],
            )
    with bind_trace(row["trace_id"]):
        logger.info(
            "Событие outbox опубликовано",
            extra={"event": "outbox_published", "event_id": str(row["event_id"])},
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


async def monitor_outbox() -> None:
    # Отдельное соединение даёт видеть backlog, даже когда Kafka недоступна.
    async with asyncpg.create_pool(
        database_url(), min_size=0, max_size=1, timeout=1, command_timeout=2,
    ) as pool:
        while True:
            try:
                async with pool.acquire(timeout=POOL_ACQUIRE_TIMEOUT_S) as connection:
                    row = await connection.fetchrow(
                        """
                        SELECT count(*) AS backlog,
                               COALESCE(EXTRACT(EPOCH FROM (now() - min(created_at))), 0) AS age
                        FROM outbox
                        WHERE published_at IS NULL
                        """
                    )
                OUTBOX_UNPUBLISHED.set(row["backlog"])
                OUTBOX_OLDEST.set(row["age"])
            except (asyncpg.PostgresError, asyncpg.InterfaceError, OSError) as exc:
                OUTBOX_UNPUBLISHED.set(float("nan"))
                OUTBOX_OLDEST.set(float("nan"))
                logger.warning("Не удалось измерить outbox: %s", exc)
            await asyncio.sleep(POLL_INTERVAL)


async def main() -> None:
    async with asyncio.TaskGroup() as group:
        group.create_task(run_relay())
        group.create_task(monitor_outbox())


if __name__ == "__main__":
    configure_json_logging()
    start_http_server(int(os.getenv("RELAY_METRICS_PORT", "8002")))
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
