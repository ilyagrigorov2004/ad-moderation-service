"""Читает задачи модерации из Kafka и сохраняет результаты в PostgreSQL."""

import asyncio
import base64
import json
import logging
import random
from collections.abc import Callable
from contextlib import AbstractAsyncContextManager, AsyncExitStack
from datetime import datetime, timezone
from typing import Annotated
from uuid import UUID

import asyncpg
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, ConsumerRecord, TopicPartition
from aiokafka.errors import KafkaError
from pydantic import BaseModel, Field, ValidationError

from db.connection import database_url
from jobs.kafka import DLQ_TOPIC, REQUESTS_TOPIC, bootstrap_servers, encode_json
from repositories.ads import AdRepository
from schemas.moderation_tasks import MAX_DB_ID
from services.moderation import BusinessLogicError, ModerationService

CONSUMER_GROUP = "moderation-worker"
MAX_ATTEMPTS = 3
BACKOFF_BASE_S = 0.5
BACKOFF_CAP_S = 10.0
BACKOFF_JITTER_S = 0.25
PREDICTION_TIMEOUT_S = 10.0
DATABASE_ERRORS = (
    OSError,  # Включает TimeoutError.
    asyncpg.PostgresConnectionError,
    asyncpg.CannotConnectNowError,
    asyncpg.TooManyConnectionsError,
    asyncpg.AdminShutdownError,
    asyncpg.CrashShutdownError,
    asyncpg.QueryCanceledError,
    asyncpg.TransactionRollbackError,
)

logger = logging.getLogger(__name__)

ConnectionFactory = Callable[[], AbstractAsyncContextManager[asyncpg.Connection]]
DatabaseId = Annotated[int, Field(strict=True, gt=0, le=MAX_DB_ID)]


class ModerationEvent(BaseModel):
    event_id: UUID
    task_id: DatabaseId
    item_id: DatabaseId
    created_at: datetime


class TemporaryModerationError(Exception):
    """Ошибка, после которой обработку можно повторить."""


class PermanentModerationError(Exception):
    """Ошибка, которая требует отправки сообщения в DLQ."""


def parse_event(raw: str | bytes | None) -> ModerationEvent:
    if raw is None:
        raise PermanentModerationError("Message body is missing")
    try:
        return ModerationEvent.model_validate_json(raw)
    except ValidationError as error:
        raise PermanentModerationError(f"Invalid moderation request: {error}") from error


def backoff_delay(attempt: int) -> float:
    return min(BACKOFF_BASE_S * 2 ** attempt, BACKOFF_CAP_S) + random.uniform(
        0, BACKOFF_JITTER_S
    )


async def claim_event(connection: asyncpg.Connection, event_id: UUID) -> bool:
    inserted = await connection.fetchval(
        """
        INSERT INTO processed_events (event_id)
        VALUES ($1)
        ON CONFLICT DO NOTHING
        RETURNING event_id
        """,
        event_id,
    )
    return inserted is not None


async def handle_event(connect: ConnectionFactory, event: ModerationEvent) -> None:
    try:
        async with connect() as connection, connection.transaction():
            if not await claim_event(connection, event.event_id):
                logger.info("Событие %s уже обработано", event.event_id)
                return

            item_id = await connection.fetchval(
                """
                SELECT item_id FROM moderation_results
                WHERE id = $1 AND status = 'pending'
                FOR UPDATE
                """,
                event.task_id,
            )
            if item_id != event.item_id:
                raise PermanentModerationError(
                    "No pending moderation task matches the request"
                )

            repository = AdRepository()
            payload = await repository.get_prediction_data(connection, item_id)
            if payload is None:
                raise PermanentModerationError(f"Ad {item_id} not found")

            async with asyncio.timeout(PREDICTION_TIMEOUT_S):
                is_violation = await ModerationService(repository).predict_violation(
                    payload
                )

            await connection.execute(
                """
                UPDATE moderation_results
                SET status = 'completed', is_violation = $2, processed_at = now()
                WHERE id = $1
                """,
                event.task_id,
                is_violation,
            )
    except (BusinessLogicError, ValidationError) as error:
        raise PermanentModerationError(str(error)) from error
    except DATABASE_ERRORS as error:
        raise TemporaryModerationError(str(error) or type(error).__name__) from error


async def handle_with_retry(
    connect: ConnectionFactory, event: ModerationEvent
) -> tuple[Exception, int] | None:
    for attempt in range(1, MAX_ATTEMPTS + 1):
        try:
            await handle_event(connect, event)
            return None
        except PermanentModerationError as error:
            return error, attempt
        except TemporaryModerationError as error:
            if attempt == MAX_ATTEMPTS:
                return error, attempt
            logger.warning(
                "Попытка %d обработки события %s завершилась ошибкой: %s",
                attempt, event.event_id, error,
            )
            await asyncio.sleep(backoff_delay(attempt - 1))


def original_payload(raw: bytes | None) -> str | dict[str, str] | None:
    if raw is None:
        return None
    try:
        return raw.decode("utf-8")
    except UnicodeDecodeError:
        return {"base64": base64.b64encode(raw).decode("ascii")}


async def send_to_dlq(
    producer: AIOKafkaProducer, message: ConsumerRecord, error: Exception, attempts: int
) -> None:
    payload = {
        "original": original_payload(message.value),
        "error_type": type(error).__name__,
        "error": str(error),
        "attempts": attempts,
        "failed_at": datetime.now(timezone.utc).isoformat(),
        "source": {
            "topic": message.topic,
            "partition": message.partition,
            "offset": message.offset,
        },
    }
    logger.warning(
        "Сообщение %s[%d]@%d отправляется в DLQ: %s",
        message.topic, message.partition, message.offset, error,
    )
    await producer.send_and_wait(DLQ_TOPIC, encode_json(payload), key=message.key)


def recover_event_id(raw: bytes | None) -> UUID | None:
    if raw is None:
        return None
    try:
        event_id = json.loads(raw)["event_id"]
        return UUID(event_id) if isinstance(event_id, str) else None
    except (ValueError, KeyError, TypeError, RecursionError):
        return None


async def reject_message(
    connect: ConnectionFactory,
    producer: AIOKafkaProducer,
    message: ConsumerRecord,
    error: Exception,
    attempts: int,
    event: ModerationEvent | None = None,
) -> None:
    event_id = event.event_id if event is not None else recover_event_id(message.value)
    if event_id is None:
        await send_to_dlq(producer, message, error, attempts)
        return

    async with connect() as connection, connection.transaction():
        if not await claim_event(connection, event_id):
            logger.info("Событие %s уже обработано", event_id)
            return

        # Сбой публикации откатит транзакцию. При сбое после публикации
        # и до коммита повторная доставка может дать дубль в DLQ.
        await send_to_dlq(producer, message, error, attempts)
        if event is None:
            raw = await connection.fetchval(
                "SELECT payload::text FROM outbox WHERE event_id = $1", event_id
            )
            try:
                event = parse_event(raw)
            except PermanentModerationError:
                return

        await connection.execute(
            """
            UPDATE moderation_results
            SET status = 'failed', error_message = $3, processed_at = now()
            WHERE id = $1 AND item_id = $2 AND status = 'pending'
            """,
            event.task_id,
            event.item_id,
            str(error),
        )


async def process_message(
    connect: ConnectionFactory, producer: AIOKafkaProducer, message: ConsumerRecord
) -> None:
    try:
        event = parse_event(message.value)
    except PermanentModerationError as error:
        await reject_message(connect, producer, message, error, attempts=1)
        return

    failure = await handle_with_retry(connect, event)
    if failure is not None:
        error, attempts = failure
        await reject_message(connect, producer, message, error, attempts, event)


async def consume(
    connect: ConnectionFactory, consumer: AIOKafkaConsumer, producer: AIOKafkaProducer
) -> None:
    async for message in consumer:
        await process_message(connect, producer, message)
        partition = TopicPartition(message.topic, message.partition)
        await consumer.commit({partition: message.offset + 1})


async def run_consumer() -> None:
    servers = bootstrap_servers()
    async with AsyncExitStack() as stack:
        pool = await stack.enter_async_context(
            asyncpg.create_pool(
                database_url(), min_size=0, max_size=1, timeout=5, command_timeout=10
            )
        )
        producer = AIOKafkaProducer(bootstrap_servers=servers, acks="all")
        stack.push_async_callback(producer.stop)
        await producer.start()

        consumer = AIOKafkaConsumer(
            REQUESTS_TOPIC,
            bootstrap_servers=servers,
            group_id=CONSUMER_GROUP,
            enable_auto_commit=False,
            auto_offset_reset="earliest",
        )
        stack.push_async_callback(consumer.stop)
        await consumer.start()
        logger.info("Читаем %s в группе %s", REQUESTS_TOPIC, CONSUMER_GROUP)
        await consume(pool.acquire, consumer, producer)


async def main() -> None:
    delay = BACKOFF_BASE_S
    while True:
        try:
            await run_consumer()
            return
        except (KafkaError, *DATABASE_ERRORS) as error:
            logger.warning("Сбой воркера: %s. Повтор через %s с", error, delay)
            await asyncio.sleep(delay)
            delay = min(delay * 2, BACKOFF_CAP_S)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(name)s] %(message)s")
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
