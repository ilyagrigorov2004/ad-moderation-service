"""Читает задачи модерации из Kafka и сохраняет результаты в PostgreSQL."""

import asyncio
import base64
import json
import logging
import os
import random
import signal
from asyncio import sleep
from contextlib import AsyncExitStack
from datetime import datetime, timezone
from typing import Annotated
from uuid import UUID

import asyncpg
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, ConsumerRecord, TopicPartition
from aiokafka.errors import KafkaError
from prometheus_client import start_http_server
from pydantic import BaseModel, Field, ValidationError
from redis.exceptions import RedisError

from db.connection import DATABASE_ERRORS, POOL_ACQUIRE_TIMEOUT_S, database_url
from db.prediction_cache import PredictionCache, redis_client
from jobs.kafka import DLQ_TOPIC, REQUESTS_TOPIC, create_consumer, create_producer, encode_json
from metrics import MODERATION_DLQ, MODERATION_E2E, MODERATION_MESSAGES, MODERATION_RETRIES
from repositories.ads import AdRepository
from repositories.moderation_tasks import ModerationTaskRepository
from request_trace import bind_trace, configure_json_logging, kafka_trace, kafka_trace_headers
from schemas.moderation_tasks import MAX_DB_ID
from services.moderation import BusinessLogicError, ModelError, ModerationService

CONSUMER_GROUP = "moderation-worker"
MAX_ATTEMPTS = 3
BACKOFF_BASE_S = 0.5
BACKOFF_CAP_S = 10.0
BACKOFF_JITTER_S = 0.25

logger = logging.getLogger("moderation.worker")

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


async def handle_event(
    tasks: ModerationTaskRepository, event: ModerationEvent
) -> None:
    try:
        repository = AdRepository()
        async with tasks.connect() as connection:
            if await connection.fetchval(
                "SELECT EXISTS (SELECT 1 FROM processed_events WHERE event_id = $1)", event.event_id,
            ):
                logger.info("Событие %s уже обработано", event.event_id)
                MODERATION_MESSAGES.labels("duplicate").inc()
                return

            item_id = await connection.fetchval(
                """
                SELECT item_id FROM moderation_results
                WHERE id = $1 AND status = 'pending'
                """,
                event.task_id,
            )
            payload = (
                await repository.get_prediction_data(connection, item_id)
                if item_id == event.item_id else None
            )
            if payload is None:
                if await connection.fetchval(
                    "SELECT is_closed FROM advertisements WHERE id = $1", event.item_id,
                ):
                    await claim_event(connection, event.event_id)
                    MODERATION_MESSAGES.labels("duplicate").inc()
                    return
                raise PermanentModerationError("No open ad matches the pending moderation task")

        is_violation = await ModerationService().predict_violation(payload)

        # Фиксируем дедупликацию и результат вместе. Если задачу закрыли во
        # время предсказания, UPDATE не изменит ни одной строки.
        async with tasks.connect() as connection, connection.transaction():
            created_at = None
            if await claim_event(connection, event.event_id):
                created_at = await tasks.finish(
                    connection, event.task_id, item_id, is_violation=is_violation
                )
        if created_at is None:
            MODERATION_MESSAGES.labels("duplicate").inc()
        else:
            MODERATION_E2E.observe((datetime.now(timezone.utc) - created_at).total_seconds())
            MODERATION_MESSAGES.labels("completed").inc()
            logger.info(
                "Задача модерации завершена",
                extra={
                    "event": "moderation_completed", "task_id": event.task_id,
                    "event_id": str(event.event_id),
                },
            )
    except (BusinessLogicError, ValidationError) as error:
        raise PermanentModerationError(str(error)) from error
    except (ModelError, *DATABASE_ERRORS) as error:
        raise TemporaryModerationError(str(error) or type(error).__name__) from error


async def handle_with_retry(
    tasks: ModerationTaskRepository, event: ModerationEvent
) -> tuple[Exception, int] | None:
    for attempt in range(1, MAX_ATTEMPTS + 1):
        try:
            await handle_event(tasks, event)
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
            await sleep(backoff_delay(attempt - 1))
            MODERATION_RETRIES.inc()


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
    await producer.send_and_wait(
        DLQ_TOPIC, encode_json(payload), key=message.key, **kafka_trace_headers(),
    )
    MODERATION_DLQ.inc()


def recover_event_id(raw: bytes | None) -> UUID | None:
    if raw is None:
        return None
    try:
        event_id = json.loads(raw)["event_id"]
        return UUID(event_id) if isinstance(event_id, str) else None
    except (ValueError, KeyError, TypeError, RecursionError):
        return None


async def reject_message(
    tasks: ModerationTaskRepository,
    producer: AIOKafkaProducer,
    message: ConsumerRecord,
    error: Exception,
    attempts: int,
    event: ModerationEvent | None = None,
) -> None:
    event_id = event.event_id if event is not None else recover_event_id(message.value)
    if event_id is None:
        await send_to_dlq(producer, message, error, attempts)
        MODERATION_MESSAGES.labels("failed").inc()
        return

    async with tasks.connect() as connection, connection.transaction():
        if not await claim_event(connection, event_id):
            logger.info("Событие %s уже обработано", event_id)
            MODERATION_MESSAGES.labels("duplicate").inc()
            return

        if event is None:
            raw = await connection.fetchval(
                "SELECT payload::text FROM outbox WHERE event_id = $1", event_id
            )
            try:
                event = parse_event(raw)
            except PermanentModerationError:
                event = None

        created_at = None
        if event is not None:
            created_at = await tasks.finish(
                connection, event.task_id, event.item_id, error_message=str(error)
            )

        # При недоступной DLQ откатываем статус и processed_events.
        await send_to_dlq(producer, message, error, attempts)
    if created_at is not None:
        MODERATION_E2E.observe((datetime.now(timezone.utc) - created_at).total_seconds())
    MODERATION_MESSAGES.labels("failed").inc()


async def process_message(
    tasks: ModerationTaskRepository,
    producer: AIOKafkaProducer,
    message: ConsumerRecord,
) -> None:
    with bind_trace(kafka_trace(message.headers)):
        try:
            event = parse_event(message.value)
        except PermanentModerationError as error:
            await reject_message(tasks, producer, message, error, attempts=1)
            return

        failure = await handle_with_retry(tasks, event)
        if failure is not None:
            error, attempts = failure
            await reject_message(tasks, producer, message, error, attempts, event)


async def process_and_commit(
    tasks: ModerationTaskRepository,
    consumer: AIOKafkaConsumer,
    producer: AIOKafkaProducer,
    message: ConsumerRecord,
) -> None:
    await process_message(tasks, producer, message)
    partition = TopicPartition(message.topic, message.partition)
    await consumer.commit({partition: message.offset + 1})


async def consume(
    tasks: ModerationTaskRepository,
    consumer: AIOKafkaConsumer,
    producer: AIOKafkaProducer,
) -> None:
    async for message in consumer:
        # При остановке прерываем ожидание Kafka, но даём текущему сообщению
        # завершить обработку (включая ретраи, DLQ и подтверждение offset).
        current = asyncio.create_task(process_and_commit(tasks, consumer, producer, message))
        try:
            await asyncio.shield(current)
        except asyncio.CancelledError:
            await current
            raise


async def run_consumer() -> None:
    async with AsyncExitStack() as stack:
        pool = await stack.enter_async_context(
            asyncpg.create_pool(
                database_url(), min_size=0, max_size=1, timeout=5, command_timeout=10
            )
        )
        producer = create_producer()
        stack.push_async_callback(producer.stop)
        await producer.start()

        consumer = create_consumer(CONSUMER_GROUP)
        stack.push_async_callback(consumer.stop)
        await consumer.start()
        logger.info("Читаем %s в группе %s", REQUESTS_TOPIC, CONSUMER_GROUP)
        redis = await stack.enter_async_context(redis_client())
        tasks = ModerationTaskRepository(
            lambda: pool.acquire(timeout=POOL_ACQUIRE_TIMEOUT_S), PredictionCache(redis),
        )
        await consume(tasks, consumer, producer)


async def run_worker() -> None:
    delay = BACKOFF_BASE_S
    while True:
        try:
            await run_consumer()
            return
        except (KafkaError, RedisError, *DATABASE_ERRORS) as error:
            if asyncio.current_task().cancelling():
                logger.warning("Сбой при остановке воркера: %s", error)
                return
            logger.warning("Сбой воркера: %s. Повтор через %s с", error, delay)
            await sleep(delay)
            delay = min(delay * 2, BACKOFF_CAP_S)


async def main() -> None:
    loop = asyncio.get_running_loop()
    worker = asyncio.create_task(run_worker())

    def request_shutdown() -> None:
        if not worker.cancelling():
            logger.info("Останавливаем воркер после текущего сообщения")
            worker.cancel()

    signals = (signal.SIGINT, signal.SIGTERM)
    for signum in signals:
        loop.add_signal_handler(signum, request_shutdown)
    try:
        await worker
    except asyncio.CancelledError:
        if asyncio.current_task().cancelling():
            raise
        logger.info("Воркер остановлен")
    finally:
        for signum in signals:
            loop.remove_signal_handler(signum)


if __name__ == "__main__":
    configure_json_logging()
    server, _ = start_http_server(int(os.getenv("WORKER_METRICS_PORT", "8001")))
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
    finally:
        server.shutdown()
        server.server_close()
