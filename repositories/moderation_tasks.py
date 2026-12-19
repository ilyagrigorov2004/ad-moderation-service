import json
from collections.abc import Awaitable, Callable
from datetime import datetime
from uuid import uuid4

import asyncpg

from db.connection import ConnectionFactory
from db.prediction_cache import PredictionCache
from jobs.kafka import REQUESTS_TOPIC
from request_trace import trace_id
from repositories.ads import AdRepository
from schemas.moderation_tasks import ModerationResultResponse
from schemas.predict import PredictRequest, PredictResponse


class ModerationTaskRepository:
    def __init__(self, connect: ConnectionFactory, cache: PredictionCache):
        self.connect = connect
        self.cache = cache

    async def _lock_open_ad(self, connection: asyncpg.Connection, item_id: int) -> bool:
        # FOR SHARE исключает закрытие объявления до конца транзакции.
        ad_id = await connection.fetchval(
            "SELECT id FROM advertisements WHERE id = $1 AND NOT is_closed FOR SHARE", item_id
        )
        return ad_id is not None

    async def create(self, item_id: int) -> int | None:
        async with self.connect() as connection, connection.transaction():
            if not await self._lock_open_ad(connection, item_id):
                return None

            task = await connection.fetchrow(
                """
                INSERT INTO moderation_results (item_id)
                VALUES ($1)
                RETURNING id, created_at
                """,
                item_id,
            )
            event_id = uuid4()
            payload = {
                "event_id": str(event_id),
                "task_id": task["id"],
                "item_id": item_id,
                "created_at": task["created_at"].isoformat(),
            }
            await connection.execute(
                """
                INSERT INTO outbox (event_id, topic, key, payload, trace_id)
                VALUES ($1, $2, $3, $4::jsonb, $5)
                """,
                event_id,
                REQUESTS_TOPIC,
                str(item_id),
                json.dumps(payload),
                trace_id.get(),
            )
            return task["id"]

    async def get(self, task_id: int) -> ModerationResultResponse | None:
        cached = await self.cache.get_task(task_id)
        if cached is not None:
            return cached

        async with self.connect() as connection, connection.transaction():
            # Удерживаем блокировку до SET, чтобы параллельный UPDATE или
            # DELETE инвалидировал ключ после записи в кэш.
            row = await connection.fetchrow(
                """
                SELECT id AS task_id, status, is_violation, error_message
                FROM moderation_results
                WHERE id = $1
                FOR SHARE
                """,
                task_id,
            )
            if row is None:
                return None

            result = ModerationResultResponse(**dict(row))
            await self.cache.set_task(result)
            return result

    async def get_prediction(
        self, item_id: int, predict: Callable[[PredictRequest], Awaitable[bool]]
    ) -> PredictResponse | None:
        cached = await self.cache.get_item(item_id)
        if cached is not None:
            return cached

        async with self.connect() as connection:
            payload = await AdRepository().get_prediction_data(connection, item_id)
        if payload is None:
            return None

        result = PredictResponse(is_violation=await predict(payload))
        # За время работы модели объявление могли закрыть.
        async with self.connect() as connection, connection.transaction():
            if not await self._lock_open_ad(connection, item_id):
                return None
            await self.cache.set_item(item_id, result)
        return result

    async def finish(
        self,
        connection: asyncpg.Connection,
        task_id: int,
        item_id: int,
        *,
        is_violation: bool | None = None,
        error_message: str | None = None,
    ) -> datetime | None:
        """Вызывается в транзакции воркера вместе с записью processed_events."""
        if (is_violation is None) == (error_message is None):
            raise ValueError("Expected either a prediction or an error")
        created_at = await connection.fetchval(
            """
            UPDATE moderation_results
            SET status = $3, is_violation = $4, error_message = $5, processed_at = clock_timestamp()
            WHERE id = $1 AND item_id = $2 AND status = 'pending'
            RETURNING created_at
            """,
            task_id,
            item_id,
            "completed" if error_message is None else "failed",
            is_violation,
            error_message,
        )
        if created_at is not None:
            await self.cache.invalidate(item_id, [task_id])
        return created_at

    async def close(self, item_id: int) -> bool:
        async with self.connect() as connection, connection.transaction():
            ad_id = await connection.fetchval(
                "UPDATE advertisements SET is_closed = TRUE WHERE id = $1 RETURNING id", item_id
            )
            if ad_id is None:
                return False

            tasks = await connection.fetch(
                "DELETE FROM moderation_results WHERE item_id = $1 RETURNING id", item_id
            )
            await connection.execute(
                """
                DELETE FROM outbox
                WHERE topic = $1 AND key = $2 AND published_at IS NULL
                """,
                REQUESTS_TOPIC,
                str(item_id),
            )
            await self.cache.invalidate(item_id, [task["id"] for task in tasks])
            return True
