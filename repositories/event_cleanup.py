"""Удаление старых событий с сохранением записей для повторной доставки."""

from datetime import timedelta

import asyncpg


async def cleanup_events(
    connection: asyncpg.Connection, *, outbox_days: int, processed_days: int, batch_size: int,
) -> dict[str, int] | None:
    if not 1 <= outbox_days <= processed_days:
        raise ValueError("Expected 1 <= OUTBOX_RETENTION_DAYS <= PROCESSED_EVENTS_RETENTION_DAYS")
    if not 1 <= batch_size <= 50000:
        raise ValueError("Expected 1 <= CLEANUP_BATCH_SIZE <= 50000")

    async with connection.transaction():
        # Один запуск на таблицу во всей БД. COMMIT и ROLLBACK снимают блокировку.
        acquired = await connection.fetchval(
            "SELECT pg_try_advisory_xact_lock('outbox'::regclass::oid::bigint)"
        )
        if not acquired:
            return None

        # Воркеру нужен исходный payload для восстановления повреждённых сообщений.
        outbox = await connection.fetchval(
            """
            WITH expired AS (
                SELECT o.event_id FROM outbox AS o
                WHERE o.published_at < now() - $1::interval
                  AND NOT EXISTS (
                      SELECT 1 FROM moderation_results AS m
                      WHERE m.status = 'pending' AND m.id::text = o.payload ->> 'task_id'
                  )
                ORDER BY o.published_at, o.event_id
                LIMIT $2
                FOR UPDATE OF o SKIP LOCKED
            ), deleted AS (
                DELETE FROM outbox USING expired
                WHERE outbox.event_id = expired.event_id
                RETURNING 1
            )
            SELECT count(*) FROM deleted
            """,
            timedelta(days=outbox_days), batch_size,
        )
        # Оставляем ключи дедупликации, пока возможна повторная отправка relay.
        processed = await connection.fetchval(
            """
            WITH expired AS (
                SELECT p.event_id FROM processed_events AS p
                WHERE p.processed_at < now() - $1::interval
                  AND NOT EXISTS (SELECT 1 FROM outbox AS o WHERE o.event_id = p.event_id)
                ORDER BY p.processed_at, p.event_id
                LIMIT $2
                FOR UPDATE OF p SKIP LOCKED
            ), deleted AS (
                DELETE FROM processed_events USING expired
                WHERE processed_events.event_id = expired.event_id
                RETURNING 1
            )
            SELECT count(*) FROM deleted
            """,
            timedelta(days=processed_days), batch_size,
        )
        return {"outbox_deleted": outbox, "processed_events_deleted": processed}
