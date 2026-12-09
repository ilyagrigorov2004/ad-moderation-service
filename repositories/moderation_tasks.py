import json
from uuid import uuid4

import asyncpg

from jobs.kafka import REQUESTS_TOPIC


class ModerationTaskRepository:
    async def create(self, connection: asyncpg.Connection, item_id: int) -> int | None:
        async with connection.transaction():
            ad_id = await connection.fetchval(
                "SELECT id FROM ads WHERE id = $1 FOR KEY SHARE", item_id
            )
            if ad_id is None:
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
                INSERT INTO outbox (event_id, topic, key, payload)
                VALUES ($1, $2, $3, $4::jsonb)
                """,
                event_id,
                REQUESTS_TOPIC,
                str(item_id),
                json.dumps(payload),
            )
            return task["id"]

    async def get(
        self, connection: asyncpg.Connection, task_id: int
    ) -> asyncpg.Record | None:
        return await connection.fetchrow(
            """
            SELECT id AS task_id, status, is_violation, error_message
            FROM moderation_results
            WHERE id = $1
            """,
            task_id,
        )
