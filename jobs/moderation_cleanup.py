"""Разовый запуск очистки истории доставки для cron."""

import asyncio
import json
import os
from datetime import UTC, datetime

import asyncpg

from db.connection import database_url
from repositories.event_cleanup import cleanup_events
from request_trace import trace_id


async def run_cleanup() -> dict[str, int] | None:
    connection = await asyncpg.connect(database_url(), timeout=5, command_timeout=10)
    try:
        return await cleanup_events(
            connection,
            outbox_days=int(os.getenv("OUTBOX_RETENTION_DAYS", "7")),
            processed_days=int(os.getenv("PROCESSED_EVENTS_RETENTION_DAYS", "30")),
            batch_size=int(os.getenv("CLEANUP_BATCH_SIZE", "5000")),
        )
    finally:
        await connection.close(timeout=5)


def main() -> int:
    try:
        counts = asyncio.run(run_cleanup())
        record = {"ok": True, "skipped": counts is None, **(counts or {})}
    except (OSError, ValueError, OverflowError, asyncpg.PostgresError, asyncpg.InterfaceError) as error:
        record = {"ok": False, "error": f"{type(error).__name__}: {error}"}

    record["timestamp"] = datetime.now(UTC).isoformat()
    record["trace_id"] = trace_id.get()
    print(json.dumps(record, ensure_ascii=False))
    return 0 if record["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
