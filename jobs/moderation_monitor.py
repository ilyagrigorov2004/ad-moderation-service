"""Снимок состояния очереди модерации для запуска из cron."""

import asyncio
import fcntl
import json
from datetime import UTC, datetime
from pathlib import Path

import asyncpg

from db.connection import database_url
from request_trace import trace_id

LOG_DIR = Path(__file__).resolve().parents[1] / "logs"
ALERT_AFTER_SECONDS = 600


async def collect_metrics() -> dict[str, int | float | None]:
    connection = await asyncpg.connect(database_url(), timeout=5, command_timeout=10)
    try:
        # Один запрос даёт согласованный снимок задач и outbox.
        row = await connection.fetchrow(
            """
            SELECT pending_count, oldest_pending_seconds,
                   unpublished_outbox_count, oldest_unpublished_outbox_seconds,
                   (SELECT count(*) FROM moderation_results
                    WHERE status = 'failed'
                      AND processed_at BETWEEN now() - interval '1 hour' AND now())
                        AS failed_last_hour
            FROM (
                SELECT count(*) AS pending_count,
                       extract(epoch FROM now() - min(created_at))::double precision
                           AS oldest_pending_seconds
                FROM moderation_results
                WHERE status = 'pending'
            ) AS pending
            CROSS JOIN (
                SELECT count(*) AS unpublished_outbox_count,
                       extract(epoch FROM now() - min(created_at))::double precision
                           AS oldest_unpublished_outbox_seconds
                FROM outbox
                WHERE published_at IS NULL
            ) AS unpublished
            """
        )
        return dict(row)
    finally:
        await connection.close(timeout=5)


def run_monitor(log_dir: Path = LOG_DIR) -> None:
    log_dir.mkdir(parents=True, exist_ok=True)
    with (log_dir / "moderation_monitor.lock").open("a") as lock_file:
        try:
            fcntl.flock(lock_file, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return

        try:
            metrics = asyncio.run(collect_metrics())
            oldest = metrics["oldest_pending_seconds"]
            record = {
                "ok": True,
                **metrics,
                "alert": oldest is not None and oldest > ALERT_AFTER_SECONDS,
            }
        except (OSError, asyncpg.PostgresError, asyncpg.InterfaceError) as error:
            record = {"ok": False, "error": f"{type(error).__name__}: {error}"}

        record["timestamp"] = datetime.now(UTC).isoformat()
        record["trace_id"] = trace_id.get()
        with (log_dir / "moderation_monitor.log").open("a", encoding="utf-8") as log:
            log.write(json.dumps(record, ensure_ascii=False) + "\n")


if __name__ == "__main__":
    run_monitor()
