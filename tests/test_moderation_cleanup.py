import asyncio
import json
from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4

import asyncpg
import pytest

from jobs import moderation_cleanup
from repositories.event_cleanup import cleanup_events


@pytest.mark.parametrize(
    "counts,exit_code",
    [({"outbox_deleted": 5, "processed_events_deleted": 2}, 0), (None, 0), (TimeoutError(), 1)],
)
def test_cleanup_logs_one_json_record(counts, exit_code, monkeypatch, capsys):
    run = AsyncMock(return_value=counts)
    if exit_code:
        run.side_effect = counts
    monkeypatch.setattr(moderation_cleanup, "run_cleanup", run)

    assert moderation_cleanup.main() == exit_code
    record = json.loads(capsys.readouterr().out)
    assert record["trace_id"] is None
    assert record["ok"] == (exit_code == 0)
    if exit_code:
        assert "TimeoutError" in record["error"]
    else:
        assert record["skipped"] == (counts is None)
        if counts:
            assert record.items() >= counts.items()


@pytest.mark.parametrize("outbox,processed,batch", [(0, 30, 1), (10, 5, 1), (7, 30, -1)])
def test_invalid_retention_or_batch_does_not_delete(outbox, processed, batch):
    connection = MagicMock(spec=asyncpg.Connection)
    with pytest.raises(ValueError):
        asyncio.run(cleanup_events(
            connection, outbox_days=outbox, processed_days=processed, batch_size=batch,
        ))
    connection.transaction.assert_not_called()


@pytest.mark.integration
def test_cleanup_retains_live_tasks_and_deduplication_keys(connect):
    async def check():
        async with connect() as connection:
            task_id = await connection.fetchval(
                "INSERT INTO moderation_results (item_id) VALUES (9) RETURNING id"
            )
            unpublished, pending, recent, archived, expired = [uuid4() for _ in range(5)]
            await connection.executemany(
                """
                INSERT INTO outbox (event_id, topic, key, payload, created_at, published_at)
                VALUES ($1, 'moderation.requests', '9', $2::jsonb,
                        now() - interval '60 days', now() - $3::int * interval '1 day')
                """,
                [
                    (unpublished, "{}", None),
                    (pending, json.dumps({"task_id": task_id}), 40),
                    (recent, "{}", 1),
                    (archived, "{}", 14),
                    (expired, "{}", 40),
                ],
            )
            await connection.executemany(
                """
                INSERT INTO processed_events (event_id, processed_at)
                VALUES ($1, now() - $2::int * interval '1 day')
                """,
                [(unpublished, 40), (recent, 40), (archived, 14), (expired, 40)],
            )

            async def clean():
                return await cleanup_events(connection, outbox_days=7, processed_days=30, batch_size=1)

            assert await clean() == {"outbox_deleted": 1, "processed_events_deleted": 1}
            assert await clean() == {"outbox_deleted": 1, "processed_events_deleted": 0}
            assert await clean() == {"outbox_deleted": 0, "processed_events_deleted": 0}
            outbox = await connection.fetch("SELECT event_id FROM outbox")
            processed = await connection.fetch("SELECT event_id FROM processed_events")
            assert {row["event_id"] for row in outbox} == {unpublished, pending, recent}
            assert {row["event_id"] for row in processed} == {unpublished, recent, archived}

    asyncio.run(check())


@pytest.mark.integration
def test_cleanup_rolls_back_both_deletes_if_second_query_fails(connect):
    async def check():
        async with connect() as connection:
            event_id = uuid4()
            await connection.execute(
                """
                INSERT INTO outbox (event_id, topic, key, payload, published_at)
                VALUES ($1, 'moderation.requests', '9', '{}', now() - interval '40 days')
                """,
                event_id,
            )
            # Убираем вторую таблицу только в изолированной тестовой схеме.
            await connection.execute("ALTER TABLE processed_events RENAME TO unavailable_events")
            with pytest.raises(asyncpg.UndefinedTableError):
                await cleanup_events(connection, outbox_days=7, processed_days=30, batch_size=10)
            assert await connection.fetchval("SELECT event_id FROM outbox") == event_id

    asyncio.run(check())


@pytest.mark.integration
def test_cleanup_excludes_parallel_process_and_releases_lock(connect):
    async def check():
        async with connect() as first, connect() as second:
            async with first.transaction():
                await first.execute(
                    "SELECT pg_advisory_xact_lock('outbox'::regclass::oid::bigint)"
                )
                async with asyncio.timeout(2):
                    result = await cleanup_events(
                        second, outbox_days=7, processed_days=30, batch_size=10,
                    )
                assert result is None

            result = await cleanup_events(second, outbox_days=7, processed_days=30, batch_size=10)
            assert result == {"outbox_deleted": 0, "processed_events_deleted": 0}
            assert await first.fetchval(
                "SELECT pg_try_advisory_xact_lock('outbox'::regclass::oid::bigint)"
            )

    asyncio.run(check())
