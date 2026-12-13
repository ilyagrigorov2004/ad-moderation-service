import asyncio
import fcntl
import json
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest

from jobs import moderation_monitor as monitor


@pytest.mark.integration
def test_collect_metrics(test_connection, monkeypatch):
    async def check():
        connection = await test_connection()
        try:
            await connection.execute(
                """
                INSERT INTO moderation_results (item_id, status, created_at, processed_at)
                VALUES (1, 'pending', now() - interval '12 minutes', NULL),
                       (2, 'pending', now() - interval '1 minute', NULL),
                       (3, 'failed', now() - interval '3 hours', now() - interval '2 hours'),
                       (4, 'failed', now() - interval '2 hours', now() - interval '30 minutes'),
                       (5, 'completed', now() - interval '2 hours', now() - interval '30 minutes');
                """,
            )
            await connection.execute(
                """
                INSERT INTO outbox (event_id, topic, key, payload, created_at, published_at)
                VALUES ($1, 'moderation.requests', '1', '{}', now() - interval '3 hours', now()),
                       ($2, 'moderation.requests', '2', '{}', now() - interval '3 minutes', NULL),
                       ($3, 'moderation.requests', '3', '{}', now() - interval '1 minute', NULL)
                """,
                uuid4(), uuid4(), uuid4(),
            )
            with monkeypatch.context() as patch:
                patch.setattr(monitor.asyncpg, "connect", AsyncMock(return_value=connection))
                metrics = await monitor.collect_metrics()
            assert metrics["pending_count"] == 2
            assert metrics["oldest_pending_seconds"] == pytest.approx(720, abs=5)
            assert metrics["unpublished_outbox_count"] == 2
            assert metrics["oldest_unpublished_outbox_seconds"] == pytest.approx(180, abs=5)
            assert metrics["failed_last_hour"] == 1
        finally:
            await connection.close()

    asyncio.run(check())


@pytest.mark.integration
@pytest.mark.parametrize(("oldest", "alert"), [(None, False), (600, False), (601, True)])
def test_run_monitor_writes_alert(tmp_path, monkeypatch, oldest, alert):
    collect = AsyncMock(return_value={"oldest_pending_seconds": oldest})
    monkeypatch.setattr(monitor, "collect_metrics", collect)

    monitor.run_monitor(tmp_path)

    record = json.loads((tmp_path / "moderation_monitor.log").read_text())
    assert record["ok"] is True
    assert record["alert"] is alert
    assert record["oldest_pending_seconds"] == oldest


@pytest.mark.integration
def test_run_monitor_logs_database_failure(tmp_path, monkeypatch):
    connect = AsyncMock(side_effect=ConnectionRefusedError("database unavailable"))
    monkeypatch.setattr(monitor.asyncpg, "connect", connect)

    monitor.run_monitor(tmp_path)

    record = json.loads((tmp_path / "moderation_monitor.log").read_text())
    assert record["ok"] is False
    assert "database unavailable" in record["error"]


@pytest.mark.integration
def test_monitor_skips_already_locked_run(tmp_path, monkeypatch):
    collect = AsyncMock()
    monkeypatch.setattr(monitor, "collect_metrics", collect)

    with (tmp_path / "moderation_monitor.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        monitor.run_monitor(tmp_path)

    collect.assert_not_called()
    assert not (tmp_path / "moderation_monitor.log").exists()
