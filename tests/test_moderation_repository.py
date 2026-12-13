import asyncio
from unittest.mock import ANY, AsyncMock, MagicMock

import asyncpg
import pytest

from db.prediction_cache import PredictionCache
from repositories.moderation_tasks import ModerationTaskRepository
from schemas.moderation_tasks import ModerationResultResponse
from schemas.predict import PredictRequest, PredictResponse


@pytest.fixture
def connection():
    return MagicMock(spec=asyncpg.Connection)


@pytest.fixture
def repository(connection):
    connect = MagicMock()
    connect.return_value.__aenter__.return_value = connection
    cache = MagicMock(spec=PredictionCache)
    cache.get_task.return_value = None
    cache.get_item.return_value = None
    return ModerationTaskRepository(connect, cache)


@pytest.fixture
def task():
    return ModerationResultResponse(
        task_id=17, status="completed", is_violation=False, error_message=None
    )


def test_task_hit_skips_database(repository, task):
    repository.cache.get_task.return_value = task

    assert asyncio.run(repository.get(task.task_id)) == task
    repository.cache.get_task.assert_awaited_once_with(task.task_id)
    repository.connect.assert_not_called()
    repository.cache.set_task.assert_not_awaited()


def test_task_miss_caches_stored_result(repository, connection, task):
    connection.fetchrow.return_value = task.model_dump()

    assert asyncio.run(repository.get(task.task_id)) == task
    repository.cache.get_task.assert_awaited_once_with(task.task_id)
    connection.fetchrow.assert_awaited_once_with(ANY, task.task_id)
    repository.cache.set_task.assert_awaited_once_with(task)


def test_missing_task_is_not_cached(repository, connection):
    connection.fetchrow.return_value = None

    assert asyncio.run(repository.get(17)) is None
    repository.cache.get_task.assert_awaited_once_with(17)
    connection.fetchrow.assert_awaited_once_with(ANY, 17)
    repository.cache.set_task.assert_not_awaited()


def test_item_hit_skips_database_and_prediction(repository):
    cached = PredictResponse(is_violation=False)
    repository.cache.get_item.return_value = cached
    predict = AsyncMock()

    assert asyncio.run(repository.get_prediction(42, predict)) == cached
    repository.cache.get_item.assert_awaited_once_with(42)
    repository.connect.assert_not_called()
    predict.assert_not_awaited()
    repository.cache.set_item.assert_not_awaited()


def test_item_miss_caches_prediction(repository, connection, valid_payload):
    item_id = valid_payload["item_id"]
    connection.fetchrow.return_value = valid_payload
    connection.fetchval.return_value = item_id
    predict = AsyncMock(return_value=False)
    expected = PredictResponse(is_violation=False)

    assert asyncio.run(repository.get_prediction(item_id, predict)) == expected
    repository.cache.get_item.assert_awaited_once_with(item_id)
    connection.fetchrow.assert_awaited_once_with(ANY, item_id)
    predict.assert_awaited_once_with(PredictRequest(**valid_payload))
    repository.cache.set_item.assert_awaited_once_with(item_id, expected)


def test_missing_item_is_not_predicted_or_cached(repository, connection):
    connection.fetchrow.return_value = None
    predict = AsyncMock()

    assert asyncio.run(repository.get_prediction(42, predict)) is None
    repository.cache.get_item.assert_awaited_once_with(42)
    predict.assert_not_awaited()
    repository.cache.set_item.assert_not_awaited()


def test_close_during_prediction_prevents_cache_fill(repository, connection, valid_payload):
    connection.fetchrow.return_value = valid_payload
    connection.fetchval.return_value = None
    predict = AsyncMock(return_value=True)

    assert asyncio.run(repository.get_prediction(valid_payload["item_id"], predict)) is None
    predict.assert_awaited_once()
    repository.cache.set_item.assert_not_awaited()


@pytest.mark.parametrize("task_ids", [[], [17, 18]])
def test_close_invalidates_item_and_deleted_tasks(repository, connection, task_ids):
    connection.fetchval.return_value = 42
    connection.fetch.return_value = [{"id": task_id} for task_id in task_ids]

    assert asyncio.run(repository.close(42)) is True
    repository.cache.invalidate.assert_awaited_once_with(42, task_ids)


def test_close_missing_item_does_not_invalidate(repository, connection):
    connection.fetchval.return_value = None

    assert asyncio.run(repository.close(42)) is False
    repository.cache.invalidate.assert_not_awaited()


@pytest.mark.parametrize("outcome", [{"is_violation": False}, {"error_message": "Failed"}])
def test_finish_invalidates_cached_item_and_task(repository, connection, outcome):
    connection.fetchval.return_value = 17
    asyncio.run(repository.finish(connection, 17, 42, **outcome))
    repository.cache.invalidate.assert_awaited_once_with(42, [17])
