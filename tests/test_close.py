import asyncio
from unittest.mock import AsyncMock

import pytest
from redis.exceptions import ConnectionError

from db.prediction_cache import PredictionCache, redis_client
from repositories.moderation_tasks import ModerationTaskRepository


@pytest.mark.integration
def test_close_removes_only_this_ads_predictions(api_client, connect, ads, redis_prefix):
    item_id = ads["no_images"]
    other_id = ads["verified"]

    def submit(item):
        response = api_client.post("/async_predict", json={"item_id": item})
        assert response.status_code == 202
        return response.json()["task_id"]

    pending = submit(item_id)
    other_task = submit(other_id)

    async def seed_results():
        async with connect() as connection:
            rows = await connection.fetch(
                """
                INSERT INTO moderation_results
                    (item_id, status, is_violation, error_message, processed_at)
                VALUES ($1, 'completed', TRUE, NULL, now()),
                       ($1, 'failed', NULL, 'error', now())
                RETURNING id
                """,
                item_id,
            )
            return [row["id"] for row in rows]

    task_ids = [pending, *asyncio.run(seed_results())]
    for task_id in [*task_ids, other_task]:
        assert api_client.get(f"/moderation_result/{task_id}").status_code == 200
    for item in (item_id, other_id):
        assert api_client.post("/simple_predict", params={"item_id": item}).status_code == 200

    response = api_client.post("/close", params={"item_id": item_id})
    assert response.status_code == 200
    assert response.json() == {"item_id": item_id, "is_closed": True}

    async def verify():
        async with connect() as connection:
            assert await connection.fetchval("SELECT is_closed FROM ads WHERE id = $1", item_id)
            assert await connection.fetchval("SELECT count(*) FROM moderation_results") == 1
            assert await connection.fetchval("SELECT id FROM moderation_results") == other_task
            assert await connection.fetchval("SELECT count(*) FROM outbox") == 1
            assert await connection.fetchval("SELECT key FROM outbox") == str(other_id)
        async with redis_client() as redis:
            cache = PredictionCache(redis, redis_prefix)
            assert await cache.get_item(item_id) is None
            for task_id in task_ids:
                assert await cache.get_task(task_id) is None
            assert await cache.get_item(other_id) is not None
            assert await cache.get_task(other_task) is not None

    asyncio.run(verify())
    for task_id in task_ids:
        assert api_client.get(f"/moderation_result/{task_id}").status_code == 404
    assert api_client.post("/simple_predict", params={"item_id": item_id}).status_code == 404
    assert api_client.post("/async_predict", json={"item_id": item_id}).status_code == 404
    assert api_client.post("/close", params={"item_id": item_id}).json() == response.json()


@pytest.mark.integration
def test_close_without_predictions(api_client, ads):
    item_id = ads["verified"]
    response = api_client.post("/close", params={"item_id": item_id})
    assert response.status_code == 200
    assert api_client.post("/simple_predict", params={"item_id": item_id}).status_code == 404


@pytest.mark.integration
def test_close_unknown_item(api_client):
    assert api_client.post("/close", params={"item_id": 1}).status_code == 404


@pytest.mark.integration
@pytest.mark.parametrize("params", [{}, {"item_id": "abc"}, {"item_id": 0}, {"item_id": 2**31}])
def test_close_invalid_item_id(api_client, params):
    assert api_client.post("/close", params=params).status_code == 400


@pytest.mark.integration
def test_close_rolls_back_if_redis_cannot_invalidate(api_client, ads, monkeypatch, connect):
    item_id = ads["verified"]
    response = api_client.post("/async_predict", json={"item_id": item_id})
    task_id = response.json()["task_id"]
    monkeypatch.setattr(PredictionCache, "invalidate", AsyncMock(side_effect=ConnectionError()))
    assert api_client.post("/close", params={"item_id": item_id}).status_code == 503

    async def check():
        async with connect() as connection:
            assert not await connection.fetchval("SELECT is_closed FROM ads WHERE id = $1", item_id)
            assert await connection.fetchval("SELECT id FROM moderation_results") == task_id
            assert await connection.fetchval("SELECT key FROM outbox") == str(item_id)

    asyncio.run(check())


@pytest.mark.integration
def test_close_while_model_runs_does_not_restore_item_cache(connect, ads, redis_prefix):
    item_id = ads["no_images"]

    async def check():
        async with redis_client() as redis:
            cache = PredictionCache(redis, redis_prefix)
            tasks = ModerationTaskRepository(connect, cache)
            started = asyncio.Event()
            resume = asyncio.Event()

            async def predict(payload):
                started.set()
                await resume.wait()
                return True

            async with asyncio.timeout(5), asyncio.TaskGroup() as group:
                prediction = group.create_task(tasks.get_prediction(item_id, predict))
                await started.wait()
                assert await tasks.close(item_id)
                resume.set()

            assert prediction.result() is None
            assert await cache.get_item(item_id) is None

    asyncio.run(check())
