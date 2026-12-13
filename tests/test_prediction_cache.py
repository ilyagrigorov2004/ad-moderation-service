import asyncio

import pytest

from db.prediction_cache import PENDING_TTL, RESULT_TTL, PredictionCache, redis_client
from schemas.moderation_tasks import ModerationResultResponse
from schemas.predict import PredictResponse


@pytest.mark.integration
def test_item_round_trip_and_expiration(redis_prefix):
    async def check():
        async with redis_client() as redis:
            cache = PredictionCache(redis, redis_prefix)
            key = f"{redis_prefix}:item:12"
            prediction = PredictResponse(is_violation=False)
            assert await cache.get_item(12) is None

            await cache.set_item(12, prediction)
            assert await cache.get_item(12) == prediction
            assert RESULT_TTL - 1 <= await redis.ttl(key) <= RESULT_TTL

            # Переносим срок истечения в прошлое, чтобы не ждать несколько минут.
            assert await redis.expireat(key, 1)
            assert await cache.get_item(12) is None

    asyncio.run(check())


@pytest.mark.integration
@pytest.mark.parametrize(
    "status,is_violation,error_message,ttl",
    [
        ("pending", None, None, PENDING_TTL),
        ("completed", True, None, RESULT_TTL),
        ("failed", None, "Ошибка модели", RESULT_TTL),
    ],
)
def test_task_round_trip_and_ttl(redis_prefix, status, is_violation, error_message, ttl):
    async def check():
        async with redis_client() as redis:
            cache = PredictionCache(redis, redis_prefix)
            task = ModerationResultResponse(
                task_id=7,
                status=status,
                is_violation=is_violation,
                error_message=error_message,
            )
            assert await cache.get_task(7) is None
            await cache.set_task(task)
            assert await cache.get_task(7) == task
            assert ttl - 1 <= await redis.ttl(f"{redis_prefix}:task:7") <= ttl

    asyncio.run(check())


@pytest.mark.integration
def test_invalidate_deletes_only_selected_item_and_tasks(redis_prefix):
    async def check():
        async with redis_client() as redis:
            cache = PredictionCache(redis, redis_prefix)
            prediction = PredictResponse(is_violation=True)
            await cache.set_item(1, prediction)
            await cache.set_item(2, prediction)
            for task_id in (1, 2, 3):
                task = ModerationResultResponse(
                    task_id=task_id, status="completed", is_violation=True, error_message=None
                )
                await cache.set_task(task)

            await cache.invalidate(1, [2, 3])
            assert await cache.get_item(1) is None
            assert await cache.get_task(2) is None
            assert await cache.get_task(3) is None
            assert await cache.get_item(2) == prediction
            other_task = await cache.get_task(1)
            assert other_task is not None and other_task.task_id == 1

    asyncio.run(check())


@pytest.mark.integration
def test_invalid_cache_entry_is_a_miss(redis_prefix):
    async def check():
        async with redis_client() as redis:
            cache = PredictionCache(redis, redis_prefix)
            await redis.set(f"{redis_prefix}:task:5", b"invalid json", ex=RESULT_TTL)
            assert await cache.get_task(5) is None

    asyncio.run(check())
