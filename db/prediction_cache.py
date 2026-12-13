import logging
import os

from pydantic import ValidationError
from redis.asyncio import Redis
from redis.asyncio.retry import Retry
from redis.backoff import NoBackoff
from redis.exceptions import RedisError

from schemas.moderation_tasks import ModerationResultResponse
from schemas.predict import PredictResponse

logger = logging.getLogger(__name__)

# Результат обычно запрашивают несколько раз подряд. Храним его 5 минут,
# чтобы повторные запросы обходились без БД, а старые ключи освобождали память.
RESULT_TTL = 300
# Пока воркер работает, клиент часто опрашивает API. Короткий TTL дополнительно
# ограничивает время жизни промежуточного статуса при сбоях.
PENDING_TTL = 5


def redis_client() -> Redis:
    return Redis.from_url(
        os.getenv("REDIS_URL", "redis://localhost:6379/0"),
        socket_connect_timeout=1,
        socket_timeout=1,
        retry=Retry(NoBackoff(), retries=0),
    )


class PredictionCache:
    def __init__(self, redis: Redis, prefix: str = "moderation"):
        self.redis = redis
        self.prefix = prefix

    def _item_key(self, item_id: int) -> str:
        return f"{self.prefix}:item:{item_id}"

    def _task_key(self, task_id: int) -> str:
        return f"{self.prefix}:task:{task_id}"

    async def get_item(self, item_id: int) -> PredictResponse | None:
        return await self._read(self._item_key(item_id), PredictResponse)

    async def set_item(self, item_id: int, prediction: PredictResponse) -> None:
        await self._write(self._item_key(item_id), prediction, RESULT_TTL)

    async def get_task(self, task_id: int) -> ModerationResultResponse | None:
        return await self._read(self._task_key(task_id), ModerationResultResponse)

    async def set_task(self, task: ModerationResultResponse) -> None:
        ttl = PENDING_TTL if task.status == "pending" else RESULT_TTL
        await self._write(self._task_key(task.task_id), task, ttl)

    async def invalidate(self, item_id: int, task_ids: list[int]) -> None:
        # При ошибке удаления вызывающий код откатит изменение в PostgreSQL.
        keys = [self._item_key(item_id), *(self._task_key(tid) for tid in task_ids)]
        await self.redis.delete(*keys)

    async def _read[T: (PredictResponse, ModerationResultResponse)](
        self, key: str, model: type[T]
    ) -> T | None:
        try:
            value = await self.redis.get(key)
            return model.model_validate_json(value) if value is not None else None
        except (RedisError, ValidationError):
            logger.warning("Не удалось прочитать %s из Redis", key, exc_info=True)
            return None

    async def _write(
        self, key: str, value: PredictResponse | ModerationResultResponse, ttl: int
    ) -> None:
        try:
            await self.redis.set(key, value.model_dump_json(), ex=ttl)
        except RedisError:
            logger.warning("Не удалось записать %s в Redis", key, exc_info=True)
