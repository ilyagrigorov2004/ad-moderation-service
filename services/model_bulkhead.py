import asyncio
import math
import os
from collections.abc import Awaitable, Callable

from metrics import MODEL_IN_FLIGHT, MODEL_REJECTED
from schemas.predict import PredictRequest


class ModelOverloaded(Exception):
    """Модель не освободила слот за отведённое время."""


class ModelBulkhead:
    def __init__(self):
        limit = int(os.getenv("MODEL_MAX_CONCURRENCY", "32"))
        self.queue_timeout = float(os.getenv("MODEL_QUEUE_TIMEOUT_S", "0.05"))
        if limit < 0:
            raise ValueError("MODEL_MAX_CONCURRENCY must be non-negative")
        if not math.isfinite(self.queue_timeout) or self.queue_timeout < 0:
            raise ValueError("MODEL_QUEUE_TIMEOUT_S must be finite and non-negative")
        self.slots = asyncio.Semaphore(limit) if limit else None

    async def run(
        self, predict: Callable[[PredictRequest], Awaitable[bool]], payload: PredictRequest,
    ) -> bool:
        if self.slots is not None:
            try:
                async with asyncio.timeout(self.queue_timeout):
                    await self.slots.acquire()
            except TimeoutError as error:
                MODEL_REJECTED.inc()
                raise ModelOverloaded from error

        try:
            with MODEL_IN_FLIGHT.track_inprogress():
                return await predict(payload)
        finally:
            if self.slots is not None:
                self.slots.release()
