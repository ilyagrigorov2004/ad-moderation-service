import asyncio
import os
import random
from asyncio import sleep

from metrics import MODEL_DURATION, MODEL_PREDICTIONS
from schemas.predict import PredictRequest
from repositories.ads import AdRepository

MODEL_DELAY_MIN_S = float(os.getenv("MODEL_DELAY_MIN_S", "0.1"))
MODEL_DELAY_MAX_S = float(os.getenv("MODEL_DELAY_MAX_S", "6"))
MODEL_FAILURE_RATE = float(os.getenv("MODEL_FAILURE_RATE", "0"))
MODEL_TIMEOUT_S = float(os.getenv("MODEL_TIMEOUT_S", "3"))


class BusinessLogicError(Exception):
    """Исключение для ошибок на уровне бизнес-логики."""


class ModelError(Exception):
    """Модель не смогла выполнить предсказание."""


class ModelTimeoutError(ModelError):
    """Модель не ответила до установленного срока."""


class ModerationService:
    def __init__(self, repository: AdRepository):
        self.repository = repository

    async def predict_violation(self, data: PredictRequest) -> bool:
        # Эмуляция возможной ошибки бизнес-логики (например, при сбое внешнего ML-сервиса)
        if data.item_id == 0:
            raise BusinessLogicError("Item ID cannot be zero in business logic")

        try:
            with MODEL_DURATION.time():
                async with asyncio.timeout(MODEL_TIMEOUT_S):
                    await sleep(random.uniform(MODEL_DELAY_MIN_S, MODEL_DELAY_MAX_S))
                    if random.random() < MODEL_FAILURE_RATE:
                        raise ModelError("Model prediction failed")
                    is_violation = not data.is_verified_seller and data.images_qty == 0
        except TimeoutError as error:
            MODEL_PREDICTIONS.labels("timeout").inc()
            raise ModelTimeoutError from error
        except Exception:
            MODEL_PREDICTIONS.labels("error").inc()
            raise

        MODEL_PREDICTIONS.labels("violation" if is_violation else "ok").inc()
        await self.repository.save_prediction(data.item_id, is_violation)

        return is_violation
