import asyncio
from unittest.mock import AsyncMock, Mock

from repositories.ads import AdRepository
from schemas.predict import PredictRequest
from services import moderation


def test_prediction_awaits_random_model_delay(monkeypatch, valid_payload):
    uniform = Mock(return_value=2.5)
    sleep = AsyncMock()
    monkeypatch.setattr(moderation.random, "uniform", uniform)
    monkeypatch.setattr(moderation, "sleep", sleep)
    service = moderation.ModerationService(AsyncMock(spec=AdRepository))

    asyncio.run(service.predict_violation(PredictRequest(**valid_payload)))

    uniform.assert_called_once_with(0.1, 6.0)
    sleep.assert_awaited_once_with(2.5)
