import asyncpg
from fastapi import APIRouter, HTTPException, Depends, Query

from db.connection import get_connection
from schemas.predict import PredictRequest, PredictResponse
from services.moderation import ModerationService, BusinessLogicError
from repositories.ads import AdRepository

router = APIRouter()


def get_moderation_service() -> ModerationService:
    return ModerationService(AdRepository())


@router.post("/predict", response_model=PredictResponse, status_code=200)
async def predict(
    payload: PredictRequest,
    service: ModerationService = Depends(get_moderation_service)
):
    try:
        is_violation = await service.predict_violation(payload)
        return PredictResponse(is_violation=is_violation)
    except BusinessLogicError as e:
        raise HTTPException(status_code=500, detail=str(e))
    except Exception:
        raise HTTPException(status_code=500, detail="Internal Server Error")


@router.post("/simple_predict", response_model=PredictResponse, status_code=200)
async def simple_predict(
    item_id: int = Query(..., gt=0, le=2147483647),
    service: ModerationService = Depends(get_moderation_service),
    connection: asyncpg.Connection = Depends(get_connection),
):
    payload = await AdRepository().get_prediction_data(connection, item_id)

    if payload is None:
        raise HTTPException(status_code=404, detail="Ad not found")

    # Используем ту же бизнес-логику и формат ответа, что и в /predict.
    return await predict(payload, service)
