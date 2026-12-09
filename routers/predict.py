import asyncpg
from fastapi import APIRouter, BackgroundTasks, Depends, HTTPException, Path, Query

from db.connection import get_connection
from repositories.ads import AdRepository
from repositories.moderation_tasks import ModerationTaskRepository
from schemas.moderation_tasks import (
    MAX_DB_ID,
    AsyncPredictRequest,
    AsyncPredictResponse,
    ModerationResultResponse,
)
from schemas.predict import PredictRequest, PredictResponse
from services.moderation import BusinessLogicError, ModerationService
from services.prediction_audit import write_prediction

router = APIRouter()


def get_moderation_service() -> ModerationService:
    return ModerationService(AdRepository())


async def make_prediction(
    payload: PredictRequest,
    service: ModerationService,
    background_tasks: BackgroundTasks,
    endpoint: str,
) -> PredictResponse:
    try:
        is_violation = await service.predict_violation(payload)
    except BusinessLogicError as error:
        raise HTTPException(status_code=500, detail=str(error)) from error
    except Exception as error:
        raise HTTPException(status_code=500, detail="Internal Server Error") from error

    background_tasks.add_task(write_prediction, payload.item_id, is_violation, endpoint)
    return PredictResponse(is_violation=is_violation)


@router.post("/predict", response_model=PredictResponse, status_code=200)
async def predict(
    payload: PredictRequest,
    background_tasks: BackgroundTasks,
    service: ModerationService = Depends(get_moderation_service),
):
    return await make_prediction(payload, service, background_tasks, "/predict")


@router.post("/simple_predict", response_model=PredictResponse, status_code=200)
async def simple_predict(
    background_tasks: BackgroundTasks,
    item_id: int = Query(..., gt=0, le=MAX_DB_ID),
    service: ModerationService = Depends(get_moderation_service),
    connection: asyncpg.Connection = Depends(get_connection),
):
    payload = await AdRepository().get_prediction_data(connection, item_id)
    if payload is None:
        raise HTTPException(status_code=404, detail="Ad not found")

    return await make_prediction(payload, service, background_tasks, "/simple_predict")


@router.post("/async_predict", response_model=AsyncPredictResponse, status_code=202)
async def async_predict(
    payload: AsyncPredictRequest,
    connection: asyncpg.Connection = Depends(get_connection),
):
    task_id = await ModerationTaskRepository().create(connection, payload.item_id)
    if task_id is None:
        raise HTTPException(status_code=404, detail="Ad not found")
    return AsyncPredictResponse(task_id=task_id)


@router.get("/moderation_result/{task_id}", response_model=ModerationResultResponse)
async def moderation_result(
    task_id: int = Path(..., gt=0, le=MAX_DB_ID),
    connection: asyncpg.Connection = Depends(get_connection),
):
    task = await ModerationTaskRepository().get(connection, task_id)
    if task is None:
        raise HTTPException(status_code=404, detail="Moderation task not found")
    return ModerationResultResponse(**dict(task))
