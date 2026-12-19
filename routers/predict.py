import logging
from functools import partial

from fastapi import APIRouter, BackgroundTasks, Depends, HTTPException, Path, Query, Request
from redis.exceptions import RedisError

from db.connection import ConnectionFactory, DatabaseUnavailable, get_connection_factory
from repositories.ads import AdRepository
from repositories.moderation_tasks import ModerationTaskRepository
from schemas.moderation_tasks import (
    MAX_DB_ID,
    AsyncPredictRequest,
    AsyncPredictResponse,
    ModerationResultResponse,
)
from schemas.predict import PredictRequest, PredictResponse
from services.moderation import BusinessLogicError, ModelTimeoutError, ModerationService
from services.model_bulkhead import ModelOverloaded
from services.prediction_audit import write_prediction

router = APIRouter()
logger = logging.getLogger(__name__)


def get_moderation_service() -> ModerationService:
    return ModerationService(AdRepository())


def get_repository(
    request: Request,
    connect: ConnectionFactory = Depends(get_connection_factory),
) -> ModerationTaskRepository:
    return ModerationTaskRepository(connect, request.app.state.prediction_cache)


@router.post("/predict", response_model=PredictResponse, status_code=200)
async def predict(
    payload: PredictRequest,
    background_tasks: BackgroundTasks,
    request: Request,
    service: ModerationService = Depends(get_moderation_service),
):
    try:
        is_violation = await request.app.state.model_bulkhead.run(service.predict_violation, payload)
    except (ModelTimeoutError, ModelOverloaded):
        raise
    except BusinessLogicError as error:
        raise HTTPException(status_code=500, detail=str(error)) from error
    except Exception as error:
        raise HTTPException(status_code=500, detail="Internal Server Error") from error

    background_tasks.add_task(write_prediction, payload.item_id, is_violation, "/predict")
    return PredictResponse(is_violation=is_violation)


@router.post("/simple_predict", response_model=PredictResponse, status_code=200)
async def simple_predict(
    background_tasks: BackgroundTasks,
    request: Request,
    item_id: int = Query(..., gt=0, le=MAX_DB_ID),
    service: ModerationService = Depends(get_moderation_service),
    repository: ModerationTaskRepository = Depends(get_repository),
):
    try:
        predict = partial(request.app.state.model_bulkhead.run, service.predict_violation)
        result = await repository.get_prediction(item_id, predict)
    except (ModelTimeoutError, ModelOverloaded, DatabaseUnavailable):
        raise
    except BusinessLogicError as error:
        raise HTTPException(status_code=500, detail=str(error)) from error
    except Exception as error:
        raise HTTPException(status_code=500, detail="Internal Server Error") from error
    if result is None:
        raise HTTPException(status_code=404, detail="Ad not found")

    background_tasks.add_task(write_prediction, item_id, result.is_violation, "/simple_predict")
    return result


@router.post("/async_predict", response_model=AsyncPredictResponse, status_code=202)
async def async_predict(
    payload: AsyncPredictRequest,
    repository: ModerationTaskRepository = Depends(get_repository),
):
    task_id = await repository.create(payload.item_id)
    if task_id is None:
        raise HTTPException(status_code=404, detail="Ad not found")
    logger.info("Задача поставлена в очередь", extra={"event": "moderation_enqueued", "task_id": task_id})
    return AsyncPredictResponse(task_id=task_id)


@router.get("/moderation_result/{task_id}", response_model=ModerationResultResponse)
async def moderation_result(
    task_id: int = Path(..., gt=0, le=MAX_DB_ID),
    repository: ModerationTaskRepository = Depends(get_repository),
):
    task = await repository.get(task_id)
    if task is None:
        raise HTTPException(status_code=404, detail="Moderation task not found")
    return task


@router.post("/close")
async def close(
    item_id: int = Query(..., gt=0, le=MAX_DB_ID),
    repository: ModerationTaskRepository = Depends(get_repository),
):
    try:
        closed = await repository.close(item_id)
    except RedisError as error:
        raise HTTPException(status_code=503, detail="Cache unavailable") from error
    if not closed:
        raise HTTPException(status_code=404, detail="Ad not found")
    return {"item_id": item_id, "is_closed": True}
