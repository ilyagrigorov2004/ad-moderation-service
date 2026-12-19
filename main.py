import asyncio
from contextlib import asynccontextmanager

import asyncpg
from fastapi import Depends, FastAPI, Request, Response
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from redis.exceptions import RedisError
from starlette.routing import Route
from starlette.types import ASGIApp

from db.connection import ConnectionFactory, DatabaseUnavailable, api_pool, get_connection_factory
from db.prediction_cache import PredictionCache, redis_client
from http_metrics import HTTPMetricsMiddleware
from request_trace import RequestTraceMiddleware
from routers.predict import router as predict_router
from services.moderation import BusinessLogicError, ModelError, ModelTimeoutError
from services.model_bulkhead import ModelBulkhead, ModelOverloaded


@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.model_bulkhead = ModelBulkhead()
    async with api_pool() as pool, redis_client() as redis:
        app.state.db_pool = pool
        app.state.prediction_cache = PredictionCache(redis)
        yield


class ModerationAPI(FastAPI):
    def build_middleware_stack(self) -> ASGIApp:
        # Оборачиваем также ServerErrorMiddleware, чтобы вернуть ID при HTTP 500.
        return RequestTraceMiddleware(super().build_middleware_stack())


app = ModerationAPI(title="Модерация объявлений", lifespan=lifespan)


@app.exception_handler(RequestValidationError)
async def validation_exception_handler(request, exc):
    return JSONResponse(
        status_code=400,
        content={"detail": [
            {"type": error["type"], "loc": error["loc"], "msg": error["msg"]}
            for error in exc.errors()
        ]},
    )


@app.exception_handler(DatabaseUnavailable)
async def database_unavailable(request: Request, exc: DatabaseUnavailable):
    return JSONResponse(status_code=503, content={"detail": "PostgreSQL temporarily unavailable"})


@app.exception_handler(BusinessLogicError)
async def business_error(request: Request, exc: BusinessLogicError):
    return JSONResponse(status_code=500, content={"detail": str(exc)})


@app.exception_handler(ModelError)
async def model_error(request: Request, exc: ModelError):
    return JSONResponse(status_code=500, content={"detail": "Internal Server Error"})


@app.exception_handler(ModelTimeoutError)
async def model_timeout(request: Request, exc: ModelTimeoutError):
    return JSONResponse(
        status_code=503,
        content={"detail": "Model timed out. Use /async_predict to request background moderation."},
    )


@app.exception_handler(ModelOverloaded)
async def model_overloaded(request: Request, exc: ModelOverloaded):
    return JSONResponse(
        status_code=503,
        content={"detail": "Model is busy. Retry later."},
        headers={"Retry-After": "1"},
    )


@app.get("/metrics", include_in_schema=False)
def metrics():
    return Response(generate_latest(), headers={"Content-Type": CONTENT_TYPE_LATEST})


@app.get("/health/live")
async def live():
    return {"status": "ok"}


@app.get("/health/ready")
async def ready(request: Request, connect: ConnectionFactory = Depends(get_connection_factory)):
    try:
        async with asyncio.timeout(0.5), connect() as connection:
            await connection.fetchval("SELECT 1")
    except (DatabaseUnavailable, asyncpg.PostgresError, asyncpg.InterfaceError, OSError):
        return JSONResponse(
            status_code=503, content={"status": "unavailable", "failed_dependency": "postgresql"},
        )

    try:
        async with asyncio.timeout(0.35):
            await request.app.state.prediction_cache.redis.ping()
    except (RedisError, OSError):
        return {"status": "degraded", "failed_dependency": "redis"}
    return {"status": "ok"}


@app.get("/")
async def root():
    return {"message": "Hello World"}


app.include_router(predict_router)
app.add_middleware(
    HTTPMetricsMiddleware,
    route_paths={route.endpoint: route.path for route in app.routes if isinstance(route, Route)},
)
