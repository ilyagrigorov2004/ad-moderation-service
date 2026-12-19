import asyncio
from contextlib import asynccontextmanager

import asyncpg
from fastapi import Depends, FastAPI, Request, Response
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from redis.exceptions import RedisError
from starlette.routing import Route

from db.connection import ConnectionFactory, DatabaseUnavailable, api_pool, get_connection_factory
from db.prediction_cache import PredictionCache, redis_client
from http_metrics import HTTPMetricsMiddleware
from routers.predict import router as predict_router
from routers.users import router as user_router
from services.moderation import ModelTimeoutError


@asynccontextmanager
async def lifespan(app: FastAPI):
    async with api_pool() as pool, redis_client() as redis:
        app.state.db_pool = pool
        app.state.prediction_cache = PredictionCache(redis)
        yield


app = FastAPI(lifespan=lifespan)


@app.exception_handler(RequestValidationError)
async def validation_exception_handler(request, exc):
    return JSONResponse(
        status_code=400,
        content={"detail": exc.errors()},
    )


@app.exception_handler(DatabaseUnavailable)
async def database_unavailable(request: Request, exc: DatabaseUnavailable):
    return JSONResponse(status_code=503, content={"detail": "PostgreSQL temporarily unavailable"})


@app.exception_handler(ModelTimeoutError)
async def model_timeout(request: Request, exc: ModelTimeoutError):
    return JSONResponse(
        status_code=503,
        content={"detail": "Model timed out. Use /async_predict to request background moderation."},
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


app.include_router(user_router)
app.include_router(predict_router)
app.add_middleware(
    HTTPMetricsMiddleware,
    route_paths={route.endpoint: route.path for route in app.routes if isinstance(route, Route)},
)
