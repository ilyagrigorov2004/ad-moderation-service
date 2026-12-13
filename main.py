from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse

from db.prediction_cache import PredictionCache, redis_client
from routers.users import router as user_router
from routers.predict import router as predict_router


@asynccontextmanager
async def lifespan(app: FastAPI):
    async with redis_client() as redis:
        app.state.prediction_cache = PredictionCache(redis)
        yield


app = FastAPI(lifespan=lifespan)


@app.exception_handler(RequestValidationError)
async def validation_exception_handler(request, exc):
    return JSONResponse(
        status_code=400,
        content={"detail": exc.errors()},
    )


@app.get("/")
async def root():
   return {'message': 'Hello World'}


app.include_router(user_router)
app.include_router(predict_router)
