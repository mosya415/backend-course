from contextlib import asynccontextmanager
from fastapi import FastAPI, HTTPException, Request

from clients.postgres import DEFAULT_DATABASE_URL, DatabaseUnavailable, acquire_connection, open_pool
from clients.redis import open_redis
from observability.tracing import configure_logging
from services.moderation import SyncModel, model_settings
from storage.prediction_cache import ListingCache, PredictionCache

@asynccontextmanager
async def lifespan(app: FastAPI):
    configure_logging()
    async with open_pool() as pool, open_redis() as redis:
        app.state.db_pool = pool
        app.state.redis = redis
        app.state.prediction_cache = PredictionCache(redis)
        app.state.listing_cache = ListingCache(redis)
        app.state.sync_model = SyncModel(model_settings)
        yield


async def get_connection(request: Request):
    try:
        async with acquire_connection(request.app.state.db_pool) as connection:
            yield connection
    except DatabaseUnavailable as exc:
        raise HTTPException(503, detail=str(exc)) from exc
