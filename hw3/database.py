import logging
import os
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import asyncpg
from fastapi import FastAPI, HTTPException, Request

from storage.prediction_cache import PredictionCache, open_redis

logger = logging.getLogger(__name__)
DEFAULT_DATABASE_URL = "postgresql://postgres@localhost:5435/hw"


def open_pool() -> asyncpg.Pool:
    return asyncpg.create_pool(
        os.getenv("DATABASE_URL", DEFAULT_DATABASE_URL),
        min_size=0,
        max_size=10,
        timeout=5,
        command_timeout=5,
    )


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    async with open_pool() as pool, open_redis() as redis:
        app.state.db_pool = pool
        app.state.prediction_cache = PredictionCache(redis)
        yield


async def get_connection(request: Request) -> AsyncIterator[asyncpg.Connection]:
    try:
        async with request.app.state.db_pool.acquire(timeout=5) as connection:
            yield connection
    except (asyncpg.PostgresError, OSError, TimeoutError) as exc:
        logger.exception("Database request failed")
        raise HTTPException(status_code=500, detail="Internal server error") from exc
