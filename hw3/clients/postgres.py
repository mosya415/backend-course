import os
from contextlib import AsyncExitStack, asynccontextmanager

import asyncpg

from observability.metrics import DB_TIMEOUT, DB_WAIT
from settings import DB_ACQUIRE_TIMEOUT

DEFAULT_DATABASE_URL = "postgresql://postgres@localhost:5435/hw"


class DatabaseUnavailable(Exception):
    pass


def open_pool() -> asyncpg.Pool:
    return asyncpg.create_pool(
        os.getenv("DATABASE_URL", DEFAULT_DATABASE_URL),
        min_size=0,
        max_size=int(os.getenv("DB_POOL_SIZE", "10")),
        timeout=0.25,
        command_timeout=5,
    )


@asynccontextmanager
async def acquire_connection(pool):
    async with AsyncExitStack() as stack:
        try:
            with DB_WAIT.time():
                connection = await stack.enter_async_context(pool.acquire(timeout=DB_ACQUIRE_TIMEOUT))
        except (TimeoutError, OSError, asyncpg.PostgresConnectionError) as exc:
            if isinstance(exc, TimeoutError):
                DB_TIMEOUT.inc()
            raise DatabaseUnavailable("PostgreSQL connection unavailable") from exc
        yield connection
