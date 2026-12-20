import asyncpg
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from redis.exceptions import RedisError

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, Response

from database import DatabaseUnavailable, acquire_connection, lifespan
from observability.metrics import MetricsMiddleware
from observability.tracing import TraceMiddleware
from routers.moderation import router
from routers.moderation_tasks import router as task_router

# Wrap the complete FastAPI stack so even framework-generated 500s carry X-Request-ID.
class ModerationAPI(FastAPI):
    async def __call__(self, scope, receive, send):
        await TraceMiddleware(super().__call__)(scope, receive, send)


app = ModerationAPI(title="Сервис модерации объявлений", lifespan=lifespan)
app.add_middleware(MetricsMiddleware)
app.include_router(router)
app.include_router(task_router)


@app.get("/")
async def root() -> dict[str, str]:
    return {"message": "Hello World"}


@app.exception_handler(RequestValidationError)
async def invalid_request(_request: Request, exc: RequestValidationError) -> JSONResponse:
    errors = [
        {"loc": error["loc"], "msg": error["msg"], "type": error["type"]}
        for error in exc.errors()
    ]
    return JSONResponse(status_code=400, content={"detail": errors})


@app.get("/metrics", include_in_schema=False)
async def metrics():
    return Response(generate_latest(), headers={"Content-Type": CONTENT_TYPE_LATEST})


@app.get("/health/live", include_in_schema=False)
async def live():
    return {"status": "ok"}


@app.get("/health/ready", include_in_schema=False)
async def ready(request: Request):
    try:
        async with acquire_connection(request.app.state.db_pool) as connection:
            await connection.fetchval("SELECT 1", timeout=0.2)
    except (DatabaseUnavailable, asyncpg.PostgresError, OSError, TimeoutError):
        return JSONResponse(status_code=503, content={"status": "unavailable", "dependency": "postgresql"})
    try:
        await request.app.state.redis.ping()
    except RedisError:
        return {"status": "degraded", "dependency": "redis"}
    return {"status": "ok"}
