import logging
from typing import Annotated, Literal

import asyncpg
from fastapi import APIRouter, Depends, HTTPException, Path, Query, Request, Response
from pydantic import BaseModel, ConfigDict, Field
from redis.exceptions import RedisError

from database import DatabaseUnavailable, get_connection
from repositories.moderation_tasks import TaskRepository, enqueue
from storage.moderation_postgres import ModerationPostgres
from storage.prediction_cache import PredictionCache, get_prediction_cache

router = APIRouter()
logger = logging.getLogger(__name__)


class TaskRequest(BaseModel):
    model_config = ConfigDict(strict=True)
    item_id: Annotated[int, Field(gt=0, le=2_147_483_647)]


class TaskAccepted(BaseModel):
    task_id: int
    status: Literal["pending"] = "pending"


class TaskResult(BaseModel):
    task_id: int
    status: Literal["pending", "completed", "failed"]
    is_violation: bool | None
    error_message: str | None


@router.post("/async_predict", response_model=TaskAccepted, status_code=202)
async def async_predict(
    payload: TaskRequest,
    connection: Annotated[asyncpg.Connection, Depends(get_connection)],
) -> TaskAccepted:
    try:
        task_id = await enqueue(connection, payload.item_id)
    except DatabaseUnavailable as exc:
        raise HTTPException(503, str(exc)) from exc
    except (asyncpg.PostgresError, OSError, TimeoutError) as exc:
        logger.exception("Cannot enqueue moderation for item %s", payload.item_id)
        raise HTTPException(status_code=500, detail="Internal server error") from exc
    if task_id is not None:
        logger.info("Accepted task %s for item %s", task_id, payload.item_id)
    if task_id is None:
        raise HTTPException(status_code=404, detail="Item not found")
    return TaskAccepted(task_id=task_id)


@router.get("/moderation_result/{task_id}", response_model=TaskResult)
async def moderation_result(
    task_id: Annotated[int, Path(gt=0, le=2_147_483_647)],
    request: Request,
    cache: Annotated[PredictionCache, Depends(get_prediction_cache)],
) -> dict:
    # Пул выдаёт соединение только на случай промаха, поэтому cache hit не идёт в БД.
    try:
        result = await TaskRepository(ModerationPostgres(request.app.state.db_pool), cache, request.app.state.listing_cache).get_result(task_id)
    except DatabaseUnavailable as exc:
        raise HTTPException(503, str(exc)) from exc
    except (asyncpg.PostgresError, OSError, TimeoutError) as exc:
        logger.exception("Cannot load result for task %s", task_id)
        raise HTTPException(status_code=500, detail="Internal server error") from exc
    if result is None:
        raise HTTPException(status_code=404, detail="Task not found")
    return result


@router.post("/close", status_code=204)
async def close(
    item_id: Annotated[int, Query(gt=0, le=2_147_483_647)],
    request: Request,
    cache: Annotated[PredictionCache, Depends(get_prediction_cache)],
) -> Response:
    try:
        closed = await TaskRepository(ModerationPostgres(request.app.state.db_pool), cache, request.app.state.listing_cache).close_item(item_id)
    except RedisError as exc:
        logger.warning("Cannot invalidate results for item %s", item_id)
        raise HTTPException(status_code=503, detail="Result cache unavailable") from exc
    except DatabaseUnavailable as exc:
        raise HTTPException(503, str(exc)) from exc
    except (asyncpg.PostgresError, OSError, TimeoutError) as exc:
        logger.exception("Cannot close item %s", item_id)
        raise HTTPException(status_code=500, detail="Internal server error") from exc
    if not closed:
        raise HTTPException(status_code=404, detail="Item not found")
    return Response(status_code=204)
