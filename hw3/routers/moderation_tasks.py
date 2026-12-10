import logging
from typing import Annotated, Literal

import asyncpg
from fastapi import APIRouter, Depends, HTTPException, Path
from pydantic import BaseModel, ConfigDict, Field

from database import get_connection
from repositories.moderation_tasks import TaskRepository, enqueue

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
    except (asyncpg.PostgresError, OSError, TimeoutError) as exc:
        logger.exception("Cannot enqueue moderation for item %s", payload.item_id)
        raise HTTPException(status_code=500, detail="Internal server error") from exc
    if task_id is None:
        raise HTTPException(status_code=404, detail="Item not found")
    return TaskAccepted(task_id=task_id)


@router.get("/moderation_result/{task_id}", response_model=TaskResult)
async def moderation_result(
    task_id: Annotated[int, Path(gt=0, le=2_147_483_647)],
    connection: Annotated[asyncpg.Connection, Depends(get_connection)],
) -> dict:
    result = await TaskRepository(connection).get_result(task_id)
    if result is None:
        raise HTTPException(status_code=404, detail="Task not found")
    return result
