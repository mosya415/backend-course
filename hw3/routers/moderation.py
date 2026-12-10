import logging
from typing import Annotated

import asyncpg
from fastapi import APIRouter, BackgroundTasks, Depends, HTTPException, Query
from pydantic import BaseModel, ConfigDict, Field

from database import get_connection
from models import Listing
from repositories.listings import ListingRepository
from services import moderation
from services.audit import audit_prediction

logger = logging.getLogger(__name__)
router = APIRouter()


class PredictRequest(BaseModel):
    model_config = ConfigDict(strict=True)

    seller_id: int
    is_verified_seller: bool
    item_id: int
    name: str
    description: str
    category: int
    images_qty: Annotated[int, Field(ge=0)]


@router.post(
    "/predict",
    response_model=bool,
    responses={
        400: {"description": "Некорректное тело запроса"},
        500: {"description": "Внутренняя ошибка сервиса"},
    },
)
async def predict(payload: PredictRequest, background_tasks: BackgroundTasks) -> bool:
    try:
        result = moderation.predict_violation(Listing(**payload.model_dump()))
    except Exception as exc:
        logger.exception("Moderation failed for listing %s", payload.item_id)
        raise HTTPException(status_code=500, detail="Internal server error") from exc
    background_tasks.add_task(audit_prediction, payload.item_id, result, "/predict")
    return result


@router.post(
    "/simple_predict",
    response_model=bool,
    responses={
        400: {"description": "Некорректный item_id"},
        404: {"description": "Объявление не найдено"},
        500: {"description": "Внутренняя ошибка сервиса"},
    },
)
async def simple_predict(
    item_id: Annotated[int, Query(gt=0, le=2_147_483_647)],
    connection: Annotated[asyncpg.Connection, Depends(get_connection)],
    background_tasks: BackgroundTasks,
) -> bool:
    try:
        listing = await ListingRepository(connection).get_for_prediction(item_id)
    except (asyncpg.PostgresError, OSError, TimeoutError) as exc:
        logger.exception("Unable to load listing %s", item_id)
        raise HTTPException(status_code=500, detail="Internal server error") from exc

    if listing is None:
        raise HTTPException(status_code=404, detail="Item not found")

    try:
        result = moderation.predict_violation(listing)
    except Exception as exc:
        logger.exception("Moderation failed for listing %s", item_id)
        raise HTTPException(status_code=500, detail="Internal server error") from exc
    background_tasks.add_task(audit_prediction, item_id, result, "/simple_predict")
    return result
