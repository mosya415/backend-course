import logging
from typing import Annotated

from fastapi import APIRouter, BackgroundTasks, HTTPException, Query, Request
from pydantic import BaseModel, ConfigDict, Field

from database import DatabaseUnavailable
from models import Listing
from services.audit import audit_prediction
from services.listing_prediction import UnknownListing, predict_by_id
from services.moderation import ModelBusy, ModelError, ModelTimedOut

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


def model_error(exc: ModelBusy | ModelTimedOut | ModelError) -> HTTPException:
    if isinstance(exc, ModelBusy):
        return HTTPException(503, "Model is busy. Try again shortly.", headers={"Retry-After": "1"})
    return HTTPException(503, "Model unavailable. Use /async_predict to submit the item for moderation.")


@router.post("/predict", response_model=bool)
async def predict(payload: PredictRequest, request: Request, background_tasks: BackgroundTasks) -> bool:
    try:
        result = await request.app.state.sync_model.predict(Listing(**payload.model_dump()))
    except (ModelBusy, ModelTimedOut, ModelError) as exc:
        raise model_error(exc) from exc
    except Exception as exc:
        logger.exception("Moderation failed for listing %s", payload.item_id)
        raise HTTPException(500, "Internal server error") from exc
    background_tasks.add_task(audit_prediction, payload.item_id, result, "/predict")
    return result


@router.post("/simple_predict", response_model=bool)
async def simple_predict(
    item_id: Annotated[int, Query(gt=0, le=2_147_483_647)],
    request: Request,
    background_tasks: BackgroundTasks,
) -> bool:
    state = request.app.state
    try:
        result = await predict_by_id(state.db_pool, state.listing_cache, state.sync_model, item_id)
    except UnknownListing as exc:
        raise HTTPException(404, "Item not found") from exc
    except DatabaseUnavailable as exc:
        raise HTTPException(503, str(exc)) from exc
    except (ModelBusy, ModelTimedOut, ModelError) as exc:
        raise model_error(exc) from exc
    except Exception as exc:
        logger.exception("Moderation failed for listing %s", item_id)
        raise HTTPException(500, "Internal server error") from exc
    background_tasks.add_task(audit_prediction, item_id, result, "/simple_predict")
    return result
