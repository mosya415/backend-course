import asyncio
import random

from models import Listing


def predict_violation(listing: Listing) -> bool:
    return not listing.is_verified_seller and listing.images_qty == 0


def prediction_delay() -> float:
    return random.uniform(0.1, 6.0)


async def evaluate(listing: Listing) -> bool:
    await asyncio.sleep(prediction_delay())
    return predict_violation(listing)
