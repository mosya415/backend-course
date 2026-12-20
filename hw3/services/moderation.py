import asyncio
import random
from contextlib import asynccontextmanager

from models import Listing
from observability.metrics import MODEL_DURATION, MODEL_IN_FLIGHT, MODEL_REJECTED, MODEL_RESULTS
from settings import ModelSettings

model_settings = ModelSettings.from_env()


class ModelError(Exception):
    pass


class ModelTimedOut(Exception):
    pass


class ModelBusy(Exception):
    pass


def predict_violation(listing: Listing) -> bool:
    return not listing.is_verified_seller and listing.images_qty == 0


def prediction_delay() -> float:
    return random.uniform(model_settings.delay_min, model_settings.delay_max)


async def evaluate(listing: Listing) -> bool:
    await asyncio.sleep(prediction_delay())
    if model_settings.failure_rate and random.random() < model_settings.failure_rate:
        raise ModelError("Injected model failure")
    return predict_violation(listing)


async def evaluate_with_timeout(listing: Listing) -> bool:
    with MODEL_DURATION.time():
        try:
            async with asyncio.timeout(model_settings.timeout):
                result = await evaluate(listing)
        except TimeoutError as exc:
            MODEL_RESULTS.labels("timeout").inc()
            raise ModelTimedOut("Model timed out") from exc
        except Exception:
            MODEL_RESULTS.labels("error").inc()
            raise
        MODEL_RESULTS.labels("violation" if result else "ok").inc()
        return result


class SyncModel:
    def __init__(self, settings: ModelSettings):
        self.slots = asyncio.Semaphore(settings.max_concurrency) if settings.max_concurrency else None
        self.queue_timeout = settings.queue_timeout

    @asynccontextmanager
    async def slot(self):
        if self.slots is None:
            yield
            return
        try:
            async with asyncio.timeout(self.queue_timeout):
                await self.slots.acquire()
        except TimeoutError as exc:
            MODEL_REJECTED.inc()
            raise ModelBusy("Model is busy") from exc
        try:
            yield
        finally:
            self.slots.release()

    async def predict(self, listing: Listing) -> bool:
        async with self.slot():
            with MODEL_IN_FLIGHT.track_inprogress():
                return await evaluate_with_timeout(listing)
