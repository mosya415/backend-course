from storage.cache_operations import cache_lookup, cache_store
from storage.moderation_postgres import DLQ_TOPIC, REQUEST_TOPIC, ModerationPostgres, enqueue
from storage.prediction_cache import ListingCache, PredictionCache


class TaskRepository:
    def __init__(self, database: ModerationPostgres, cache: PredictionCache, listing_cache: ListingCache):
        self.database = database
        self.cache = cache
        self.listing_cache = listing_cache

    async def get_result(self, task_id: int) -> dict | None:
        cached = await cache_lookup(self.cache, task_id)
        if cached is not None:
            return cached
        async with self.database.locked_result(task_id) as result:
            if result is not None and result["status"] != "pending":
                await cache_store(self.cache, task_id, result)
            return result

    async def close_item(self, item_id: int) -> bool:
        async with self.database.close_listing(item_id) as task_ids:
            if task_ids is None:
                return False
            # Any deletion error aborts the database transaction, preventing stale results
            # from surviving an apparently successful /close.
            await self.cache.delete(task_ids)
            await self.listing_cache.delete(item_id)
            return True
