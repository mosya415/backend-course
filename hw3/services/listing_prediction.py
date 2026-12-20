from clients.postgres import acquire_connection
from repositories.listings import ListingRepository
from services.moderation import SyncModel
from storage.cache_operations import cache_lookup, cache_store
from storage.prediction_cache import ListingCache


class UnknownListing(Exception):
    pass


async def predict_by_id(pool, cache: ListingCache, model: SyncModel, item_id: int) -> bool:
    cached = await cache_lookup(cache, item_id)
    if cached is not None:
        return cached
    async with acquire_connection(pool) as connection:
        listing = await ListingRepository(connection).get_for_prediction(item_id)
    if listing is None:
        raise UnknownListing
    result = await model.predict(listing)
    async with acquire_connection(pool) as connection, connection.transaction():
        # Recheck after the model returns and serialize cache population against /close.
        still_open = await connection.fetchval(
            "SELECT id FROM items WHERE id = $1 AND NOT is_closed FOR SHARE", item_id,
        )
        if still_open is None:
            raise UnknownListing
        await cache_store(cache, item_id, result)
    return result
