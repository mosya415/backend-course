import logging

from redis.exceptions import RedisError

from observability.metrics import CACHE

logger = logging.getLogger(__name__)


async def cache_lookup(cache, key):
    try:
        found = await cache.get(key)
    except RedisError:
        CACHE.labels("error").inc()
        logger.warning("Redis lookup failed for key ID %s", key)
        return None
    CACHE.labels("miss" if found is None else "hit").inc()
    return found


async def cache_store(cache, key, result):
    try:
        await cache.set(key, result)
    except RedisError:
        CACHE.labels("error").inc()
        logger.warning("Redis write failed for key ID %s", key)
