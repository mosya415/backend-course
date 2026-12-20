import asyncio
import logging

from clients.postgres import open_pool

CLEANUP_LOCK = 600_607_021
logger = logging.getLogger(__name__)


async def cleanup(connection) -> bool:
    locked = await connection.fetchval("SELECT pg_try_advisory_lock($1::bigint)", CLEANUP_LOCK)
    if not locked:
        return False
    try:
        async with connection.transaction():
            outbox = await connection.execute(
                "DELETE FROM outbox WHERE published_at < now() - interval '1 day'"
            )
            events = await connection.execute(
                "DELETE FROM processed_events WHERE processed_at < now() - interval '7 days'"
            )
        logger.info("Cleanup: outbox %s, processed_events %s", outbox, events)
        return True
    finally:
        await connection.execute("SELECT pg_advisory_unlock($1::bigint)", CLEANUP_LOCK)


async def main() -> None:
    async with open_pool() as pool:
        async with pool.acquire(timeout=5) as connection:
            await cleanup(connection)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    asyncio.run(main())
