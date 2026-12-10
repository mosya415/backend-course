import asyncio
import logging

import asyncpg
from aiokafka.errors import KafkaError

from database import open_pool
from jobs.kafka import producer_client, stop_on_signals, wait_or_stop

logger = logging.getLogger(__name__)


async def publish_batch(connection, producer, limit: int = 10) -> int:
    async with connection.transaction():
        rows = await connection.fetch(
            """
            SELECT candidate.event_id, candidate.topic, candidate.key, candidate.payload::text
            FROM outbox AS candidate
            WHERE candidate.published_at IS NULL
              AND NOT EXISTS (
                  SELECT 1 FROM outbox AS earlier
                  WHERE earlier.topic = candidate.topic AND earlier.key = candidate.key
                    AND earlier.sequence_id < candidate.sequence_id AND earlier.published_at IS NULL
              )
            ORDER BY candidate.sequence_id
            LIMIT $1
            FOR UPDATE OF candidate SKIP LOCKED
            """,
            limit,
        )
        for row in rows:
            async with asyncio.timeout(8):
                await producer.send_and_wait(
                    row["topic"], key=row["key"].encode(), value=row["payload"].encode(),
                )
        if rows:
            await connection.execute(
                "UPDATE outbox SET published_at = now() WHERE event_id = ANY($1::uuid[])",
                [row["event_id"] for row in rows],
            )
    return len(rows)


async def main() -> None:
    stop = stop_on_signals()
    async with open_pool() as pool:
        while not stop.is_set():
            try:
                async with producer_client() as producer:
                    while not stop.is_set():
                        async with pool.acquire(timeout=5) as connection:
                            published = await publish_batch(connection, producer)
                        if not published:
                            await wait_or_stop(stop, 0.5)
            except (KafkaError, asyncpg.PostgresError, OSError, TimeoutError):
                logger.warning("Relay unavailable; retrying in 2 seconds", exc_info=True)
                await wait_or_stop(stop, 2)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    asyncio.run(main())
