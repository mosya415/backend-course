import asyncio
import logging

import asyncpg
from aiokafka.errors import KafkaError
from prometheus_client import start_http_server

from clients.kafka import producer_client
from clients.postgres import DatabaseUnavailable, acquire_connection, open_pool
from jobs.kafka import stop_on_signals, wait_or_stop

from observability.metrics import OUTBOX_AGE, OUTBOX_SIZE
from observability.tracing import configure_logging, traced

logger = logging.getLogger(__name__)


async def publish_batch(connection, producer, limit: int = 10) -> int:
    async with connection.transaction():
        rows = await connection.fetch(
            """
            SELECT candidate.event_id, candidate.topic, candidate.key, candidate.payload::text, candidate.trace_id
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
            current = row["trace_id"]
            headers = [("trace_id", current.encode())] if current else []
            with traced(current):
                async with asyncio.timeout(8):
                    await producer.send_and_wait(
                        row["topic"], key=row["key"].encode(), value=row["payload"].encode(), headers=headers,
                    )
                logger.info("Published outbox event %s", row["event_id"])
        if rows:
            await connection.execute(
                "UPDATE outbox SET published_at = now() WHERE event_id = ANY($1::uuid[])",
                [row["event_id"] for row in rows],
            )
    return len(rows)


async def update_outbox_metrics(connection) -> None:
    row = await connection.fetchrow(
        """SELECT count(*) AS pending,
                  COALESCE(EXTRACT(EPOCH FROM now() - min(created_at)), 0)::double precision AS age
           FROM outbox WHERE published_at IS NULL"""
    )
    OUTBOX_SIZE.set(row["pending"])
    OUTBOX_AGE.set(max(0, row["age"]))


async def main() -> None:
    start_http_server(8002)
    stop = stop_on_signals()
    async with open_pool() as pool:
        while not stop.is_set():
            try:
                async with acquire_connection(pool) as connection:
                    await update_outbox_metrics(connection)
                async with producer_client() as producer:
                    while not stop.is_set():
                        async with acquire_connection(pool) as connection:
                            published = await publish_batch(connection, producer)
                            await update_outbox_metrics(connection)
                        if not published:
                            await wait_or_stop(stop, 0.5)
            except (KafkaError, DatabaseUnavailable, asyncpg.PostgresError, OSError, TimeoutError):
                logger.warning("Relay unavailable; retrying in 2 seconds", exc_info=True)
                await wait_or_stop(stop, 2)


if __name__ == "__main__":
    configure_logging()
    asyncio.run(main())
