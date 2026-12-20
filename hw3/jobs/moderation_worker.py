import asyncio
import base64
import json
import logging
import random
from datetime import UTC, datetime
from uuid import UUID

import asyncpg
from aiokafka import TopicPartition
from aiokafka.errors import KafkaError
from prometheus_client import start_http_server
from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, ValidationError

from clients.kafka import consumer_client, producer_client
from clients.postgres import DatabaseUnavailable, acquire_connection, open_pool
from jobs.kafka import stop_on_signals, wait_or_stop
from repositories.listings import ListingRepository
from observability.metrics import DLQ, E2E, MESSAGES, RETRIES
from observability.tracing import configure_logging, trace_id, traced, validated_id
from storage.moderation_postgres import DLQ_TOPIC, REQUEST_TOPIC
from services import moderation

logger = logging.getLogger(__name__)
DB_ERRORS = (asyncpg.PostgresError, asyncpg.InterfaceError, OSError, TimeoutError)
MAX_ATTEMPTS = 3


class TemporaryModerationError(Exception):
    pass


class PermanentModerationError(Exception):
    pass


class Event(BaseModel):
    model_config = ConfigDict(strict=True)
    event_id: UUID
    task_id: int = Field(gt=0, le=2_147_483_647)
    item_id: int = Field(gt=0, le=2_147_483_647)
    created_at: AwareDatetime


def backoff_delay(attempt: int) -> float:
    return min(0.5 * 2 ** attempt, 4.0) + random.uniform(0, 0.25)


async def claim_event(connection, event_id: UUID) -> bool:
    claimed = await connection.fetchval(
        """INSERT INTO processed_events (event_id) VALUES ($1)
           ON CONFLICT DO NOTHING RETURNING event_id""",
        event_id,
    )
    if claimed is None:
        logger.info("Skipping duplicate event %s", event_id)
    return claimed is not None


async def process_event(pool, event: Event) -> None:
    try:
        async with acquire_connection(pool) as connection:
            if await connection.fetchval("SELECT 1 FROM processed_events WHERE event_id = $1", event.event_id):
                MESSAGES.labels("duplicate").inc()
                return
            task_item = await connection.fetchval(
                "SELECT item_id FROM moderation_results WHERE id = $1 AND status = 'pending'",
                event.task_id,
            )
            if task_item != event.item_id:
                raise PermanentModerationError("Pending task does not match the event")
            listing = await ListingRepository(connection).get_for_prediction(event.item_id)
        if listing is None:
            raise PermanentModerationError("Item not found")
        try:
            result = await moderation.evaluate_with_timeout(listing)
        except (moderation.ModelTimedOut, moderation.ModelError) as exc:
            raise TemporaryModerationError(str(exc)) from exc
        except (TemporaryModerationError, PermanentModerationError):
            raise
        except Exception as exc:
            logger.exception("Prediction failed for task %s", event.task_id)
            raise PermanentModerationError("Prediction failed") from exc

        async with acquire_connection(pool) as connection, connection.transaction():
            if not await claim_event(connection, event.event_id):
                MESSAGES.labels("duplicate").inc()
                return
            open_item = await connection.fetchval(
                "SELECT id FROM items WHERE id = $1 AND NOT is_closed FOR SHARE", event.item_id,
            )
            if open_item is None:
                raise PermanentModerationError("Item is closed or missing")
            elapsed = await connection.fetchval(
                """UPDATE moderation_results
                   SET status = 'completed', is_violation = $2, processed_at = clock_timestamp()
                   WHERE id = $1 AND status = 'pending'
                   RETURNING EXTRACT(EPOCH FROM processed_at - created_at)::double precision""",
                event.task_id, result,
            )
        if elapsed is not None:
            E2E.observe(max(0, elapsed))
            MESSAGES.labels("completed").inc()
            logger.info("Completed moderation task %s", event.task_id)
    except (*DB_ERRORS, DatabaseUnavailable) as exc:
        raise TemporaryModerationError("Database temporarily unavailable") from exc


async def handle_with_retry(process, event: Event) -> tuple[Exception | None, int]:
    for attempt in range(MAX_ATTEMPTS):
        try:
            await process(event)
            return None, attempt + 1
        except TemporaryModerationError as exc:
            if attempt == MAX_ATTEMPTS - 1:
                return exc, attempt + 1
            RETRIES.inc()
            await asyncio.sleep(backoff_delay(attempt))
        except PermanentModerationError as exc:
            return exc, attempt + 1
    raise AssertionError("MAX_ATTEMPTS must be positive")


async def send_dlq(producer, message, error: Exception, attempts: int) -> None:
    try:
        original = json.loads(message.value)
    except (ValueError, TypeError):
        original = {"base64": base64.b64encode(message.value or b"").decode("ascii")}
    payload = {
        "original_message": original,
        "error_type": type(error).__name__,
        "error_message": str(error),
        "attempts": attempts,
        "failed_at": datetime.now(UTC).isoformat(),
        "topic": message.topic,
        "partition": message.partition,
        "offset": message.offset,
    }
    current = trace_id.get()
    headers = [("trace_id", current.encode())] if current else []
    async with asyncio.timeout(8):
        await producer.send_and_wait(DLQ_TOPIC, key=message.key, value=json.dumps(payload).encode(), headers=headers)
    DLQ.inc()


async def handle_message(pool, producer, message) -> None:
    raw = dict(getattr(message, "headers", ()) or ()).get("trace_id")
    with traced(validated_id(raw.decode("ascii", errors="replace")) if raw else None):
        await process_message(pool, producer, message)


async def process_message(pool, producer, message) -> None:
    try:
        event = Event.model_validate_json(message.value)
        if message.key != str(event.item_id).encode():
            raise PermanentModerationError("Kafka key does not match item_id")
    except (ValidationError, PermanentModerationError):
        await send_dlq(producer, message, PermanentModerationError("Invalid event or key"), 1)
        MESSAGES.labels("failed").inc()
        return

    async def process(event: Event) -> None:
        await process_event(pool, event)

    error, attempts = await handle_with_retry(process, event)
    if error is None:
        return
    async with acquire_connection(pool) as connection, connection.transaction():
        if not await claim_event(connection, event.event_id):
            MESSAGES.labels("duplicate").inc()
            return
        elapsed = await connection.fetchval(
            """UPDATE moderation_results
               SET status = 'failed', error_message = $3, processed_at = clock_timestamp()
               WHERE id = $1 AND item_id = $2 AND status = 'pending'
               RETURNING EXTRACT(EPOCH FROM processed_at - created_at)::double precision""",
            event.task_id, event.item_id, str(error),
        )
        # Failed publishing rolls back both the result and the deduplication record.
        await send_dlq(producer, message, error, attempts)
    if elapsed is not None:
        E2E.observe(max(0, elapsed))
    MESSAGES.labels("failed").inc()
    logger.warning("Moderation task %s failed: %s", event.task_id, error)


async def consume(pool, consumer, producer, stop: asyncio.Event) -> None:
    while not stop.is_set():
        received = await consumer.getmany(timeout_ms=500, max_records=1)
        for records in received.values():
            for message in records:
                if stop.is_set():
                    return
                await handle_message(pool, producer, message)
                partition = TopicPartition(message.topic, message.partition)
                await consumer.commit({partition: message.offset + 1})


async def main() -> None:
    start_http_server(8001)
    stop = stop_on_signals()
    async with open_pool() as pool:
        while not stop.is_set():
            consumer = consumer_client(REQUEST_TOPIC)
            try:
                async with producer_client() as producer:
                    async with consumer:
                        logger.info("Moderation worker started")
                        await consume(pool, consumer, producer, stop)
            except (KafkaError, DatabaseUnavailable, *DB_ERRORS):
                logger.warning("Worker interrupted; uncommitted messages will be retried", exc_info=True)
                await wait_or_stop(stop, 2)
            finally:
                await consumer.stop()


if __name__ == "__main__":
    configure_logging()
    asyncio.run(main())
