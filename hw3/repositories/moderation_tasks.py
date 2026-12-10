import json
import logging
from uuid import uuid4

import asyncpg
from redis.exceptions import RedisError

from storage.prediction_cache import PredictionCache

REQUEST_TOPIC = "moderation.requests"
DLQ_TOPIC = "moderation.requests.dlq"
logger = logging.getLogger(__name__)


async def enqueue(connection: asyncpg.Connection, item_id: int) -> int | None:
    async with connection.transaction():
        # Сериализует постановку задач одного объявления, включая порядок outbox.
        exists = await connection.fetchval("SELECT id FROM items WHERE id = $1 AND NOT is_closed FOR UPDATE", item_id)
        if exists is None:
            return None
        task = await connection.fetchrow(
            "INSERT INTO moderation_results (item_id) VALUES ($1) RETURNING id, created_at",
            item_id,
        )
        event_id = uuid4()
        payload = {
            "event_id": str(event_id),
            "task_id": task["id"],
            "item_id": item_id,
            "created_at": task["created_at"].isoformat(),
        }
        await connection.execute(
            "INSERT INTO outbox (event_id, topic, key, payload) VALUES ($1, $2, $3, $4::jsonb)",
            event_id, REQUEST_TOPIC, str(item_id), json.dumps(payload),
        )
        return task["id"]


class TaskRepository:
    def __init__(self, pool: asyncpg.Pool, cache: PredictionCache):
        self.pool = pool
        self.cache = cache

    async def get_result(self, task_id: int) -> dict | None:
        try:
            cached = await self.cache.get(task_id)
        except RedisError:
            logger.warning("Cannot read result cache for task %s", task_id)
            cached = None
        if cached is not None:
            return cached

        async with self.pool.acquire(timeout=5) as connection, connection.transaction():
            # /close ждёт освобождения строки перед удалением результата и ключа.
            row = await connection.fetchrow(
                """
                SELECT id AS task_id, status, is_violation, error_message
                FROM moderation_results WHERE id = $1 FOR KEY SHARE
                """,
                task_id,
            )
            if row is None:
                return None
            result = dict(row)
            # Pending меняется воркером, поэтому в кэш попадают только терминальные результаты.
            if result["status"] != "pending":
                try:
                    await self.cache.set(task_id, result)
                except RedisError:
                    logger.warning("Cannot cache result for task %s", task_id)
            return result

    async def close_item(self, item_id: int) -> bool:
        async with self.pool.acquire(timeout=5) as connection, connection.transaction():
            closed = await connection.fetchval(
                "UPDATE items SET is_closed = TRUE WHERE id = $1 RETURNING id",
                item_id,
            )
            if closed is None:
                return False
            rows = await connection.fetch(
                "DELETE FROM moderation_results WHERE item_id = $1 RETURNING id",
                item_id,
            )
            # При сбое Redis транзакция откатывается, поэтому закрыть объявление
            # и одновременно оставить старый результат видимым нельзя.
            await self.cache.delete(row["id"] for row in rows)
            return True
