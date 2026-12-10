import json
from uuid import uuid4

import asyncpg

REQUEST_TOPIC = "moderation.requests"
DLQ_TOPIC = "moderation.requests.dlq"


async def enqueue(connection: asyncpg.Connection, item_id: int) -> int | None:
    async with connection.transaction():
        # Сериализует постановку задач одного объявления, включая порядок outbox.
        exists = await connection.fetchval("SELECT id FROM items WHERE id = $1 FOR UPDATE", item_id)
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
    def __init__(self, connection: asyncpg.Connection):
        self.connection = connection

    async def get_result(self, task_id: int) -> dict | None:
        row = await self.connection.fetchrow(
            """
            SELECT id AS task_id, status, is_violation, error_message
            FROM moderation_results WHERE id = $1
            """,
            task_id,
        )
        return dict(row) if row is not None else None
