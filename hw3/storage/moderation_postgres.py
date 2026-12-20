import json
from contextlib import asynccontextmanager
from uuid import uuid4

import asyncpg

from clients.postgres import acquire_connection
from observability.tracing import trace_id

REQUEST_TOPIC = "moderation.requests"
DLQ_TOPIC = "moderation.requests.dlq"


async def enqueue(connection: asyncpg.Connection, item_id: int) -> int | None:
    async with connection.transaction():
        exists = await connection.fetchval(
            "SELECT id FROM items WHERE id = $1 AND NOT is_closed FOR UPDATE", item_id,
        )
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
            """INSERT INTO outbox (event_id, topic, key, payload, trace_id)
               VALUES ($1, $2, $3, $4::jsonb, $5)""",
            event_id, REQUEST_TOPIC, str(item_id), json.dumps(payload), trace_id.get(),
        )
        return task["id"]


class ModerationPostgres:
    def __init__(self, pool: asyncpg.Pool):
        self.pool = pool

    @asynccontextmanager
    async def locked_result(self, task_id: int):
        # Hold the row lock through cache population so /close cannot race a late cache write.
        async with acquire_connection(self.pool) as connection, connection.transaction():
            row = await connection.fetchrow(
                """SELECT id AS task_id, status, is_violation, error_message
                   FROM moderation_results WHERE id = $1 FOR KEY SHARE""",
                task_id,
            )
            yield dict(row) if row is not None else None

    @asynccontextmanager
    async def close_listing(self, item_id: int):
        async with acquire_connection(self.pool) as connection, connection.transaction():
            closed = await connection.fetchval(
                "UPDATE items SET is_closed = TRUE WHERE id = $1 RETURNING id", item_id,
            )
            if closed is None:
                yield None
                return
            rows = await connection.fetch(
                "DELETE FROM moderation_results WHERE item_id = $1 RETURNING id", item_id,
            )
            yield [row["id"] for row in rows]
