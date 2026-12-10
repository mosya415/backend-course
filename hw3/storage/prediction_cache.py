import json
import os
from collections.abc import Iterable

from fastapi import Request
from redis.asyncio import Redis
from redis.asyncio.retry import Retry
from redis.backoff import NoBackoff

DEFAULT_REDIS_URL = "redis://localhost:6379/0"


def open_redis() -> Redis:
    return Redis.from_url(
        os.getenv("REDIS_URL", DEFAULT_REDIS_URL),
        decode_responses=True,
        socket_connect_timeout=0.5,
        socket_timeout=0.5,
        retry=Retry(NoBackoff(), retries=0),
        max_connections=20,
    )


class PredictionCache:
    # Терминальные результаты неизменяемы до закрытия объявления. Пять минут
    # покрывают повторные запросы, ограничивая объём кэша и срок хранения ключей.
    TTL_SECONDS = 300

    def __init__(self, client: Redis, prefix: str = "moderation:result:v1"):
        self.client = client
        self.prefix = prefix

    def key(self, task_id: int) -> str:
        return f"{self.prefix}:{task_id}"

    async def get(self, task_id: int) -> dict | None:
        raw = await self.client.get(self.key(task_id))
        if raw is None:
            return None
        try:
            result = json.loads(raw)
        except (ValueError, TypeError):
            return None
        if not isinstance(result, dict) or result.get("task_id") != task_id:
            return None
        status = result.get("status")
        violation = result.get("is_violation")
        error = result.get("error_message")
        if status == "completed" and type(violation) is bool and error is None:
            return {"task_id": task_id, "status": status, "is_violation": violation, "error_message": None}
        if status == "failed" and violation is None and isinstance(error, str):
            return {"task_id": task_id, "status": status, "is_violation": None, "error_message": error}
        return None

    async def set(self, task_id: int, result: dict) -> None:
        await self.client.set(self.key(task_id), json.dumps(result), ex=self.TTL_SECONDS)

    async def delete(self, task_ids: Iterable[int]) -> None:
        keys = [self.key(task_id) for task_id in task_ids]
        if keys:
            await self.client.delete(*keys)


def get_prediction_cache(request: Request) -> PredictionCache:
    return request.app.state.prediction_cache
