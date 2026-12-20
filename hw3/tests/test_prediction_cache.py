from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import pytest
import pytest_asyncio
from redis.exceptions import ConnectionError

from main import app
from repositories.moderation_tasks import TaskRepository, enqueue
from storage.moderation_postgres import ModerationPostgres
from storage.prediction_cache import PredictionCache, get_prediction_cache, open_redis


@pytest.fixture
def finished():
    return {
        "task_id": 42,
        "status": "completed",
        "is_violation": False,
        "error_message": None,
    }


@pytest.fixture
def repository_parts(cache_stub, listing_cache_stub):
    @asynccontextmanager
    async def transaction():
        yield

    connection = SimpleNamespace(fetchrow=AsyncMock(), fetchval=AsyncMock(), fetch=AsyncMock(), transaction=transaction)

    @asynccontextmanager
    async def acquire(**_):
        yield connection

    pool = SimpleNamespace(acquire=Mock(side_effect=acquire))
    return TaskRepository(ModerationPostgres(pool), cache_stub, listing_cache_stub), pool, connection


async def test_cache_hit_does_not_acquire_connection(repository_parts, cache_stub, finished):
    repo, pool, _ = repository_parts
    cache_stub.get.return_value = finished

    assert await repo.get_result(42) == finished

    cache_stub.get.assert_awaited_once_with(42)
    pool.acquire.assert_not_called()
    cache_stub.set.assert_not_awaited()


async def test_cache_miss_fetches_and_writes_result(repository_parts, cache_stub, finished):
    repo, _, connection = repository_parts
    connection.fetchrow.return_value = finished

    assert await repo.get_result(42) == finished

    assert connection.fetchrow.call_args.args[1:] == (42,)
    cache_stub.set.assert_awaited_once_with(42, finished)


@pytest.mark.parametrize("row", [None, {
    "task_id": 42, "status": "pending", "is_violation": None, "error_message": None,
}])
async def test_missing_and_pending_results_are_not_cached(repository_parts, cache_stub, row):
    repo, _, connection = repository_parts
    connection.fetchrow.return_value = row

    assert await repo.get_result(42) == row

    cache_stub.set.assert_not_awaited()


async def test_reads_fall_back_to_postgres_during_redis_error(repository_parts, cache_stub, finished):
    repo, _, connection = repository_parts
    cache_stub.get.side_effect = ConnectionError("redis unavailable")
    cache_stub.set.side_effect = ConnectionError("redis unavailable")
    connection.fetchrow.return_value = finished

    assert await repo.get_result(42) == finished


@pytest_asyncio.fixture
async def real_cache():
    prefix = f"test:moderation:{uuid4().hex}"
    async with open_redis() as redis:
        cache = PredictionCache(redis, prefix)
        try:
            yield cache
        finally:
            keys = [key async for key in redis.scan_iter(match=f"{prefix}:*")]
            if keys:
                await redis.delete(*keys)


@pytest.mark.integration
async def test_real_redis_round_trip_ttl_and_delete(real_cache, finished):
    assert await real_cache.get(42) is None
    await real_cache.set(42, finished)
    assert await real_cache.get(42) == finished
    assert 0 < await real_cache.client.ttl(real_cache.key(42)) <= real_cache.TTL_SECONDS
    await real_cache.delete([42])
    assert await real_cache.get(42) is None


@pytest.mark.integration
async def test_corrupted_redis_value_is_a_miss(real_cache):
    await real_cache.client.set(real_cache.key(42), "not valid JSON")
    assert await real_cache.get(42) is None


async def completed_task(connection, item_id, *, result):
    task_id = await enqueue(connection, item_id)
    await connection.execute(
        """UPDATE moderation_results SET status = 'completed', is_violation = $2,
           processed_at = now() WHERE id = $1""",
        task_id, result,
    )
    return task_id


@pytest.mark.integration
async def test_http_cache_hit_and_close(db_connection, db_client, db_listing_factory, real_cache):
    app.dependency_overrides[get_prediction_cache] = lambda: real_cache
    _, item = await db_listing_factory()
    _, other_item = await db_listing_factory()
    first = await completed_task(db_connection, item.id, result=True)
    second = await completed_task(db_connection, item.id, result=False)
    unrelated = await completed_task(db_connection, other_item.id, result=False)
    pending = await enqueue(db_connection, item.id)
    for task_id in (first, second, unrelated):
        response = await db_client.get(f"/moderation_result/{task_id}")
        assert response.status_code == 200
        assert await real_cache.get(task_id) == response.json()

    pool = app.state.db_pool
    app.state.db_pool = SimpleNamespace(acquire=Mock(side_effect=AssertionError("unexpected database query")))
    try:
        assert (await db_client.get(f"/moderation_result/{second}")).json()["is_violation"] is False
    finally:
        app.state.db_pool = pool

    assert (await db_client.post("/close", params={"item_id": item.id})).status_code == 204
    assert await db_connection.fetchval("SELECT is_closed FROM items WHERE id = $1", item.id) is True
    for task_id in (first, second, pending):
        assert await real_cache.get(task_id) is None
        assert (await db_client.get(f"/moderation_result/{task_id}")).status_code == 404
    assert (await real_cache.get(unrelated))["is_violation"] is False
    assert (await db_client.post("/async_predict", json={"item_id": item.id})).status_code == 404
    assert (await db_client.post("/simple_predict", params={"item_id": item.id})).status_code == 404
    assert (await db_client.post("/close", params={"item_id": item.id})).status_code == 204


@pytest.mark.integration
async def test_close_rollback_when_redis_delete_fails(db_connection, db_client, db_listing_factory, cache_stub):
    _, item = await db_listing_factory()
    task_id = await completed_task(db_connection, item.id, result=True)
    cache_stub.delete.side_effect = ConnectionError("redis unavailable")

    assert (await db_client.post("/close", params={"item_id": item.id})).status_code == 503
    assert await db_connection.fetchval("SELECT is_closed FROM items WHERE id = $1", item.id) is False
    assert await db_connection.fetchval("SELECT status FROM moderation_results WHERE id = $1", task_id) == "completed"


@pytest.mark.parametrize("item_id", [None, "0", "-1", "a", str(2**31)])
async def test_close_validates_id(db_client_without_database, item_id):
    params = {} if item_id is None else {"item_id": item_id}
    assert (await db_client_without_database.post("/close", params=params)).status_code == 400


@pytest.mark.integration
async def test_close_unknown_item(db_client):
    assert (await db_client.post("/close", params={"item_id": 2_147_483_647})).status_code == 404


async def test_close_invalidates_only_deleted_results(repository_parts, cache_stub, listing_cache_stub):
    repo, _, connection = repository_parts
    connection.fetchval.return_value = 9
    connection.fetch.return_value = [{"id": 17}, {"id": 29}]

    assert await repo.close_item(9)
    cache_stub.delete.assert_awaited_once_with([17, 29])
    listing_cache_stub.delete.assert_awaited_once_with(9)


@pytest.mark.integration
async def test_simple_predict_warms_redis_and_close_invalidates_listing(
    db_client, db_listing_factory, real_cache,
):
    from storage.prediction_cache import ListingCache

    listing_cache = ListingCache(real_cache.client, f"{real_cache.prefix}:listing")
    app.state.listing_cache = listing_cache
    _, item = await db_listing_factory(verified=True)
    target = f"/simple_predict?item_id={item.id}"
    assert (await db_client.post(target)).json() is False
    assert await listing_cache.get(item.id) is False
    pool = app.state.db_pool
    app.state.db_pool = SimpleNamespace(acquire=Mock(side_effect=AssertionError("cache hit queried PostgreSQL")))
    try:
        assert (await db_client.post(target)).json() is False
    finally:
        app.state.db_pool = pool
    assert (await db_client.post(f"/close?item_id={item.id}")).status_code == 204
    assert await listing_cache.get(item.id) is None
    assert (await db_client.post(target)).status_code == 404
