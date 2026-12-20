import asyncio
import json
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import asyncpg
import pytest
from prometheus_client import REGISTRY
from aiokafka import TopicPartition
from aiokafka.errors import KafkaConnectionError

from jobs import moderation_worker as worker
from jobs.moderation_monitor import STATS_SQL
from jobs.outbox_cleanup import CLEANUP_LOCK, cleanup
from jobs.outbox_relay import publish_batch
from repositories.moderation_tasks import DLQ_TOPIC, REQUEST_TOPIC, enqueue
from services import moderation


@pytest.fixture
def broker():
    return SimpleNamespace(send_and_wait=AsyncMock())


@pytest.fixture
def pool(db_connection):
    @asynccontextmanager
    async def acquire(**_):
        yield db_connection

    return SimpleNamespace(acquire=acquire)


@pytest.fixture
def build_message():
    def make(payload, item_id, offset=11):
        return SimpleNamespace(
            key=str(item_id).encode(), value=json.dumps(payload).encode(),
            topic=REQUEST_TOPIC, partition=2, offset=offset,
        )

    return make


async def get_pending_payload(connection, item_id):
    task_id = await enqueue(connection, item_id)
    payload = await connection.fetchval("SELECT payload::text FROM outbox WHERE key = $1", str(item_id))
    return task_id, json.loads(payload)


@pytest.mark.integration
async def test_enqueue_and_rollback(db_connection, db_client, db_listing_factory):
    _, item = await db_listing_factory()
    response = await db_client.post("/async_predict", json={"item_id": item.id})
    assert response.status_code == 202
    task_id = response.json()["task_id"]
    result = await db_client.get(f"/moderation_result/{task_id}")
    assert result.json() == {
        "task_id": task_id, "status": "pending", "is_violation": None, "error_message": None,
    }
    row = await db_connection.fetchrow("SELECT * FROM outbox")
    payload = json.loads(row["payload"])
    assert row["topic"] == REQUEST_TOPIC and row["key"] == str(item.id)
    assert payload["task_id"] == task_id and payload["event_id"] == str(row["event_id"])

    await db_connection.execute("ALTER TABLE outbox ADD CHECK (key = 'unused') NOT VALID")
    failed = await db_client.post("/async_predict", json={"item_id": item.id})
    assert failed.status_code == 500
    assert await db_connection.fetchval("SELECT count(*) FROM moderation_results") == 1
    assert await db_connection.fetchval("SELECT count(*) FROM outbox") == 1


@pytest.mark.integration
async def test_unknown_item_and_task(db_client):
    assert (await db_client.post("/async_predict", json={"item_id": 2_147_483_647})).status_code == 404
    assert (await db_client.get("/moderation_result/2147483647")).status_code == 404


@pytest.mark.parametrize("payload", [{}, {"item_id": 0}, {"item_id": True}, {"item_id": "1"}, {"item_id": 2**31}])
async def test_async_predict_validation(db_client_without_database, payload):
    response = await db_client_without_database.post("/async_predict", json=payload)
    assert response.status_code == 400


@pytest.mark.parametrize("task_id", ["0", "-2", "bad", str(2**31)])
async def test_result_validation(db_client_without_database, task_id):
    assert (await db_client_without_database.get(f"/moderation_result/{task_id}")).status_code == 400


@pytest.mark.integration
async def test_relay_retries_in_order(db_connection, db_listing_factory, broker):
    _, item = await db_listing_factory()
    first = await enqueue(db_connection, item.id)
    second = await enqueue(db_connection, item.id)
    broker.send_and_wait.side_effect = KafkaConnectionError("offline")
    with pytest.raises(KafkaConnectionError):
        await publish_batch(db_connection, broker)
    assert await db_connection.fetchval("SELECT count(*) FROM outbox WHERE published_at IS NULL") == 2

    broker.send_and_wait.reset_mock(side_effect=True)
    assert await publish_batch(db_connection, broker) == 1
    assert await publish_batch(db_connection, broker) == 1
    assert await publish_batch(db_connection, broker) == 0
    assert [json.loads(call.kwargs["value"])["task_id"] for call in broker.send_and_wait.call_args_list] == [first, second]
    assert await db_connection.fetchval("SELECT count(*) FROM outbox WHERE published_at IS NOT NULL") == 2


@pytest.mark.integration
async def test_worker_deduplicates_and_preserves_false(
    db_connection, db_client, db_listing_factory, pool, broker, build_message, monkeypatch,
):
    _, item = await db_listing_factory(verified=True)
    task_id, payload = await get_pending_payload(db_connection, item.id)
    prediction = Mock(wraps=moderation.predict_violation)
    monkeypatch.setattr(moderation, "predict_violation", prediction)
    message = build_message(payload, item.id)

    await worker.handle_message(pool, broker, message)
    await worker.handle_message(pool, broker, message)

    prediction.assert_called_once()
    response = await db_client.get(f"/moderation_result/{task_id}")
    assert response.json() == {
        "task_id": task_id, "status": "completed", "is_violation": False, "error_message": None,
    }
    broker.send_and_wait.assert_not_awaited()


@pytest.mark.integration
@pytest.mark.parametrize(
    ("effects", "status", "attempts"),
    [
        ([TimeoutError(), TimeoutError(), True], "completed", 3),
        ([worker.PermanentModerationError("invalid")], "failed", 1),
        ([TimeoutError(), TimeoutError(), TimeoutError()], "failed", 3),
    ],
)
async def test_worker_retries_or_routes_to_dlq(
    db_connection, db_client, db_listing_factory, pool, broker, build_message, monkeypatch,
    effects, status, attempts,
):
    _, item = await db_listing_factory()
    task_id, payload = await get_pending_payload(db_connection, item.id)
    prediction = Mock(side_effect=effects)
    monkeypatch.setattr(moderation, "predict_violation", prediction)
    monkeypatch.setattr(worker, "backoff_delay", lambda _: 0)
    message = build_message(payload, item.id)

    retries = REGISTRY.get_sample_value("moderation_retries_total")
    dlq = REGISTRY.get_sample_value("moderation_dlq_total")
    await worker.handle_message(pool, broker, message)

    assert REGISTRY.get_sample_value("moderation_retries_total") - retries == attempts - 1
    assert REGISTRY.get_sample_value("moderation_dlq_total") - dlq == (status == "failed")
    assert prediction.call_count == attempts
    result = (await db_client.get(f"/moderation_result/{task_id}")).json()
    assert result["status"] == status
    if status == "completed":
        assert result["is_violation"] is True
        broker.send_and_wait.assert_not_awaited()
    else:
        assert result["error_message"]
        call = broker.send_and_wait.call_args
        assert call.args == (DLQ_TOPIC,) and call.kwargs["key"] == message.key
        failure = json.loads(call.kwargs["value"])
        assert failure["original_message"] == payload
        assert failure["attempts"] == attempts
        assert (failure["topic"], failure["partition"], failure["offset"]) == (REQUEST_TOPIC, 2, 11)


async def test_worker_invalid_json_goes_to_dlq(broker, build_message):
    message = build_message({}, 1)
    message.value = b"\xff"
    await worker.handle_message(None, broker, message)
    assert broker.send_and_wait.call_args.args == (DLQ_TOPIC,)
    assert json.loads(broker.send_and_wait.call_args.kwargs["value"])["original_message"] == {"base64": "/w=="}


async def test_worker_finishes_and_commits_inflight_on_shutdown(monkeypatch, build_message):
    stop = asyncio.Event()
    message = build_message({}, 1)
    partition = TopicPartition(REQUEST_TOPIC, message.partition)
    consumer = SimpleNamespace(getmany=AsyncMock(return_value={partition: [message]}), commit=AsyncMock())

    async def process(*_):
        consumer.commit.assert_not_awaited()
        stop.set()

    monkeypatch.setattr(worker, "handle_message", process)
    await worker.consume(None, consumer, None, stop)
    consumer.getmany.assert_awaited_once()
    consumer.commit.assert_awaited_once_with({partition: message.offset + 1})


@pytest.mark.parametrize(("attempt", "expected"), [(0, 0.5), (1, 1), (2, 2), (3, 4), (5, 4)])
def test_backoff(attempt, expected):
    assert expected <= worker.backoff_delay(attempt) <= expected + 0.25


@pytest.mark.integration
async def test_audit_logs_prediction(db_client, db_listing_factory, tmp_path, monkeypatch):
    monkeypatch.setenv("MODERATION_LOG_DIR", str(tmp_path))
    _, item = await db_listing_factory()
    response = await db_client.post("/simple_predict", params={"item_id": item.id})
    assert response.json() is True
    record = json.loads((tmp_path / "predictions.jsonl").read_text())
    assert record["item_id"] == item.id and record["is_violation"] is True
    assert record["endpoint"] == "/simple_predict" and datetime.fromisoformat(record["time"]).tzinfo == UTC


@pytest.mark.integration
async def test_monitor_and_cleanup(db_connection, db_listing_factory):
    _, item = await db_listing_factory()
    await enqueue(db_connection, item.id)
    await db_connection.execute("UPDATE moderation_results SET created_at = now() - interval '11 min'")
    assert (await db_connection.fetchrow(STATS_SQL))["oldest_pending_seconds"] >= 660
    await db_connection.execute("""UPDATE outbox SET published_at = now() - interval '2 days'""")
    await db_connection.execute(
        "INSERT INTO processed_events VALUES ($1, now() - interval '8 days'), ($2, now())",
        uuid4(), uuid4(),
    )
    assert await cleanup(db_connection)
    assert await db_connection.fetchval("SELECT count(*) FROM outbox") == 0
    assert await db_connection.fetchval("SELECT count(*) FROM processed_events") == 1


@pytest.mark.integration
async def test_cleanup_does_nothing_while_other_session_holds_lock(
    database_schema, db_connection, db_listing_factory,
):
    dsn, schema = database_schema
    _, item = await db_listing_factory()
    await enqueue(db_connection, item.id)
    await db_connection.execute("UPDATE outbox SET published_at = now() - interval '2 days'")
    await db_connection.execute(
        "INSERT INTO processed_events VALUES ($1, now() - interval '8 days')", uuid4(),
    )
    owner = await asyncpg.connect(dsn, server_settings={"search_path": schema})
    try:
        await owner.execute("SELECT pg_advisory_lock($1::bigint)", CLEANUP_LOCK)
        assert not await cleanup(db_connection)
        assert await db_connection.fetchval("SELECT count(*) FROM outbox") == 1
        assert await db_connection.fetchval("SELECT count(*) FROM processed_events") == 1
        await owner.execute("SELECT pg_advisory_unlock($1::bigint)", CLEANUP_LOCK)
        assert await cleanup(db_connection)
        assert not await db_connection.fetchval("SELECT count(*) FROM outbox")
        assert not await db_connection.fetchval("SELECT count(*) FROM processed_events")
    finally:
        await owner.close()


@pytest.mark.integration
async def test_trace_crosses_api_outbox_relay_worker(
    db_connection, db_client, db_listing_factory, pool, broker, build_message,
):
    from observability.tracing import trace_id

    _, item = await db_listing_factory()
    expected = "trace-test-42"
    response = await db_client.post("/async_predict", json={"item_id": item.id},
                                    headers={"X-Request-ID": expected})
    assert response.status_code == 202 and response.headers["X-Request-ID"] == expected
    assert await db_connection.fetchval("SELECT trace_id FROM outbox") == expected
    assert await publish_batch(db_connection, broker) == 1
    outgoing = broker.send_and_wait.call_args.kwargs
    assert outgoing["headers"] == [("trace_id", expected.encode())]
    message = build_message(json.loads(outgoing["value"]), item.id)
    message.headers = outgoing["headers"]
    seen = []

    async def evaluate(_):
        seen.append(trace_id.get())
        return False

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(moderation, "evaluate", evaluate)
        await worker.handle_message(pool, broker, message)
    assert seen == [expected]
    assert trace_id.get() is None
