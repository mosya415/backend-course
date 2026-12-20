from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock

import asyncpg
from fastapi.testclient import TestClient
import pytest

from main import app
from services import moderation


@pytest.fixture
def connection():
    return AsyncMock(spec=asyncpg.Connection)


@pytest.fixture
def client(connection, listing_cache_stub, monkeypatch):
    @asynccontextmanager
    async def acquire(**_):
        yield connection

    @asynccontextmanager
    async def transaction():
        yield

    connection.transaction = transaction
    connection.fetchval.return_value = 42
    with TestClient(app) as client:
        monkeypatch.setattr(app.state, "db_pool", SimpleNamespace(acquire=acquire))
        monkeypatch.setattr(app.state, "listing_cache", listing_cache_stub)
        yield client


@pytest.mark.parametrize(
    ("verified", "images_qty", "expected"),
    [(False, 0, True), (False, 2, False), (True, 0, False), (True, 2, False)],
)
def test_simple_predict_returns_boolean(client, connection, verified, images_qty, expected):
    connection.fetchrow.return_value = {
        "item_id": 42,
        "seller_id": 13,
        "is_verified_seller": verified,
        "name": "Стол",
        "description": "Деревянный стол",
        "category": 2,
        "images_qty": images_qty,
    }

    response = client.post("/simple_predict", params={"item_id": 42})

    assert response.status_code == 200
    assert response.json() is expected
    connection.fetchrow.assert_awaited_once()
    query, item_id = connection.fetchrow.call_args.args
    assert "JOIN users" in query
    assert item_id == 42


@pytest.mark.parametrize("item_id", [None, "", "text", "true", "1.5", "0", "-1", "2147483648"])
def test_invalid_item_id(client, connection, item_id):
    params = {} if item_id is None else {"item_id": item_id}

    response = client.post("/simple_predict", params=params)

    assert response.status_code == 400
    connection.fetchrow.assert_not_awaited()


def test_unknown_item(client, connection):
    connection.fetchrow.return_value = None

    response = client.post("/simple_predict", params={"item_id": 42})

    assert response.status_code == 404
    assert response.json() == {"detail": "Item not found"}


def test_query_failure(client, connection):
    connection.fetchrow.side_effect = asyncpg.PostgresError("Private database error")

    response = client.post("/simple_predict", params={"item_id": 42})

    assert response.status_code == 500
    assert response.json() == {"detail": "Internal server error"}


def test_prediction_failure(client, connection, monkeypatch):
    connection.fetchrow.return_value = {
        "item_id": 42,
        "seller_id": 13,
        "is_verified_seller": False,
        "name": "Стол",
        "description": "",
        "category": 2,
        "images_qty": 0,
    }

    def fail(_listing):
        raise RuntimeError("Private prediction error")

    monkeypatch.setattr(moderation, "predict_violation", fail)

    response = client.post("/simple_predict", params={"item_id": 42})

    assert response.status_code == 500
    assert response.json() == {"detail": "Internal server error"}
