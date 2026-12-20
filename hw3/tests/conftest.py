import os
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock
from pathlib import Path
import subprocess
import sys
from uuid import uuid4

import asyncpg
from httpx import ASGITransport, AsyncClient
import psycopg2
from psycopg2 import sql
import pytest
import pytest_asyncio

from database import DEFAULT_DATABASE_URL, get_connection
from main import app
from services import moderation
from services.moderation import SyncModel, model_settings
from storage.prediction_cache import ListingCache, PredictionCache, get_prediction_cache

PROJECT_ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture(scope="session")
def database_schema():
    dsn = os.getenv("TEST_DATABASE_URL", DEFAULT_DATABASE_URL)
    schema = f"test_hw3_{uuid4().hex}"
    connection = psycopg2.connect(dsn)
    connection.autocommit = True
    try:
        with connection.cursor() as cursor:
            cursor.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
        migration_dsn = psycopg2.extensions.make_dsn(
            dsn, options=f"-csearch_path={schema}"
        )
        migration_command = [
            sys.executable,
            "-m",
            "pgmigrate",
            "-d",
            str(PROJECT_ROOT / "db"),
            "-c",
            migration_dsn,
            "-m",
            schema,
            "-t",
            "latest",
            "migrate",
        ]
        # Повторный запуск проверяет, что применённая миграция не выполняется заново.
        subprocess.run(migration_command, check=True, capture_output=True, text=True)
        subprocess.run(migration_command, check=True, capture_output=True, text=True)
        yield dsn, schema
    finally:
        with connection.cursor() as cursor:
            cursor.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(schema)))
        connection.close()


@pytest_asyncio.fixture
async def db_connection(database_schema):
    dsn, schema = database_schema
    connection = await asyncpg.connect(dsn, server_settings={"search_path": schema})
    transaction = connection.transaction()
    await transaction.start()
    try:
        yield connection
    finally:
        try:
            await transaction.rollback()
        finally:
            await connection.close()


@pytest.fixture(autouse=True)
def disable_model_delay(monkeypatch):
    monkeypatch.setattr(moderation, "prediction_delay", lambda: 0)


@pytest.fixture
def cache_stub():
    cache = AsyncMock(spec=PredictionCache)
    cache.get.return_value = None
    return cache


@pytest.fixture
def listing_cache_stub():
    cache = AsyncMock(spec=ListingCache)
    cache.get.return_value = None
    return cache


@pytest_asyncio.fixture
async def db_client(db_connection, cache_stub, listing_cache_stub, monkeypatch):
    async def isolated_connection():
        yield db_connection

    @asynccontextmanager
    async def acquire(**_):
        yield db_connection

    monkeypatch.setattr(app.state, "db_pool", SimpleNamespace(acquire=acquire), raising=False)
    monkeypatch.setattr(app.state, "sync_model", SyncModel(model_settings), raising=False)
    monkeypatch.setattr(app.state, "listing_cache", listing_cache_stub, raising=False)
    app.dependency_overrides[get_connection] = isolated_connection
    app.dependency_overrides[get_prediction_cache] = lambda: cache_stub
    try:
        async with AsyncClient(
            transport=ASGITransport(app=app), base_url="http://test"
        ) as client:
            yield client
    finally:
        app.dependency_overrides.pop(get_connection, None)
        app.dependency_overrides.pop(get_prediction_cache, None)


@pytest.fixture
def db_listing_factory(db_connection):
    from repositories.listings import ListingRepository
    from repositories.users import UserRepository

    async def create_listing(*, verified=False, images_qty=0, violations_qty=0):
        user = await UserRepository(db_connection).create(
            first_name="Иван",
            last_name="Петров",
            is_verified=verified,
            violations_qty=violations_qty,
        )
        item = await ListingRepository(db_connection).create(
            seller_id=user.id,
            name="Стол",
            description="Деревянный стол",
            category=2,
            images_qty=images_qty,
        )
        return user, item

    return create_listing


@pytest_asyncio.fixture
async def db_client_without_database(cache_stub):
    async def no_connection():
        yield None

    app.dependency_overrides[get_connection] = no_connection
    app.dependency_overrides[get_prediction_cache] = lambda: cache_stub
    try:
        async with AsyncClient(
            transport=ASGITransport(app=app), base_url="http://test"
        ) as client:
            yield client
    finally:
        app.dependency_overrides.pop(get_connection, None)
        app.dependency_overrides.pop(get_prediction_cache, None)
