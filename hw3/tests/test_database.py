import asyncpg
import pytest

from repositories.listings import ListingRepository
from repositories.users import UserRepository

pytestmark = pytest.mark.integration


async def test_create_and_get_user(db_connection):
    users = UserRepository(db_connection)

    created = await users.create("Иван", "Петров", is_verified=True, violations_qty=3)
    loaded = await users.get(created.id)

    assert loaded == created
    assert loaded.first_name == "Иван"
    assert loaded.last_name == "Петров"
    assert loaded.is_verified is True
    assert loaded.violations_qty == 3


async def test_user_defaults(db_connection):
    user = await UserRepository(db_connection).create("Анна", "Смирнова")

    assert user.is_verified is False
    assert user.violations_qty == 0


async def test_missing_user(db_connection):
    assert await UserRepository(db_connection).get(2_147_483_647) is None


async def test_create_listing_and_join_seller(db_connection, db_listing_factory):
    user, item = await db_listing_factory(verified=True, images_qty=2)

    listing = await ListingRepository(db_connection).get_for_prediction(item.id)

    assert listing.item_id == item.id
    assert listing.seller_id == user.id
    assert listing.is_verified_seller is True
    assert listing.name == "Стол"
    assert listing.description == "Деревянный стол"
    assert listing.category == 2
    assert listing.images_qty == 2


async def test_foreign_key_rejects_unknown_seller(db_connection):
    with pytest.raises(asyncpg.ForeignKeyViolationError):
        await ListingRepository(db_connection).create(
            seller_id=2_147_483_647,
            name="Стол",
            description="",
            category=2,
            images_qty=0,
        )


async def test_negative_images_rejected(db_connection, db_listing_factory):
    user, _ = await db_listing_factory()
    with pytest.raises(asyncpg.CheckViolationError):
        await ListingRepository(db_connection).create(user.id, "Стол", "", 2, -1)


async def test_negative_violations_rejected(db_connection):
    with pytest.raises(asyncpg.CheckViolationError):
        await UserRepository(db_connection).create("Иван", "Петров", violations_qty=-1)


@pytest.mark.parametrize(
    ("verified", "images_qty", "expected"),
    [(False, 0, True), (False, 1, False), (True, 0, False), (True, 1, False)],
)
async def test_prediction_from_database(
    db_client, db_listing_factory, verified, images_qty, expected
):
    _, item = await db_listing_factory(verified=verified, images_qty=images_qty)

    response = await db_client.post("/simple_predict", params={"item_id": item.id})

    assert response.status_code == 200
    assert response.json() is expected


async def test_prediction_reads_current_seller_state(db_connection, db_client, db_listing_factory):
    user, item = await db_listing_factory()
    first_response = await db_client.post("/simple_predict", params={"item_id": item.id})
    await db_connection.execute("UPDATE users SET is_verified = TRUE WHERE id = $1", user.id)

    second_response = await db_client.post("/simple_predict", params={"item_id": item.id})

    assert first_response.json() is True
    assert second_response.json() is False


async def test_unknown_item_in_database(db_client):
    response = await db_client.post("/simple_predict", params={"item_id": 2_147_483_647})

    assert response.status_code == 404


async def test_database_queries_are_parameterized(db_connection):
    value = "Иван'); DROP TABLE users; --"
    users = UserRepository(db_connection)

    user = await users.create(value, "Петров")
    loaded = await users.get(user.id)

    assert loaded.first_name == value


async def test_fixtures_start_without_rows(db_connection):
    assert await db_connection.fetchval("SELECT count(*) FROM users") == 0
    assert await db_connection.fetchval("SELECT count(*) FROM items") == 0
