import asyncpg

from models import Item, Listing


class ListingRepository:
    def __init__(self, connection: asyncpg.Connection) -> None:
        self.connection = connection

    async def create(
        self,
        seller_id: int,
        name: str,
        description: str,
        category: int,
        images_qty: int,
    ) -> Item:
        row = await self.connection.fetchrow(
            """
            INSERT INTO items (seller_id, name, description, category, images_qty)
            VALUES ($1, $2, $3, $4, $5)
            RETURNING id, seller_id, name, description, category, images_qty
            """,
            seller_id,
            name,
            description,
            category,
            images_qty,
        )
        return Item(**dict(row))

    async def get_for_prediction(self, item_id: int) -> Listing | None:
        row = await self.connection.fetchrow(
            """
            SELECT items.id AS item_id,
                   items.seller_id,
                   users.is_verified AS is_verified_seller,
                   items.name,
                   items.description,
                   items.category,
                   items.images_qty
            FROM items
            JOIN users ON users.id = items.seller_id
            WHERE items.id = $1 AND NOT items.is_closed
            """,
            item_id,
        )
        return Listing(**dict(row)) if row is not None else None
