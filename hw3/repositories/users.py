import asyncpg

from models import User


class UserRepository:
    def __init__(self, connection: asyncpg.Connection) -> None:
        self.connection = connection

    async def create(
        self,
        first_name: str,
        last_name: str,
        is_verified: bool = False,
        violations_qty: int = 0,
    ) -> User:
        row = await self.connection.fetchrow(
            """
            INSERT INTO users (first_name, last_name, is_verified, violations_qty)
            VALUES ($1, $2, $3, $4)
            RETURNING id, first_name, last_name, is_verified, violations_qty
            """,
            first_name,
            last_name,
            is_verified,
            violations_qty,
        )
        return User(**dict(row))

    async def get(self, user_id: int) -> User | None:
        row = await self.connection.fetchrow(
            """
            SELECT id, first_name, last_name, is_verified, violations_qty
            FROM users
            WHERE id = $1
            """,
            user_id,
        )
        return User(**dict(row)) if row is not None else None
