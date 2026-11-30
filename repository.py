import os
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import asyncpg

from schemas import PredictRequest


DATABASE_URL = "postgresql://postgres:postgres@localhost:5435/hw"


@asynccontextmanager
async def get_connection() -> AsyncIterator[asyncpg.Connection]:
    connection = await asyncpg.connect(os.getenv("DATABASE_URL", DATABASE_URL))
    try:
        yield connection
    finally:
        await connection.close()


class ModerationRulesRepository:
    def get_minimum_images(self) -> int:
        return 1


class UsersRepository:
    def __init__(self, connection: asyncpg.Connection):
        self.connection = connection

    async def create(
        self, first_name: str, last_name: str, is_verified: bool = False,
        violations_qty: int = 0,
    ) -> int:
        return await self.connection.fetchval(
            """
            INSERT INTO users (first_name, last_name, is_verified, violations_qty)
            VALUES ($1, $2, $3, $4)
            RETURNING id
            """,
            first_name, last_name, is_verified, violations_qty,
        )


class ItemsRepository:
    def __init__(self, connection: asyncpg.Connection):
        self.connection = connection

    async def create(
        self, seller_id: int, name: str, description: str, category: int, images_qty: int,
    ) -> int:
        return await self.connection.fetchval(
            """
            INSERT INTO items (seller_id, name, description, category, images_qty)
            VALUES ($1, $2, $3, $4, $5)
            RETURNING id
            """,
            seller_id, name, description, category, images_qty,
        )

    async def get_for_prediction(self, item_id: int) -> PredictRequest | None:
        row = await self.connection.fetchrow(
            """
            SELECT i.id AS item_id, i.seller_id, u.is_verified AS is_verified_seller,
                   i.name, i.description, i.category, i.images_qty
            FROM items AS i
            JOIN users AS u ON u.id = i.seller_id
            WHERE i.id = $1
            """,
            item_id,
        )
        return PredictRequest(**row) if row is not None else None
