import os
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from uuid import uuid4

import asyncpg

from cache import PredictionCache, redis_client
from schemas import ModerationEvent, ModerationResult, PredictRequest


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
            WHERE i.id = $1 AND NOT i.is_closed
            FOR SHARE OF i
            """,
            item_id,
        )
        return PredictRequest(**row) if row is not None else None


class ModerationRepository:
    def __init__(self, cache: PredictionCache):
        self.cache = cache

    async def create(self, item_id: int) -> int | None:
        async with get_connection() as connection, connection.transaction():
            task = await connection.fetchrow(
                """
                INSERT INTO moderation_results (item_id)
                SELECT id FROM items WHERE id = $1 AND NOT is_closed FOR SHARE
                RETURNING id, created_at
                """,
                item_id,
            )
            if task is None:
                return None

            event = ModerationEvent(
                event_id=uuid4(), task_id=task["id"], item_id=item_id,
                created_at=task["created_at"],
            )
            await connection.execute(
                """
                INSERT INTO outbox (event_id, topic, key, payload)
                VALUES ($1, 'moderation.requests', $2, $3)
                """,
                event.event_id, str(item_id), event.model_dump_json(),
            )
            return event.task_id

    async def get(self, task_id: int) -> ModerationResult | None:
        key = f"task:{task_id}"
        cached = await self.cache.get(key)
        if cached is not None:
            return ModerationResult(**cached)

        async with get_connection() as connection, connection.transaction():
            row = await connection.fetchrow(
                """
                SELECT id AS task_id, status, is_violation, error_message
                FROM moderation_results WHERE id = $1 FOR SHARE
                """,
                task_id,
            )
            if row is None:
                return None
            result = ModerationResult(**row)
            await self.cache.set(key, result.model_dump())
            return result

    async def predict_item(self, item_id: int, predict) -> bool | None:
        key = f"item:{item_id}"
        cached = await self.cache.get(key)
        if cached is not None:
            return cached

        async with get_connection() as connection, connection.transaction():
            item = await ItemsRepository(connection).get_for_prediction(item_id)
            if item is None:
                return None
            result = await predict(item)
            await self.cache.set(key, result)
            return result

    async def invalidate(self, item_id: int | None, *task_ids: int) -> None:
        keys = [f"task:{task_id}" for task_id in task_ids]
        if item_id is not None:
            keys.insert(0, f"item:{item_id}")
        await self.cache.delete(*keys)

    async def close(self, item_id: int) -> bool:
        async with get_connection() as connection, connection.transaction():
            found = await connection.fetchval(
                "UPDATE items SET is_closed = true WHERE id = $1 RETURNING id", item_id
            )
            if found is None:
                return False
            rows = await connection.fetch(
                "DELETE FROM moderation_results WHERE item_id = $1 RETURNING id", item_id
            )
            await self.invalidate(item_id, *(row["id"] for row in rows))
            return True


moderation_repository = ModerationRepository(PredictionCache(redis_client))
