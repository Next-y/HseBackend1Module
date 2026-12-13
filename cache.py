import json
import logging
import os

from redis.asyncio import Redis
from redis.exceptions import RedisError


REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")
redis_client = Redis.from_url(REDIS_URL, socket_timeout=1, socket_connect_timeout=1)

# Пяти минут хватает для повторных запросов, а старые результаты не занимают память долго.
TTL = 300


class PredictionCache:
    def __init__(self, client: Redis, prefix: str = "moderation"):
        self.client = client
        self.prefix = prefix

    async def get(self, key: str) -> dict | bool | None:
        try:
            value = await self.client.get(f"{self.prefix}:{key}")
            return json.loads(value) if value is not None else None
        except RedisError as exc:
            logging.warning("Ошибка чтения кэша: %s", exc)
            return None

    async def set(self, key: str, value: dict | bool) -> None:
        try:
            await self.client.set(f"{self.prefix}:{key}", json.dumps(value), ex=TTL)
        except RedisError as exc:
            logging.warning("Ошибка записи в кэш: %s", exc)

    async def delete(self, *keys: str) -> None:
        await self.client.delete(*(f"{self.prefix}:{key}" for key in keys))
