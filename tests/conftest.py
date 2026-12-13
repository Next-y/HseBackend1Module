from contextlib import asynccontextmanager
from unittest.mock import AsyncMock
from uuid import uuid4

import httpx
import pytest
from fastapi.testclient import TestClient
from redis.asyncio import Redis

import audit
import main
import repository
from cache import REDIS_URL, PredictionCache
from repository import ItemsRepository, UsersRepository, get_connection


@pytest.fixture
def client():
    with TestClient(main.app, raise_server_exceptions=False) as test_client:
        yield test_client


@pytest.fixture
def payload():
    return {
        "seller_id": 1,
        "is_verified_seller": False,
        "item_id": 10,
        "name": "Велосипед",
        "description": "Городской велосипед в хорошем состоянии",
        "category": 2,
        "images_qty": 0,
    }


@pytest.fixture(autouse=True)
def audit_log(tmp_path, monkeypatch):
    monkeypatch.setattr(audit, "LOG_FILE", tmp_path / "predictions.jsonl")


@pytest.fixture
def anyio_backend():
    return "asyncio"


@pytest.fixture(autouse=True)
def model_sleep(monkeypatch):
    sleep = AsyncMock()
    monkeypatch.setattr("service.sleep", sleep)
    return sleep


@pytest.fixture
async def cache(monkeypatch):
    async with Redis.from_url(REDIS_URL) as client:
        cache = PredictionCache(client, f"test:{uuid4()}")
        monkeypatch.setattr(repository.moderation_repository, "cache", cache)
        yield cache
        keys = [key async for key in client.scan_iter(f"{cache.prefix}:*")]
        if keys:
            await client.delete(*keys)


@pytest.fixture
async def db(monkeypatch):
    async with get_connection() as connection:
        @asynccontextmanager
        async def test_connection():
            yield connection

        monkeypatch.setattr(repository, "get_connection", test_connection)
        monkeypatch.setattr("jobs.moderation_worker.get_connection", test_connection)
        transaction = connection.transaction()
        await transaction.start()
        try:
            yield connection
        finally:
            await transaction.rollback()


@pytest.fixture
async def api(db, cache):
    transport = httpx.ASGITransport(app=main.app, raise_app_exceptions=False)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        yield client


@pytest.fixture
def create_item(db):
    async def create(verified, images_qty):
        seller_id = await UsersRepository(db).create("Иван", "Петров", verified, 2)
        item_id = await ItemsRepository(db).create(
            seller_id, "Стол", "Дубовый стол", 3, images_qty
        )
        return seller_id, item_id

    return create
