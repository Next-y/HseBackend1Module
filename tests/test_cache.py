from unittest.mock import AsyncMock

import pytest
from redis.exceptions import RedisError

from cache import TTL


pytestmark = pytest.mark.anyio


@pytest.mark.integration
async def test_redis_storage(cache):
    key = f"{cache.prefix}:item:1"
    assert await cache.get("item:1") is None
    await cache.set("item:1", False)
    assert await cache.get("item:1") is False
    assert 0 < await cache.client.ttl(key) <= TTL
    await cache.delete("item:1")
    assert not await cache.client.exists(key)


@pytest.mark.integration
async def test_simple_predict_cached(api, create_item, model_sleep):
    _, item_id = await create_item(True, 0)
    for _ in range(2):
        response = await api.post("/simple_predict", params={"item_id": item_id})
        assert response.json() is False
    model_sleep.assert_awaited_once()
    assert 0.1 <= model_sleep.await_args.args[0] <= 6


@pytest.mark.integration
async def test_close(api, db, cache, create_item):
    _, item_id = await create_item(False, 0)
    params = {"item_id": item_id}
    await api.post("/simple_predict", params=params)
    assert await cache.get(f"item:{item_id}") is True

    tasks = []
    for _ in range(2):
        response = await api.post("/async_predict", json=params)
        task_id = response.json()["task_id"]
        tasks.append(task_id)
        result = await api.get(f"/moderation_result/{task_id}")
        assert await cache.get(f"task:{task_id}") == result.json()

    response = await api.post("/close", params=params)
    assert response.status_code == 200
    assert await db.fetchval("SELECT is_closed FROM items WHERE id = $1", item_id)
    assert not await db.fetchval("SELECT id FROM moderation_results WHERE item_id = $1", item_id)
    assert await cache.get(f"item:{item_id}") is None
    for task_id in tasks:
        assert await cache.get(f"task:{task_id}") is None
        assert (await api.get(f"/moderation_result/{task_id}")).status_code == 404

    assert (await api.post("/simple_predict", params=params)).status_code == 404
    assert (await api.post("/async_predict", json=params)).status_code == 404
    assert (await api.post("/close", params=params)).status_code == 200


@pytest.mark.integration
async def test_close_rollback(api, db, cache, create_item, monkeypatch):
    _, item_id = await create_item(False, 0)
    task = await api.post("/async_predict", json={"item_id": item_id})
    monkeypatch.setattr(cache, "delete", AsyncMock(side_effect=RedisError()))
    response = await api.post("/close", params={"item_id": item_id})
    assert response.status_code == 503
    assert not await db.fetchval("SELECT is_closed FROM items WHERE id = $1", item_id)
    assert await db.fetchval(
        "SELECT id FROM moderation_results WHERE item_id = $1", item_id
    ) == task.json()["task_id"]


@pytest.mark.integration
async def test_close_missing(api, db):
    item_id = await db.fetchval("SELECT nextval(pg_get_serial_sequence('items', 'id'))")
    assert (await api.post("/close", params={"item_id": item_id})).status_code == 404


def test_close_invalid_id(client):
    assert client.post("/close", params={"item_id": 0}).status_code == 400
