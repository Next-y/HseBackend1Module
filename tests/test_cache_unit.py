from unittest.mock import ANY, AsyncMock, MagicMock

import pytest

from repository import ModerationRepository
from schemas import ModerationResult


pytestmark = pytest.mark.anyio
RESULT = {"task_id": 7, "status": "completed", "is_violation": False, "error_message": None}


@pytest.fixture
def connection(monkeypatch):
    factory = MagicMock()
    monkeypatch.setattr("repository.get_connection", factory)
    return factory


async def test_cached_task(connection):
    cache = AsyncMock()
    cache.get.return_value = RESULT
    assert await ModerationRepository(cache).get(7) == ModerationResult(**RESULT)
    cache.get.assert_awaited_once_with("task:7")
    cache.set.assert_not_awaited()
    connection.assert_not_called()


async def test_cached_false(connection):
    cache, predict = AsyncMock(), AsyncMock()
    cache.get.return_value = False
    assert await ModerationRepository(cache).predict_item(7, predict) is False
    cache.get.assert_awaited_once_with("item:7")
    connection.assert_not_called()
    predict.assert_not_called()


@pytest.mark.parametrize("row", [RESULT, None])
async def test_cache_miss(connection, row):
    cache = AsyncMock()
    cache.get.return_value = None
    db = MagicMock()
    db.fetchrow = AsyncMock(return_value=row)
    connection.return_value.__aenter__.return_value = db
    result = await ModerationRepository(cache).get(7)
    cache.get.assert_awaited_once_with("task:7")
    db.fetchrow.assert_awaited_once_with(ANY, 7)
    if row is None:
        assert result is None
        cache.set.assert_not_awaited()
    else:
        assert result == ModerationResult(**row)
        cache.set.assert_awaited_once_with("task:7", row)


async def test_invalidate():
    cache = AsyncMock()
    await ModerationRepository(cache).invalidate(7, 8, 9)
    cache.delete.assert_awaited_once_with("item:7", "task:8", "task:9")
