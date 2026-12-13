import json
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
from aiokafka import TopicPartition

from jobs import moderation_worker as worker
from jobs.outbox_relay import publish_batch
from repository import ModerationRepository


pytestmark = pytest.mark.anyio


@pytest.fixture
async def message(db, create_item, monkeypatch):
    @asynccontextmanager
    async def connection():
        yield db

    monkeypatch.setattr(worker, "get_connection", connection)
    await db.execute("CREATE TEMP TABLE outbox (LIKE public.outbox INCLUDING ALL) ON COMMIT DROP")
    _, item_id = await create_item(False, 0)
    await ModerationRepository(db).create(item_id)
    row = await db.fetchrow("SELECT topic, key, payload FROM outbox")
    return SimpleNamespace(
        topic=row["topic"], key=row["key"].encode(), value=row["payload"].encode(),
        partition=1, offset=5,
    )


@pytest.fixture
def sleep(monkeypatch):
    mock = AsyncMock()
    monkeypatch.setattr(worker.asyncio, "sleep", mock)
    return mock


async def test_relay(db, message):
    producer = AsyncMock()
    assert await publish_batch(db, producer) == 1
    assert await db.fetchval("SELECT published_at FROM outbox")
    assert await publish_batch(db, producer) == 0
    producer.send_and_wait.assert_awaited_once_with(
        message.topic, key=message.key, value=message.value
    )


async def test_relay_error(db, message):
    producer = AsyncMock()
    producer.send_and_wait.side_effect = ConnectionError()
    with pytest.raises(ConnectionError):
        await publish_batch(db, producer)
    assert await db.fetchval("SELECT published_at FROM outbox") is None


async def test_duplicate(db, message, monkeypatch):
    predict = Mock(wraps=worker.moderation_service.predict)
    monkeypatch.setattr(worker.moderation_service, "predict", predict)
    consumer, producer = AsyncMock(), AsyncMock()
    for _ in range(2):
        await worker.process_message(consumer, producer, message)

    predict.assert_called_once()
    producer.send_and_wait.assert_not_awaited()
    assert consumer.commit.await_count == 2
    consumer.commit.assert_awaited_with({TopicPartition(message.topic, 1): 6})
    event = json.loads(message.value)
    assert await db.fetchval(
        "SELECT count(*) FROM processed_events WHERE event_id = $1", event["event_id"]
    ) == 1
    task = await ModerationRepository(db).get(event["task_id"])
    assert task.status == "completed" and task.is_violation is True


async def test_retry_success(db, message, monkeypatch, sleep):
    predict = Mock(side_effect=[TimeoutError(), TimeoutError(), False])
    monkeypatch.setattr(worker.moderation_service, "predict", predict)
    producer = AsyncMock()
    await worker.process_message(AsyncMock(), producer, message)
    assert sleep.await_count == 2
    producer.send_and_wait.assert_not_awaited()
    task = await ModerationRepository(db).get(json.loads(message.value)["task_id"])
    assert task.status == "completed" and task.is_violation is False


@pytest.mark.parametrize("error, attempts", [
    (worker.PermanentModerationError("Нет объявления"), 1),
    (worker.TemporaryModerationError("Таймаут"), 3),
])
async def test_dlq(db, message, monkeypatch, sleep, error, attempts):
    predict = Mock(side_effect=error)
    monkeypatch.setattr(worker.moderation_service, "predict", predict)
    consumer, producer = AsyncMock(), AsyncMock()
    await worker.process_message(consumer, producer, message)
    assert predict.call_count == attempts
    assert sleep.await_count == attempts - 1
    producer.send_and_wait.assert_awaited_once()
    args, kwargs = producer.send_and_wait.await_args
    assert args == ("moderation.requests.dlq",)
    assert kwargs["key"] == message.key
    body = json.loads(kwargs["value"])
    assert body["original"] == json.loads(message.value)
    assert body["error_type"] == type(error).__name__
    assert body["error"] == str(error)
    assert body["attempts"] == attempts
    assert body["failed_at"]
    assert body["source"] == {"topic": message.topic, "partition": 1, "offset": 5}
    task = await ModerationRepository(db).get(body["original"]["task_id"])
    assert task.status == "failed" and task.error_message == str(error)
    consumer.commit.assert_awaited_once()


async def test_invalid_message(db, message, sleep):
    event = json.loads(message.value)
    del event["item_id"]
    message.value = json.dumps(event).encode()
    consumer, producer = AsyncMock(), AsyncMock()
    await worker.process_message(consumer, producer, message)
    sleep.assert_not_awaited()
    producer.send_and_wait.assert_awaited_once()
    task = await ModerationRepository(db).get(event["task_id"])
    assert task.status == "failed"
    consumer.commit.assert_awaited_once()


async def test_dlq_unavailable(db, message):
    await db.execute("DELETE FROM items WHERE id = $1", int(message.key))
    consumer, producer = AsyncMock(), AsyncMock()
    producer.send_and_wait.side_effect = ConnectionError()
    with pytest.raises(ConnectionError):
        await worker.process_message(consumer, producer, message)
    consumer.commit.assert_not_awaited()
    task = await ModerationRepository(db).get(json.loads(message.value)["task_id"])
    assert task.status == "pending"


@pytest.mark.parametrize("attempt, delay", [(0, 0.5), (1, 1), (2, 2), (5, 10), (8, 10)])
def test_backoff_delay(attempt, delay, monkeypatch):
    jitter = Mock(return_value=0.25)
    monkeypatch.setattr(worker.random, "uniform", jitter)
    assert worker.backoff_delay(attempt) == delay + 0.25
    jitter.assert_called_once_with(0, 0.5)
