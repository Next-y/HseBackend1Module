import asyncio
import json
import logging
import random
from datetime import datetime, timezone

import asyncpg
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, TopicPartition
from aiokafka.errors import KafkaError
from pydantic import ValidationError
from redis.exceptions import RedisError

from cache import redis_client
from repository import ItemsRepository, get_connection, moderation_repository
from schemas import ModerationEvent
from service import moderation_service


MAX_ATTEMPTS = 3


class TemporaryModerationError(Exception):
    pass


class PermanentModerationError(Exception):
    pass


def backoff_delay(attempt: int) -> float:
    return min(0.5 * 2 ** attempt, 10) + random.uniform(0, 0.5)


async def claim_event(connection, event_id) -> bool:
    inserted = await connection.fetchval(
        """
        INSERT INTO processed_events (event_id) VALUES ($1)
        ON CONFLICT DO NOTHING RETURNING event_id
        """,
        event_id,
    )
    if inserted is None:
        logging.info("Пропуск дубля %s", event_id)
        return False
    return True


async def handle_event(event: ModerationEvent):
    try:
        async with get_connection() as connection, connection.transaction():
            if not await claim_event(connection, event.event_id):
                return

            item = await ItemsRepository(connection).get_for_prediction(event.item_id)
            task = await connection.fetchrow(
                "SELECT item_id, status FROM moderation_results WHERE id = $1",
                event.task_id,
            )
            if not task:
                if await connection.fetchval("SELECT is_closed FROM items WHERE id = $1", event.item_id):
                    return
                raise PermanentModerationError("Задача не найдена")
            if task["status"] != "pending":
                return
            if task["item_id"] is None:
                raise PermanentModerationError("Объявление удалено")
            if task["item_id"] != event.item_id:
                raise PermanentModerationError("Неверный item_id")

            if item is None:
                raise PermanentModerationError("Объявление не найдено")
            result = await moderation_service.predict(item)
            await connection.execute(
                """
                UPDATE moderation_results
                SET status = 'completed', is_violation = $2, processed_at = now()
                WHERE id = $1 AND status = 'pending'
                """,
                event.task_id, result,
            )
            await moderation_repository.invalidate(event.item_id, event.task_id)
    except ValidationError as exc:
        raise PermanentModerationError("Некорректные данные объявления") from exc
    except (
        OSError, asyncpg.PostgresConnectionError, asyncpg.CannotConnectNowError,
        asyncpg.TooManyConnectionsError,
    ) as exc:
        raise TemporaryModerationError(str(exc) or type(exc).__name__) from exc


async def send_to_dlq(producer, msg, error, attempts, event=None):
    try:
        original = json.loads(msg.value)
    except (ValueError, TypeError):
        original = (msg.value or b"").decode(errors="replace")

    body = {
        "original": original,
        "error_type": type(error).__name__,
        "error": str(error),
        "attempts": attempts,
        "failed_at": datetime.now(timezone.utc).isoformat(),
        "source": {"topic": msg.topic, "partition": msg.partition, "offset": msg.offset},
    }
    task_id = original.get("task_id") if isinstance(original, dict) else None
    async with get_connection() as connection, connection.transaction():
        if event and not await claim_event(connection, event.event_id):
            return
        if type(task_id) is int and 0 < task_id <= 2_147_483_647:
            item_id = await connection.fetchval(
                """
                UPDATE moderation_results
                SET status = 'failed', error_message = $2, processed_at = now()
                WHERE id = $1 AND status = 'pending'
                RETURNING item_id
                """,
                task_id, str(error),
            )
            await moderation_repository.invalidate(item_id, task_id)
        await producer.send_and_wait(
            "moderation.requests.dlq", key=msg.key, value=json.dumps(body).encode()
        )


async def handle_with_retry(producer, msg):
    try:
        event = ModerationEvent.model_validate_json(msg.value or b"", strict=True)
    except ValidationError:
        error = PermanentModerationError("Некорректное сообщение")
        await send_to_dlq(producer, msg, error, 1)
        return

    for attempt in range(MAX_ATTEMPTS):
        try:
            await handle_event(event)
            return
        except (TemporaryModerationError, PermanentModerationError) as exc:
            if isinstance(exc, PermanentModerationError) or attempt + 1 == MAX_ATTEMPTS:
                await send_to_dlq(producer, msg, exc, attempt + 1, event)
                return
            await asyncio.sleep(backoff_delay(attempt))


async def process_message(consumer, producer, msg):
    await handle_with_retry(producer, msg)
    await consumer.commit({TopicPartition(msg.topic, msg.partition): msg.offset + 1})


async def main():
    while True:
        consumer = AIOKafkaConsumer(
            "moderation.requests", bootstrap_servers="localhost:9092",
            group_id="moderation-worker", enable_auto_commit=False,
            auto_offset_reset="earliest",
        )
        producer = AIOKafkaProducer(bootstrap_servers="localhost:9092", acks="all")
        try:
            await producer.start()
            await consumer.start()
            async for msg in consumer:
                await process_message(consumer, producer, msg)
        except (KafkaError, RedisError, OSError, asyncpg.PostgresError, asyncpg.InterfaceError) as exc:
            logging.warning("Ошибка воркера: %s", exc)
        finally:
            await consumer.stop()
            await producer.stop()
            await redis_client.aclose()
        await asyncio.sleep(5)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    asyncio.run(main())
