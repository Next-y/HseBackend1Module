import asyncio
import logging

import asyncpg
from aiokafka import AIOKafkaProducer
from aiokafka.errors import KafkaError

from repository import get_connection


async def publish_batch(connection, producer) -> int:
    async with connection.transaction():
        rows = await connection.fetch(
            """
            SELECT id, topic, key, payload FROM outbox
            WHERE published_at IS NULL
            ORDER BY id LIMIT 100
            FOR UPDATE SKIP LOCKED
            """
        )
        for row in rows:
            await producer.send_and_wait(
                row["topic"], key=row["key"].encode(), value=row["payload"].encode()
            )
        if rows:
            await connection.execute(
                "UPDATE outbox SET published_at = now() WHERE id = ANY($1::bigint[])",
                [row["id"] for row in rows],
            )
        return len(rows)


async def main():
    while True:
        producer = AIOKafkaProducer(bootstrap_servers="localhost:9092", acks="all")
        try:
            await producer.start()
            async with get_connection() as connection:
                while True:
                    if not await publish_batch(connection, producer):
                        await asyncio.sleep(1)
        except (KafkaError, OSError, asyncpg.PostgresError, asyncpg.InterfaceError) as exc:
            logging.warning("Ошибка отправки из outbox: %s", exc)
        finally:
            await producer.stop()
        await asyncio.sleep(5)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    asyncio.run(main())
