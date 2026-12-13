import asyncio

from repository import get_connection


LOCK_ID = 51001


async def cleanup(connection):
    if not await connection.fetchval("SELECT pg_try_advisory_lock($1)", LOCK_ID):
        return

    try:
        async with connection.transaction():
            await connection.execute(
                "DELETE FROM outbox WHERE published_at < now() - interval '1 day'"
            )
            await connection.execute(
                "DELETE FROM processed_events WHERE processed_at < now() - interval '7 days'"
            )
    finally:
        await connection.execute("SELECT pg_advisory_unlock($1)", LOCK_ID)


async def main():
    async with get_connection() as connection:
        await cleanup(connection)


if __name__ == "__main__":
    asyncio.run(main())
