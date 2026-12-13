import asyncio
import fcntl
import json
from datetime import datetime, timezone
from pathlib import Path

from repository import get_connection


LOG_FILE = Path("logs/moderation_monitor.log")


async def collect_metrics(connection) -> dict:
    row = await connection.fetchrow(
        """
        SELECT * FROM (
            SELECT count(*) AS pending_count,
                   coalesce(extract(epoch FROM now() - min(created_at)), 0)::float
                       AS oldest_pending_seconds
            FROM moderation_results WHERE status = 'pending'
        ) AS pending
        CROSS JOIN (
            SELECT count(*) AS unpublished_count,
                   coalesce(extract(epoch FROM now() - min(created_at)), 0)::float
                       AS oldest_unpublished_seconds
            FROM outbox WHERE published_at IS NULL
        ) AS unpublished
        CROSS JOIN (
            SELECT count(*) AS failed_last_hour FROM moderation_results
            WHERE status = 'failed' AND processed_at >= now() - interval '1 hour'
        ) AS failed
        """
    )
    return {**row, "alert": row["oldest_pending_seconds"] > 600}


async def main():
    LOG_FILE.parent.mkdir(parents=True, exist_ok=True)
    with LOG_FILE.open("a", encoding="utf-8") as log:
        try:
            fcntl.flock(log, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return

        try:
            async with get_connection() as connection:
                data = {"ok": True, **await collect_metrics(connection)}
        except Exception as exc:
            data = {"ok": False, "error": str(exc) or type(exc).__name__}

        data["time"] = datetime.now(timezone.utc).isoformat()
        log.write(json.dumps(data, ensure_ascii=False) + "\n")


if __name__ == "__main__":
    asyncio.run(main())
