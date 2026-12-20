import asyncio
import fcntl
from datetime import UTC, datetime

import asyncpg

from clients.postgres import open_pool
from services.audit import append_json, log_path

STATS_SQL = """
SELECT
    (SELECT count(*) FROM moderation_results WHERE status = 'pending') AS pending_count,
    (SELECT extract(epoch FROM (now() - min(created_at)))::float8
     FROM moderation_results WHERE status = 'pending') AS oldest_pending_seconds,
    (SELECT count(*) FROM outbox WHERE published_at IS NULL) AS outbox_count,
    (SELECT extract(epoch FROM (now() - min(created_at)))::float8
     FROM outbox WHERE published_at IS NULL) AS oldest_outbox_seconds,
    (SELECT count(*) FROM moderation_results WHERE status = 'failed'
     AND processed_at >= now() - interval '1 hour') AS failed_last_hour
"""


async def main() -> None:
    target = log_path("moderation_monitor.log")
    target.parent.mkdir(parents=True, exist_ok=True)
    with target.with_suffix(".lock").open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return
        now = datetime.now(UTC).isoformat()
        try:
            async with open_pool() as pool:
                row = await pool.fetchrow(STATS_SQL)
            record = {"time": now, "ok": True, **dict(row)}
            record["alert"] = (row["oldest_pending_seconds"] or 0) > 600
        except (asyncpg.PostgresError, OSError, TimeoutError) as exc:
            record = {"time": now, "ok": False, "error": str(exc)}
        append_json(target, record)


if __name__ == "__main__":
    asyncio.run(main())
