import asyncio
import fcntl
import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from moderation.database import connect


async def metrics() -> dict[str, Any]:
    async with connect() as db:
        row = await db.fetchrow(
            """SELECT count(*) FILTER (WHERE status = 'pending') AS pending_count,
                      extract(epoch FROM now() - min(created_at) FILTER
                          (WHERE status = 'pending'))::float8 AS pending_age_seconds,
                      count(*) FILTER (WHERE status = 'failed' AND
                          processed_at >= now() - interval '1 hour') AS failed_last_hour,
                      (SELECT count(*) FROM outbox WHERE published_at IS NULL) AS outbox_count,
                      (SELECT extract(epoch FROM now() - min(created_at))::float8 FROM outbox
                          WHERE published_at IS NULL) AS outbox_age_seconds
               FROM moderation_results"""
        )
        assert row is not None
        return dict(row, ok=True, alert=(row["pending_age_seconds"] or 0) > 600)


def main() -> None:
    directory = Path("logs")
    directory.mkdir(exist_ok=True)
    with (directory / "moderation_monitor.lock").open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return
        try:
            record = asyncio.run(metrics())
        except Exception as exc:
            record = {"ok": False, "error": str(exc) or type(exc).__name__}
        record["time"] = datetime.now(UTC).isoformat()
        with (directory / "moderation_monitor.log").open("a", encoding="utf-8") as file:
            file.write(json.dumps(record) + "\n")


if __name__ == "__main__":
    main()
