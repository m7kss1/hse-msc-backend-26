import asyncio
import fcntl
import json
import logging
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from moderation.clients.postgres.client import connect
from moderation.observability.logs import configure_logging
from moderation.repositories.monitoring import MonitoringRepository
from moderation.settings import Settings

PENDING_ALERT_SECONDS = 600

logger = logging.getLogger("moderation.jobs.moderation_monitor")


async def metrics() -> dict[str, Any]:
    async with connect(Settings.from_env().database_url) as db:
        snapshot = await MonitoringRepository(db).queue_snapshot()
    alert = (snapshot["pending_age_seconds"] or 0) > PENDING_ALERT_SECONDS
    return {**snapshot, "ok": True, "alert": alert}


def main() -> None:
    directory = Path("logs")
    directory.mkdir(exist_ok=True)
    with (directory / "moderation_monitor.lock").open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            logger.info("Мониторинг уже запущен")
            return
        try:
            record = asyncio.run(metrics())
        except Exception as exc:
            record = {"ok": False, "error": str(exc) or type(exc).__name__}
        record["time"] = datetime.now(UTC).isoformat()
        with (directory / "moderation_monitor.log").open("a", encoding="utf-8") as file:
            file.write(json.dumps(record) + "\n")
        level = logging.WARNING if record.get("alert") or not record["ok"] else logging.INFO
        logger.log(level, "Состояние очереди модерации", extra={"snapshot": record})


if __name__ == "__main__":
    configure_logging("monitor", Settings.from_env().log_level)
    main()
