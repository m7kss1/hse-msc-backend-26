import asyncio
import logging

from moderation.clients.postgres.client import connect
from moderation.observability.logs import configure_logging
from moderation.repositories.monitoring import MonitoringRepository
from moderation.repositories.outbox import OutboxRepository
from moderation.repositories.processed_events import ProcessedEventRepository
from moderation.settings import Settings

LOCK_NAME = "moderation.outbox_cleanup"
OUTBOX_RETENTION_HOURS = 24
PROCESSED_RETENTION_HOURS = 7 * 24

logger = logging.getLogger("moderation.jobs.outbox_cleanup")


async def cleanup() -> bool:
    async with connect(Settings.from_env().database_url) as db:
        if not await MonitoringRepository(db).try_lock(LOCK_NAME):
            logger.info("Очистка уже запущена другим экземпляром")
            return False
        async with db.transaction():
            await OutboxRepository(db).delete_published_before(OUTBOX_RETENTION_HOURS)
            await ProcessedEventRepository(db).delete_processed_before(PROCESSED_RETENTION_HOURS)
    logger.info("Очистка outbox и processed_events завершена")
    return True


if __name__ == "__main__":
    configure_logging("cleanup", Settings.from_env().log_level)
    asyncio.run(cleanup())
