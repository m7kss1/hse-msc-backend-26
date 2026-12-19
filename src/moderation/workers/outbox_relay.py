import asyncio
import logging
import signal
from os import getenv

from aiokafka import AIOKafkaProducer
from prometheus_client import start_http_server

from moderation.clients.kafka.client import create_producer, trace_headers
from moderation.clients.postgres.client import PostgresClient
from moderation.observability.logs import configure_logging
from moderation.observability.metrics import (
    OUTBOX_OLDEST_AGE,
    OUTBOX_PUBLISHED,
    OUTBOX_UNPUBLISHED,
)
from moderation.observability.tracing import trace_context
from moderation.repositories.outbox import OutboxRepository
from moderation.settings import Settings
from moderation.workers.lifecycle import wait_or_stop

REPORT_INTERVAL_S = 5
IDLE_DELAY_S = 1

logger = logging.getLogger("moderation.workers.outbox_relay")


class OutboxRelay:
    def __init__(self, db: PostgresClient, producer: AIOKafkaProducer) -> None:
        self._db = db
        self._producer = producer

    async def publish_next(self) -> bool:
        async with self._db.transaction() as connection:
            outbox = OutboxRepository(connection)
            record = await outbox.next_unpublished()
            if record is None:
                return False
            with trace_context(record.trace_id) as trace_id:
                await self._producer.send_and_wait(
                    record.topic,
                    record.payload.encode(),
                    key=record.key.encode(),
                    headers=trace_headers(trace_id),
                )
                await outbox.mark_published(record.event_id)
                logger.info(
                    "Событие опубликовано",
                    extra={"event_id": str(record.event_id), "topic": record.topic},
                )
        OUTBOX_PUBLISHED.inc()
        return True


async def report_outbox(db: PostgresClient) -> None:
    async with db.connection() as connection:
        unpublished, age = await OutboxRepository(connection).unpublished_stats()
    OUTBOX_UNPUBLISHED.set(unpublished)
    OUTBOX_OLDEST_AGE.set(age)


async def report_forever(db: PostgresClient, stopping: asyncio.Event) -> None:
    while not stopping.is_set():
        try:
            await report_outbox(db)
        except Exception:
            logger.exception("Ошибка обновления метрик outbox")
        await wait_or_stop(stopping, REPORT_INTERVAL_S)


async def relay_forever(relay: OutboxRelay, stopping: asyncio.Event) -> None:
    while not stopping.is_set():
        if not await relay.publish_next():
            await wait_or_stop(stopping, IDLE_DELAY_S)


def request_stop(stopping: asyncio.Event) -> None:
    logger.info("Получен сигнал остановки, дорабатываем текущее событие")
    stopping.set()


async def main() -> None:
    settings = Settings.from_env()
    db = PostgresClient(settings)
    await db.open()
    stopping = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, request_stop, stopping)
    reporter = asyncio.create_task(report_forever(db, stopping))
    try:
        while not stopping.is_set():
            producer = create_producer(settings)
            try:
                await producer.start()
                logger.info("Relay запущен")
                await relay_forever(OutboxRelay(db, producer), stopping)
            except Exception:
                logger.exception("Ошибка публикации outbox")
                await wait_or_stop(stopping, 2)
            finally:
                await producer.stop()
    finally:
        for sig in (signal.SIGINT, signal.SIGTERM):
            loop.remove_signal_handler(sig)
        stopping.set()
        await reporter
        await db.close()
        logger.info("Relay остановлен")


if __name__ == "__main__":
    configure_logging("relay", Settings.from_env().log_level)
    start_http_server(int(getenv("METRICS_PORT", "8002")))
    asyncio.run(main())
