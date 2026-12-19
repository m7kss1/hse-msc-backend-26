import asyncio
import logging
from os import getenv

from aiokafka import AIOKafkaProducer
from prometheus_client import Gauge, start_http_server

from moderation.database import acquire, close_pool, open_pool

OUTBOX_UNPUBLISHED = Gauge("outbox_unpublished", "Неотправленные строки outbox")
OUTBOX_OLDEST_AGE = Gauge(
    "outbox_oldest_unpublished_age_seconds", "Возраст самой старой неотправленной строки"
)
REPORT_INTERVAL_S = 5


async def publish_next(producer: AIOKafkaProducer) -> bool:
    async with acquire() as db, db.transaction():
        row = await db.fetchrow(
            """SELECT event_id, topic, key, payload FROM outbox WHERE published_at IS NULL
               ORDER BY created_at, event_id LIMIT 1 FOR UPDATE SKIP LOCKED"""
        )
        if row is None:
            return False
        await producer.send_and_wait(row["topic"], row["payload"].encode(), key=row["key"].encode())
        await db.execute(
            "UPDATE outbox SET published_at = now() WHERE event_id = $1", row["event_id"]
        )
        return True


async def report_outbox() -> None:
    async with acquire() as db:
        row = await db.fetchrow(
            """SELECT count(*) AS unpublished,
                      coalesce(extract(epoch FROM now() - min(created_at)), 0)::float8 AS age
               FROM outbox WHERE published_at IS NULL"""
        )
    assert row is not None
    OUTBOX_UNPUBLISHED.set(row["unpublished"])
    OUTBOX_OLDEST_AGE.set(row["age"])


async def report_forever() -> None:
    while True:
        try:
            await report_outbox()
        except Exception:
            logging.exception("Ошибка обновления метрик outbox")
        await asyncio.sleep(REPORT_INTERVAL_S)


async def main() -> None:
    await open_pool()
    reporter = asyncio.create_task(report_forever())
    try:
        while True:
            producer = AIOKafkaProducer(
                bootstrap_servers=getenv("KAFKA_BROKERS", "localhost:9092"), acks="all"
            )
            try:
                await producer.start()
                while True:
                    if not await publish_next(producer):
                        await asyncio.sleep(1)
            except Exception:
                logging.exception("Ошибка публикации outbox")
            finally:
                await producer.stop()
            await asyncio.sleep(2)
    finally:
        reporter.cancel()
        await close_pool()


if __name__ == "__main__":
    start_http_server(int(getenv("METRICS_PORT", "8002")))
    asyncio.run(main())
