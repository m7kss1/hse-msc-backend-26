import asyncio
import logging
from os import getenv

from aiokafka import AIOKafkaProducer

from moderation.database import connect


async def publish_next(producer: AIOKafkaProducer) -> bool:
    async with connect() as db, db.transaction():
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


async def main() -> None:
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


if __name__ == "__main__":
    asyncio.run(main())
