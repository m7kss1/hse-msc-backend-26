import asyncio
import base64
import json
import logging
import random
from datetime import UTC, datetime
from os import getenv
from typing import Annotated, Literal
from uuid import UUID

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, TopicPartition
from aiokafka.structs import ConsumerRecord
from asyncpg import (
    CannotConnectNowError,
    Connection,
    InterfaceError,
    PostgresConnectionError,
    TooManyConnectionsError,
    TransactionRollbackError,
)
from prometheus_client import Counter, Histogram, start_http_server
from pydantic import BaseModel, Field, ValidationError
from redis.exceptions import RedisError

from moderation.api.dependencies import get_moderation_service
from moderation.database import DatabaseUnavailableError, acquire, close_pool, open_pool
from moderation.repositories.cache import PredictionCache, close_cache, open_cache
from moderation.repositories.items import ItemRepository
from moderation.repositories.tasks import REQUEST_TOPIC
from moderation.services.moderation import ModelError, ModelTimeoutError, run_model

MESSAGES = Counter("moderation_messages_total", "Обработанные сообщения", ["status"])
RETRIES = Counter("moderation_retries_total", "Повторы после временной ошибки")
DLQ = Counter("moderation_dlq_total", "Сообщения, отправленные в DLQ")
TASK_E2E = Histogram(
    "moderation_task_e2e_seconds",
    "Время от создания задачи до сохранения результата",
    buckets=(0.5, 1, 2, 3, 5, 10, 20, 30, 60, 120, 300, 600),
)

Status = Literal["completed", "duplicate", "failed"]


class TemporaryModerationError(Exception):
    pass


class PermanentModerationError(Exception):
    pass


class Event(BaseModel):
    event_id: UUID
    task_id: Annotated[int, Field(strict=True, gt=0, le=2_147_483_647)]
    item_id: Annotated[int, Field(strict=True, gt=0, le=2_147_483_647)]
    created_at: datetime


def backoff_delay(attempt: int) -> float:
    return float(min(2**attempt, 30)) + random.uniform(0, 0.5)


async def claim_event(db: Connection, event_id: UUID) -> bool:
    claimed = await db.fetchval(
        """INSERT INTO processed_events (event_id) VALUES ($1)
           ON CONFLICT DO NOTHING RETURNING event_id""",
        event_id,
    )
    if claimed is None:
        logging.info("Пропуск дубликата %s", event_id)
        return False
    return True


def observe_e2e(event: Event) -> None:
    TASK_E2E.observe((datetime.now(UTC) - event.created_at).total_seconds())


async def process(event: Event) -> Status:
    try:
        async with acquire() as db:
            if await db.fetchval(
                "SELECT 1 FROM processed_events WHERE event_id = $1", event.event_id
            ):
                logging.info("Пропуск дубликата %s", event.event_id)
                return "duplicate"
            listing = await ItemRepository(db).get_for_prediction(event.item_id)
        if listing is None:
            raise PermanentModerationError("Объявление удалено")
        result = await run_model(get_moderation_service(), listing)
        async with acquire() as db, db.transaction():
            if not await claim_event(db, event.event_id):
                return "duplicate"
            updated = await db.fetchval(
                """UPDATE moderation_results SET status = 'completed', is_violation = $3,
                   processed_at = now() WHERE id = $1 AND item_id = $2 AND status = 'pending'
                   RETURNING id""",
                event.task_id,
                event.item_id,
                result,
            )
            if updated is None:
                raise PermanentModerationError("Задача не найдена или уже завершена")
            cache = PredictionCache()
            await cache.delete(cache.key("task", event.task_id))
        observe_e2e(event)
        return "completed"
    except (
        OSError,
        RedisError,
        DatabaseUnavailableError,
        ModelError,
        ModelTimeoutError,
        PostgresConnectionError,
        InterfaceError,
        CannotConnectNowError,
        TooManyConnectionsError,
        TransactionRollbackError,
    ) as exc:
        raise TemporaryModerationError(str(exc) or type(exc).__name__) from exc


async def dead_letter(
    record: ConsumerRecord,
    producer: AIOKafkaProducer,
    error: Exception,
    attempts: int,
    event: Event | None,
) -> Status:
    try:
        original = json.loads(record.value)
    except (ValueError, TypeError):
        original = (
            {"base64": base64.b64encode(record.value).decode()}
            if record.value is not None
            else None
        )
    payload = {
        "original": original,
        "error_type": type(error).__name__,
        "error_message": str(error),
        "attempts": attempts,
        "time": datetime.now(UTC).isoformat(),
        "topic": record.topic,
        "partition": record.partition,
        "offset": record.offset,
    }
    async with acquire() as db, db.transaction():
        if event is not None and not await claim_event(db, event.event_id):
            return "duplicate"
        task_id = original.get("task_id") if isinstance(original, dict) else None
        if type(task_id) is int and 0 < task_id <= 2_147_483_647:
            await db.execute(
                """UPDATE moderation_results SET status = 'failed', error_message = $2,
                   processed_at = now() WHERE id = $1 AND status = 'pending'""",
                task_id,
                str(error),
            )
            cache = PredictionCache()
            await cache.delete(cache.key("task", task_id))
        await producer.send_and_wait(
            REQUEST_TOPIC + ".dlq", json.dumps(payload).encode(), key=record.key
        )
    DLQ.inc()
    if event is not None:
        observe_e2e(event)
    return "failed"


async def handle_with_retry(record: ConsumerRecord, producer: AIOKafkaProducer) -> Status:
    try:
        event = Event.model_validate_json(record.value or b"")
    except ValidationError as exc:
        return await dead_letter(record, producer, PermanentModerationError(str(exc)), 1, None)
    attempt = 0
    while True:
        try:
            return await process(event)
        except PermanentModerationError as exc:
            return await dead_letter(record, producer, exc, attempt + 1, event)
        except TemporaryModerationError as exc:
            if attempt == 2:
                return await dead_letter(record, producer, exc, attempt + 1, event)
            logging.warning("Повтор %s после ошибки %s", event.event_id, exc)
            RETRIES.inc()
            await asyncio.sleep(backoff_delay(attempt))
            attempt += 1


async def consume(consumer: AIOKafkaConsumer, producer: AIOKafkaProducer) -> None:
    async for record in consumer:
        MESSAGES.labels(await handle_with_retry(record, producer)).inc()
        await consumer.commit({TopicPartition(record.topic, record.partition): record.offset + 1})


async def main() -> None:
    brokers = getenv("KAFKA_BROKERS", "localhost:9092")
    await open_pool()
    open_cache()
    try:
        while True:
            producer = AIOKafkaProducer(bootstrap_servers=brokers, acks="all")
            consumer = AIOKafkaConsumer(
                REQUEST_TOPIC,
                bootstrap_servers=brokers,
                group_id="moderation-worker",
                enable_auto_commit=False,
                auto_offset_reset="earliest",
            )
            try:
                await producer.start()
                await consumer.start()
                await consume(consumer, producer)
            except Exception:
                logging.exception("Ошибка обработки очереди")
            finally:
                await consumer.stop()
                await producer.stop()
            await asyncio.sleep(2)
    finally:
        await close_cache()
        await close_pool()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    start_http_server(int(getenv("METRICS_PORT", "8001")))
    asyncio.run(main())
