import asyncio
import base64
import json
import logging
import random
import signal
from datetime import UTC, datetime
from os import getenv
from typing import Any, Literal

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, ConsumerRebalanceListener
from aiokafka.structs import ConsumerRecord
from asyncpg import (
    CannotConnectNowError,
    InterfaceError,
    PostgresConnectionError,
    TooManyConnectionsError,
    TransactionRollbackError,
)
from prometheus_client import start_http_server
from pydantic import ValidationError
from redis.exceptions import RedisError

from moderation.clients.kafka.client import (
    create_consumer,
    create_producer,
    trace_from_headers,
    trace_headers,
)
from moderation.clients.postgres.client import DatabaseUnavailableError, PostgresClient
from moderation.container import Container
from moderation.models.events import ModerationEvent
from moderation.observability.logs import configure_logging
from moderation.observability.metrics import TASK_E2E, WORKER_DLQ, WORKER_MESSAGES, WORKER_RETRIES
from moderation.observability.tracing import get_trace_id, trace_context
from moderation.repositories.advertisements import AdvertisementRepository
from moderation.repositories.cache import PredictionCache
from moderation.repositories.processed_events import ProcessedEventRepository
from moderation.repositories.tasks import TaskRepository
from moderation.services.model_runner import ModelOverloadedError, ModelRunner, ModelTimeoutError
from moderation.services.moderation import ModelError
from moderation.settings import Settings
from moderation.workers.lifecycle import wait_or_stop

MAX_ATTEMPTS = 3

logger = logging.getLogger("moderation.workers.moderation_worker")
Status = Literal["completed", "duplicate", "failed"]


class TemporaryModerationError(Exception):
    pass


class PermanentModerationError(Exception):
    pass


TEMPORARY_ERRORS = (
    OSError,
    RedisError,
    DatabaseUnavailableError,
    ModelError,
    ModelTimeoutError,
    ModelOverloadedError,
    PostgresConnectionError,
    InterfaceError,
    CannotConnectNowError,
    TooManyConnectionsError,
    TransactionRollbackError,
)


def backoff_delay(attempt: int) -> float:
    return float(min(2**attempt, 30)) + random.uniform(0, 0.5)


def observe_e2e(event: ModerationEvent) -> None:
    TASK_E2E.observe((datetime.now(UTC) - event.created_at).total_seconds())


def decode_original(value: bytes | None) -> Any:
    try:
        return json.loads(value or b"")
    except (ValueError, TypeError):
        return None if value is None else {"base64": base64.b64encode(value).decode()}


class ModerationProcessor:
    def __init__(
        self,
        db: PostgresClient,
        cache: PredictionCache,
        runner: ModelRunner,
        producer: AIOKafkaProducer,
        dlq_topic: str,
    ) -> None:
        self._db = db
        self._cache = cache
        self._runner = runner
        self._producer = producer
        self._dlq_topic = dlq_topic

    async def handle(self, record: ConsumerRecord) -> Status:
        with trace_context(trace_from_headers(record.headers)):
            position = {"partition": record.partition, "offset": record.offset}
            logger.info("Сообщение получено", extra=position)
            status = await self._handle(record)
            logger.info("Сообщение обработано", extra={**position, "status": status})
            return status

    async def _handle(self, record: ConsumerRecord) -> Status:
        try:
            event = ModerationEvent.model_validate_json(record.value or b"")
        except ValidationError as exc:
            return await self.dead_letter(record, PermanentModerationError(str(exc)), 1, None)
        attempt = 0
        while True:
            try:
                return await self.process(event)
            except PermanentModerationError as exc:
                return await self.dead_letter(record, exc, attempt + 1, event)
            except TemporaryModerationError as exc:
                if attempt + 1 == MAX_ATTEMPTS:
                    return await self.dead_letter(record, exc, attempt + 1, event)
                logger.warning(
                    "Временная ошибка, повтор",
                    extra={"task_id": event.task_id, "attempt": attempt + 1, "error": str(exc)},
                )
                WORKER_RETRIES.inc()
                await asyncio.sleep(backoff_delay(attempt))
                attempt += 1

    async def process(self, event: ModerationEvent) -> Status:
        try:
            async with self._db.connection() as connection:
                if await ProcessedEventRepository(connection).exists(event.event_id):
                    return "duplicate"
                listing = await AdvertisementRepository(connection).get_for_prediction(
                    event.item_id
                )
            if listing is None:
                raise PermanentModerationError("Объявление удалено")
            result = await self._runner.run(listing)
            async with self._db.transaction() as connection:
                if not await ProcessedEventRepository(connection).claim(event.event_id):
                    return "duplicate"
                if not await TaskRepository(connection).complete(
                    event.task_id, event.item_id, result
                ):
                    raise PermanentModerationError("Задача не найдена или уже завершена")
                await self._cache.invalidate_task(event.task_id)
        except TEMPORARY_ERRORS as exc:
            raise TemporaryModerationError(str(exc) or type(exc).__name__) from exc
        logger.info(
            "Результат модерации сохранён",
            extra={"task_id": event.task_id, "item_id": event.item_id, "is_violation": result},
        )
        observe_e2e(event)
        return "completed"

    async def dead_letter(
        self,
        record: ConsumerRecord,
        error: Exception,
        attempts: int,
        event: ModerationEvent | None,
    ) -> Status:
        original = decode_original(record.value)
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
        async with self._db.transaction() as connection:
            if event is not None and not await ProcessedEventRepository(connection).claim(
                event.event_id
            ):
                return "duplicate"
            task_id = original.get("task_id") if isinstance(original, dict) else None
            if type(task_id) is int and 0 < task_id <= 2_147_483_647:
                await TaskRepository(connection).fail(task_id, str(error))
                await self._cache.invalidate_task(task_id)
            await self._producer.send_and_wait(
                self._dlq_topic,
                json.dumps(payload).encode(),
                key=record.key,
                headers=trace_headers(get_trace_id()),
            )
        WORKER_DLQ.inc()
        logger.error(
            "Сообщение отправлено в DLQ",
            extra={"error_type": payload["error_type"], "attempts": attempts},
        )
        if event is not None:
            observe_e2e(event)
        return "failed"


class PartitionLogger(ConsumerRebalanceListener):
    async def on_partitions_revoked(self, revoked: Any) -> None:
        logger.info("Партиции отозваны", extra={"partitions": sorted(map(str, revoked))})

    async def on_partitions_assigned(self, assigned: Any) -> None:
        logger.info("Партиции назначены", extra={"partitions": sorted(map(str, assigned))})


class ModerationWorker:
    def __init__(
        self,
        consumer: AIOKafkaConsumer,
        processor: ModerationProcessor,
        stopping: asyncio.Event,
    ) -> None:
        self._consumer = consumer
        self._processor = processor
        self._stopping = stopping

    async def run(self) -> None:
        while not self._stopping.is_set():
            batches = await self._consumer.getmany(timeout_ms=500)
            for partition, records in batches.items():
                for record in records:
                    if self._stopping.is_set():
                        return
                    status = await self._processor.handle(record)
                    WORKER_MESSAGES.labels(status).inc()
                    await self._consumer.commit({partition: record.offset + 1})


def request_stop(stopping: asyncio.Event) -> None:
    logger.info("Получен сигнал остановки, дорабатываем текущее сообщение")
    stopping.set()


async def main() -> None:
    settings = Settings.from_env()
    container = Container.build(settings)
    await container.start()
    stopping = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, request_stop, stopping)
    try:
        while not stopping.is_set():
            consumer = create_consumer(settings)
            producer = create_producer(settings)
            processor = ModerationProcessor(
                container.postgres,
                container.cache,
                container.runner,
                producer,
                settings.dlq_topic,
            )
            try:
                await producer.start()
                consumer.subscribe([settings.request_topic], listener=PartitionLogger())
                await consumer.start()
                logger.info("Воркер запущен", extra={"group_id": settings.kafka_group_id})
                await ModerationWorker(consumer, processor, stopping).run()
            except Exception:
                logger.exception("Ошибка обработки очереди")
                await wait_or_stop(stopping, 2)
            finally:
                await consumer.stop()
                await producer.stop()
    finally:
        for sig in (signal.SIGINT, signal.SIGTERM):
            loop.remove_signal_handler(sig)
        await container.stop()
        logger.info("Воркер остановлен")


if __name__ == "__main__":
    configure_logging("worker", Settings.from_env().log_level)
    start_http_server(int(getenv("METRICS_PORT", "8001")))
    asyncio.run(main())
