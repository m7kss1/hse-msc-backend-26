import asyncio
import json
import os
import signal
from collections.abc import Iterator
from datetime import UTC, datetime
from typing import cast
from unittest.mock import AsyncMock, MagicMock, Mock, patch
from uuid import uuid4

import pytest
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer

from moderation.clients.postgres.client import PostgresClient
from moderation.models.domain import Listing
from moderation.observability.tracing import get_trace_id
from moderation.repositories.cache import PredictionCache
from moderation.services.model_runner import ModelRunner, ModelTimeoutError
from moderation.services.moderation import ModelError
from moderation.workers import moderation_worker as worker
from tests.conftest import sample
from tests.fakes import FakePostgres, kafka_record

pytestmark = pytest.mark.asyncio


def event_value(**overrides: object) -> bytes:
    data: dict[str, object] = {
        "event_id": str(uuid4()),
        "task_id": 5,
        "item_id": 7,
        "created_at": datetime.now(UTC).isoformat(),
    }
    return json.dumps({**data, **overrides}).encode()


@pytest.fixture
def repos() -> Iterator[dict[str, MagicMock]]:
    names = ("ProcessedEventRepository", "AdvertisementRepository", "TaskRepository")
    patches = [patch(f"moderation.workers.moderation_worker.{name}") for name in names]
    mocks = {}
    for name, patcher in zip(names, patches, strict=True):
        cls = patcher.start()
        cls.return_value = AsyncMock()
        mocks[name] = cls.return_value
    mocks["ProcessedEventRepository"].exists.return_value = False
    mocks["ProcessedEventRepository"].claim.return_value = True
    mocks["TaskRepository"].complete.return_value = True
    yield mocks
    for patcher in patches:
        patcher.stop()


@pytest.fixture
def sleep() -> Iterator[AsyncMock]:
    with patch("moderation.workers.moderation_worker.asyncio.sleep", new_callable=AsyncMock) as m:
        yield m


@pytest.fixture
def runner() -> Mock:
    mock = Mock(spec=ModelRunner)
    mock.run.return_value = True
    return mock


@pytest.fixture
def cache() -> Mock:
    return Mock(spec=PredictionCache)


@pytest.fixture
def producer() -> AsyncMock:
    return AsyncMock()


@pytest.fixture
def processor(
    repos: dict[str, MagicMock], runner: Mock, cache: Mock, producer: AsyncMock, listing: Listing
) -> worker.ModerationProcessor:
    repos["AdvertisementRepository"].get_for_prediction.return_value = listing
    return worker.ModerationProcessor(
        cast(PostgresClient, FakePostgres()),
        cast(PredictionCache, cache),
        cast(ModelRunner, runner),
        cast(AIOKafkaProducer, producer),
        "moderation.requests.dlq",
    )


def counters() -> dict[str, float]:
    return {
        "retries": sample("moderation_retries_total"),
        "dlq": sample("moderation_dlq_total"),
        "e2e": sample("moderation_task_e2e_seconds_count"),
    }


def delta(before: dict[str, float]) -> dict[str, float]:
    return {key: value - before[key] for key, value in counters().items()}


async def test_completed(
    processor: worker.ModerationProcessor,
    repos: dict[str, MagicMock],
    cache: Mock,
    producer: AsyncMock,
) -> None:
    before = counters()
    assert await processor.handle(kafka_record(event_value())) == "completed"
    repos["TaskRepository"].complete.assert_awaited_once_with(5, 7, True)
    cache.invalidate_task.assert_awaited_once_with(5)
    producer.send_and_wait.assert_not_called()
    assert delta(before) == {"retries": 0, "dlq": 0, "e2e": 1}


@pytest.mark.parametrize("stage", ["exists", "claim"])
async def test_duplicate(
    processor: worker.ModerationProcessor, repos: dict[str, MagicMock], runner: Mock, stage: str
) -> None:
    events = repos["ProcessedEventRepository"]
    if stage == "exists":
        events.exists.return_value = True
    else:
        events.claim.return_value = False
    assert await processor.handle(kafka_record(event_value())) == "duplicate"
    assert runner.run.call_count == (0 if stage == "exists" else 1)
    repos["TaskRepository"].complete.assert_not_called()


@pytest.mark.parametrize(
    ("failures", "status", "attempts"), [(1, "completed", 2), (2, "completed", 3), (3, "failed", 3)]
)
@pytest.mark.parametrize(
    "error", [ModelTimeoutError("timeout"), ModelError("failure"), ConnectionError("db")]
)
async def test_retries_and_dlq(
    processor: worker.ModerationProcessor,
    runner: Mock,
    producer: AsyncMock,
    repos: dict[str, MagicMock],
    sleep: AsyncMock,
    failures: int,
    status: str,
    attempts: int,
    error: Exception,
) -> None:
    runner.run.side_effect = [error] * failures + [True]
    before = counters()
    record = kafka_record(event_value(), headers=[("trace_id", b"trace-worker-1")])
    assert await processor.handle(record) == status
    assert runner.run.await_count == attempts
    assert sleep.await_count == attempts - 1
    assert delta(before) == {"retries": attempts - 1, "dlq": int(status == "failed"), "e2e": 1}
    if status == "failed":
        topic, raw = producer.send_and_wait.await_args.args
        kwargs = producer.send_and_wait.await_args.kwargs
        assert topic == "moderation.requests.dlq"
        assert kwargs == {"key": b"7", "headers": [("trace_id", b"trace-worker-1")]}
        dlq = json.loads(raw)
        assert dlq["original"] == json.loads(record.value)
        assert (dlq["error_type"], dlq["attempts"]) == ("TemporaryModerationError", 3)
        assert (dlq["topic"], dlq["partition"], dlq["offset"]) == (record.topic, 1, 8)
        repos["TaskRepository"].fail.assert_awaited_once_with(5, dlq["error_message"])


async def test_deleted_item_goes_to_dlq(
    processor: worker.ModerationProcessor,
    repos: dict[str, MagicMock],
    runner: Mock,
    producer: AsyncMock,
) -> None:
    repos["AdvertisementRepository"].get_for_prediction.return_value = None
    assert await processor.handle(kafka_record(event_value())) == "failed"
    runner.run.assert_not_called()
    dlq = json.loads(producer.send_and_wait.await_args.args[1])
    assert dlq["error_type"] == "PermanentModerationError"
    assert dlq["attempts"] == 1


async def test_finished_task_goes_to_dlq(
    processor: worker.ModerationProcessor, repos: dict[str, MagicMock], producer: AsyncMock
) -> None:
    repos["TaskRepository"].complete.return_value = False
    assert await processor.handle(kafka_record(event_value())) == "failed"
    producer.send_and_wait.assert_awaited_once()


@pytest.mark.parametrize(
    ("value", "original"),
    [
        (b"\xff\x00", {"base64": "/wA="}),
        (None, None),
        (json.dumps({"task_id": 5}).encode(), {"task_id": 5}),
        (json.dumps({"task_id": True}).encode(), {"task_id": True}),
    ],
)
async def test_invalid_messages(
    processor: worker.ModerationProcessor,
    repos: dict[str, MagicMock],
    producer: AsyncMock,
    value: bytes | None,
    original: object,
) -> None:
    assert await processor.handle(kafka_record(value)) == "failed"
    dlq = json.loads(producer.send_and_wait.await_args.args[1])
    assert dlq["original"] == original
    assert repos["TaskRepository"].fail.await_count == int(original == {"task_id": 5})
    repos["ProcessedEventRepository"].claim.assert_not_called()


async def test_dlq_duplicate(
    processor: worker.ModerationProcessor, repos: dict[str, MagicMock], producer: AsyncMock
) -> None:
    repos["AdvertisementRepository"].get_for_prediction.return_value = None
    repos["ProcessedEventRepository"].claim.return_value = False
    assert await processor.handle(kafka_record(event_value())) == "duplicate"
    producer.send_and_wait.assert_not_called()


async def test_trace_id_from_headers(processor: worker.ModerationProcessor, runner: Mock) -> None:
    seen = []

    async def run(listing: Listing) -> bool:
        seen.append(get_trace_id())
        return True

    runner.run.side_effect = run
    await processor.handle(kafka_record(event_value(), headers=[("trace_id", b"from-kafka-1")]))
    assert seen == ["from-kafka-1"]
    assert get_trace_id() is None


@pytest.mark.parametrize(("attempt", "base"), [(0, 1), (1, 2), (4, 16), (5, 30), (10, 30)])
async def test_backoff(attempt: int, base: int) -> None:
    assert base <= worker.backoff_delay(attempt) <= base + 0.5


def consumer_with(*batches: dict[object, list[MagicMock]]) -> AsyncMock:
    consumer = AsyncMock()
    consumer.subscribe = MagicMock()
    consumer.getmany.side_effect = [*batches, *([{}] * 100)]
    return consumer


async def test_worker_stops_after_current_message() -> None:
    stopping = asyncio.Event()
    first, second = kafka_record(b"1", offset=8), kafka_record(b"2", offset=9)
    consumer = consumer_with({"tp": [first, second]})
    processor = AsyncMock()

    async def handle(record: MagicMock) -> str:
        stopping.set()
        await asyncio.sleep(0)
        return "completed"

    processor.handle.side_effect = handle
    sample_before = sample("moderation_messages_total", status="completed")
    await worker.ModerationWorker(cast(AIOKafkaConsumer, consumer), processor, stopping).run()
    processor.handle.assert_awaited_once_with(first)
    consumer.commit.assert_awaited_once_with({"tp": 9})
    assert sample("moderation_messages_total", status="completed") - sample_before == 1


async def test_main_graceful_shutdown_on_sigterm() -> None:
    record = kafka_record(b"1", offset=3)
    consumer = consumer_with({"tp": [record]})
    producer = AsyncMock()
    producer.start.side_effect = [RuntimeError("broker down"), None]

    async def handle(self: worker.ModerationProcessor, received: MagicMock) -> str:
        os.kill(os.getpid(), signal.SIGTERM)
        await asyncio.sleep(0.01)
        return "completed"

    with (
        patch.object(worker, "create_consumer", return_value=consumer),
        patch.object(worker, "create_producer", return_value=producer),
        patch.object(worker.ModerationProcessor, "handle", handle),
        patch.object(worker, "wait_or_stop", new_callable=AsyncMock) as wait_or_stop,
    ):
        async with asyncio.timeout(5):
            await worker.main()
    wait_or_stop.assert_awaited_once()
    consumer.commit.assert_awaited_once_with({"tp": 4})
    assert consumer.stop.await_count == producer.stop.await_count == 2
    assert consumer.subscribe.call_args.args == (["moderation.requests"],)


async def test_partition_logger(caplog: pytest.LogCaptureFixture) -> None:
    listener = worker.PartitionLogger()
    with caplog.at_level("INFO", logger="moderation.workers.moderation_worker"):
        await listener.on_partitions_assigned({"p1"})
        await listener.on_partitions_revoked({"p1"})
    assert "Партиции назначены" in caplog.text
    assert "Партиции отозваны" in caplog.text
