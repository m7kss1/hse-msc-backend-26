import asyncio
import os
import signal
from collections.abc import Iterator
from typing import cast
from unittest.mock import AsyncMock, MagicMock, patch
from uuid import uuid4

import pytest
from aiokafka import AIOKafkaProducer

from moderation.clients.postgres.client import PostgresClient
from moderation.models.events import OutboxRecord
from moderation.workers import outbox_relay as relay
from moderation.workers.lifecycle import wait_or_stop
from tests.conftest import sample
from tests.fakes import FakePostgres

pytestmark = pytest.mark.asyncio


@pytest.fixture
def outbox() -> Iterator[MagicMock]:
    with patch("moderation.workers.outbox_relay.OutboxRepository") as cls:
        cls.return_value = AsyncMock()
        yield cls.return_value


def make_relay(producer: AsyncMock) -> tuple[FakePostgres, relay.OutboxRelay]:
    db = FakePostgres()
    return db, relay.OutboxRelay(cast(PostgresClient, db), cast(AIOKafkaProducer, producer))


async def test_publish_with_trace_header(outbox: MagicMock) -> None:
    producer = AsyncMock()
    db, outbox_relay = make_relay(producer)
    event_id = uuid4()
    outbox.next_unpublished.return_value = OutboxRecord(
        event_id=event_id, topic="t", key="7", payload='{"a": 1}', trace_id="trace-relay-1"
    )
    published = sample("outbox_published_total")
    assert await outbox_relay.publish_next() is True
    producer.send_and_wait.assert_awaited_once_with(
        "t", b'{"a": 1}', key=b"7", headers=[("trace_id", b"trace-relay-1")]
    )
    outbox.mark_published.assert_awaited_once_with(event_id)
    assert sample("outbox_published_total") - published == 1
    assert db.transactions == 1
    outbox.next_unpublished.return_value = None
    assert await outbox_relay.publish_next() is False


async def test_send_failure_keeps_row(outbox: MagicMock) -> None:
    producer = AsyncMock()
    producer.send_and_wait.side_effect = TimeoutError()
    _, outbox_relay = make_relay(producer)
    outbox.next_unpublished.return_value = OutboxRecord(
        event_id=uuid4(), topic="t", key="7", payload="{}", trace_id=None
    )
    with pytest.raises(TimeoutError):
        await outbox_relay.publish_next()
    outbox.mark_published.assert_not_called()
    assert producer.send_and_wait.await_args.kwargs["headers"][0][0] == "trace_id"


async def test_report(outbox: MagicMock) -> None:
    outbox.unpublished_stats.return_value = (3, 12.5)
    await relay.report_outbox(cast(PostgresClient, FakePostgres()))
    assert sample("outbox_unpublished") == 3
    assert sample("outbox_oldest_unpublished_age_seconds") == 12.5


async def test_loops_stop() -> None:
    stopping = asyncio.Event()
    publisher = AsyncMock()
    publisher.publish_next.side_effect = [True, False, False]

    async def stop_later() -> None:
        await asyncio.sleep(0.05)
        stopping.set()

    with patch.object(relay, "report_outbox", AsyncMock(side_effect=[RuntimeError, None, None])):
        async with asyncio.timeout(3), asyncio.TaskGroup() as group:
            group.create_task(stop_later())
            group.create_task(relay.relay_forever(publisher, stopping))
            group.create_task(relay.report_forever(cast(PostgresClient, FakePostgres()), stopping))
    assert publisher.publish_next.await_count >= 2


async def test_main_graceful_shutdown_on_sigterm() -> None:
    producer = AsyncMock()
    producer.start.side_effect = [RuntimeError("broker down"), None]

    async def publish(self: relay.OutboxRelay) -> bool:
        os.kill(os.getpid(), signal.SIGTERM)
        await asyncio.sleep(0.01)
        return True

    async def short_wait(stopping: asyncio.Event, seconds: float) -> None:
        await asyncio.sleep(0.01)

    with (
        patch.object(relay, "create_producer", return_value=producer),
        patch.object(relay, "report_outbox", AsyncMock()),
        patch.object(relay.OutboxRelay, "publish_next", publish),
        patch.object(relay, "wait_or_stop", short_wait),
    ):
        async with asyncio.timeout(5):
            await relay.main()
    assert producer.stop.await_count == 2


async def test_wait_or_stop() -> None:
    stopping = asyncio.Event()
    async with asyncio.timeout(1):
        await wait_or_stop(stopping, 0.01)
        stopping.set()
        await wait_or_stop(stopping, 10)
