import asyncio
import json
from pathlib import Path
from typing import Any, cast
from unittest.mock import AsyncMock, MagicMock, patch
from uuid import uuid4

import pytest
import pytest_asyncio
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from asyncpg import Connection, UniqueViolationError
from fastapi import FastAPI
from httpx import AsyncClient

from moderation.container import Container
from moderation.jobs.moderation_monitor import metrics
from moderation.jobs.outbox_cleanup import LOCK_NAME, cleanup
from moderation.models.domain import Listing
from moderation.models.events import ModerationEvent
from moderation.observability.tracing import get_trace_id
from moderation.services.moderation import ModelError, ModerationModel
from moderation.settings import Settings
from moderation.workers.moderation_worker import ModerationProcessor, ModerationWorker
from moderation.workers.outbox_relay import OutboxRelay
from tests.conftest import sample
from tests.fakes import kafka_record

pytestmark = [pytest.mark.asyncio, pytest.mark.integration]

TRACE_ID = "integration-trace-0001"
DLQ = "moderation.requests.dlq"


def container(app: FastAPI) -> Container:
    value = app.state.container
    assert isinstance(value, Container)
    return value


@pytest_asyncio.fixture
async def record(
    app: FastAPI, async_client: AsyncClient, stored_listing: Listing, db_connection: Connection
) -> MagicMock:
    item_id = stored_listing.item_id
    response = await async_client.post(
        "/async_predict", json={"item_id": item_id}, headers={"X-Trace-Id": TRACE_ID}
    )
    assert response.status_code == 200
    assert response.headers["X-Trace-Id"] == TRACE_ID
    task_id = response.json()["task_id"]
    row = await db_connection.fetchrow("SELECT * FROM outbox WHERE key = $1", str(item_id))
    assert row is not None
    assert row["trace_id"] == TRACE_ID
    assert row["published_at"] is None
    payload = json.loads(row["payload"])
    assert payload["task_id"] == task_id
    producer = AsyncMock()
    relay = OutboxRelay(container(app).postgres, cast(AIOKafkaProducer, producer))
    assert await relay.publish_next()
    assert not await relay.publish_next()
    topic, value = producer.send_and_wait.await_args.args
    kwargs = producer.send_and_wait.await_args.kwargs
    assert topic == "moderation.requests"
    assert kwargs["headers"] == [("trace_id", TRACE_ID.encode())]
    message = kafka_record(value, headers=kwargs["headers"])
    message.key = kwargs["key"]
    return message


def processor(app: FastAPI, producer: AsyncMock) -> ModerationProcessor:
    services = container(app)
    return ModerationProcessor(
        services.postgres,
        services.cache,
        services.runner,
        cast(AIOKafkaProducer, producer),
        DLQ,
    )


async def consume(app: FastAPI, producer: AsyncMock, *records: MagicMock) -> AsyncMock:
    stopping = asyncio.Event()
    consumer = AsyncMock()

    async def getmany(timeout_ms: int) -> dict[str, list[MagicMock]]:
        if consumer.getmany.await_count > 1:
            stopping.set()
            return {}
        return {"tp": list(records)}

    consumer.getmany.side_effect = getmany
    worker = ModerationWorker(cast(AIOKafkaConsumer, consumer), processor(app, producer), stopping)
    await worker.run()
    return consumer


async def test_outbox_rollback(record: MagicMock, db_connection: Connection) -> None:
    event = ModerationEvent.model_validate_json(record.value)
    with (
        patch("moderation.services.tasks.uuid4", return_value=event.event_id),
        pytest.raises(UniqueViolationError),
    ):
        services = Container.build(Settings.from_env())
        await services.start()
        try:
            await services.tasks.enqueue(event.item_id)
        finally:
            await services.stop()
    count = await db_connection.fetchval(
        "SELECT count(*) FROM moderation_results WHERE item_id = $1", event.item_id
    )
    assert count == 1


@pytest.mark.parametrize(
    ("failures", "deleted", "status", "attempts"),
    [
        (0, False, "completed", 1),
        (2, False, "completed", 3),
        (3, False, "failed", 3),
        (0, True, "failed", 1),
    ],
)
async def test_worker_end_to_end(
    app: FastAPI,
    record: MagicMock,
    db_connection: Connection,
    async_client: AsyncClient,
    failures: int,
    deleted: bool,
    status: str,
    attempts: int,
) -> None:
    event = ModerationEvent.model_validate_json(record.value)
    path = f"/moderation_result/{event.task_id}"
    assert (await async_client.get(path)).json()["status"] == "pending"
    if deleted:
        await db_connection.execute("DELETE FROM advertisements WHERE id = $1", event.item_id)
    producer = AsyncMock()
    names = {"retries": "moderation_retries_total", "dlq": "moderation_dlq_total"}
    before = {key: sample(name) for key, name in names.items()}
    duplicates = sample("moderation_messages_total", status="duplicate")
    traces: list[str | None] = []

    async def predict(self: ModerationModel, listing: Listing) -> bool:
        traces.append(get_trace_id())
        if len(traces) <= failures:
            raise ModelError("сбой модели")
        return True

    with (
        patch.object(ModerationModel, "predict", predict),
        patch("moderation.workers.moderation_worker.asyncio.sleep", new_callable=AsyncMock),
    ):
        consumer = await consume(app, producer, record, record)
    assert len(traces) == (0 if deleted else attempts)
    assert set(traces) <= {TRACE_ID}
    assert consumer.commit.await_count == 2
    assert consumer.commit.await_args.args == ({"tp": 9},)
    assert sample("moderation_messages_total", status="duplicate") - duplicates == 1
    assert {key: sample(name) - before[key] for key, name in names.items()} == {
        "retries": attempts - 1 if not deleted else 0,
        "dlq": int(status == "failed"),
    }
    result = (await async_client.get(path)).json()
    assert result["status"] == status
    if status == "completed":
        assert result["is_violation"] is True
        producer.send_and_wait.assert_not_awaited()
    else:
        topic, raw = producer.send_and_wait.await_args.args
        assert topic == DLQ
        assert producer.send_and_wait.await_args.kwargs["headers"] == [
            ("trace_id", TRACE_ID.encode())
        ]
        dlq = json.loads(raw)
        assert dlq["attempts"] == attempts
        assert dlq["error_message"] == result["error_message"]


async def test_invalid_message_and_dlq_outage(
    app: FastAPI, record: MagicMock, async_client: AsyncClient
) -> None:
    event = ModerationEvent.model_validate_json(record.value)
    record.value = json.dumps({"task_id": event.task_id}).encode()
    producer = AsyncMock()
    producer.send_and_wait.side_effect = TimeoutError()
    path = f"/moderation_result/{event.task_id}"
    with pytest.raises(TimeoutError):
        await consume(app, producer, record)
    assert (await async_client.get(path)).json()["status"] == "pending"
    producer.send_and_wait.side_effect = None
    consumer = await consume(app, producer, record)
    assert (await async_client.get(path)).json()["status"] == "failed"
    consumer.commit.assert_awaited_once()


async def test_monitor_and_cleanup(record: MagicMock, db_connection: Connection) -> None:
    await db_connection.execute(
        "UPDATE moderation_results SET created_at = now() - interval '11 minutes'"
    )
    snapshot = await metrics()
    assert snapshot["alert"]
    assert snapshot["pending_count"] == 1
    assert snapshot["outbox_count"] == 0
    assert snapshot["pending_age_seconds"] >= 660
    expired, recent = uuid4(), uuid4()
    await db_connection.execute(
        """INSERT INTO outbox (event_id, topic, key, payload, created_at, published_at)
           VALUES ($1, 't', '1', '{}', now(), now() - interval '25 hours'),
                  ($2, 't', '1', '{}', now(), now() - interval '23 hours')""",
        expired,
        recent,
    )
    await db_connection.execute("SELECT pg_advisory_lock(hashtextextended($1, 0))", LOCK_NAME)
    assert not await cleanup()
    await db_connection.execute("SELECT pg_advisory_unlock_all()")
    assert await cleanup()
    remaining = {
        row["event_id"] for row in await db_connection.fetch("SELECT event_id FROM outbox")
    }
    assert expired not in remaining
    assert recent in remaining


async def test_audit_log(
    async_client: AsyncClient,
    stored_listing: Listing,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.chdir(tmp_path)
    response = await async_client.get("/simple_predict", params={"item_id": stored_listing.item_id})
    audit: dict[str, Any] = json.loads(Path("logs/predictions.jsonl").read_text())
    assert audit["item_id"] == stored_listing.item_id
    assert audit["result"] == response.json()
    assert audit["trace_id"] == response.headers["X-Trace-Id"]
