import asyncio
import json
from collections.abc import AsyncIterator
from os import getenv
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit
from uuid import uuid4

import pytest
import pytest_asyncio
from asyncpg import Connection, UniqueViolationError
from httpx import AsyncClient

from jobs import moderation_worker as worker
from jobs.outbox_relay import publish_next, report_outbox
from moderation.database import connect
from moderation.domain.models import Listing
from moderation.repositories.tasks import REQUEST_TOPIC, enqueue
from moderation.services.moderation import ModelError, ModerationService
from moderation.settings import DEFAULT_DATABASE_URL
from tests.conftest import sample

pytestmark = [pytest.mark.asyncio, pytest.mark.integration]


@pytest_asyncio.fixture(autouse=True)
async def isolated_schema(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[None]:
    schema = f"test_{uuid4().hex}"
    url = urlsplit(getenv("DATABASE_URL", DEFAULT_DATABASE_URL))
    query = dict(parse_qsl(url.query), search_path=schema)
    async with connect() as db:
        await db.execute(f"CREATE SCHEMA {schema}")
        try:
            await db.execute(f"SET search_path TO {schema}")
            for migration in sorted(Path("db/migrations").glob("*.sql")):
                await db.execute(migration.read_text())
            monkeypatch.setenv("DATABASE_URL", urlunsplit(url._replace(query=urlencode(query))))
            yield
        finally:
            await db.execute(f"DROP SCHEMA {schema} CASCADE")


@pytest_asyncio.fixture
async def record(
    async_client: AsyncClient, stored_listing: Listing, db_connection: Connection
) -> MagicMock:
    item_id = stored_listing.item_id
    response = await async_client.post("/async_predict", json={"item_id": item_id})
    assert response.status_code == 200
    task_id = response.json()["task_id"]
    assert response.json() == {"task_id": task_id, "status": "pending"}
    row = await db_connection.fetchrow("SELECT * FROM outbox WHERE key = $1", str(item_id))
    assert row is not None
    assert row["published_at"] is None
    assert row["topic"] == REQUEST_TOPIC
    payload = json.loads(row["payload"])
    assert payload == {
        "item_id": item_id,
        "task_id": task_id,
        "event_id": str(row["event_id"]),
        "created_at": payload["created_at"],
    }
    return MagicMock(
        topic=row["topic"],
        key=row["key"].encode(),
        value=row["payload"].encode(),
        partition=1,
        offset=8,
    )


async def test_rollback(record: MagicMock, db_connection: Connection) -> None:
    event = worker.Event.model_validate_json(record.value)
    with (
        patch("moderation.repositories.tasks.uuid4", return_value=event.event_id),
        pytest.raises(UniqueViolationError),
    ):
        await enqueue(event.item_id)
    assert (
        await db_connection.fetchval(
            "SELECT count(*) FROM moderation_results WHERE item_id=$1", event.item_id
        )
        == 1
    )


async def test_missing_and_invalid(async_client: AsyncClient) -> None:
    assert (
        await async_client.post("/async_predict", json={"item_id": 2147483647})
    ).status_code == 404
    assert (await async_client.get("/moderation_result/2147483647")).status_code == 404
    for value in (0, -1, 2147483648, "abc", True, 1.5):
        assert (
            await async_client.post("/async_predict", json={"item_id": value})
        ).status_code == 400
        assert (await async_client.get(f"/moderation_result/{value}")).status_code == 400


async def test_relay(record: MagicMock, db_connection: Connection) -> None:
    await report_outbox()
    assert sample("outbox_unpublished") == 1
    assert sample("outbox_oldest_unpublished_age_seconds") >= 0
    producer = AsyncMock()
    producer.send_and_wait.side_effect = TimeoutError()
    with pytest.raises(TimeoutError):
        await publish_next(producer)
    producer.reset_mock(side_effect=True)
    assert await publish_next(producer)
    producer.send_and_wait.assert_awaited_once_with(record.topic, record.value, key=record.key)
    assert not await publish_next(producer)
    assert await db_connection.fetchval(
        "SELECT published_at FROM outbox WHERE key=$1", record.key.decode()
    )
    await report_outbox()
    assert sample("outbox_unpublished") == sample("outbox_oldest_unpublished_age_seconds") == 0


@pytest.mark.parametrize(
    ("failures", "deleted", "status", "attempts"),
    [
        (0, False, "completed", 1),
        (2, False, "completed", 3),
        (3, False, "failed", 3),
        (0, True, "failed", 1),
    ],
)
@pytest.mark.parametrize("error", [TimeoutError("timeout"), ModelError("failure")])
async def test_worker(
    record: MagicMock,
    db_connection: Connection,
    failures: int,
    deleted: bool,
    status: str,
    attempts: int,
    error: Exception,
    async_client: AsyncClient,
) -> None:
    event = worker.Event.model_validate_json(record.value)
    counters = {
        "retries": ("moderation_retries_total", {}),
        "dlq": ("moderation_dlq_total", {}),
        "e2e": ("moderation_task_e2e_seconds_count", {}),
        status: ("moderation_messages_total", {"status": status}),
        "duplicate": ("moderation_messages_total", {"status": "duplicate"}),
    }
    before = {key: sample(name, **labels) for key, (name, labels) in counters.items()}
    path = f"/moderation_result/{event.task_id}"
    assert (await async_client.get(path)).json() == {
        "task_id": event.task_id,
        "status": "pending",
        "is_violation": None,
        "error_message": None,
    }
    if deleted:
        await db_connection.execute("DELETE FROM items WHERE id=$1", event.item_id)
    producer = AsyncMock()
    consumer = MagicMock()
    consumer.__aiter__.return_value = [record, record]
    consumer.commit = AsyncMock()
    with (
        patch.object(
            ModerationService, "predict", side_effect=[error] * failures + [True]
        ) as predict,
        patch("jobs.moderation_worker.asyncio.sleep", new_callable=AsyncMock) as sleep,
    ):
        await worker.consume(consumer, producer)
    assert predict.call_count == (0 if deleted else attempts)
    assert sleep.await_count == attempts - 1
    assert consumer.commit.await_count == 2
    assert consumer.commit.await_args.args == ({(record.topic, record.partition): 9},)
    delta = {key: sample(name, **labels) - before[key] for key, (name, labels) in counters.items()}
    assert delta == {
        "retries": attempts - 1,
        "dlq": int(status == "failed"),
        "e2e": 1,
        status: 1,
        "duplicate": 1,
    }
    result = (await async_client.get(path)).json()
    assert result["status"] == status
    if status == "completed":
        assert result["is_violation"] is True
        assert result["error_message"] is None
        producer.send_and_wait.assert_not_awaited()
    else:
        producer.send_and_wait.assert_awaited_once()
        topic, raw = producer.send_and_wait.await_args.args
        assert topic == REQUEST_TOPIC + ".dlq"
        assert producer.send_and_wait.await_args.kwargs == {"key": record.key}
        dlq = json.loads(raw)
        assert dlq["original"] == json.loads(record.value)
        assert (dlq["topic"], dlq["partition"], dlq["offset"]) == (record.topic, 1, 8)
        assert dlq["error_type"] == (
            "PermanentModerationError" if deleted else "TemporaryModerationError"
        )
        assert dlq["attempts"] == attempts
        assert dlq["error_message"] == result["error_message"]
        assert result["is_violation"] is None


async def test_audit(
    async_client: AsyncClient,
    stored_listing: Listing,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.chdir(tmp_path)
    params = {"item_id": stored_listing.item_id}
    response = await async_client.get("/simple_predict", params=params)
    path = Path("logs/predictions.jsonl")
    record = json.loads(path.read_text())
    assert record == {
        "item_id": stored_listing.item_id,
        "result": response.json(),
        "route": "/simple_predict",
        "time": record["time"],
    }
    path.unlink()
    path.mkdir()
    assert (await async_client.get("/simple_predict", params=params)).json() == response.json()


async def test_invalid_message_and_dlq_outage(record: MagicMock, async_client: AsyncClient) -> None:
    event = worker.Event.model_validate_json(record.value)
    record.value = json.dumps({"task_id": event.task_id}).encode()
    consumer = MagicMock()
    consumer.__aiter__.return_value = [record]
    consumer.commit = AsyncMock()
    producer = AsyncMock()
    producer.send_and_wait.side_effect = TimeoutError()
    path = f"/moderation_result/{event.task_id}"
    with pytest.raises(TimeoutError):
        await worker.consume(consumer, producer)
    consumer.commit.assert_not_awaited()
    assert (await async_client.get(path)).json()["status"] == "pending"
    producer.send_and_wait.side_effect = None
    await worker.consume(consumer, producer)
    assert (await async_client.get(path)).json()["status"] == "failed"
    consumer.commit.assert_awaited_once()


async def test_monitor_metrics(record: MagicMock, db_connection: Connection) -> None:
    from jobs.moderation_monitor import metrics

    await db_connection.execute(
        "UPDATE moderation_results SET created_at=now()-interval '11 minutes'"
    )
    snapshot = await metrics()
    assert snapshot["alert"]
    assert snapshot["pending_count"] == snapshot["outbox_count"] == 1
    assert snapshot["pending_age_seconds"] >= 660
    assert snapshot["outbox_age_seconds"] >= 0
    await db_connection.execute("UPDATE moderation_results SET status='failed', processed_at=now()")
    snapshot = await metrics()
    assert snapshot["failed_last_hour"] == 1
    assert snapshot["pending_count"] == 0
    assert not snapshot["alert"]


@pytest.mark.parametrize("lock_busy", [False, True])
async def test_outbox_cleanup(db_connection: Connection, lock_busy: bool) -> None:
    from jobs.outbox_cleanup import LOCK_NAME, cleanup

    expired, recent, pending = uuid4(), uuid4(), uuid4()
    await db_connection.execute(
        """INSERT INTO outbox (event_id, topic, key, payload, created_at, published_at)
           SELECT id, 'moderation.requests', '1', '{}', now() - interval '3 days', published
           FROM (VALUES ($1::uuid, now() - interval '25 hours'),
                        ($2::uuid, now() - interval '23 hours'), ($3::uuid, NULL))
                AS v(id, published)""",
        expired,
        recent,
        pending,
    )
    await db_connection.execute(
        """INSERT INTO processed_events (event_id, processed_at)
           VALUES ($1, now() - interval '8 days'), ($2, now() - interval '6 days')""",
        expired,
        recent,
    )
    if lock_busy:
        await db_connection.execute("SELECT pg_advisory_lock(hashtextextended($1, 0))", LOCK_NAME)
    async with asyncio.timeout(3):
        await cleanup()
    expected = {recent, expired} if lock_busy else {recent}
    processed = await db_connection.fetch("SELECT event_id FROM processed_events")
    outbox = await db_connection.fetch("SELECT event_id FROM outbox")
    assert {row["event_id"] for row in processed} == expected
    assert {row["event_id"] for row in outbox} == expected | {pending}


async def test_close_clears_all_results(
    async_client: AsyncClient, record: MagicMock, db_connection: Connection
) -> None:
    event = worker.Event.model_validate_json(record.value)
    params = {"item_id": event.item_id}
    await worker.process(event)
    pending = (await async_client.post("/async_predict", json=params)).json()["task_id"]
    for task_id in (pending, event.task_id):
        assert (await async_client.get(f"/moderation_result/{task_id}")).status_code == 200
    assert (await async_client.get("/simple_predict", params=params)).json() is True
    assert (await async_client.post("/close", params=params)).status_code == 204
    assert await db_connection.fetchval("SELECT is_closed FROM items WHERE id=$1", event.item_id)
    assert await db_connection.fetchval("SELECT count(*) FROM moderation_results") == 0
    for task_id in (pending, event.task_id):
        assert (await async_client.get(f"/moderation_result/{task_id}")).status_code == 404
    assert (await async_client.get("/simple_predict", params=params)).status_code == 404
    assert (await async_client.post("/async_predict", json=params)).status_code == 404
    assert (await async_client.post("/close", params=params)).status_code == 204
    assert (await async_client.post("/close", params={"item_id": 2147483647})).status_code == 404
    assert (await async_client.post("/close", params={"item_id": 0})).status_code == 400
