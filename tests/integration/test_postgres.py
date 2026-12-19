from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest
from asyncpg import Connection, ForeignKeyViolationError

from moderation.models.domain import Listing
from moderation.repositories.advertisements import AdvertisementRepository
from moderation.repositories.monitoring import MonitoringRepository
from moderation.repositories.outbox import OutboxRepository
from moderation.repositories.processed_events import ProcessedEventRepository
from moderation.repositories.tasks import TaskRepository

pytestmark = [pytest.mark.asyncio, pytest.mark.integration]


async def test_user_and_advertisement(
    db_connection: Connection, seller_id: int, stored_listing: Listing
) -> None:
    row = await db_connection.fetchrow(
        "SELECT first_name, last_name, is_verified, violations_qty FROM users WHERE id = $1",
        seller_id,
    )
    assert row is not None
    assert dict(row) == {
        "first_name": "Иван",
        "last_name": "Петров",
        "is_verified": False,
        "violations_qty": 2,
    }
    ads = AdvertisementRepository(db_connection)
    assert await ads.get_for_prediction(stored_listing.item_id) == stored_listing
    assert await ads.is_open(stored_listing.item_id)
    assert await ads.close(stored_listing.item_id)
    assert not await ads.is_open(stored_listing.item_id)
    assert await ads.get_for_prediction(stored_listing.item_id) is None
    assert not await ads.close(2_147_483_647)
    assert not await ads.is_open(2_147_483_647)


async def test_advertisement_requires_seller(db_connection: Connection, listing: Listing) -> None:
    with pytest.raises(ForeignKeyViolationError):
        await AdvertisementRepository(db_connection).create(
            seller_id=0, name="n", description="d", category=1, images_qty=0
        )


async def test_task_lifecycle(db_connection: Connection, stored_listing: Listing) -> None:
    tasks = TaskRepository(db_connection)
    item_id = stored_listing.item_id
    created = await tasks.create(item_id)
    assert created is not None
    task_id, created_at = created
    assert created_at <= datetime.now(UTC)
    result = await tasks.get(task_id)
    assert result is not None
    assert result.status == "pending"
    assert await tasks.complete(task_id, item_id, True)
    assert not await tasks.complete(task_id, item_id, False)
    completed = await tasks.get(task_id)
    assert completed is not None
    assert (completed.status, completed.is_violation) == ("completed", True)
    other = await tasks.create(item_id)
    assert other is not None
    await tasks.fail(other[0], "ошибка")
    failed = await tasks.get(other[0])
    assert failed is not None
    assert (failed.status, failed.error_message) == ("failed", "ошибка")
    assert sorted(await tasks.delete_for_item(item_id)) == [task_id, other[0]]
    assert await tasks.get(task_id) is None
    assert await tasks.create(2_147_483_647) is None


async def test_outbox_and_processed_events(db_connection: Connection) -> None:
    outbox = OutboxRepository(db_connection)
    event_id = uuid4()
    await outbox.add(event_id=event_id, topic="t", key="7", payload={"a": 1}, trace_id="trace-1")
    count, age = await outbox.unpublished_stats()
    assert count == 1
    assert age >= 0
    async with db_connection.transaction():
        record = await outbox.next_unpublished()
        assert record is not None
        assert (record.event_id, record.trace_id, record.payload) == (
            event_id,
            "trace-1",
            '{"a": 1}',
        )
        await outbox.mark_published(event_id)
    assert await outbox.next_unpublished() is None
    assert await outbox.unpublished_stats() == (0, 0)
    await db_connection.execute(
        "UPDATE outbox SET published_at = $1", datetime.now(UTC) - timedelta(hours=25)
    )
    await outbox.delete_published_before(24)
    assert await db_connection.fetchval("SELECT count(*) FROM outbox") == 0
    events = ProcessedEventRepository(db_connection)
    assert not await events.exists(event_id)
    assert await events.claim(event_id)
    assert not await events.claim(event_id)
    assert await events.exists(event_id)
    await db_connection.execute("UPDATE processed_events SET processed_at = now() - interval '8d'")
    await events.delete_processed_before(168)
    assert not await events.exists(event_id)


async def test_monitoring_snapshot(db_connection: Connection, stored_listing: Listing) -> None:
    await TaskRepository(db_connection).create(stored_listing.item_id)
    monitoring = MonitoringRepository(db_connection)
    snapshot = await monitoring.queue_snapshot()
    assert snapshot["pending_count"] == 1
    assert snapshot["outbox_count"] == 0
    assert await monitoring.try_lock("integration-lock")
