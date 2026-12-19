import json
from datetime import UTC, datetime
from typing import cast
from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4

import pytest
from asyncpg import Connection
from redis.exceptions import ConnectionError as RedisConnectionError

from moderation.clients.redis.client import RedisClient
from moderation.models.domain import Listing
from moderation.models.schemas import TaskResult
from moderation.repositories.advertisements import AdvertisementRepository
from moderation.repositories.cache import PredictionCache
from moderation.repositories.monitoring import MonitoringRepository
from moderation.repositories.outbox import OutboxRepository
from moderation.repositories.processed_events import ProcessedEventRepository
from moderation.repositories.tasks import TaskRepository
from moderation.repositories.users import UserRepository
from tests.conftest import sample

pytestmark = pytest.mark.asyncio


@pytest.fixture
def conn() -> AsyncMock:
    return AsyncMock()


def db(conn: AsyncMock) -> Connection:
    return cast(Connection, conn)


async def test_users_and_advertisements(conn: AsyncMock, listing: Listing) -> None:
    conn.fetchval.return_value = 3
    assert (
        await UserRepository(db(conn)).create(
            first_name="Иван", last_name="Петров", is_verified=False, violations_qty=0
        )
        == 3
    )
    ads = AdvertisementRepository(db(conn))
    assert await ads.create(seller_id=3, name="n", description="d", category=1, images_qty=0) == 3
    assert "INSERT INTO advertisements" in conn.fetchval.await_args.args[0]
    conn.fetchrow.return_value = {
        "item_id": 101,
        "seller_id": 42,
        "is_verified_seller": False,
        "name": listing.name,
        "description": listing.description,
        "category": 3,
        "images_qty": 0,
    }
    assert await ads.get_for_prediction(101) == listing
    assert "JOIN users" in conn.fetchrow.await_args.args[0]
    conn.fetchrow.return_value = None
    assert await ads.get_for_prediction(101) is None
    for closed, expected in ((False, True), (True, False), (None, False)):
        conn.fetchval.return_value = closed
        assert await ads.is_open(101) is expected
    for updated, expected in ((101, True), (None, False)):
        conn.fetchval.return_value = updated
        assert await ads.close(101) is expected


async def test_tasks(conn: AsyncMock) -> None:
    repository = TaskRepository(db(conn))
    created_at = datetime.now(UTC)
    conn.fetchrow.return_value = {"id": 5, "created_at": created_at}
    assert await repository.create(7) == (5, created_at)
    conn.fetchrow.return_value = None
    assert await repository.create(7) is None
    assert await repository.get(5) is None
    conn.fetchrow.return_value = {
        "task_id": 5,
        "status": "pending",
        "is_violation": None,
        "error_message": None,
    }
    assert await repository.get(5) == TaskResult(**conn.fetchrow.return_value)
    conn.fetchval.return_value = 5
    assert await repository.complete(5, 7, True) is True
    conn.fetchval.return_value = None
    assert await repository.complete(5, 7, True) is False
    await repository.fail(5, "ошибка")
    assert conn.execute.await_args.args[1:] == (5, "ошибка")
    conn.fetch.return_value = [{"id": 5}, {"id": 6}]
    assert await repository.delete_for_item(7) == [5, 6]


async def test_outbox(conn: AsyncMock) -> None:
    repository = OutboxRepository(db(conn))
    event_id = uuid4()
    await repository.add(
        event_id=event_id, topic="t", key="7", payload={"a": 1}, trace_id="trace-1"
    )
    assert conn.execute.await_args.args[1:] == (event_id, "t", "7", json.dumps({"a": 1}), "trace-1")
    conn.fetchrow.return_value = None
    assert await repository.next_unpublished() is None
    conn.fetchrow.return_value = {
        "event_id": event_id,
        "topic": "t",
        "key": "7",
        "payload": "{}",
        "trace_id": None,
    }
    record = await repository.next_unpublished()
    assert record is not None
    assert record.event_id == event_id
    await repository.mark_published(event_id)
    conn.fetchrow.return_value = {"unpublished": 2, "age": 1.5}
    assert await repository.unpublished_stats() == (2, 1.5)
    await repository.delete_published_before(24)
    assert conn.execute.await_args.args[1] == 24


async def test_processed_events_and_monitoring(conn: AsyncMock) -> None:
    events = ProcessedEventRepository(db(conn))
    event_id = uuid4()
    for value, expected in ((1, True), (None, False)):
        conn.fetchval.return_value = value
        assert await events.exists(event_id) is expected
    for claimed, expected in ((event_id, True), (None, False)):
        conn.fetchval.return_value = claimed
        assert await events.claim(event_id) is expected
    await events.delete_processed_before(168)
    monitoring = MonitoringRepository(db(conn))
    conn.fetchrow.return_value = {"pending_count": 1}
    assert await monitoring.queue_snapshot() == {"pending_count": 1}
    conn.fetchval.return_value = True
    assert await monitoring.try_lock("lock") is True


@pytest.fixture
def redis() -> MagicMock:
    client = MagicMock()
    client.redis = AsyncMock()
    return client


@pytest.fixture
def cache(redis: MagicMock) -> PredictionCache:
    return PredictionCache(cast(RedisClient, redis), "test", 60)


async def test_cache_hit_miss_and_ttl(cache: PredictionCache, redis: MagicMock) -> None:
    hits, misses = (
        sample("cache_requests_total", result="hit"),
        sample("cache_requests_total", result="miss"),
    )
    redis.redis.get.return_value = None
    assert await cache.get_prediction(7) is None
    redis.redis.get.return_value = "true"
    assert await cache.get_prediction(7) is True
    redis.redis.get.assert_awaited_with("test:item:7")
    assert sample("cache_requests_total", result="hit") - hits == 1
    assert sample("cache_requests_total", result="miss") - misses == 1
    await cache.set_prediction(7, False)
    redis.redis.set.assert_awaited_with("test:item:7", "false", ex=60)
    task = TaskResult(task_id=5, status="failed", is_violation=None, error_message="e")
    await cache.set_task(task)
    redis.redis.get.return_value = redis.redis.set.await_args.args[1]
    assert await cache.get_task(5) == task
    redis.redis.get.return_value = None
    assert await cache.get_task(5) is None


async def test_cache_errors_degrade(cache: PredictionCache, redis: MagicMock) -> None:
    errors = sample("cache_requests_total", result="error")
    redis.redis.get.side_effect = RedisConnectionError("down")
    redis.redis.set.side_effect = TimeoutError()
    assert await cache.get_prediction(7) is None
    await cache.set_prediction(7, True)
    assert sample("cache_requests_total", result="error") - errors == 2


async def test_invalidation(cache: PredictionCache, redis: MagicMock) -> None:
    await cache.invalidate_item(7, [1, 2])
    redis.redis.delete.assert_awaited_with("test:item:7", "test:task:1", "test:task:2")
    await cache.invalidate_task(3)
    redis.redis.delete.assert_awaited_with("test:task:3")
    redis.redis.delete.side_effect = RedisConnectionError("down")
    with pytest.raises(RedisConnectionError):
        await cache.invalidate_task(3)
