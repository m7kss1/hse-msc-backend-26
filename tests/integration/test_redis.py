import asyncio

import pytest

from moderation.clients.redis.client import RedisClient
from moderation.models.schemas import TaskResult
from moderation.repositories.cache import PredictionCache
from moderation.settings import Settings
from tests.conftest import sample

pytestmark = [pytest.mark.asyncio, pytest.mark.integration]


async def test_cache_round_trip_ttl_and_delete() -> None:
    settings = Settings.from_env()
    client = RedisClient(settings)
    cache = PredictionCache(client, settings.redis_prefix, 60)
    try:
        await client.ping()
        assert await cache.get_prediction(5) is None
        await cache.set_prediction(5, False)
        assert await cache.get_prediction(5) is False
        assert 0 < await client.redis.ttl(cache.key("item", 5)) <= 60
        task = TaskResult(task_id=9, status="completed", is_violation=True, error_message=None)
        await cache.set_task(task)
        assert await cache.get_task(9) == task
        await cache.invalidate_item(5, [9])
        assert await cache.get_prediction(5) is None
        assert await cache.get_task(9) is None
        await cache.set_task(task)
        await cache.invalidate_task(9)
        assert await cache.get_task(9) is None
    finally:
        await client.close()


async def test_unreachable_redis_degrades_fast() -> None:
    settings = Settings(redis_url="redis://10.255.255.1:6379/0", redis_timeout_s=0.1)
    client = RedisClient(settings)
    cache = PredictionCache(client, "unreachable", 60)
    errors = sample("cache_requests_total", result="error")
    async with asyncio.timeout(1):
        assert await cache.get_prediction(1) is None
        await cache.set_prediction(1, True)
    assert sample("cache_requests_total", result="error") - errors == 2
    await client.close()
