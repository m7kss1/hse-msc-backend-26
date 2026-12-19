import pytest
from redis.asyncio import Redis

from moderation.repositories.cache import RESULT_TTL_SECONDS, PredictionCache


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.usefixtures("resources")
async def test_storage_round_trip_and_ttl() -> None:
    cache = PredictionCache()
    key = cache.key("item", 5)
    assert await cache.get(key) is None
    await cache.set(key, "false")
    try:
        assert await cache.get(key) == "false"
        async with Redis.from_url(cache.url) as client:
            assert 0 < await client.ttl(key) <= RESULT_TTL_SECONDS
    finally:
        await cache.delete(key)
    assert await cache.get(key) is None
