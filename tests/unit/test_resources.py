import pytest

from moderation.database import acquire, close_pool
from moderation.repositories.cache import close_cache, redis_client


@pytest.mark.asyncio
async def test_resources_must_be_opened() -> None:
    await close_pool()
    await close_cache()
    with pytest.raises(RuntimeError):
        async with acquire():
            pass
    with pytest.raises(RuntimeError):
        redis_client()
