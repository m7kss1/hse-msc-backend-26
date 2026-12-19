from collections.abc import Awaitable
from typing import cast

from redis.asyncio import Redis
from redis.asyncio.retry import Retry
from redis.backoff import NoBackoff

from moderation.settings import Settings


class RedisClient:
    def __init__(self, settings: Settings) -> None:
        self.redis = Redis.from_url(
            settings.redis_url,
            decode_responses=True,
            socket_connect_timeout=settings.redis_timeout_s,
            socket_timeout=settings.redis_timeout_s,
            retry=Retry(NoBackoff(), 0),
        )

    async def ping(self) -> None:
        await cast(Awaitable[bool], self.redis.ping())

    async def close(self) -> None:
        await self.redis.aclose()
