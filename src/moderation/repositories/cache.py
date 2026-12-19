import logging
from collections.abc import Awaitable
from os import getenv
from typing import cast

from redis.asyncio import Redis
from redis.asyncio.retry import Retry
from redis.backoff import NoBackoff
from redis.exceptions import RedisError

from moderation.metrics import CACHE_REQUESTS
from moderation.settings import get_settings

# 15 минут покрывают повторные запросы и ограничивают время хранения редко читаемых результатов.
RESULT_TTL_SECONDS = 15 * 60

logger = logging.getLogger(__name__)


class _State:
    client: Redis | None = None


def open_cache() -> None:
    settings = get_settings()
    _State.client = Redis.from_url(
        settings.redis_url,
        decode_responses=True,
        socket_connect_timeout=settings.redis_timeout_s,
        socket_timeout=settings.redis_timeout_s,
        retry=Retry(NoBackoff(), 0),
    )


async def close_cache() -> None:
    client, _State.client = _State.client, None
    if client is not None:
        await client.aclose()


def redis_client() -> Redis:
    if _State.client is None:
        raise RuntimeError("Клиент Redis не открыт")
    return _State.client


class PredictionCache:
    def __init__(self) -> None:
        self.url = get_settings().redis_url
        self.prefix = getenv("REDIS_PREFIX", "moderation")

    def key(self, kind: str, identifier: int) -> str:
        return f"{self.prefix}:{kind}:{identifier}"

    async def get(self, key: str) -> str | None:
        try:
            value = await redis_client().get(key)
        except (RedisError, OSError):
            logger.warning("Кэш недоступен при чтении %s", key, exc_info=True)
            CACHE_REQUESTS.labels("error").inc()
            return None
        CACHE_REQUESTS.labels("miss" if value is None else "hit").inc()
        return None if value is None else str(value)

    async def set(self, key: str, value: str) -> None:
        try:
            await redis_client().set(key, value, ex=RESULT_TTL_SECONDS)
        except (RedisError, OSError):
            logger.warning("Кэш недоступен при записи %s", key, exc_info=True)
            CACHE_REQUESTS.labels("error").inc()

    async def delete(self, *keys: str) -> None:
        await redis_client().delete(*keys)

    async def ping(self) -> None:
        await cast(Awaitable[bool], redis_client().ping())
