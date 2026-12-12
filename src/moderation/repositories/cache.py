from os import getenv

from redis.asyncio import Redis

# 15 минут покрывают повторные запросы и ограничивают время хранения редко читаемых результатов.
RESULT_TTL_SECONDS = 15 * 60


class PredictionCache:
    def __init__(self) -> None:
        self.url = getenv("REDIS_URL", "redis://localhost:6379/0")
        self.prefix = getenv("REDIS_PREFIX", "moderation")

    def key(self, kind: str, identifier: int) -> str:
        return f"{self.prefix}:{kind}:{identifier}"

    async def get(self, key: str) -> str | None:
        async with Redis.from_url(self.url, decode_responses=True) as client:
            value = await client.get(key)
            return str(value) if value is not None else None

    async def set(self, key: str, value: str) -> None:
        async with Redis.from_url(self.url) as client:
            await client.set(key, value, ex=RESULT_TTL_SECONDS)

    async def delete(self, *keys: str) -> None:
        async with Redis.from_url(self.url) as client:
            await client.delete(*keys)
