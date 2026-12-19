import logging

from redis.exceptions import RedisError

from moderation.clients.redis.client import RedisClient
from moderation.models.schemas import TaskResult
from moderation.observability.metrics import CACHE_REQUESTS

logger = logging.getLogger(__name__)


class PredictionCache:
    def __init__(self, client: RedisClient, prefix: str, ttl_s: int) -> None:
        self._redis = client.redis
        self.prefix = prefix
        self.ttl_s = ttl_s

    def key(self, kind: str, identifier: int) -> str:
        return f"{self.prefix}:{kind}:{identifier}"

    async def get(self, key: str) -> str | None:
        try:
            value = await self._redis.get(key)
        except (RedisError, OSError):
            logger.warning("Кэш недоступен при чтении", extra={"key": key}, exc_info=True)
            CACHE_REQUESTS.labels("error").inc()
            return None
        CACHE_REQUESTS.labels("miss" if value is None else "hit").inc()
        return None if value is None else str(value)

    async def set(self, key: str, value: str) -> None:
        try:
            await self._redis.set(key, value, ex=self.ttl_s)
        except (RedisError, OSError):
            logger.warning("Кэш недоступен при записи", extra={"key": key}, exc_info=True)
            CACHE_REQUESTS.labels("error").inc()

    async def delete(self, *keys: str) -> None:
        await self._redis.delete(*keys)

    async def get_prediction(self, item_id: int) -> bool | None:
        value = await self.get(self.key("item", item_id))
        return None if value is None else value == "true"

    async def set_prediction(self, item_id: int, is_violation: bool) -> None:
        await self.set(self.key("item", item_id), "true" if is_violation else "false")

    async def get_task(self, task_id: int) -> TaskResult | None:
        value = await self.get(self.key("task", task_id))
        return None if value is None else TaskResult.model_validate_json(value)

    async def set_task(self, task: TaskResult) -> None:
        await self.set(self.key("task", task.task_id), task.model_dump_json())

    async def invalidate_task(self, task_id: int) -> None:
        await self.delete(self.key("task", task_id))

    async def invalidate_item(self, item_id: int, task_ids: list[int]) -> None:
        await self.delete(self.key("item", item_id), *(self.key("task", t) for t in task_ids))
