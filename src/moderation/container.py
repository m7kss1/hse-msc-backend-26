from dataclasses import dataclass

from moderation.clients.postgres.client import PostgresClient
from moderation.clients.redis.client import RedisClient
from moderation.repositories.cache import PredictionCache
from moderation.repositories.policies import InMemoryPolicyRepository
from moderation.services.model_runner import ModelRunner
from moderation.services.moderation import ModerationModel
from moderation.services.predictions import PredictionService
from moderation.services.tasks import TaskService
from moderation.settings import Settings


@dataclass
class Container:
    settings: Settings
    postgres: PostgresClient
    redis: RedisClient
    cache: PredictionCache
    runner: ModelRunner
    predictions: PredictionService
    tasks: TaskService

    @classmethod
    def build(cls, settings: Settings) -> "Container":
        postgres = PostgresClient(settings)
        redis = RedisClient(settings)
        cache = PredictionCache(redis, settings.redis_prefix, settings.cache_ttl_s)
        runner = ModelRunner(ModerationModel(InMemoryPolicyRepository(), settings), settings)
        return cls(
            settings=settings,
            postgres=postgres,
            redis=redis,
            cache=cache,
            runner=runner,
            predictions=PredictionService(postgres, cache, runner),
            tasks=TaskService(postgres, cache, settings.request_topic),
        )

    async def start(self) -> None:
        await self.postgres.open()

    async def stop(self) -> None:
        await self.redis.close()
        await self.postgres.close()
