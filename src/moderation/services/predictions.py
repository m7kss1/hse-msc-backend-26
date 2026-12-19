import logging

from moderation.clients.postgres.client import PostgresClient
from moderation.models.domain import Listing
from moderation.repositories.advertisements import AdvertisementRepository
from moderation.repositories.cache import PredictionCache
from moderation.repositories.tasks import TaskRepository
from moderation.services.errors import ItemNotFoundError
from moderation.services.model_runner import ModelRunner

logger = logging.getLogger(__name__)


class PredictionService:
    def __init__(self, db: PostgresClient, cache: PredictionCache, runner: ModelRunner) -> None:
        self._db = db
        self._cache = cache
        self._runner = runner

    async def predict(self, listing: Listing) -> bool:
        return await self._runner.run(listing)

    async def predict_item(self, item_id: int) -> bool:
        cached = await self._cache.get_prediction(item_id)
        if cached is not None:
            return cached
        async with self._db.connection() as connection:
            listing = await AdvertisementRepository(connection).get_for_prediction(item_id)
        if listing is None:
            raise ItemNotFoundError
        decision = await self._runner.run(listing)
        await self._cache.set_prediction(item_id, decision)
        async with self._db.connection() as connection:
            still_open = await AdvertisementRepository(connection).is_open(item_id)
        if not still_open:
            await self._cache.invalidate_item(item_id, [])
            raise ItemNotFoundError
        return decision

    async def close_item(self, item_id: int) -> None:
        async with self._db.transaction() as connection:
            if not await AdvertisementRepository(connection).close(item_id):
                raise ItemNotFoundError
            task_ids = await TaskRepository(connection).delete_for_item(item_id)
            await self._cache.invalidate_item(item_id, task_ids)
        logger.info("Объявление закрыто", extra={"item_id": item_id, "tasks": len(task_ids)})
