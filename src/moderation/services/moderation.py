import asyncio
from random import random, uniform

from moderation.models.domain import Listing
from moderation.repositories.policies import PolicyRepository
from moderation.settings import Settings


class ModelError(Exception):
    pass


class ModerationModel:
    def __init__(self, repository: PolicyRepository, settings: Settings) -> None:
        self._repository = repository
        self._settings = settings

    async def predict(self, listing: Listing) -> bool:
        """Возвращает True при наличии нарушений"""
        settings = self._settings
        await asyncio.sleep(uniform(settings.model_delay_min_s, settings.model_delay_max_s))
        if random() < settings.model_failure_rate:
            raise ModelError("Модель не смогла обработать объявление")
        if listing.is_verified_seller:
            return False

        policy = self._repository.get_policy()
        return listing.images_qty < policy.minimum_images
