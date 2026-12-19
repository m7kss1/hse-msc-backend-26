import asyncio
from random import random, uniform
from time import perf_counter

from moderation.domain.models import Listing
from moderation.metrics import MODEL_DURATION, MODEL_PREDICTIONS
from moderation.repositories.policies import PolicyRepository
from moderation.settings import get_settings


class ModelError(Exception):
    pass


class ModelTimeoutError(Exception):
    pass


class ModerationService:
    def __init__(self, repository: PolicyRepository) -> None:
        self._repository = repository

    async def predict(self, listing: Listing) -> bool:
        """Возвращает True при наличии нарушений"""
        settings = get_settings()
        await asyncio.sleep(uniform(settings.model_delay_min_s, settings.model_delay_max_s))
        if random() < settings.model_failure_rate:
            raise ModelError("Модель не смогла обработать объявление")
        if listing.is_verified_seller:
            return False

        policy = self._repository.get_policy()
        return listing.images_qty < policy.minimum_images


async def run_model(service: ModerationService, listing: Listing) -> bool:
    started = perf_counter()
    try:
        async with asyncio.timeout(get_settings().model_timeout_s):
            result = await service.predict(listing)
    except TimeoutError as exc:
        MODEL_PREDICTIONS.labels("timeout").inc()
        raise ModelTimeoutError("Модель не ответила вовремя") from exc
    except Exception:
        MODEL_PREDICTIONS.labels("error").inc()
        raise
    finally:
        MODEL_DURATION.observe(perf_counter() - started)
    MODEL_PREDICTIONS.labels("violation" if result else "ok").inc()
    return result
