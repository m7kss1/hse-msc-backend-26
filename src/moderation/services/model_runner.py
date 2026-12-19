import asyncio
from time import perf_counter

from moderation.models.domain import Listing
from moderation.observability.metrics import (
    MODEL_DURATION,
    MODEL_IN_FLIGHT,
    MODEL_PREDICTIONS,
    MODEL_REJECTED,
)
from moderation.services.moderation import ModerationModel
from moderation.settings import Settings


class ModelTimeoutError(Exception):
    pass


class ModelOverloadedError(Exception):
    def __init__(self, retry_after_s: int) -> None:
        super().__init__("Нет свободного места для вызова модели")
        self.retry_after_s = retry_after_s


class ModelRunner:
    def __init__(self, model: ModerationModel, settings: Settings) -> None:
        self._model = model
        self._settings = settings
        self._slots = asyncio.Semaphore(settings.model_max_concurrency)

    async def run(self, listing: Listing) -> bool:
        try:
            async with asyncio.timeout(self._settings.model_queue_timeout_s):
                await self._slots.acquire()
        except TimeoutError as exc:
            MODEL_REJECTED.inc()
            raise ModelOverloadedError(self._settings.model_retry_after_s) from exc
        MODEL_IN_FLIGHT.inc()
        started = perf_counter()
        try:
            async with asyncio.timeout(self._settings.model_timeout_s):
                result = await self._model.predict(listing)
        except TimeoutError as exc:
            MODEL_PREDICTIONS.labels("timeout").inc()
            raise ModelTimeoutError("Модель не ответила вовремя") from exc
        except Exception:
            MODEL_PREDICTIONS.labels("error").inc()
            raise
        finally:
            MODEL_DURATION.observe(perf_counter() - started)
            MODEL_IN_FLIGHT.dec()
            self._slots.release()
        MODEL_PREDICTIONS.labels("violation" if result else "ok").inc()
        return result
