import asyncio
from dataclasses import replace
from unittest.mock import Mock

import pytest

from moderation.models.domain import Listing, ModerationPolicy
from moderation.repositories.policies import InMemoryPolicyRepository, PolicyRepository
from moderation.services.model_runner import (
    ModelOverloadedError,
    ModelRunner,
    ModelTimeoutError,
)
from moderation.services.moderation import ModelError, ModerationModel
from moderation.settings import Settings
from tests.conftest import sample

pytestmark = pytest.mark.asyncio
FAST = Settings(model_delay_min_s=0, model_delay_max_s=0)


@pytest.mark.parametrize(
    ("verified", "images", "expected"),
    [(True, 0, False), (True, 10, False), (False, 0, True), (False, 1, False)],
)
async def test_rules(listing: Listing, verified: bool, images: int, expected: bool) -> None:
    model = ModerationModel(InMemoryPolicyRepository(), FAST)
    assert await model.predict(
        replace(listing, is_verified_seller=verified, images_qty=images)
    ) is (expected)


@pytest.mark.parametrize(("images", "expected"), [(1, True), (2, False)])
async def test_policy_from_repository(listing: Listing, images: int, expected: bool) -> None:
    model = ModerationModel(InMemoryPolicyRepository(ModerationPolicy(minimum_images=2)), FAST)
    assert await model.predict(replace(listing, images_qty=images)) is expected


async def test_verified_seller_skips_policy(listing: Listing) -> None:
    repository = Mock(spec=PolicyRepository)
    repository.get_policy.side_effect = RuntimeError("storage is down")
    model = ModerationModel(repository, FAST)
    assert await model.predict(replace(listing, is_verified_seller=True)) is False
    with pytest.raises(RuntimeError):
        await model.predict(listing)


async def test_failure_injection(listing: Listing) -> None:
    model = ModerationModel(InMemoryPolicyRepository(), replace(FAST, model_failure_rate=1))
    with pytest.raises(ModelError):
        await model.predict(listing)


def runner(settings: Settings = FAST) -> ModelRunner:
    return ModelRunner(ModerationModel(InMemoryPolicyRepository(), settings), settings)


@pytest.mark.parametrize(("images", "result"), [(0, "violation"), (1, "ok")])
async def test_result_metrics(listing: Listing, images: int, result: str) -> None:
    before = sample("model_predictions_total", result=result)
    observed = sample("model_prediction_duration_seconds_count")
    await runner().run(replace(listing, images_qty=images))
    assert sample("model_predictions_total", result=result) - before == 1
    assert sample("model_prediction_duration_seconds_count") - observed == 1
    assert sample("model_in_flight") == 0


async def test_timeout(listing: Listing) -> None:
    before = sample("model_predictions_total", result="timeout")
    slow = runner(replace(FAST, model_delay_min_s=1, model_delay_max_s=1, model_timeout_s=0.02))
    async with asyncio.timeout(0.5):
        with pytest.raises(ModelTimeoutError):
            await slow.run(listing)
    assert sample("model_predictions_total", result="timeout") - before == 1


async def test_error(listing: Listing) -> None:
    before = sample("model_predictions_total", result="error")
    with pytest.raises(ModelError):
        await runner(replace(FAST, model_failure_rate=1)).run(listing)
    assert sample("model_predictions_total", result="error") - before == 1
    assert sample("model_in_flight") == 0


async def test_bulkhead(listing: Listing) -> None:
    limited = runner(
        replace(
            FAST,
            model_delay_min_s=0.2,
            model_delay_max_s=0.2,
            model_max_concurrency=1,
            model_queue_timeout_s=0.02,
            model_retry_after_s=3,
        )
    )
    rejected = sample("model_rejected_total")
    first = asyncio.create_task(limited.run(listing))
    await asyncio.sleep(0.05)
    assert sample("model_in_flight") == 1
    with pytest.raises(ModelOverloadedError) as error:
        await limited.run(listing)
    assert error.value.retry_after_s == 3
    assert sample("model_rejected_total") - rejected == 1
    assert await first is True
    assert sample("model_in_flight") == 0
    assert await limited.run(replace(listing, images_qty=1)) is False
