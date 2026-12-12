from unittest.mock import AsyncMock, MagicMock, Mock, patch

import pytest

from moderation.api.schemas import TaskResult
from moderation.repositories.cache import PredictionCache
from moderation.repositories.tasks import get_task, predict_item


@pytest.mark.asyncio
async def test_cached_item_skips_lookup_and_model() -> None:
    service = Mock()
    key = PredictionCache().key("item", 42)
    with (
        patch.object(PredictionCache, "get", return_value="false") as read,
        patch.object(PredictionCache, "set") as write,
        patch("moderation.repositories.tasks.connect") as connect,
    ):
        assert await predict_item(42, service) is False
    read.assert_awaited_once_with(key)
    write.assert_not_awaited()
    connect.assert_not_called()
    service.predict.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize("cached", [True, False])
async def test_task_cache_aside(cached: bool) -> None:
    task = TaskResult(task_id=7, status="completed", is_violation=False, error_message=None)
    key = PredictionCache().key("task", 7)
    with (
        patch.object(
            PredictionCache, "get", return_value=task.model_dump_json() if cached else None
        ) as read,
        patch.object(PredictionCache, "set") as write,
        patch("moderation.repositories.tasks.connect") as connect,
    ):
        db = MagicMock()
        db.fetchrow = AsyncMock(return_value=task.model_dump())
        connect.return_value.__aenter__.return_value = db
        assert await get_task(7) == task
    read.assert_awaited_once_with(key)
    if cached:
        connect.assert_not_called()
        write.assert_not_awaited()
    else:
        db.fetchrow.assert_awaited_once()
        write.assert_awaited_once_with(key, task.model_dump_json())
