from collections.abc import Iterator
from datetime import UTC, datetime
from typing import cast
from unittest.mock import AsyncMock, MagicMock, Mock, patch

import pytest

from moderation.clients.postgres.client import PostgresClient
from moderation.models.domain import Listing
from moderation.models.schemas import TaskResult
from moderation.observability.tracing import trace_context
from moderation.repositories.cache import PredictionCache
from moderation.services.errors import ItemNotFoundError, TaskNotFoundError
from moderation.services.model_runner import ModelRunner
from moderation.services.predictions import PredictionService
from moderation.services.tasks import TaskService
from tests.fakes import FakePostgres

pytestmark = pytest.mark.asyncio

TASK = TaskResult(task_id=5, status="completed", is_violation=False, error_message=None)


@pytest.fixture
def db() -> FakePostgres:
    return FakePostgres()


@pytest.fixture
def cache() -> Mock:
    mock = Mock(spec=PredictionCache)
    mock.get_prediction.return_value = None
    mock.get_task.return_value = None
    return mock


@pytest.fixture
def runner() -> Mock:
    mock = Mock(spec=ModelRunner)
    mock.run.return_value = True
    return mock


def repository(path: str) -> Iterator[MagicMock]:
    with patch(path) as cls:
        cls.return_value = AsyncMock()
        yield cls.return_value


@pytest.fixture
def ads() -> Iterator[MagicMock]:
    yield from repository("moderation.services.predictions.AdvertisementRepository")


@pytest.fixture
def prediction_tasks() -> Iterator[MagicMock]:
    yield from repository("moderation.services.predictions.TaskRepository")


@pytest.fixture
def tasks_repo() -> Iterator[MagicMock]:
    yield from repository("moderation.services.tasks.TaskRepository")


@pytest.fixture
def outbox() -> Iterator[MagicMock]:
    yield from repository("moderation.services.tasks.OutboxRepository")


@pytest.fixture
def predictions(db: FakePostgres, cache: Mock, runner: Mock) -> PredictionService:
    return PredictionService(
        cast(PostgresClient, db), cast(PredictionCache, cache), cast(ModelRunner, runner)
    )


@pytest.fixture
def tasks(db: FakePostgres, cache: Mock) -> TaskService:
    return TaskService(cast(PostgresClient, db), cast(PredictionCache, cache), "requests")


async def test_predict_uses_runner(
    predictions: PredictionService, runner: Mock, listing: Listing
) -> None:
    assert await predictions.predict(listing) is True
    runner.run.assert_awaited_once_with(listing)


async def test_cache_hit_skips_database_and_model(
    predictions: PredictionService, db: FakePostgres, cache: Mock, runner: Mock, ads: MagicMock
) -> None:
    cache.get_prediction.return_value = False
    assert await predictions.predict_item(7) is False
    assert db.connections == 0
    runner.run.assert_not_called()
    cache.set_prediction.assert_not_called()


async def test_cache_miss_loads_and_stores(
    predictions: PredictionService,
    db: FakePostgres,
    cache: Mock,
    runner: Mock,
    ads: MagicMock,
    listing: Listing,
) -> None:
    ads.get_for_prediction.return_value = listing
    ads.is_open.return_value = True
    assert await predictions.predict_item(7) is True
    ads.get_for_prediction.assert_awaited_once_with(7)
    runner.run.assert_awaited_once_with(listing)
    cache.set_prediction.assert_awaited_once_with(7, True)
    assert db.connections == 2
    assert db.transactions == 0


async def test_missing_item(
    predictions: PredictionService, cache: Mock, runner: Mock, ads: MagicMock
) -> None:
    ads.get_for_prediction.return_value = None
    with pytest.raises(ItemNotFoundError):
        await predictions.predict_item(7)
    runner.run.assert_not_called()


async def test_item_closed_while_model_thinks(
    predictions: PredictionService, cache: Mock, ads: MagicMock, listing: Listing
) -> None:
    ads.get_for_prediction.return_value = listing
    ads.is_open.return_value = False
    with pytest.raises(ItemNotFoundError):
        await predictions.predict_item(7)
    cache.invalidate_item.assert_awaited_once_with(7, [])


async def test_close_invalidates_all_results(
    predictions: PredictionService,
    db: FakePostgres,
    cache: Mock,
    ads: MagicMock,
    prediction_tasks: MagicMock,
) -> None:
    ads.close.return_value = True
    prediction_tasks.delete_for_item.return_value = [3, 4]
    await predictions.close_item(7)
    cache.invalidate_item.assert_awaited_once_with(7, [3, 4])
    assert db.transactions == 1
    ads.close.return_value = False
    with pytest.raises(ItemNotFoundError):
        await predictions.close_item(8)


async def test_enqueue_writes_outbox_with_trace(
    tasks: TaskService, db: FakePostgres, tasks_repo: MagicMock, outbox: MagicMock
) -> None:
    created_at = datetime(2026, 12, 1, tzinfo=UTC)
    tasks_repo.create.return_value = (5, created_at)
    with trace_context("trace-enqueue-1"):
        assert (await tasks.enqueue(7)).task_id == 5
    kwargs = outbox.add.await_args.kwargs
    assert kwargs["trace_id"] == "trace-enqueue-1"
    assert kwargs["topic"] == "requests"
    assert kwargs["key"] == "7"
    assert kwargs["payload"] == {
        "event_id": str(kwargs["event_id"]),
        "task_id": 5,
        "item_id": 7,
        "created_at": created_at.isoformat(),
    }
    assert db.transactions == 1
    await tasks.enqueue(7)
    assert len(outbox.add.await_args.kwargs["trace_id"]) == 32


async def test_enqueue_missing_item(
    tasks: TaskService, tasks_repo: MagicMock, outbox: MagicMock
) -> None:
    tasks_repo.create.return_value = None
    with pytest.raises(ItemNotFoundError):
        await tasks.enqueue(7)
    outbox.add.assert_not_called()


@pytest.mark.parametrize("cached", [True, False])
async def test_task_cache_aside(
    tasks: TaskService, db: FakePostgres, cache: Mock, tasks_repo: MagicMock, cached: bool
) -> None:
    cache.get_task.return_value = TASK if cached else None
    tasks_repo.get.return_value = TASK
    assert await tasks.get_result(5) == TASK
    if cached:
        assert db.transactions == 0
        cache.set_task.assert_not_called()
    else:
        tasks_repo.get.assert_awaited_once_with(5)
        cache.set_task.assert_awaited_once_with(TASK)


async def test_missing_task(tasks: TaskService, tasks_repo: MagicMock, cache: Mock) -> None:
    tasks_repo.get.return_value = None
    with pytest.raises(TaskNotFoundError):
        await tasks.get_result(5)
    cache.set_task.assert_not_called()
