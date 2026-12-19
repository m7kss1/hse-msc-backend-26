import logging
from uuid import uuid4

from moderation.clients.postgres.client import PostgresClient
from moderation.models.schemas import PendingTask, TaskResult
from moderation.observability.tracing import get_trace_id, new_trace_id
from moderation.repositories.cache import PredictionCache
from moderation.repositories.outbox import OutboxRepository
from moderation.repositories.tasks import TaskRepository
from moderation.services.errors import ItemNotFoundError, TaskNotFoundError

logger = logging.getLogger(__name__)


class TaskService:
    def __init__(self, db: PostgresClient, cache: PredictionCache, topic: str) -> None:
        self._db = db
        self._cache = cache
        self._topic = topic

    async def enqueue(self, item_id: int) -> PendingTask:
        trace_id = get_trace_id() or new_trace_id()
        event_id = uuid4()
        async with self._db.transaction() as connection:
            created = await TaskRepository(connection).create(item_id)
            if created is None:
                raise ItemNotFoundError
            task_id, created_at = created
            await OutboxRepository(connection).add(
                event_id=event_id,
                topic=self._topic,
                key=str(item_id),
                payload={
                    "event_id": str(event_id),
                    "task_id": task_id,
                    "item_id": item_id,
                    "created_at": created_at.isoformat(),
                },
                trace_id=trace_id,
            )
        logger.info(
            "Задача модерации создана",
            extra={"task_id": task_id, "item_id": item_id, "event_id": str(event_id)},
        )
        return PendingTask(task_id=task_id)

    async def get_result(self, task_id: int) -> TaskResult:
        cached = await self._cache.get_task(task_id)
        if cached is not None:
            return cached
        async with self._db.transaction() as connection:
            result = await TaskRepository(connection).get(task_id)
            if result is None:
                raise TaskNotFoundError
            await self._cache.set_task(result)
        return result
