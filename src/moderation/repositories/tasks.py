import json
from uuid import uuid4

from moderation.api.errors import ItemNotFoundError
from moderation.api.schemas import PendingTask, TaskResult
from moderation.database import acquire
from moderation.repositories.cache import PredictionCache
from moderation.repositories.items import ItemRepository
from moderation.services.moderation import ModerationService, run_model

REQUEST_TOPIC = "moderation.requests"


async def enqueue(item_id: int) -> PendingTask:
    async with acquire() as db, db.transaction():
        row = await db.fetchrow(
            """
            INSERT INTO moderation_results (item_id)
            SELECT id FROM items WHERE id = $1 AND NOT is_closed FOR SHARE
            RETURNING id, created_at
            """,
            item_id,
        )
        if row is None:
            raise ItemNotFoundError
        event_id = uuid4()
        payload = {
            "event_id": str(event_id),
            "task_id": row["id"],
            "item_id": item_id,
            "created_at": row["created_at"].isoformat(),
        }
        await db.execute(
            "INSERT INTO outbox (event_id, topic, key, payload) VALUES ($1, $2, $3, $4)",
            event_id,
            REQUEST_TOPIC,
            str(item_id),
            json.dumps(payload),
        )
        return PendingTask(task_id=row["id"])


async def get_task(task_id: int) -> TaskResult | None:
    cache = PredictionCache()
    key = cache.key("task", task_id)
    cached = await cache.get(key)
    if cached is not None:
        return TaskResult.model_validate_json(cached)
    async with acquire() as db, db.transaction():
        row = await db.fetchrow(
            """SELECT id AS task_id, status, is_violation, error_message
               FROM moderation_results WHERE id = $1 FOR SHARE""",
            task_id,
        )
        if row is None:
            return None
        result = TaskResult(**row)
        await cache.set(key, result.model_dump_json())
        return result


async def predict_item(item_id: int, service: ModerationService) -> bool:
    cache = PredictionCache()
    key = cache.key("item", item_id)
    cached = await cache.get(key)
    if cached is not None:
        return cached == "true"
    async with acquire() as db:
        listing = await ItemRepository(db).get_for_prediction(item_id)
    if listing is None:
        raise ItemNotFoundError
    decision = await run_model(service, listing)
    await cache.set(key, json.dumps(decision))
    async with acquire() as db:
        closed = await db.fetchval("SELECT is_closed FROM items WHERE id = $1", item_id)
    if closed is not False:
        await cache.delete(key)
        raise ItemNotFoundError
    return decision


async def close_item(item_id: int) -> None:
    cache = PredictionCache()
    async with acquire() as db, db.transaction():
        updated = await db.fetchval(
            "UPDATE items SET is_closed = TRUE WHERE id = $1 RETURNING id", item_id
        )
        if updated is None:
            raise ItemNotFoundError
        tasks = await db.fetch(
            "DELETE FROM moderation_results WHERE item_id = $1 RETURNING id", item_id
        )
        await cache.delete(
            cache.key("item", item_id), *(cache.key("task", row["id"]) for row in tasks)
        )
