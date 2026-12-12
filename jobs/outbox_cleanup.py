import asyncio

from moderation.database import connect

LOCK_NAME = "moderation.outbox_cleanup"


async def cleanup() -> None:
    async with connect() as db:
        if not await db.fetchval("SELECT pg_try_advisory_lock(hashtextextended($1, 0))", LOCK_NAME):
            return
        async with db.transaction():
            await db.execute("DELETE FROM outbox WHERE published_at < now() - interval '24 hours'")
            await db.execute(
                "DELETE FROM processed_events WHERE processed_at < now() - interval '168 hours'"
            )


if __name__ == "__main__":
    asyncio.run(cleanup())
