from typing import Any

from asyncpg import Connection


class MonitoringRepository:
    def __init__(self, connection: Connection) -> None:
        self._connection = connection

    async def queue_snapshot(self) -> dict[str, Any]:
        row = await self._connection.fetchrow(
            """SELECT count(*) FILTER (WHERE status = 'pending') AS pending_count,
                      extract(epoch FROM now() - min(created_at) FILTER
                          (WHERE status = 'pending'))::float8 AS pending_age_seconds,
                      count(*) FILTER (WHERE status = 'failed' AND
                          processed_at >= now() - interval '1 hour') AS failed_last_hour,
                      (SELECT count(*) FROM outbox WHERE published_at IS NULL) AS outbox_count,
                      (SELECT extract(epoch FROM now() - min(created_at))::float8 FROM outbox
                          WHERE published_at IS NULL) AS outbox_age_seconds
               FROM moderation_results"""
        )
        assert row is not None
        return dict(row)

    async def try_lock(self, name: str) -> bool:
        return bool(
            await self._connection.fetchval(
                "SELECT pg_try_advisory_lock(hashtextextended($1, 0))", name
            )
        )
