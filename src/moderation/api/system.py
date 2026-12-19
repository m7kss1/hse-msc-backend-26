import asyncio
import logging
from typing import Literal

from fastapi import APIRouter, Response, status
from fastapi.responses import JSONResponse
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest

from moderation.api.schemas import HealthStatus
from moderation.database import acquire
from moderation.repositories.cache import PredictionCache

HEALTH_TIMEOUT_S = 1.0

logger = logging.getLogger(__name__)
router = APIRouter(tags=["Service"])


@router.get("/metrics", include_in_schema=False)
async def metrics() -> Response:
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@router.get("/health/live", summary="Процесс жив")
async def live() -> HealthStatus:
    return HealthStatus(status="ok", checks={})


async def postgres_ready() -> bool:
    try:
        async with asyncio.timeout(HEALTH_TIMEOUT_S), acquire() as db:
            await db.fetchval("SELECT 1")
    except Exception:
        logger.warning("PostgreSQL не готов", exc_info=True)
        return False
    return True


async def redis_ready() -> bool:
    try:
        async with asyncio.timeout(HEALTH_TIMEOUT_S):
            await PredictionCache().ping()
    except Exception:
        logger.warning("Redis не готов", exc_info=True)
        return False
    return True


@router.get(
    "/health/ready",
    summary="Сервис готов принимать трафик",
    responses={503: {"model": HealthStatus}},
)
async def ready() -> JSONResponse:
    postgres, redis = await asyncio.gather(postgres_ready(), redis_ready())
    checks: dict[str, Literal["ok", "unavailable"]] = {
        "postgres": "ok" if postgres else "unavailable",
        "redis": "ok" if redis else "unavailable",
    }
    if not postgres:
        health = HealthStatus(status="unavailable", checks=checks)
        code = status.HTTP_503_SERVICE_UNAVAILABLE
    else:
        health = HealthStatus(status="ok" if redis else "degraded", checks=checks)
        code = status.HTTP_200_OK
    return JSONResponse(status_code=code, content=health.model_dump())
