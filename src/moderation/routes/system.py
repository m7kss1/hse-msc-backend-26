import asyncio
import logging
from collections.abc import Awaitable, Callable
from typing import Annotated, Literal

from fastapi import APIRouter, Depends, Response, status
from fastapi.responses import JSONResponse
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest

from moderation.container import Container
from moderation.models.schemas import HealthStatus
from moderation.routes.dependencies import get_container

HEALTH_TIMEOUT_S = 1.0

logger = logging.getLogger(__name__)
router = APIRouter(tags=["Service"])


@router.get("/metrics", include_in_schema=False)
async def metrics() -> Response:
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@router.get("/health/live", summary="Процесс жив")
async def live() -> HealthStatus:
    return HealthStatus(status="ok", checks={})


async def check(name: str, probe: Callable[[], Awaitable[None]]) -> Literal["ok", "unavailable"]:
    try:
        async with asyncio.timeout(HEALTH_TIMEOUT_S):
            await probe()
    except Exception:
        logger.warning("Зависимость не готова", extra={"dependency": name}, exc_info=True)
        return "unavailable"
    return "ok"


@router.get(
    "/health/ready",
    summary="Сервис готов принимать трафик",
    responses={503: {"model": HealthStatus}},
)
async def ready(container: Annotated[Container, Depends(get_container)]) -> JSONResponse:
    postgres, redis = await asyncio.gather(
        check("postgres", container.postgres.ping), check("redis", container.redis.ping)
    )
    checks: dict[str, Literal["ok", "unavailable"]] = {"postgres": postgres, "redis": redis}
    if postgres == "unavailable":
        health = HealthStatus(status="unavailable", checks=checks)
        code = status.HTTP_503_SERVICE_UNAVAILABLE
    else:
        health = HealthStatus(status="ok" if redis == "ok" else "degraded", checks=checks)
        code = status.HTTP_200_OK
    return JSONResponse(status_code=code, content=health.model_dump())
