from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any

from fastapi import FastAPI
from fastapi.exceptions import RequestValidationError

from moderation.api.errors import (
    NotFoundError,
    database_unavailable_handler,
    internal_error_handler,
    model_timeout_handler,
    not_found_handler,
    validation_error_handler,
)
from moderation.api.middleware import MetricsMiddleware
from moderation.api.routes import router
from moderation.api.system import router as system_router
from moderation.database import DatabaseUnavailableError, close_pool, open_pool
from moderation.repositories.cache import close_cache, open_cache
from moderation.services.moderation import ModelTimeoutError


class ModerationApp(FastAPI):
    def openapi(self) -> dict[str, Any]:
        schema = super().openapi()
        for path, method in (
            ("/predict", "post"),
            ("/simple_predict", "get"),
            ("/close", "post"),
            ("/async_predict", "post"),
            ("/moderation_result/{task_id}", "get"),
        ):
            schema["paths"][path][method]["responses"].pop("422", None)
        return schema


@asynccontextmanager
async def lifespan(application: FastAPI) -> AsyncIterator[None]:
    await open_pool()
    open_cache()
    try:
        yield
    finally:
        await close_cache()
        await close_pool()


def create_app() -> FastAPI:
    application = ModerationApp(
        title="Модерация объявлений",
        description="Сервис возвращает true, если объявление содержит нарушения",
        version="0.1.0",
        openapi_tags=[
            {"name": "Moderation", "description": "Модерация объявлений"},
            {"name": "Service", "description": "Доступность сервиса"},
        ],
        lifespan=lifespan,
    )
    application.exception_handler(RequestValidationError)(validation_error_handler)
    application.exception_handler(NotFoundError)(not_found_handler)
    application.exception_handler(ModelTimeoutError)(model_timeout_handler)
    application.exception_handler(DatabaseUnavailableError)(database_unavailable_handler)
    application.exception_handler(Exception)(internal_error_handler)
    application.add_middleware(MetricsMiddleware)
    application.include_router(router)
    application.include_router(system_router)
    return application
