from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any

from fastapi import FastAPI

from moderation.container import Container
from moderation.observability.logs import configure_logging
from moderation.observability.middleware import MetricsMiddleware, TraceMiddleware
from moderation.routes.errors import register_error_handlers
from moderation.routes.moderation import router
from moderation.routes.system import router as system_router
from moderation.settings import Settings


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
    settings = Settings.from_env()
    if application.state.json_logs:
        configure_logging("api", settings.log_level)
    container = Container.build(settings)
    await container.start()
    application.state.container = container
    try:
        yield
    finally:
        await container.stop()


def create_app(json_logs: bool = False) -> FastAPI:
    application = ModerationApp(
        title="Модерация объявлений",
        description="Сервис возвращает true, если объявление содержит нарушения",
        version="1.0.0",
        openapi_tags=[
            {"name": "Moderation", "description": "Модерация объявлений"},
            {"name": "Service", "description": "Доступность сервиса"},
        ],
        lifespan=lifespan,
    )
    application.state.json_logs = json_logs
    register_error_handlers(application)
    application.add_middleware(MetricsMiddleware)
    application.add_middleware(TraceMiddleware)
    application.include_router(router)
    application.include_router(system_router)
    return application
