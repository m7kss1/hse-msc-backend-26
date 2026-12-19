import logging

from fastapi import Request, status
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse

from moderation.api.schemas import ErrorResponse, ValidationIssue

logger = logging.getLogger(__name__)


class NotFoundError(Exception):
    response: ErrorResponse


class ItemNotFoundError(NotFoundError):
    response = ErrorResponse(code="item_not_found", message="Объявление не найдено.")


class TaskNotFoundError(NotFoundError):
    response = ErrorResponse(code="task_not_found", message="Задача не найдена.")


async def validation_error_handler(request: Request, exc: RequestValidationError) -> JSONResponse:
    error = ErrorResponse(
        code="validation_error",
        message="Некорректный запрос.",
        details=[
            ValidationIssue(loc=list(issue["loc"]), message=issue["msg"], type=issue["type"])
            for issue in exc.errors()
        ],
    )
    return JSONResponse(status_code=status.HTTP_400_BAD_REQUEST, content=error.model_dump())


async def not_found_handler(request: Request, exc: NotFoundError) -> JSONResponse:
    return JSONResponse(status_code=status.HTTP_404_NOT_FOUND, content=exc.response.model_dump())


async def model_timeout_handler(request: Request, exc: Exception) -> JSONResponse:
    error = ErrorResponse(
        code="model_timeout",
        message="Модель не ответила вовремя. Результат можно получить через /async_predict.",
    )
    return JSONResponse(status_code=status.HTTP_503_SERVICE_UNAVAILABLE, content=error.model_dump())


async def database_unavailable_handler(request: Request, exc: Exception) -> JSONResponse:
    logger.warning("PostgreSQL недоступен: %s", exc)
    error = ErrorResponse(
        code="database_unavailable", message="База данных перегружена, повторите запрос позже."
    )
    return JSONResponse(status_code=status.HTTP_503_SERVICE_UNAVAILABLE, content=error.model_dump())


async def internal_error_handler(request: Request, exc: Exception) -> JSONResponse:
    logger.error(
        "Unhandled error during %s %s",
        request.method,
        request.url.path,
        exc_info=(type(exc), exc, exc.__traceback__),
    )
    error = ErrorResponse(code="internal_error", message="Внутренняя ошибка сервиса.")
    return JSONResponse(
        status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, content=error.model_dump()
    )
