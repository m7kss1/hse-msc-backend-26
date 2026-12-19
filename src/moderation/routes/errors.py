import logging

from fastapi import FastAPI, Request, status
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse

from moderation.clients.postgres.client import DatabaseUnavailableError
from moderation.models.schemas import ErrorResponse, ValidationIssue
from moderation.services.errors import ItemNotFoundError, TaskNotFoundError
from moderation.services.model_runner import ModelOverloadedError, ModelTimeoutError

logger = logging.getLogger(__name__)


def error_response(code: int, error: ErrorResponse) -> JSONResponse:
    return JSONResponse(status_code=code, content=error.model_dump())


async def validation_error_handler(request: Request, exc: Exception) -> JSONResponse:
    assert isinstance(exc, RequestValidationError)
    error = ErrorResponse(
        code="validation_error",
        message="Некорректный запрос.",
        details=[
            ValidationIssue(loc=list(issue["loc"]), message=issue["msg"], type=issue["type"])
            for issue in exc.errors()
        ],
    )
    return error_response(status.HTTP_400_BAD_REQUEST, error)


async def item_not_found_handler(request: Request, exc: Exception) -> JSONResponse:
    error = ErrorResponse(code="item_not_found", message="Объявление не найдено.")
    return error_response(status.HTTP_404_NOT_FOUND, error)


async def task_not_found_handler(request: Request, exc: Exception) -> JSONResponse:
    error = ErrorResponse(code="task_not_found", message="Задача не найдена.")
    return error_response(status.HTTP_404_NOT_FOUND, error)


async def model_timeout_handler(request: Request, exc: Exception) -> JSONResponse:
    error = ErrorResponse(
        code="model_timeout",
        message="Модель не ответила вовремя. Результат можно получить через /async_predict.",
    )
    return error_response(status.HTTP_503_SERVICE_UNAVAILABLE, error)


async def model_overloaded_handler(request: Request, exc: Exception) -> JSONResponse:
    assert isinstance(exc, ModelOverloadedError)
    error = ErrorResponse(code="model_overloaded", message="Модель перегружена, повторите позже.")
    response = error_response(status.HTTP_503_SERVICE_UNAVAILABLE, error)
    response.headers["Retry-After"] = str(exc.retry_after_s)
    return response


async def database_unavailable_handler(request: Request, exc: Exception) -> JSONResponse:
    logger.warning("PostgreSQL недоступен", extra={"error": str(exc)})
    error = ErrorResponse(
        code="database_unavailable", message="База данных перегружена, повторите запрос позже."
    )
    return error_response(status.HTTP_503_SERVICE_UNAVAILABLE, error)


async def internal_error_handler(request: Request, exc: Exception) -> JSONResponse:
    logger.error(
        "Необработанная ошибка %s %s",
        request.method,
        request.url.path,
        exc_info=(type(exc), exc, exc.__traceback__),
        extra={"trace_id": getattr(request.state, "trace_id", None)},
    )
    error = ErrorResponse(code="internal_error", message="Внутренняя ошибка сервиса.")
    return error_response(status.HTTP_500_INTERNAL_SERVER_ERROR, error)


def register_error_handlers(application: FastAPI) -> None:
    application.add_exception_handler(RequestValidationError, validation_error_handler)
    application.add_exception_handler(ItemNotFoundError, item_not_found_handler)
    application.add_exception_handler(TaskNotFoundError, task_not_found_handler)
    application.add_exception_handler(ModelTimeoutError, model_timeout_handler)
    application.add_exception_handler(ModelOverloadedError, model_overloaded_handler)
    application.add_exception_handler(DatabaseUnavailableError, database_unavailable_handler)
    application.add_exception_handler(Exception, internal_error_handler)
