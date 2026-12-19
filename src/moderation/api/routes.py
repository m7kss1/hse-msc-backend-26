from typing import Annotated

from fastapi import APIRouter, BackgroundTasks, Depends, Path, Query, status
from pydantic import BeforeValidator

from moderation.api.dependencies import get_moderation_service
from moderation.api.errors import TaskNotFoundError
from moderation.api.schemas import (
    ErrorResponse,
    PendingTask,
    PredictRequest,
    TaskRequest,
    TaskResult,
)
from moderation.audit import audit_prediction
from moderation.repositories.tasks import close_item, enqueue, get_task, predict_item
from moderation.services.moderation import ModerationService, run_model

router = APIRouter()


@router.get("/", tags=["Service"], summary="Проверить доступность сервиса")
async def root() -> dict[str, str]:
    return {"message": "Hello World"}


@router.post(
    "/predict",
    tags=["Moderation"],
    summary="Проверить объявление на нарушения",
    description=(
        "Возвращает JSON boolean: true при наличии нарушений, false при их отсутствии. "
        "Подтверждённый продавец всегда проходит проверку, неподтверждённому "
        "нужно хотя бы одно изображение"
    ),
    response_model=bool,
    status_code=status.HTTP_200_OK,
    responses={
        200: {"description": "Результат модерации: true при наличии нарушений"},
        400: {"model": ErrorResponse, "description": "Невалидный запрос"},
        500: {"model": ErrorResponse, "description": "Внутренняя ошибка сервиса"},
        503: {"model": ErrorResponse, "description": "Модель не ответила вовремя"},
    },
)
async def predict(
    payload: PredictRequest,
    background_tasks: BackgroundTasks,
    service: Annotated[ModerationService, Depends(get_moderation_service)],
) -> bool:
    result = await run_model(service, payload.to_domain())
    background_tasks.add_task(audit_prediction, payload.item_id, result, "/predict")
    return result


@router.get(
    "/simple_predict",
    tags=["Moderation"],
    summary="Проверить объявление по идентификатору",
    description="Загружает объявление и данные продавца из PostgreSQL для проверки на нарушения",
    response_model=bool,
    status_code=status.HTTP_200_OK,
    responses={
        200: {"description": "Результат модерации: true при наличии нарушений"},
        400: {"model": ErrorResponse, "description": "Невалидный запрос"},
        404: {"model": ErrorResponse, "description": "Объявление не найдено"},
        500: {"model": ErrorResponse, "description": "Внутренняя ошибка сервиса"},
        503: {
            "model": ErrorResponse,
            "description": "Модель не ответила вовремя или база данных перегружена",
        },
    },
)
async def simple_predict(
    item_id: Annotated[
        int,
        BeforeValidator(int),
        Query(gt=0, le=2_147_483_647, description="Идентификатор объявления"),
    ],
    background_tasks: BackgroundTasks,
    service: Annotated[ModerationService, Depends(get_moderation_service)],
) -> bool:
    result = await predict_item(item_id, service)
    background_tasks.add_task(audit_prediction, item_id, result, "/simple_predict")
    return result


@router.post(
    "/async_predict",
    tags=["Moderation"],
    responses={400: {"model": ErrorResponse}, 404: {"model": ErrorResponse}},
)
async def async_predict(payload: TaskRequest) -> PendingTask:
    return await enqueue(payload.item_id)


@router.get(
    "/moderation_result/{task_id}",
    tags=["Moderation"],
    responses={400: {"model": ErrorResponse}, 404: {"model": ErrorResponse}},
)
async def moderation_result(
    task_id: Annotated[int, BeforeValidator(int), Path(gt=0, le=2_147_483_647)],
) -> TaskResult:
    result = await get_task(task_id)
    if result is None:
        raise TaskNotFoundError
    return result


@router.post(
    "/close",
    tags=["Moderation"],
    status_code=204,
    responses={400: {"model": ErrorResponse}, 404: {"model": ErrorResponse}},
)
async def close(
    item_id: Annotated[int, BeforeValidator(int), Query(gt=0, le=2_147_483_647)],
) -> None:
    await close_item(item_id)
