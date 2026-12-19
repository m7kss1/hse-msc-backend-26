from typing import Annotated

from fastapi import APIRouter, BackgroundTasks, Depends, Path, Query, status
from pydantic import BeforeValidator

from moderation.models.schemas import (
    ErrorResponse,
    PendingTask,
    PredictRequest,
    TaskRequest,
    TaskResult,
)
from moderation.routes.dependencies import get_prediction_service, get_task_service
from moderation.services.audit import audit_prediction
from moderation.services.predictions import PredictionService
from moderation.services.tasks import TaskService

router = APIRouter()

DbId = Annotated[int, BeforeValidator(int)]
UNAVAILABLE = {"model": ErrorResponse, "description": "Модель или база данных недоступны"}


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
        503: UNAVAILABLE,
    },
)
async def predict(
    payload: PredictRequest,
    background_tasks: BackgroundTasks,
    service: Annotated[PredictionService, Depends(get_prediction_service)],
) -> bool:
    result = await service.predict(payload.to_domain())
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
        503: UNAVAILABLE,
    },
)
async def simple_predict(
    item_id: Annotated[DbId, Query(gt=0, le=2_147_483_647, description="Идентификатор объявления")],
    background_tasks: BackgroundTasks,
    service: Annotated[PredictionService, Depends(get_prediction_service)],
) -> bool:
    result = await service.predict_item(item_id)
    background_tasks.add_task(audit_prediction, item_id, result, "/simple_predict")
    return result


@router.post(
    "/async_predict",
    tags=["Moderation"],
    responses={400: {"model": ErrorResponse}, 404: {"model": ErrorResponse}, 503: UNAVAILABLE},
)
async def async_predict(
    payload: TaskRequest, service: Annotated[TaskService, Depends(get_task_service)]
) -> PendingTask:
    return await service.enqueue(payload.item_id)


@router.get(
    "/moderation_result/{task_id}",
    tags=["Moderation"],
    responses={400: {"model": ErrorResponse}, 404: {"model": ErrorResponse}, 503: UNAVAILABLE},
)
async def moderation_result(
    task_id: Annotated[DbId, Path(gt=0, le=2_147_483_647)],
    service: Annotated[TaskService, Depends(get_task_service)],
) -> TaskResult:
    return await service.get_result(task_id)


@router.post(
    "/close",
    tags=["Moderation"],
    status_code=204,
    responses={400: {"model": ErrorResponse}, 404: {"model": ErrorResponse}, 503: UNAVAILABLE},
)
async def close(
    item_id: Annotated[DbId, Query(gt=0, le=2_147_483_647)],
    service: Annotated[PredictionService, Depends(get_prediction_service)],
) -> None:
    await service.close_item(item_id)
