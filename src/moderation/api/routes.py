from typing import Annotated

from fastapi import APIRouter, Depends, Query, status
from pydantic import BeforeValidator

from moderation.api.dependencies import get_moderation_service
from moderation.api.errors import ItemNotFoundError
from moderation.api.schemas import ErrorResponse, PredictRequest
from moderation.database import connect
from moderation.repositories.items import ItemRepository
from moderation.services.moderation import ModerationService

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
    },
)
def predict(
    payload: PredictRequest,
    service: Annotated[ModerationService, Depends(get_moderation_service)],
) -> bool:
    return service.predict(payload.to_domain())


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
    },
)
async def simple_predict(
    item_id: Annotated[
        int,
        BeforeValidator(int),
        Query(gt=0, le=2_147_483_647, description="Идентификатор объявления"),
    ],
    service: Annotated[ModerationService, Depends(get_moderation_service)],
) -> bool:
    async with connect() as connection:
        listing = await ItemRepository(connection).get_for_prediction(item_id)

    if listing is None:
        raise ItemNotFoundError

    return service.predict(listing)
