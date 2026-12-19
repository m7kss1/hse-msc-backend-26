from typing import Annotated, cast

from fastapi import Depends, Request

from moderation.container import Container
from moderation.services.predictions import PredictionService
from moderation.services.tasks import TaskService


def get_container(request: Request) -> Container:
    return cast(Container, request.app.state.container)


def get_prediction_service(
    container: Annotated[Container, Depends(get_container)],
) -> PredictionService:
    return container.predictions


def get_task_service(container: Annotated[Container, Depends(get_container)]) -> TaskService:
    return container.tasks
