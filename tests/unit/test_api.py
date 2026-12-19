import logging
from collections.abc import Iterator
from unittest.mock import Mock

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from moderation.clients.postgres.client import DatabaseUnavailableError
from moderation.models.domain import Listing
from moderation.models.schemas import PendingTask, TaskResult
from moderation.routes.dependencies import get_prediction_service, get_task_service
from moderation.services.errors import ItemNotFoundError, TaskNotFoundError
from moderation.services.model_runner import ModelOverloadedError, ModelTimeoutError
from moderation.services.predictions import PredictionService
from moderation.services.tasks import TaskService

FIELDS = (
    "seller_id",
    "is_verified_seller",
    "item_id",
    "name",
    "description",
    "category",
    "images_qty",
)


@pytest.fixture
def predictions(app: FastAPI) -> Iterator[Mock]:
    service = Mock(spec=PredictionService)
    app.dependency_overrides[get_prediction_service] = lambda: service
    yield service
    app.dependency_overrides.clear()


@pytest.fixture
def tasks(app: FastAPI) -> Iterator[Mock]:
    service = Mock(spec=TaskService)
    app.dependency_overrides[get_task_service] = lambda: service
    yield service
    app.dependency_overrides.clear()


def test_root(client: TestClient) -> None:
    response = client.get("/")
    assert response.status_code == 200
    assert response.json() == {"message": "Hello World"}


def test_main_exports_application() -> None:
    from main import app

    with TestClient(app) as client:
        assert client.get("/").json() == {"message": "Hello World"}


def test_openapi_contract(client: TestClient) -> None:
    schema = client.get("/openapi.json").json()
    operation = schema["paths"]["/predict"]["post"]
    assert set(operation["responses"]) == {"200", "400", "500", "503"}
    assert (
        operation["responses"]["200"]["content"]["application/json"]["schema"]["type"] == "boolean"
    )
    request = schema["components"]["schemas"]["PredictRequest"]
    assert set(request["required"]) == set(FIELDS)
    assert request["additionalProperties"] is False
    simple = schema["paths"]["/simple_predict"]["get"]
    assert set(simple["responses"]) == {"200", "400", "404", "500", "503"}
    (parameter,) = simple["parameters"]
    assert (parameter["name"], parameter["in"], parameter["required"]) == ("item_id", "query", True)
    assert client.get("/openapi.json").json() == schema


@pytest.mark.parametrize(
    ("verified", "images", "expected"),
    [(True, 0, False), (True, 1, False), (False, 0, True), (False, 1, False), (False, 5, False)],
)
def test_predict_returns_json_boolean(
    client: TestClient, payload: dict[str, object], verified: bool, images: int, expected: bool
) -> None:
    payload.update(is_verified_seller=verified, images_qty=images)
    response = client.post("/predict", json=payload)
    assert response.status_code == 200
    assert response.headers["content-type"] == "application/json"
    assert response.text == str(expected).lower()


@pytest.mark.parametrize("field", FIELDS)
def test_every_field_is_required(
    client: TestClient, payload: dict[str, object], field: str
) -> None:
    del payload[field]
    response = client.post("/predict", json=payload)
    assert response.status_code == 400
    assert response.json()["details"] == [
        {"loc": ["body", field], "message": "Field required", "type": "missing"}
    ]


INT_FIELDS = ("seller_id", "item_id", "category", "images_qty")
INT_VALUES: tuple[object, ...] = ("1", 1.0, True, [], {})
BOOL_VALUES: tuple[object, ...] = ("true", "yes", 0, 1, [], {})
STR_VALUES: tuple[object, ...] = (1, True, [], {})
STRICT_CASES: list[tuple[str, object, str | None]] = [
    *((field, None, None) for field in FIELDS),
    *((field, value, "int_type") for field in INT_FIELDS for value in INT_VALUES),
    *(("is_verified_seller", value, "bool_type") for value in BOOL_VALUES),
    *((field, value, "string_type") for field in ("name", "description") for value in STR_VALUES),
]


@pytest.mark.parametrize(("field", "value", "error"), STRICT_CASES)
def test_strict_types(
    client: TestClient, payload: dict[str, object], field: str, value: object, error: str | None
) -> None:
    payload[field] = value
    response = client.post("/predict", json=payload)
    assert response.status_code == 400
    issue = response.json()["details"][0]
    assert issue["loc"] == ["body", field]
    if error is not None:
        assert issue["type"] == error


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("seller_id", 0),
        ("item_id", -1),
        ("category", 0),
        ("images_qty", -1),
        ("name", " \t\n "),
        ("description", ""),
        ("unexpected", "value"),
    ],
)
def test_invalid_values(
    client: TestClient, payload: dict[str, object], field: str, value: object
) -> None:
    payload[field] = value
    response = client.post("/predict", json=payload)
    assert response.status_code == 400
    assert response.json()["code"] == "validation_error"


@pytest.mark.parametrize("body", ["", "{broken json", "[]", '"text"', "null", "42"])
def test_invalid_body(client: TestClient, body: str) -> None:
    response = client.post("/predict", content=body, headers={"Content-Type": "application/json"})
    assert response.status_code == 400
    assert response.json()["details"]


def test_predict_passes_normalized_listing(
    client: TestClient, predictions: Mock, payload: dict[str, object], listing: Listing
) -> None:
    predictions.predict.return_value = True
    payload.update(name="  Велосипед  ", description="  Городской велосипед в хорошем состоянии.  ")
    assert client.post("/predict", json=payload).json() is True
    predictions.predict.assert_awaited_once_with(listing)


def test_internal_error_is_safe(
    client: TestClient,
    predictions: Mock,
    payload: dict[str, object],
    caplog: pytest.LogCaptureFixture,
) -> None:
    predictions.predict.side_effect = RuntimeError("private connection details")
    with caplog.at_level(logging.ERROR, logger="moderation.routes.errors"):
        response = client.post("/predict", json=payload)
    assert response.status_code == 500
    assert response.json() == {
        "code": "internal_error",
        "message": "Внутренняя ошибка сервиса.",
        "details": [],
    }
    assert "private connection details" not in response.text
    assert "private connection details" in caplog.text


@pytest.mark.parametrize(
    "query",
    [
        "",
        "?item_id=",
        "?item_id=0",
        "?item_id=-1",
        "?item_id=abc",
        "?item_id=true",
        "?item_id=1.0",
        "?item_id=1.5",
        "?item_id=2147483648",
    ],
)
def test_invalid_item_id(client: TestClient, predictions: Mock, query: str) -> None:
    response = client.get(f"/simple_predict{query}")
    assert response.status_code == 400
    assert response.json()["details"][0]["loc"] == ["query", "item_id"]
    predictions.predict_item.assert_not_called()


@pytest.mark.parametrize(
    ("error", "code", "status"),
    [
        (ItemNotFoundError(), "item_not_found", 404),
        (ModelTimeoutError(), "model_timeout", 503),
        (ModelOverloadedError(2), "model_overloaded", 503),
        (DatabaseUnavailableError(), "database_unavailable", 503),
    ],
)
def test_simple_predict_errors(
    client: TestClient, predictions: Mock, error: Exception, code: str, status: int
) -> None:
    predictions.predict_item.side_effect = error
    response = client.get("/simple_predict?item_id=7")
    assert response.status_code == status
    assert response.json()["code"] == code
    if isinstance(error, ModelOverloadedError):
        assert response.headers["Retry-After"] == "2"


def test_simple_predict(client: TestClient, predictions: Mock) -> None:
    predictions.predict_item.return_value = False
    response = client.get("/simple_predict?item_id=7")
    assert response.status_code == 200
    assert response.json() is False
    predictions.predict_item.assert_awaited_once_with(7)


def test_async_flow_routes(client: TestClient, tasks: Mock, predictions: Mock) -> None:
    tasks.enqueue.return_value = PendingTask(task_id=5)
    tasks.get_result.return_value = TaskResult(
        task_id=5, status="completed", is_violation=True, error_message=None
    )
    assert client.post("/async_predict", json={"item_id": 7}).json() == {
        "task_id": 5,
        "status": "pending",
    }
    assert client.get("/moderation_result/5").json()["is_violation"] is True
    assert client.post("/close?item_id=7").status_code == 204
    tasks.enqueue.assert_awaited_once_with(7)
    predictions.close_item.assert_awaited_once_with(7)
    tasks.get_result.side_effect = TaskNotFoundError
    assert client.get("/moderation_result/6").json()["code"] == "task_not_found"


@pytest.mark.parametrize("value", [0, -1, 2147483648, "abc", True, 1.5])
def test_async_flow_validation(client: TestClient, tasks: Mock, value: object) -> None:
    assert client.post("/async_predict", json={"item_id": value}).status_code == 400
    assert client.get(f"/moderation_result/{value}").status_code == 400
    assert client.post(f"/close?item_id={value}").status_code == 400
    tasks.enqueue.assert_not_called()
