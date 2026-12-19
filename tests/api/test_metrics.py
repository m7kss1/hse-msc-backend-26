from unittest.mock import Mock, patch

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from moderation.api.dependencies import get_moderation_service
from moderation.services.moderation import ModerationService
from tests.conftest import sample

TEMPLATE = "/moderation_result/{task_id}"


def test_path_label_uses_route_template(client: TestClient) -> None:
    labels = {"method": "GET", "path": TEMPLATE}
    before = sample("http_requests_total", **labels, status="404")
    observed = sample("http_request_duration_seconds_count", **labels)
    with patch("moderation.api.routes.get_task", return_value=None):
        assert client.get("/moderation_result/1").status_code == 404
        assert client.get("/moderation_result/2").status_code == 404
    assert sample("http_requests_total", **labels, status="404") - before == 2
    assert sample("http_request_duration_seconds_count", **labels) - observed == 2
    for task_id in (1, 2):
        path = f"/moderation_result/{task_id}"
        assert sample("http_requests_total", method="GET", path=path, status="404") == 0


def test_unknown_path_is_unmatched(client: TestClient) -> None:
    labels = {"method": "GET", "path": "unmatched", "status": "404"}
    before = sample("http_requests_total", **labels)
    assert client.get("/no/such/page").status_code == 404
    assert sample("http_requests_total", **labels) - before == 1


def test_handler_exception_counts_as_500(
    app: FastAPI, client: TestClient, payload: dict[str, object]
) -> None:
    service = Mock(spec=ModerationService)
    service.predict.side_effect = RuntimeError("boom")
    app.dependency_overrides[get_moderation_service] = lambda: service
    labels = {"method": "POST", "path": "/predict", "status": "500"}
    before = sample("http_requests_total", **labels)
    in_flight = sample("http_in_flight_requests")
    assert client.post("/predict", json=payload).status_code == 500
    assert sample("http_requests_total", **labels) - before == 1
    assert sample("http_in_flight_requests") == in_flight


@pytest.mark.parametrize("path", ["/metrics", "/health/live"])
def test_service_paths_are_not_counted(client: TestClient, path: str) -> None:
    labels = {"method": "GET", "path": path, "status": "200"}
    assert client.get(path).status_code == 200
    assert sample("http_requests_total", **labels) == 0


def test_metrics_endpoint(client: TestClient) -> None:
    client.get("/")
    response = client.get("/metrics")
    assert response.status_code == 200
    assert response.headers["content-type"].startswith("text/plain")
    assert 'http_requests_total{method="GET",path="/",status="200"}' in response.text


@pytest.mark.parametrize(("images", "result"), [(0, "violation"), (1, "ok")])
def test_model_result_metrics(
    client: TestClient, payload: dict[str, object], images: int, result: str
) -> None:
    payload["images_qty"] = images
    before = sample("model_predictions_total", result=result)
    observed = sample("model_prediction_duration_seconds_count")
    assert client.post("/predict", json=payload).status_code == 200
    assert sample("model_predictions_total", result=result) - before == 1
    assert sample("model_prediction_duration_seconds_count") - observed == 1


def test_model_timeout_returns_503(
    client: TestClient, payload: dict[str, object], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("MODEL_DELAY_MIN_S", "1")
    monkeypatch.setenv("MODEL_DELAY_MAX_S", "1")
    monkeypatch.setenv("MODEL_TIMEOUT_S", "0.05")
    before = sample("model_predictions_total", result="timeout")
    response = client.post("/predict", json=payload)
    assert response.status_code == 503
    assert response.json()["code"] == "model_timeout"
    assert "/async_predict" in response.json()["message"]
    assert sample("model_predictions_total", result="timeout") - before == 1


def test_model_failure_returns_500(
    client: TestClient, payload: dict[str, object], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("MODEL_FAILURE_RATE", "1")
    before = sample("model_predictions_total", result="error")
    response = client.post("/predict", json=payload)
    assert response.status_code == 500
    assert response.json()["code"] == "internal_error"
    assert sample("model_predictions_total", result="error") - before == 1
