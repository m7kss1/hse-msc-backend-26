import json
import logging
import sys
from pathlib import Path
from unittest.mock import Mock

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from moderation.observability.logs import JsonFormatter, configure_logging
from moderation.observability.tracing import get_trace_id, normalize, trace_context
from moderation.routes.dependencies import get_task_service
from moderation.services.audit import audit_prediction
from moderation.services.errors import TaskNotFoundError
from moderation.services.tasks import TaskService
from tests.conftest import sample

TEMPLATE = "/moderation_result/{task_id}"


@pytest.fixture
def missing_tasks(app: FastAPI) -> Mock:
    service = Mock(spec=TaskService)
    service.get_result.side_effect = TaskNotFoundError
    app.dependency_overrides[get_task_service] = lambda: service
    return service


@pytest.mark.usefixtures("missing_tasks")
def test_path_label_uses_route_template(client: TestClient) -> None:
    labels = {"method": "GET", "path": TEMPLATE}
    before = sample("http_requests_total", **labels, status="404")
    observed = sample("http_request_duration_seconds_count", **labels)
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
    app: FastAPI, client: TestClient, missing_tasks: Mock
) -> None:
    missing_tasks.get_result.side_effect = RuntimeError("boom")
    labels = {"method": "GET", "path": TEMPLATE, "status": "500"}
    before = sample("http_requests_total", **labels)
    in_flight = sample("http_in_flight_requests")
    assert client.get("/moderation_result/3").status_code == 500
    assert sample("http_requests_total", **labels) - before == 1
    assert sample("http_in_flight_requests") == in_flight


@pytest.mark.parametrize("path", ["/metrics", "/health/live"])
def test_service_paths_are_not_counted(client: TestClient, path: str) -> None:
    assert client.get(path).status_code == 200
    assert sample("http_requests_total", method="GET", path=path, status="200") == 0


def test_metrics_endpoint(client: TestClient) -> None:
    client.get("/")
    response = client.get("/metrics")
    assert response.headers["content-type"].startswith("text/plain")
    assert 'http_requests_total{method="GET",path="/",status="200"}' in response.text
    assert "model_in_flight" in response.text
    assert "model_rejected_total" in response.text


def test_trace_id_is_generated_and_returned(client: TestClient) -> None:
    first = client.get("/").headers["X-Trace-Id"]
    second = client.get("/").headers["X-Trace-Id"]
    assert len(first) == 32
    assert first != second


@pytest.mark.parametrize(
    ("incoming", "kept"), [("abcdef12-3456", True), ("bad id!", False), ("x" * 65, False)]
)
def test_incoming_trace_id(client: TestClient, incoming: str, kept: bool) -> None:
    returned = client.get("/", headers={"X-Trace-Id": incoming}).headers["X-Trace-Id"]
    assert (returned == incoming) is kept


def test_trace_context_restores_previous_value() -> None:
    assert get_trace_id() is None
    with trace_context("outer-trace") as outer:
        with trace_context(None) as inner:
            assert get_trace_id() == inner != outer
        assert get_trace_id() == "outer-trace"
    assert get_trace_id() is None
    assert normalize(None) != normalize(None)


def test_json_formatter() -> None:
    formatter = JsonFormatter("worker")
    record = logging.LogRecord("moderation.test", logging.INFO, "", 0, "задача %s", (7,), None)
    record.task_id = 7
    with trace_context("trace-123456"):
        data = json.loads(formatter.format(record))
    assert data["service"] == "worker"
    assert data["trace_id"] == "trace-123456"
    assert data["message"] == "задача 7"
    assert data["task_id"] == 7
    assert data["level"] == "INFO"
    try:
        raise ValueError("сломалось")
    except ValueError:
        record.exc_info = sys.exc_info()
    record.trace_id = "explicit-trace"
    data = json.loads(formatter.format(record))
    assert data["trace_id"] == "explicit-trace"
    assert "ValueError" in data["exc_info"]


def test_configure_logging(capsys: pytest.CaptureFixture[str]) -> None:
    root = logging.getLogger()
    saved = root.handlers[:], root.level
    try:
        configure_logging("relay", "INFO")
        with trace_context("relay-trace-1"):
            logging.getLogger("moderation.test").info("Событие опубликовано")
        line = json.loads(capsys.readouterr().out.strip().splitlines()[-1])
    finally:
        root.handlers[:], level = saved
        root.setLevel(level)
    assert line["service"] == "relay"
    assert line["trace_id"] == "relay-trace-1"
    assert logging.getLogger("uvicorn.access").propagate


def test_audit_record_has_trace_id(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.chdir(tmp_path)
    with trace_context("audit-trace-1"):
        audit_prediction(7, True, "/simple_predict")
    record = json.loads(Path("logs/predictions.jsonl").read_text())
    assert record == {
        "item_id": 7,
        "result": True,
        "route": "/simple_predict",
        "trace_id": "audit-trace-1",
        "time": record["time"],
    }
    Path("logs/predictions.jsonl").unlink()
    Path("logs/predictions.jsonl").mkdir()
    audit_prediction(7, True, "/simple_predict")
