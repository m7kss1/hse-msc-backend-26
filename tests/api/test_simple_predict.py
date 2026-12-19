from unittest.mock import patch

import pytest
from asyncpg import Connection
from fastapi.testclient import TestClient
from httpx import AsyncClient

from moderation.domain.models import Listing


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("is_verified_seller", "images_qty", "expected"),
    [(False, 0, True), (False, 1, False), (True, 0, False)],
)
async def test_simple_predict_returns_json_boolean(
    async_client: AsyncClient, stored_listing: Listing, expected: bool
) -> None:
    response = await async_client.get("/simple_predict", params={"item_id": stored_listing.item_id})

    assert response.status_code == 200
    assert response.headers["content-type"] == "application/json"
    assert response.json() is expected
    assert response.text == str(expected).lower()


@pytest.mark.integration
@pytest.mark.asyncio
async def test_simple_predict_unknown_item(
    async_client: AsyncClient, db_connection: Connection, stored_listing: Listing
) -> None:
    await db_connection.execute("DELETE FROM items WHERE id = $1", stored_listing.item_id)

    response = await async_client.get("/simple_predict", params={"item_id": stored_listing.item_id})

    assert response.status_code == 404
    assert response.json() == {
        "code": "item_not_found",
        "message": "Объявление не найдено.",
        "details": [],
    }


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
def test_invalid_item_id(client: TestClient, query: str) -> None:
    with patch("moderation.repositories.tasks.acquire") as acquire:
        response = client.get(f"/simple_predict{query}")

    assert response.status_code == 400
    assert response.json()["code"] == "validation_error"
    assert response.json()["details"][0]["loc"] == ["query", "item_id"]
    acquire.assert_not_called()


def test_simple_predict_openapi_contract(client: TestClient) -> None:
    operation = client.get("/openapi.json").json()["paths"]["/simple_predict"]["get"]

    assert set(operation["responses"]) == {"200", "400", "404", "500", "503"}
    assert (
        operation["responses"]["200"]["content"]["application/json"]["schema"]["type"] == "boolean"
    )
    (parameter,) = operation["parameters"]
    assert parameter["name"] == "item_id"
    assert parameter["in"] == "query"
    assert parameter["required"] is True
    assert parameter["schema"]["type"] == "integer"
