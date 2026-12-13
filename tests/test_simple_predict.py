import asyncio
from unittest.mock import Mock

import asyncpg
import pytest

from db.connection import get_connection_factory
from main import app
from repositories.ads import AdRepository
from repositories.users import UserRepository


@pytest.mark.integration
@pytest.mark.parametrize(
    "key,expected",
    [("verified", False), ("with_images", False), ("no_images", True)],
)
def test_simple_predict(api_client, ads, key, expected):
    response = api_client.post("/simple_predict", params={"item_id": ads[key]})
    assert response.status_code == 200
    assert response.json() == {"is_violation": expected}


@pytest.mark.integration
@pytest.mark.parametrize(
    "params",
    [{}, {"item_id": "abc"}, {"item_id": ""}, {"item_id": 0},
     {"item_id": -1}, {"item_id": 2147483648}, {"item_id": "1.5"}],
)
def test_simple_predict_invalid_id(api_client, params):
    response = api_client.post("/simple_predict", params=params)
    assert response.status_code == 400


@pytest.mark.integration
def test_simple_predict_missing_ad(api_client):
    response = api_client.post("/simple_predict", params={"item_id": 1})
    assert response.status_code == 404
    assert response.json() == {"detail": "Ad not found"}


@pytest.mark.integration
def test_create_user_and_ad(test_connection):
    async def check():
        connection = await test_connection()
        try:
            user_id = await UserRepository().create(
                connection, "Anna", "Ivanova", True, 2
            )
            ad_id = await AdRepository().create(
                connection, user_id, "Phone", "Used phone", 3, 2
            )

            user = await connection.fetchrow(
                "SELECT * FROM users WHERE id = $1", user_id
            )
            assert dict(user) == {
                "id": user_id,
                "first_name": "Anna",
                "last_name": "Ivanova",
                "is_verified": True,
                "violations_qty": 2,
            }

            payload = await AdRepository().get_prediction_data(connection, ad_id)
            assert payload is not None
            assert payload.model_dump() == {
                "seller_id": user_id,
                "is_verified_seller": True,
                "item_id": ad_id,
                "name": "Phone",
                "description": "Used phone",
                "category": 3,
                "images_qty": 2,
            }
        finally:
            await connection.close()

    asyncio.run(check())


@pytest.mark.integration
def test_ad_requires_existing_user(test_connection):
    async def check():
        connection = await test_connection()
        try:
            with pytest.raises(asyncpg.ForeignKeyViolationError):
                await AdRepository().create(
                    connection, 1, "Phone", "Used phone", 3, 0
                )
        finally:
            await connection.close()

    asyncio.run(check())


@pytest.mark.integration
def test_second_prediction_skips_db_and_model(api_client, ads, model_sleep, audit_path, monkeypatch):
    params = {"item_id": ads["verified"]}
    first = api_client.post("/simple_predict", params=params)
    assert first.json() == {"is_violation": False}

    connect = Mock(side_effect=AssertionError("cache hit opened a DB connection"))
    monkeypatch.setitem(app.dependency_overrides, get_connection_factory, lambda: connect)
    second = api_client.post("/simple_predict", params=params)
    assert second.json() == first.json()
    assert len(audit_path.read_text(encoding="utf-8").splitlines()) == 2
    connect.assert_not_called()
    model_sleep.assert_awaited_once()
