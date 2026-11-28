import asyncio
import os
from pathlib import Path
from uuid import uuid4

import asyncpg
import pytest
from fastapi.testclient import TestClient

from db.connection import database_url, get_connection
from main import app
from repositories.ads import AdRepository
from repositories.users import UserRepository


@pytest.fixture
def test_connection():
    """Изолированная схема для каждого теста; основные таблицы не меняются."""
    dsn = os.getenv("TEST_DATABASE_URL") or database_url()
    schema = "test_" + uuid4().hex
    migration = (
        Path(__file__).resolve().parents[1]
        / "db" / "migrations" / "V0001__create_users_and_ads.sql"
    ).read_text(encoding="utf-8")

    async def connect():
        return await asyncpg.connect(dsn, server_settings={"search_path": schema})

    async def setup():
        connection = await asyncpg.connect(dsn)
        try:
            await connection.execute(f'CREATE SCHEMA "{schema}"')
        finally:
            await connection.close()

        connection = await connect()
        try:
            await connection.execute(migration)
        finally:
            await connection.close()

    async def cleanup():
        connection = await asyncpg.connect(dsn)
        try:
            await connection.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        finally:
            await connection.close()

    try:
        asyncio.run(setup())
        yield connect
    finally:
        asyncio.run(cleanup())


@pytest.fixture
def api_client(test_connection):
    async def override_connection():
        connection = await test_connection()
        try:
            yield connection
        finally:
            await connection.close()

    app.dependency_overrides[get_connection] = override_connection
    try:
        with TestClient(app) as client:
            yield client
    finally:
        app.dependency_overrides.pop(get_connection, None)


@pytest.fixture
def ads(test_connection):
    async def seed():
        connection = await test_connection()
        try:
            users = UserRepository()
            repository = AdRepository()
            verified_id = await users.create(connection, "Ivan", "Ivanov", True)
            unverified_id = await users.create(connection, "Petr", "Petrov")
            return {
                "verified": await repository.create(
                    connection, verified_id, "Book", "Used book", 1, 0
                ),
                "with_images": await repository.create(
                    connection, unverified_id, "Table", "Wooden table", 2, 3
                ),
                "no_images": await repository.create(
                    connection, unverified_id, "Chair", "Wooden chair", 2, 0
                ),
            }
        finally:
            await connection.close()

    return asyncio.run(seed())


@pytest.mark.parametrize(
    "key,expected",
    [("verified", False), ("with_images", False), ("no_images", True)],
)
def test_simple_predict(api_client, ads, key, expected):
    response = api_client.post("/simple_predict", params={"item_id": ads[key]})
    assert response.status_code == 200
    assert response.json() == {"is_violation": expected}


@pytest.mark.parametrize(
    "params",
    [{}, {"item_id": "abc"}, {"item_id": ""}, {"item_id": 0},
     {"item_id": -1}, {"item_id": 2147483648}, {"item_id": "1.5"}],
)
def test_simple_predict_invalid_id(api_client, params):
    response = api_client.post("/simple_predict", params=params)
    assert response.status_code == 400


def test_simple_predict_missing_ad(api_client):
    response = api_client.post("/simple_predict", params={"item_id": 1})
    assert response.status_code == 404
    assert response.json() == {"detail": "Ad not found"}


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
