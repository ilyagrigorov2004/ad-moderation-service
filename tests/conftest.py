import asyncio
import os
from contextlib import asynccontextmanager
from pathlib import Path
from unittest.mock import AsyncMock
from uuid import uuid4

import asyncpg
import pytest
from fastapi.testclient import TestClient

from db.connection import database_url, get_connection_factory
from db.prediction_cache import redis_client
from main import app
from repositories.ads import AdRepository
from repositories.users import UserRepository
from services import moderation, prediction_audit


@pytest.fixture(autouse=True)
def model_sleep(monkeypatch):
    sleep = AsyncMock()
    monkeypatch.setattr(moderation, "sleep", sleep)
    return sleep


@pytest.fixture
def redis_prefix(monkeypatch):
    prefix = f"test:{uuid4().hex}"
    monkeypatch.setenv("REDIS_URL", os.getenv("TEST_REDIS_URL", "redis://localhost:6379/0"))

    async def cleanup():
        async with redis_client() as redis:
            keys = [key async for key in redis.scan_iter(match=f"{prefix}:*")]
            if keys:
                await redis.delete(*keys)

    try:
        yield prefix
    finally:
        asyncio.run(cleanup())


@pytest.fixture(autouse=True)
def audit_path(monkeypatch, tmp_path):
    path = tmp_path / "predictions.jsonl"
    monkeypatch.setattr(prediction_audit, "AUDIT_PATH", path)
    return path


@pytest.fixture
def valid_payload():
    return {
        "seller_id": 1,
        "is_verified_seller": True,
        "item_id": 123,
        "name": "Test Item",
        "description": "Test Description",
        "category": 1,
        "images_qty": 0
    }


@pytest.fixture
def test_connection():
    """Изолированная схема для каждого теста; основные таблицы не меняются."""
    dsn = os.getenv("TEST_DATABASE_URL") or database_url()
    schema = "test_" + uuid4().hex
    migrations = Path(__file__).resolve().parents[1] / "db" / "migrations"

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
            for migration in sorted(migrations.glob("V*.sql")):
                await connection.execute(migration.read_text(encoding="utf-8"))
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
def connect(test_connection):
    @asynccontextmanager
    async def open_connection():
        connection = await test_connection()
        try:
            yield connection
        finally:
            await connection.close()

    return open_connection


@pytest.fixture
def api_client(connect, redis_prefix):
    app.dependency_overrides[get_connection_factory] = lambda: connect
    try:
        with TestClient(app) as client:
            app.state.prediction_cache.prefix = redis_prefix
            yield client
    finally:
        app.dependency_overrides.pop(get_connection_factory, None)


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
