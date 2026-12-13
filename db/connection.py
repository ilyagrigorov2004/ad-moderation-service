import os
from collections.abc import AsyncIterator, Callable
from contextlib import AbstractAsyncContextManager, asynccontextmanager

import asyncpg

ConnectionFactory = Callable[[], AbstractAsyncContextManager[asyncpg.Connection]]


def database_url() -> str:
    return os.getenv(
        "DATABASE_URL",
        "postgresql://postgres:postgres@localhost:5435/hw",
    )


async def get_connection() -> AsyncIterator[asyncpg.Connection]:
    connection = await asyncpg.connect(database_url())
    try:
        yield connection
    finally:
        await connection.close()


def get_connection_factory() -> ConnectionFactory:
    # Откроем соединение только после промаха кэша.
    return asynccontextmanager(get_connection)
