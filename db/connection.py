import os
from collections.abc import AsyncIterator, Callable
from contextlib import AbstractAsyncContextManager, AsyncExitStack, asynccontextmanager

import asyncpg
from fastapi import Request

from metrics import DB_POOL_CAPACITY, DB_POOL_IN_USE, DB_POOL_TIMEOUTS

ConnectionFactory = Callable[[], AbstractAsyncContextManager[asyncpg.Connection]]
POOL_ACQUIRE_TIMEOUT_S = 0.25
DATABASE_ERRORS = (
    OSError,  # Включает TimeoutError.
    asyncpg.PostgresConnectionError,
    asyncpg.CannotConnectNowError,
    asyncpg.TooManyConnectionsError,
    asyncpg.AdminShutdownError,
    asyncpg.CrashShutdownError,
    asyncpg.QueryCanceledError,
    asyncpg.TransactionRollbackError,
)


class DatabaseUnavailable(Exception):
    """Временная недоступность PostgreSQL."""


def database_url() -> str:
    return os.getenv(
        "DATABASE_URL",
        "postgresql://postgres:postgres@localhost:5435/hw",
    )


@asynccontextmanager
async def api_pool() -> AsyncIterator[asyncpg.Pool]:
    async with asyncpg.create_pool(
        database_url(), min_size=0, max_size=10, timeout=1, command_timeout=2,
    ) as pool:
        DB_POOL_CAPACITY.set(pool.get_max_size())
        yield pool


@asynccontextmanager
async def pooled_connection(pool: asyncpg.Pool) -> AsyncIterator[asyncpg.Connection]:
    try:
        async with AsyncExitStack() as stack:
            try:
                connection = await stack.enter_async_context(pool.acquire(timeout=POOL_ACQUIRE_TIMEOUT_S))
            except TimeoutError:
                DB_POOL_TIMEOUTS.inc()
                raise
            DB_POOL_IN_USE.inc()
            stack.callback(DB_POOL_IN_USE.dec)
            yield connection
    except DATABASE_ERRORS as error:
        raise DatabaseUnavailable from error


def get_connection_factory(request: Request) -> ConnectionFactory:
    # Откроем соединение только после промаха кэша.
    return lambda: pooled_connection(request.app.state.db_pool)
