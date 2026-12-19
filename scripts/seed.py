"""Подготавливает объявления и печатает JSON с их ID для k6."""

import argparse
import asyncio
import json

import asyncpg

from db.connection import database_url
from repositories.users import UserRepository


async def seed(count: int) -> list[int]:
    connection = await asyncpg.connect(database_url(), timeout=5)
    try:
        async with connection.transaction():
            seller = await UserRepository().create(connection, "k6", "Load test")
            rows = await connection.fetch(
                """
                INSERT INTO advertisements (seller_id, name, description, category, images_qty)
                SELECT $1, 'Load test ad ' || n, 'Seeded for k6', 1, n % 3
                FROM generate_series(1, $2::integer) AS n
                RETURNING id
                """,
                seller, count,
            )
        return [row["id"] for row in rows]
    finally:
        await connection.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--count", type=int, default=1000)
    args = parser.parse_args()
    if args.count < 1:
        parser.error("--count must be positive")
    print(json.dumps(asyncio.run(seed(args.count))))
