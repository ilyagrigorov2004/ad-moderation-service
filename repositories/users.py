import asyncpg


class UserRepository:
    async def create(
        self,
        connection: asyncpg.Connection,
        first_name: str,
        last_name: str,
        is_verified: bool = False,
        violations_qty: int = 0,
    ) -> int:
        return await connection.fetchval(
            """
            INSERT INTO users (first_name, last_name, is_verified, violations_qty)
            VALUES ($1, $2, $3, $4)
            RETURNING id
            """,
            first_name, last_name, is_verified, violations_qty,
        )
