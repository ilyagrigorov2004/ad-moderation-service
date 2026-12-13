import asyncpg

from schemas.predict import PredictRequest


class AdRepository:
    async def create(
        self,
        connection: asyncpg.Connection,
        seller_id: int,
        name: str,
        description: str,
        category: int,
        images_qty: int,
    ) -> int:
        return await connection.fetchval(
            """
            INSERT INTO ads (seller_id, name, description, category, images_qty)
            VALUES ($1, $2, $3, $4, $5)
            RETURNING id
            """,
            seller_id, name, description, category, images_qty,
        )

    async def get_prediction_data(
        self, connection: asyncpg.Connection, item_id: int
    ) -> PredictRequest | None:
        row = await connection.fetchrow(
            """
            SELECT a.id AS item_id, a.seller_id, u.is_verified AS is_verified_seller,
                   a.name, a.description, a.category, a.images_qty
            FROM ads AS a
            JOIN users AS u ON u.id = a.seller_id
            WHERE a.id = $1 AND NOT a.is_closed
            """,
            item_id,
        )

        if row is None:
            return None

        return PredictRequest(**dict(row))

    async def save_prediction(self, item_id: int, is_violation: bool) -> None:
        # Заглушка из ДЗ №1: сохранение предсказаний не требуется в ДЗ №3.
        pass
