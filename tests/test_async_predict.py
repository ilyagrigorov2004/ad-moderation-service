import asyncio
import json
from datetime import datetime

import asyncpg
import pytest

from jobs.kafka import REQUESTS_TOPIC


@pytest.mark.integration
def test_async_predict_creates_task_and_event(api_client, ads, test_connection):
    item_id = ads["no_images"]
    response = api_client.post("/async_predict", json={"item_id": item_id})
    assert response.status_code == 202
    task_id = response.json()["task_id"]
    assert response.json() == {"task_id": task_id, "status": "pending"}

    async def check():
        connection = await test_connection()
        try:
            task, = await connection.fetch("SELECT * FROM moderation_results")
            event, = await connection.fetch("SELECT * FROM outbox")
            assert task["id"] == task_id
            assert task["item_id"] == item_id
            assert task["status"] == "pending"
            assert task["is_violation"] is None
            assert event["topic"] == REQUESTS_TOPIC
            assert event["key"] == str(item_id)
            assert event["trace_id"] == response.headers["X-Request-ID"]
            assert event["published_at"] is None
            assert json.loads(event["payload"]) == {
                "task_id": task_id,
                "item_id": item_id,
                "event_id": str(event["event_id"]),
                "created_at": task["created_at"].isoformat(),
            }
        finally:
            await connection.close()

    asyncio.run(check())


@pytest.mark.integration
def test_async_predict_missing_ad(api_client):
    response = api_client.post("/async_predict", json={"item_id": 1})
    assert response.status_code == 404


@pytest.mark.integration
@pytest.mark.parametrize(
    "payload",
    [{}, {"item_id": 0}, {"item_id": -1}, {"item_id": 2**31},
     {"item_id": "abc"}, {"item_id": True}, {"item_id": 1.5}],
)
def test_async_predict_invalid_id(api_client, payload):
    assert api_client.post("/async_predict", json=payload).status_code == 400


@pytest.mark.integration
@pytest.mark.parametrize(
    "status,is_violation,error_message",
    [("pending", None, None), ("completed", True, None), ("failed", None, "Ad not found")],
)
def test_moderation_result(api_client, ads, test_connection, status, is_violation, error_message):
    async def seed():
        connection = await test_connection()
        try:
            return await connection.fetchval(
                """
                INSERT INTO moderation_results (item_id, status, is_violation, error_message)
                VALUES ($1, $2, $3, $4) RETURNING id
                """,
                ads["no_images"],
                status,
                is_violation,
                error_message,
            )
        finally:
            await connection.close()

    task_id = asyncio.run(seed())
    response = api_client.get(f"/moderation_result/{task_id}")
    assert response.status_code == 200
    assert response.json() == {
        "task_id": task_id,
        "status": status,
        "is_violation": is_violation,
        "error_message": error_message,
    }


@pytest.mark.integration
def test_moderation_result_missing_task(api_client):
    assert api_client.get("/moderation_result/1").status_code == 404


@pytest.mark.integration
@pytest.mark.parametrize("task_id", ["abc", "0", "-1", "2147483648"])
def test_moderation_result_invalid_id(api_client, task_id):
    assert api_client.get(f"/moderation_result/{task_id}").status_code == 400


@pytest.mark.integration
def test_async_predict_rolls_back_if_writing_outbox_fails(api_client, ads, test_connection):
    async def reject_outbox_writes():
        connection = await test_connection()
        try:
            await connection.execute("ALTER TABLE outbox ADD CHECK (false)")
        finally:
            await connection.close()

    async def check_empty_tables():
        connection = await test_connection()
        try:
            assert await connection.fetchval("SELECT count(*) FROM moderation_results") == 0
            assert await connection.fetchval("SELECT count(*) FROM outbox") == 0
        finally:
            await connection.close()

    asyncio.run(reject_outbox_writes())
    with pytest.raises(asyncpg.CheckViolationError):
        api_client.post("/async_predict", json={"item_id": ads["no_images"]})
    asyncio.run(check_empty_tables())


@pytest.mark.integration
def test_simple_predict_writes_audit_log(api_client, ads, audit_path):
    item_id = ads["no_images"]
    response = api_client.post("/simple_predict", params={"item_id": item_id})
    assert response.status_code == 200
    line, = audit_path.read_text(encoding="utf-8").splitlines()
    record = json.loads(line)
    assert datetime.fromisoformat(record.pop("timestamp")).tzinfo is not None
    assert record.pop("trace_id") == response.headers["X-Request-ID"]
    assert record == {"item_id": item_id, "is_violation": True, "endpoint": "/simple_predict"}


@pytest.mark.integration
def test_audit_failure_does_not_change_prediction(api_client, ads, audit_path, caplog):
    audit_path.mkdir()
    response = api_client.post("/simple_predict", params={"item_id": ads["no_images"]})
    assert response.status_code == 200
    assert response.json() == {"is_violation": True}
    assert "Не удалось записать результат" in caplog.text
