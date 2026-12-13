import json
from datetime import datetime

import pytest

import audit


pytestmark = pytest.mark.anyio


@pytest.mark.integration
async def test_async_predict(db, api, create_item):
    _, item_id = await create_item(False, 0)
    response = await api.post("/async_predict", json={"item_id": item_id})
    assert response.status_code == 200
    task_id = response.json()["task_id"]
    assert response.json() == {"task_id": task_id, "status": "pending"}

    row = await db.fetchrow("SELECT * FROM outbox WHERE key = $1", str(item_id))
    assert row["topic"] == "moderation.requests"
    assert row["published_at"] is None
    event = json.loads(row["payload"])
    assert event["event_id"] == str(row["event_id"])
    assert event["task_id"] == task_id
    assert event["item_id"] == item_id
    assert datetime.fromisoformat(event["created_at"]) == row["created_at"]

    result = await api.get(f"/moderation_result/{task_id}")
    assert result.status_code == 200
    assert result.json() == {
        "task_id": task_id, "status": "pending", "is_violation": None, "error_message": None,
    }


@pytest.mark.parametrize("status, result, error", [
    ("completed", False, None), ("failed", None, "Ошибка модели"),
])
@pytest.mark.integration
async def test_moderation_result(db, api, create_item, status, result, error):
    _, item_id = await create_item(False, 1)
    task_id = await db.fetchval(
        """
        INSERT INTO moderation_results (item_id, status, is_violation, error_message, processed_at)
        VALUES ($1, $2, $3, $4, now()) RETURNING id
        """,
        item_id, status, result, error,
    )
    response = await api.get(f"/moderation_result/{task_id}")
    assert response.status_code == 200
    assert response.json() == {
        "task_id": task_id, "status": status, "is_violation": result, "error_message": error,
    }


@pytest.mark.integration
async def test_not_found(db, api):
    item_id = await db.fetchval("SELECT nextval(pg_get_serial_sequence('items', 'id'))")
    task_id = await db.fetchval("SELECT nextval(pg_get_serial_sequence('moderation_results', 'id'))")
    assert (await api.post("/async_predict", json={"item_id": item_id})).status_code == 404
    assert (await api.get(f"/moderation_result/{task_id}")).status_code == 404


@pytest.mark.parametrize("body", [{}, {"item_id": 0}, {"item_id": "1"}, {"item_id": 2**31}])
def test_invalid_async_predict(client, body):
    assert client.post("/async_predict", json=body).status_code == 400


@pytest.mark.parametrize("task_id", [0, "abc", 2**31])
def test_invalid_task_id(client, task_id):
    assert client.get(f"/moderation_result/{task_id}").status_code == 400


@pytest.mark.integration
async def test_outbox_rollback(db, api, create_item):
    _, item_id = await create_item(False, 0)
    await db.execute(
        "CREATE TEMP TABLE outbox (LIKE public.outbox INCLUDING ALL, CHECK (false)) ON COMMIT DROP"
    )
    response = await api.post("/async_predict", json={"item_id": item_id})
    assert response.status_code == 500
    assert not await db.fetchval("SELECT id FROM moderation_results WHERE item_id = $1", item_id)


@pytest.mark.integration
async def test_simple_predict_audit(api, create_item):
    _, item_id = await create_item(False, 0)
    response = await api.post("/simple_predict", params={"item_id": item_id})
    assert response.status_code == 200
    record = json.loads(audit.LOG_FILE.read_text())
    assert record["time"]
    assert record["item_id"] == item_id
    assert record["result"] is True
    assert record["endpoint"] == "/simple_predict"
