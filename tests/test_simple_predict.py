from contextlib import asynccontextmanager

import httpx
import pytest

import main
from repository import ItemsRepository, UsersRepository, get_connection


pytestmark = pytest.mark.anyio


@pytest.fixture
def anyio_backend():
    return "asyncio"


@pytest.fixture
async def db():
    async with get_connection() as connection:
        transaction = connection.transaction()
        await transaction.start()
        try:
            yield connection
        finally:
            await transaction.rollback()


@pytest.fixture
async def api(db, monkeypatch):
    @asynccontextmanager
    async def test_connection():
        yield db

    monkeypatch.setattr(main, "get_connection", test_connection)
    transport = httpx.ASGITransport(app=main.app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        yield client


@pytest.fixture
def create_item(db):
    async def create(verified, images_qty):
        seller_id = await UsersRepository(db).create("Иван", "Петров", verified, 2)
        item_id = await ItemsRepository(db).create(
            seller_id, "Стол", "Дубовый стол", 3, images_qty
        )
        return seller_id, item_id

    return create


@pytest.mark.parametrize(
    "verified, images_qty, expected", [(False, 0, True), (False, 1, False), (True, 0, False)]
)
async def test_simple_predict(api, create_item, verified, images_qty, expected):
    _, item_id = await create_item(verified, images_qty)
    response = await api.post("/simple_predict", params={"item_id": item_id})
    assert response.status_code == 200
    assert response.json() is expected


async def test_repository_data(db, create_item):
    seller_id, item_id = await create_item(True, 4)
    user = await db.fetchrow(
        "SELECT first_name, last_name, is_verified, violations_qty FROM users WHERE id = $1",
        seller_id,
    )
    assert tuple(user) == ("Иван", "Петров", True, 2)
    item = await ItemsRepository(db).get_for_prediction(item_id)
    assert item.model_dump() == {
        "seller_id": seller_id,
        "is_verified_seller": True,
        "item_id": item_id,
        "name": "Стол",
        "description": "Дубовый стол",
        "category": 3,
        "images_qty": 4,
    }


async def test_item_not_found(db, api):
    item_id = await db.fetchval("SELECT nextval(pg_get_serial_sequence('items', 'id'))")
    response = await api.post("/simple_predict", params={"item_id": item_id})
    assert response.status_code == 404


@pytest.mark.parametrize(
    "params",
    [{}, {"item_id": 0}, {"item_id": -2}, {"item_id": "abc"}, {"item_id": "1.5"}, {"item_id": 2**31}],
)
def test_invalid_item_id(client, params):
    response = client.post("/simple_predict", params=params)
    assert response.status_code == 400
