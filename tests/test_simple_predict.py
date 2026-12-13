import pytest

from repository import ItemsRepository


pytestmark = pytest.mark.anyio


@pytest.mark.parametrize(
    "verified, images_qty, expected", [(False, 0, True), (False, 1, False), (True, 0, False)]
)
@pytest.mark.integration
async def test_simple_predict(api, create_item, verified, images_qty, expected):
    _, item_id = await create_item(verified, images_qty)
    response = await api.post("/simple_predict", params={"item_id": item_id})
    assert response.status_code == 200
    assert response.json() is expected


@pytest.mark.integration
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


@pytest.mark.integration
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
