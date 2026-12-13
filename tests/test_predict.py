import pytest

from main import moderation_service


@pytest.mark.parametrize(
    "verified, images_qty, expected",
    [(True, 0, False), (True, 1, False), (False, 0, True), (False, 1, False)],
)
def test_predict(client, payload, verified, images_qty, expected):
    payload.update(is_verified_seller=verified, images_qty=images_qty)
    response = client.post("/predict", json=payload)
    assert response.status_code == 200
    assert response.json() is expected


@pytest.mark.parametrize(
    "field",
    ["seller_id", "is_verified_seller", "item_id", "name", "description", "category", "images_qty"],
)
def test_required_fields(client, payload, field):
    del payload[field]
    response = client.post("/predict", json=payload)
    assert response.status_code == 400
    assert response.json()["detail"][0]["loc"] == ["body", field]


@pytest.mark.parametrize(
    "field, value",
    [
        ("seller_id", "1"),
        ("is_verified_seller", 1),
        ("item_id", True),
        ("name", 123),
        ("description", []),
        ("category", "2"),
        ("images_qty", 1.5),
        ("seller_id", 0),
        ("item_id", 0),
        ("category", -1),
        ("images_qty", -1),
        ("name", ""),
        ("description", "   "),
    ],
)
def test_invalid_fields(client, payload, field, value):
    payload[field] = value
    response = client.post("/predict", json=payload)
    assert response.status_code == 400
    assert response.json()["detail"][0]["loc"] == ["body", field]


@pytest.mark.parametrize("body", ["", "{"])
def test_invalid_body(client, body):
    response = client.post(
        "/predict", content=body, headers={"Content-Type": "application/json"}
    )
    assert response.status_code == 400


def test_extra_field(client, payload):
    payload["unexpected"] = 1
    response = client.post("/predict", json=payload)
    assert response.status_code == 400


def test_service_error(client, payload, monkeypatch):
    async def fail_prediction(advertisement):
        raise RuntimeError("Test error")

    monkeypatch.setattr(moderation_service, "predict", fail_prediction)
    response = client.post("/predict", json=payload)
    assert response.status_code == 500
    assert response.json() == {"detail": "Internal server error"}


def test_root(client):
    response = client.get("/")
    assert response.status_code == 200
    assert response.json() == {"message": "Hello World"}
