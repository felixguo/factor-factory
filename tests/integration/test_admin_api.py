import pytest
from fastapi.testclient import TestClient
from registry import Registry
from serve.admin_api import make_admin_app


@pytest.fixture
def client(tmp_db):
    reg = Registry(tmp_db)
    app = make_admin_app(registry=reg)
    return TestClient(app)


def _factor_payload(name="ma_10"):
    return {
        "name": name,
        "type": "config",
        "definition": "type: moving_average\nparams:\n  window: 10\n  field: close",
        "depends_on": [],
        "granularity": "daily",
        "schedule": None,
        "description": "",
    }


def test_list_factors_empty(client):
    resp = client.get("/api/factors")
    assert resp.status_code == 200
    assert resp.json() == []


def test_create_factor(client):
    resp = client.post("/api/factors", json=_factor_payload())
    assert resp.status_code == 201
    assert resp.json()["name"] == "ma_10"


def test_get_factor(client):
    client.post("/api/factors", json=_factor_payload())
    resp = client.get("/api/factors/ma_10")
    assert resp.status_code == 200
    assert resp.json()["name"] == "ma_10"


def test_get_missing_factor_returns_404(client):
    resp = client.get("/api/factors/nonexistent")
    assert resp.status_code == 404


def test_patch_factor_status(client):
    client.post("/api/factors", json=_factor_payload())
    resp = client.patch("/api/factors/ma_10/status", json={"enabled": False})
    assert resp.status_code == 200
    assert client.get("/api/factors/ma_10").json()["enabled"] is False


def test_update_factor_increments_version(client):
    client.post("/api/factors", json=_factor_payload())
    updated = _factor_payload()
    updated["definition"] = "type: moving_average\nparams:\n  window: 20\n  field: close"
    resp = client.put("/api/factors/ma_10", json=updated)
    assert resp.status_code == 200
    assert resp.json()["version"] == 2


def test_delete_factor(client):
    client.post("/api/factors", json=_factor_payload())
    resp = client.delete("/api/factors/ma_10")
    assert resp.status_code == 204
    assert client.get("/api/factors/ma_10").status_code == 404
