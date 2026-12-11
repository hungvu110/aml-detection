from fastapi.testclient import TestClient

from aml_serving.main import app


def test_healthz_returns_ok() -> None:
    res = TestClient(app).get("/healthz")
    assert res.status_code == 200
    assert res.json() == {"status": "ok"}
