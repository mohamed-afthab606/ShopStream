import pytest
from types import SimpleNamespace
from fastapi.testclient import TestClient

from api.app import main as api_module
from api.app.main import app
from simulator.simulate_traffic import make_event


class Producer:
    def __init__(self, fail=False):
        self.fail = fail
        self.messages = []

    def produce(self, topic, key, value, on_delivery):
        self.messages.append((topic, key, value))
        on_delivery("injected broker failure" if self.fail else None, None)

    def flush(self, timeout):
        return 0


@pytest.fixture
def client():
    # No lifespan: tests inject the producer rather than opening a real broker connection.
    app.state.producer = Producer()
    return TestClient(app)


def test_collector_acknowledges_only_after_delivery(client):
    event = make_event("a", "p001")
    response = client.post("/events", json=event)
    assert response.status_code == 202
    assert app.state.producer.messages[0][1] == "a"
    assert response.json()["event_id"] == event["event_id"]


def test_collector_exposes_broker_failure(client):
    app.state.producer = Producer(fail=True)
    assert client.post("/events", json=make_event("a", "p001")).status_code == 503


def test_invalid_and_oversized_requests_never_publish(client):
    assert client.post("/events", json={"schema_version": 99}).status_code == 422
    assert client.post("/events", content="x" * 16385).status_code == 413
    assert app.state.producer.messages == []


@pytest.mark.parametrize("row,status", [
    (None, "not_trained"),
    (SimpleNamespace(product_ids=None, trained_at=None), "trained"),
])
def test_no_model_and_trained_empty_model_are_distinct(client, monkeypatch, row, status):
    monkeypatch.setattr(api_module, "read_store", lambda action: row)
    response = client.get("/recommendations/a")
    assert response.status_code == 200
    assert response.json()["status"] == status
    assert response.json()["products"] == []
