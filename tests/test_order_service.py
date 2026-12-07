import json
from unittest.mock import patch

import order_service
from opentelemetry import trace


def test_create_order_publishes_and_returns_202():
    with patch.object(order_service, "publish_order") as publish:
        response = order_service.app.test_client().post("/orders", json={"order_id": "test-1", "item": "book"})
    assert response.status_code == 202
    assert response.get_json()["order_id"] == "test-1"
    publish.assert_called_once()
    assert publish.call_args.args[0]["order_id"] == "test-1"


def test_invalid_body_returns_400():
    response = order_service.app.test_client().post("/orders", data="[]", content_type="application/json")
    assert response.status_code == 400


def test_publisher_injects_w3c_headers():
    class FakeChannel:
        def exchange_declare(self, **kwargs): pass
        def queue_declare(self, **kwargs): pass
        def queue_bind(self, **kwargs): pass
        def basic_publish(self, **kwargs): self.kwargs = kwargs
    class FakeConnection:
        def __init__(self): self.ch = FakeChannel()
        def channel(self): return self.ch
        def close(self): pass
    connection = FakeConnection()
    with patch.object(order_service.pika, "BlockingConnection", return_value=connection):
        with order_service.tracer.start_as_current_span("test-publish"):
            order_service.publish_order({"order_id": "trace-test"})
    assert "traceparent" in connection.ch.kwargs["properties"].headers
    assert int(connection.ch.kwargs["properties"].headers["x-app-published-at-epoch-ns"]) > 0
    assert json.loads(connection.ch.kwargs["body"])["order_id"] == "trace-test"
