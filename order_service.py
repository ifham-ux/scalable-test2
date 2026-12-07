"""HTTP order producer with W3C trace-context propagation over AMQP."""
from __future__ import annotations

import json
import logging
import os
import time
import uuid

import pika
from flask import Flask, jsonify, request
from opentelemetry import trace
from opentelemetry.propagate import set_global_textmap
from opentelemetry.trace import SpanKind, Status, StatusCode
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator

from tracing_common import EXCHANGE, QUEUE, configure_logging, configure_tracing, declare_topology, rabbit_parameters, shutdown_tracing

configure_logging()
provider = configure_tracing("order-service")
set_global_textmap(TraceContextTextMapPropagator())
tracer = trace.get_tracer(__name__)
logger = logging.getLogger("order-service")
app = Flask(__name__)


def publish_order(order: dict) -> None:
    body = json.dumps(order)
    connection = pika.BlockingConnection(rabbit_parameters())
    try:
        channel = connection.channel()
        declare_topology(channel)
        headers: dict[str, str] = {}
        TraceContextTextMapPropagator().inject(headers)
        # Timestamp the publish call only after connection/topology setup and body serialization.
        # This records publish initiation, not broker persistence/confirmation time.
        headers["x-app-published-at-epoch-ns"] = str(time.time_ns())
        properties = pika.BasicProperties(content_type="application/json", delivery_mode=2, headers=headers)
        channel.basic_publish(exchange=EXCHANGE, routing_key=QUEUE, body=body, properties=properties, mandatory=True)
    finally:
        connection.close()


@app.post("/orders")
def create_order():
    request_started_ns = time.perf_counter_ns()
    data = request.get_json(silent=True)
    if not isinstance(data, dict):
        return jsonify(error="Request body must be a JSON object"), 400
    order_id = str(data.get("order_id") or data.get("id") or uuid.uuid4())
    order = {**data, "order_id": order_id}
    with tracer.start_as_current_span("POST /orders", kind=SpanKind.SERVER) as span:
        span.set_attribute("http.request.method", "POST")
        span.set_attribute("http.route", "/orders")
        span.set_attribute("order.id", order_id)
        try:
            with tracer.start_as_current_span("publish_order_created", kind=SpanKind.PRODUCER) as publish_span:
                publish_span.set_attribute("messaging.system", "rabbitmq")
                publish_span.set_attribute("messaging.destination.name", QUEUE)
                publish_span.set_attribute("order.id", order_id)
                publish_order(order)
            logger.info("order notification published")
            response = jsonify(status="accepted", order_id=order_id)
            response.headers["X-HTTP-Duration-Ns"] = str(time.perf_counter_ns() - request_started_ns)
            return response, 202
        except (pika.exceptions.AMQPError, OSError) as exc:
            span.record_exception(exc)
            span.set_status(Status(StatusCode.ERROR, str(exc)))
            logger.exception("failed to publish order notification")
            response = jsonify(error="Unable to publish order notification", order_id=order_id)
            response.headers["X-HTTP-Duration-Ns"] = str(time.perf_counter_ns() - request_started_ns)
            return response, 503


if __name__ == "__main__":
    try:
        app.run(host=os.getenv("FLASK_HOST", "127.0.0.1"), port=int(os.getenv("FLASK_PORT", "5000")))
    finally:
        shutdown_tracing(provider)
