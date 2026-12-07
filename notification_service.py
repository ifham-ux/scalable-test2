"""RabbitMQ notification consumer with bounded retry and dead-letter handling."""
from __future__ import annotations

import json
import logging
import signal
import threading
import os
import time
from typing import Any

import pika
from opentelemetry import context as otel_context, trace
from opentelemetry.propagate import get_global_textmap, set_global_textmap
from opentelemetry.trace import Link, SpanKind, Status, StatusCode
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator

from tracing_common import DLQ, EXCHANGE, QUEUE, RETRY_EXCHANGE, RETRY_LIMIT, RETRY_QUEUE, configure_logging, configure_tracing, declare_topology, rabbit_parameters, shutdown_tracing

configure_logging()
provider = configure_tracing("notification-service")
set_global_textmap(TraceContextTextMapPropagator())
tracer = trace.get_tracer(__name__)
logger = logging.getLogger("notification-service")
stop_event = threading.Event()


def process_order(order: dict[str, Any]) -> None:
    """Replace with actual notification delivery; explicit flag supports failure demos."""
    if order.get("simulate_failure"):
        raise RuntimeError("Simulated notification delivery failure")
    if not order.get("order_id"):
        raise ValueError("order_id is required")


def handle_delivery(channel: pika.channel.Channel, method: pika.spec.Basic.Deliver,
                    properties: pika.BasicProperties, body: bytes) -> None:
    carrier = properties.headers or {}
    extracted = get_global_textmap().extract(carrier)
    token = otel_context.attach(extracted)
    retry_count = int(carrier.get("x-app-retry-count", 0))
    consumer_start_epoch_ns = time.time_ns()
    consumer_start_perf_ns = time.perf_counter_ns()
    try:
        with tracer.start_as_current_span("process_notification", context=extracted, kind=SpanKind.CONSUMER) as span:
            span.set_attribute("messaging.system", "rabbitmq")
            span.set_attribute("messaging.destination.name", QUEUE)
            try:
                order = json.loads(body)
                if not isinstance(order, dict):
                    raise ValueError("message body must be a JSON object")
                span.set_attribute("order.id", str(order.get("order_id", "unknown")))
                process_order(order)
                completed_epoch_ns = time.time_ns()
                duration_ns = time.perf_counter_ns() - consumer_start_perf_ns
                measurement = order.get("_measurement") or {}
                published_at = carrier.get("x-app-published-at-epoch-ns", measurement.get("published_at_epoch_ns"))
                observation = {
                    "order_id": order.get("order_id"),
                    "run_id": order.get("run_id"),
                    "published_at_epoch_ns": int(published_at) if published_at is not None else None,
                    "consumer_start_epoch_ns": consumer_start_epoch_ns,
                    "consumer_completion_epoch_ns": completed_epoch_ns,
                    "consumer_processing_duration_ns": duration_ns,
                    "trace_id": f"{span.get_span_context().trace_id:032x}",
                    "status": "completed",
                }
                logger.info("notification processed", extra={"order_id": order.get("order_id"), "measurement": observation})
                observation_file = os.getenv("CONSUMER_OBSERVATIONS_FILE", "results/consumer-observations.jsonl")
                if observation_file:
                    try:
                        os.makedirs(os.path.dirname(os.path.abspath(observation_file)), exist_ok=True)
                        with open(observation_file, "a", encoding="utf-8") as output:
                            output.write(json.dumps(observation) + "\n")
                    except OSError:
                        # Measurement persistence must not turn successful work into a retry.
                        logger.exception("failed to persist consumer measurement")
                channel.basic_ack(delivery_tag=method.delivery_tag)
            except Exception as exc:
                span.record_exception(exc)
                span.set_status(Status(StatusCode.ERROR, str(exc)))
                logger.exception("notification processing failed", extra={"retry_count": retry_count})
                if retry_count < RETRY_LIMIT:
                    headers = dict(carrier)
                    headers["x-app-retry-count"] = retry_count + 1
                    channel.basic_publish(
                        exchange=RETRY_EXCHANGE, routing_key=RETRY_QUEUE, body=body,
                        properties=pika.BasicProperties(content_type=properties.content_type or "application/json",
                            delivery_mode=2, headers=headers),
                    )
                    channel.basic_ack(delivery_tag=method.delivery_tag)
                else:
                    # Rejecting without requeue routes to the queue's configured DLX/DLQ.
                    channel.basic_nack(delivery_tag=method.delivery_tag, requeue=False)
    finally:
        otel_context.detach(token)


def run_consumer() -> None:
    connection = pika.BlockingConnection(rabbit_parameters())
    try:
        channel = connection.channel()
        declare_topology(channel)
        channel.basic_qos(prefetch_count=1)
        channel.basic_consume(queue=QUEUE, on_message_callback=handle_delivery, auto_ack=False)
        logger.info("notification consumer started")
        while not stop_event.is_set():
            connection.process_data_events(time_limit=1)
    finally:
        if connection.is_open:
            connection.close()


def _stop(_signum, _frame):
    stop_event.set()


if __name__ == "__main__":
    signal.signal(signal.SIGINT, _stop)
    signal.signal(signal.SIGTERM, _stop)
    try:
        run_consumer()
    except Exception:
        logger.exception("consumer stopped unexpectedly")
        raise
    finally:
        shutdown_tracing(provider)
