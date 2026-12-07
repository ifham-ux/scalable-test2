import json
import logging
from unittest.mock import Mock, patch

import pika
from opentelemetry import trace
from opentelemetry.trace import SpanContext, TraceFlags, TraceState
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator

import notification_service
from tracing_common import JsonFormatter


def test_trace_context_round_trip():
    carrier = {}
    context = trace.set_span_in_context(trace.NonRecordingSpan(SpanContext(
        trace_id=0x123456789abcdef0123456789abcdef0, span_id=0x123456789abcdef0,
        is_remote=False, trace_flags=TraceFlags(TraceFlags.SAMPLED), trace_state=TraceState(),
    )))
    TraceContextTextMapPropagator().inject(carrier, context=context)
    extracted = TraceContextTextMapPropagator().extract(carrier)
    assert "-123456789abcdef0-" in carrier["traceparent"]
    assert trace.get_current_span(extracted).get_span_context().trace_id == 0x123456789abcdef0123456789abcdef0


def test_consumer_success_acks_and_logs(caplog):
    channel = Mock()
    method = Mock(delivery_tag=7)
    props = pika.BasicProperties(headers={})
    notification_service.handle_delivery(channel, method, props, json.dumps({"order_id": "ok"}).encode())
    channel.basic_ack.assert_called_once_with(delivery_tag=7)
    assert "notification processed" in caplog.text


def test_consumer_uses_publish_timestamp_header_without_replacing_trace_context(caplog):
    channel = Mock()
    method = Mock(delivery_tag=90)
    headers = {"traceparent": "00-123456789abcdef0123456789abcdef0-123456789abcdef0-01",
               "x-app-published-at-epoch-ns": "1796640000000000000"}
    props = pika.BasicProperties(headers=headers)
    notification_service.handle_delivery(channel, method, props, json.dumps({"order_id": "timestamp-header"}).encode())
    record = next(r for r in caplog.records if r.getMessage() == "notification processed")
    assert record.measurement["published_at_epoch_ns"] == 1796640000000000000
    assert headers["traceparent"].startswith("00-")


def test_consumer_retries_once_then_nacks(caplog):
    channel = Mock()
    method = Mock(delivery_tag=8)
    props = pika.BasicProperties(headers={})
    notification_service.handle_delivery(channel, method, props, b'{"order_id":"bad","simulate_failure":true}')
    channel.basic_publish.assert_called_once()
    assert channel.basic_publish.call_args.kwargs["exchange"] == notification_service.RETRY_EXCHANGE
    headers = channel.basic_publish.call_args.kwargs["properties"].headers
    assert headers["x-app-retry-count"] == 1
    channel.basic_ack.assert_called_once_with(delivery_tag=8)

    channel.reset_mock()
    props = pika.BasicProperties(headers={"x-app-retry-count": 1})
    notification_service.handle_delivery(channel, method, props, b'{"order_id":"bad","simulate_failure":true}')
    channel.basic_nack.assert_called_once_with(delivery_tag=8, requeue=False)
    assert "notification processing failed" in caplog.text


def test_json_formatter_includes_trace_and_span_ids():
    with notification_service.tracer.start_as_current_span("log-test") as span:
        record = logging.LogRecord("test", logging.INFO, __file__, 1, "structured", (), None)
        payload = json.loads(JsonFormatter().format(record))
        span_context = span.get_span_context()
    assert payload["message"] == "structured"
    assert payload["trace_id"] == f"{span_context.trace_id:032x}"
    assert payload["span_id"] == f"{span_context.span_id:016x}"


def test_measurement_write_failure_does_not_retry_processed_message(monkeypatch, caplog):
    channel = Mock()
    method = Mock(delivery_tag=91)
    monkeypatch.setenv("CONSUMER_OBSERVATIONS_FILE", "measurement-test.jsonl")
    with patch("builtins.open", side_effect=OSError("disk unavailable")):
        notification_service.handle_delivery(channel, method, pika.BasicProperties(headers={}),
            json.dumps({"order_id": "measurement-write-failure"}).encode())
    channel.basic_ack.assert_called_once_with(delivery_tag=91)
    channel.basic_publish.assert_not_called()
    assert "failed to persist consumer measurement" in caplog.text
