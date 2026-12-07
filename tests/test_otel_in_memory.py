"""SDK-level propagation contract tested with an in-memory exporter."""
from opentelemetry import context, trace
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.trace import SpanKind, StatusCode
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator

def test_server_producer_consumer_trace_and_parent_chain():
    exporter=InMemorySpanExporter(); provider=TracerProvider(resource=Resource.create({'service.name':'order-service'}));provider.add_span_processor(SimpleSpanProcessor(exporter));tracer=provider.get_tracer('test')
    with tracer.start_as_current_span('POST /orders',kind=SpanKind.SERVER) as server:
        with tracer.start_as_current_span('publish_order_created',kind=SpanKind.PRODUCER) as producer:
            carrier={};TraceContextTextMapPropagator().inject(carrier);producer_id=producer.get_span_context().span_id;trace_id=producer.get_span_context().trace_id
        extracted=TraceContextTextMapPropagator().extract(carrier)
        with tracer.start_as_current_span('process_notification',context=extracted,kind=SpanKind.CONSUMER):pass
        server_id=server.get_span_context().span_id
    spans={s.name:s for s in exporter.get_finished_spans()};server_span=spans['POST /orders'];producer_span=spans['publish_order_created'];consumer_span=spans['process_notification']
    assert server_span.context.trace_id==producer_span.context.trace_id==consumer_span.context.trace_id==trace_id
    assert producer_span.parent.span_id==server_id and consumer_span.parent.span_id==producer_id
    assert [server_span.kind,producer_span.kind,consumer_span.kind]==[SpanKind.SERVER,SpanKind.PRODUCER,SpanKind.CONSUMER]
    assert server_span.resource.attributes['service.name']=='order-service'
    provider.shutdown()

def test_error_span_has_exception_event_and_error_status():
    exporter=InMemorySpanExporter();provider=TracerProvider();provider.add_span_processor(SimpleSpanProcessor(exporter));tracer=provider.get_tracer('test')
    with tracer.start_as_current_span('failure') as span:
        try:raise RuntimeError('expected')
        except RuntimeError as exc:span.record_exception(exc);span.set_status(trace.Status(trace.StatusCode.ERROR,str(exc)))
    result=exporter.get_finished_spans()[0]
    assert result.status.status_code==StatusCode.ERROR and any(e.name=='exception' for e in result.events)
    provider.shutdown()
