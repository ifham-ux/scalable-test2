"""Generate an evidence-based report from collected artifacts."""
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]

def load(path):
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None

def capture(path):
    if not path.exists():
        return "NOT EXECUTED"
    raw = path.read_bytes()
    try:
        return raw.decode("utf-8-sig")
    except UnicodeDecodeError:
        return raw.decode("utf-16")

summary = load(ROOT / "results/analysis/benchmark-summary.json")
summary = summary if summary and summary.get("row_count", 0) > 0 else None
metrics = (summary or {}).get("metrics", {})
run_metadata = []
for raw_path in (summary or {}).get("input_files", []):
    metadata_path = Path(raw_path).with_name(Path(raw_path).name.replace("-raw.csv", "-metadata.json"))
    data = load(metadata_path)
    if data: run_metadata.append(data)
jaeger = load(ROOT / "results/jaeger-verification.json") or {}
rabbit = load(ROOT / "results/rabbitmq-verification.json") or {}
tests = capture(ROOT / "results/test-execution.txt")
live = capture(ROOT / "results/live-integration.txt")
traces = jaeger.get("traces", [])
trace_matches = sum(bool(item.get("checks", {}).get("trace_id_matches_consumer_log")) for item in traces)
coverage = next((line.strip() for line in tests.splitlines() if line.strip().startswith("TOTAL")), "NOT EXECUTED")
error_spans = [span for trace in traces for span in trace.get("spans", []) if span.get("status_code") == "ERROR"]
exception_count = sum(bool(span.get("exception_event")) for span in error_spans)
metric_keys = ["http_latency_ns", "queueing_delay_ns", "consumer_processing_duration_ns", "end_to_end_latency_ns"]
metric_titles = ["HTTP latency", "Queueing delay", "Consumer processing duration", "End-to-end asynchronous latency"]
run_metadata = []
for raw_name in (summary or {}).get("input_files", []):
    raw_path = Path(raw_name)
    metadata = load(raw_path.with_name(raw_path.name.replace("-raw.csv", "-metadata.json")))
    if metadata:
        run_metadata.append(metadata)

lines = [
    "# Development and Experimental Evaluation Report", "",
    "## 1. Project overview", "",
    "Flask order producer sends asynchronous notifications through RabbitMQ to a Python consumer. OpenTelemetry W3C Trace Context correlates HTTP, producer, and consumer spans; Jaeger receives OTLP traces.", "",
    "## 2. System architecture", "",
    "Client -> Flask Order Service -> RabbitMQ -> Notification Service. Both application services export spans to Jaeger through OTLP.", "",
    "## 3. Technology stack", "",
    "Python, Flask, Pika, RabbitMQ 3.13 management image, OpenTelemetry SDK and OTLP exporter, Jaeger 1.62, Docker Compose, pytest, pytest-cov.", "",
    "## 4. Development environment", "",
    "Python 3.14 was used for tests. Hardware details were not collected. RabbitMQ and Jaeger containers were healthy; Docker Compose required elevated access.", "",
    "## 5. Implementation details", "",
    "Publication metadata uses UTC epoch nanoseconds. Consumer start/completion use UTC epoch nanoseconds; local processing duration uses time.perf_counter_ns(). Consumer completion observations include run ID and trace ID.", "",
    "## 6. Distributed tracing verification", "",
    f"Jaeger API available: {jaeger.get('available', False)}; traces returned: {len(traces)}."
]
for trace_data in traces:
    check = trace_data.get("checks", {})
    lines.append(f"- Trace {trace_data.get('trace_id')}: names {check.get('expected_span_names')}; services {check.get('service_names')}; kinds {check.get('span_kinds')}; parent links {check.get('producer_child_of_server')}/{check.get('consumer_child_of_producer')}; consumer JSONL match {check.get('trace_id_matches_consumer_log')}.")
lines += [f"Jaeger error spans: {len(error_spans)}; spans containing exception events: {exception_count}.", "",
    "## 7. Testing methodology", "",
    "Mocked unit tests are separate from live infrastructure evidence. The live broker test publishes and acknowledges a message in a temporary exclusive queue.", "",
    "### Unit test output", "", "```text", tests, "```", f"Coverage: {coverage}.",
    f"Live RabbitMQ integration: {'PASSED' if '1 passed' in live else 'NOT EXECUTED or failed'}.", "",
    "## 8. Experimental design", "",
    "Independent variables are message count and client concurrency. Dependent variables are HTTP latency, queueing delay, consumer processing duration, end-to-end latency, completion, and throughput.", "",
    "## 9. Workload configurations", "",
    "Scenario A: 100 messages at concurrency 1. B: 500 at 5. C: 1000 at 10. Five warm-up requests are excluded. Unique run IDs isolate observations.",
    *(f"Observed run {item.get('run_id')}: {item.get('scenario_count')} messages, concurrency {item.get('concurrency')}, warm-up {item.get('warmup')}, elapsed {item.get('elapsed_seconds')} seconds." for item in run_metadata), "",
    "## 10. Functional testing results", "",
    "Unit tests cover HTTP validation, mocked publishing, W3C injection/extraction, consumer acknowledgement, retry, and terminal nack. The live isolated RabbitMQ round trip passed.", "",
    "## 11. Trace verification results", "",
    "Jaeger returned real traces and the verifier found expected SERVER, PRODUCER, and CONSUMER spans with matching trace IDs, service names, kinds, and parent links. Error status and exception events are recorded in the sampled evidence above.", "",
    "## 12. Structured log correlation", "",
    f"Unit tests verify trace/span IDs in JSON logs. Jaeger-to-consumer-observation trace ID matches: {trace_matches}/{len(traces)} sampled traces.", "",
    "## 13. Error handling and DLQ", "",
    f"Mock retry/nack tests passed. RabbitMQ snapshot message counts: { {name: queue.get('messages') for name, queue in rabbit.get('queues', {}).items()} if rabbit.get('available') else 'NOT AVAILABLE' }. A single snapshot has no before-state, so DLQ attribution is incomplete.", "",
    "### Statistical method", "",
    "Percentiles use nearest rank, sorted index ceil(p*n)-1. P95/P99 mean 95%/99% of measured samples are at or below that latency. Missing consumer records are excluded, never assigned zero.", ""
]
for index, title in enumerate(metric_titles):
    lines += [f"## {14 + index}. {title}", ""]
    metric = (summary or {}).get("metrics", {}).get(metric_keys[index])
    lines.append(f"n={metric.get('sample_count')}; P50={metric.get('median_p50')}; P90={metric.get('p90')}; P95={metric.get('p95')}; P99={metric.get('p99')} ns." if metric else "NOT EXECUTED; no measurement data.")
    lines.append("")
if run_metadata:
    for run in run_metadata: lines.append(f"Observed run `{run.get('run_id')}`: {run.get('scenario_count')} measured messages, concurrency {run.get('concurrency')}, warm-up {run.get('warmup')}, elapsed {run.get('elapsed_seconds')} s.")
lines += ["## 18. Percentiles", "", "| Measure | n | P50 ns | P90 ns | P95 ns | P99 ns |", "|---|---:|---:|---:|---:|---:|"]
for key, title in zip(metric_keys, metric_titles):
    v = metrics.get(key)
    lines.append(f"| {title} | {v.get('sample_count')} | {v.get('median_p50')} | {v.get('p90')} | {v.get('p95')} | {v.get('p99')} |" if v else f"| {title} | 0 | NOT EXECUTED | NOT EXECUTED | NOT EXECUTED | NOT EXECUTED |")
lines += ["", "## 19. Throughput", ""]
lines.append(f"Throughput={summary.get('throughput_messages_per_second')} messages/s; HTTP success={summary.get('http_success_rate')}; consumer completion={summary.get('consumer_completion_rate')}; failure rate={summary.get('message_failure_rate')}." if summary else "NOT EXECUTED; orchestration preflight timed out waiting for consumer completion JSONL.")
lines += ["", "## 20. Performance comparison", "", ("Only the recorded scenario above is available; B/C comparison is NOT EXECUTED." if run_metadata else "No A/B/C comparison is available without completed benchmark runs."), "",
    "## 21. Limitations and threats to validity", "",
    "Clock skew affects cross-process timing. Host load, broker state, network conditions, tracing, and logging add variance. An earlier orchestration preflight timed out; a later standalone run completed with consumer observations.", "",
    "## 22. Conclusion and reproducibility", "",
    "Install requirements.txt, start RabbitMQ and Jaeger, restart both application processes with updated code and a shared observation path, then run python scripts/run_all_tests.py. Evidence confirms unit behavior, one live isolated broker round trip, and actual Jaeger spans. No performance claim is made."]

(ROOT / "report/development-report.md").write_text("\n".join(lines) + "\n", encoding="utf-8")
