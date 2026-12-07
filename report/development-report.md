# Development and Experimental Evaluation Report

## 1. Project overview

The project demonstrates distributed tracing for an asynchronous order notification pipeline. A Flask order producer publishes a message through RabbitMQ; a separate Python consumer processes it. OpenTelemetry propagates W3C Trace Context through AMQP headers, and Jaeger stores and displays traces.

## 2. System architecture

Client -> Flask Order Service -> RabbitMQ -> Notification Service. The order service creates HTTP SERVER and messaging PRODUCER spans. The consumer extracts the propagated context and creates a CONSUMER span. Both services export spans to Jaeger using OTLP.

## 3. Technology stack

Python 3.14.7, Flask, Pika 1.5.1, RabbitMQ 3.13 management image, OpenTelemetry SDK and OTLP exporter, Jaeger 1.62.0, Docker Compose, pytest, and pytest-cov.

## 4. Development environment

Verification ran on Windows 11 build 26200. Hardware details were not collected. RabbitMQ Management API and Jaeger Query API were reachable during verification. The original assignment PDF was not present in the repository or inspected nearby paths, so this report is mapped to the requirements supplied in the project task.

## 5. Implementation details

The producer serializes the order, opens RabbitMQ, declares topology, injects W3C Trace Context, then sets the AMQP header `x-app-published-at-epoch-ns` immediately before invoking `basic_publish`. This timestamp denotes application publish-call initiation; it is not a broker confirmation or durable-persistence timestamp. The consumer reads the header and records consumer start and completion as UTC epoch nanoseconds. Consumer processing duration uses a local `time.perf_counter_ns()` delta. Completion observations include run ID and trace ID. A body-metadata fallback remains for older messages.

Queueing delay is `consumer_start_epoch_ns - published_at_epoch_ns`. End-to-end asynchronous latency is `consumer_completion_epoch_ns - published_at_epoch_ns`. These cross-process differences assume sufficiently synchronized producer and consumer UTC clocks. Consumer processing duration uses one process's monotonic clock and does not subtract monotonic timestamps across processes. The measured consumer duration covers message decoding/validation and `process_order`; it excludes completion logging, observation-file writing, and broker acknowledgement.

## 6. Distributed tracing verification

The Jaeger Query API was available and returned 20 traces in the final sampled query. All 20 contained the expected `POST /orders` SERVER span, `publish_order_created` PRODUCER span, and `process_notification` CONSUMER span, with expected service names and span kinds. Both parent links were correct (PRODUCER child of SERVER; CONSUMER child of PRODUCER), and all 20 trace IDs matched consumer completion JSONL records. The full result is `results/evidence/trace-verification-final.json`.

The final sampled query contained zero error spans and zero exception events. A separate saved retry/error trace, `70d6a49627c0b1127e9b5d20428d8a96` in `results/jaeger-check-output.txt`, contains two failed `process_notification` attempts with ERROR status and exception events. These observations are from different trace samples. The error instrumentation is also covered by `tests/test_otel_in_memory.py::test_error_span_has_exception_event_and_error_status`.

## 7. Testing methodology

Mocked unit and in-memory tests are kept distinct from live infrastructure evidence. Live RabbitMQ checks included a publish/consume acknowledgement round trip using a temporary exclusive queue and a retry/DLQ lifecycle using unique isolated test queues.

### Latest full test run

Command: set `$env:RUN_LIVE_INTEGRATION='1'` in PowerShell, then run `.venv\Scripts\python.exe -m pytest -v`.

```text
16 passed, 0 failed, 0 skipped, 2 warnings in 2.72s
```

Two live RabbitMQ tests passed; the remaining 14 tests were unit or in-memory tests. The two warnings are Pika `BlockingConnection` deprecations from `tests/test_live_integration.py` and `tests/test_live_retry_dlq.py`. Coverage was not generated in this run. Exact output is saved in `results/evidence/full-test-suite-final.txt`.

The earlier report's 12-passed/1-skipped result and a previously recorded 15-passed result belong to earlier suite versions/runs. They are historical results and are not combined with the latest 16-test run.

## 8. Experimental design

The research objective was to verify trace propagation across asynchronous RabbitMQ messaging and measure HTTP latency, publication-to-consumer queueing delay, consumer execution duration, end-to-end asynchronous latency, completion rate, and throughput. Independent variables are message count and client concurrency. Dependent variables are the four latency measures and delivery/completion outcomes.

Percentiles use nearest rank: `sorted[ceil(p*n)-1]`. Standard deviation is sample standard deviation. P95 is the value at or below which 95% of observations fall; P99 is the corresponding 99% tail threshold. Queueing delay measures time from application publish-call initiation to consumer start. Consumer processing duration measures local work after delivery; these are distinct intervals.

## 9. Workload configurations

Scenario A is 100 messages at concurrency 1; B is 500 at 5; C is 1,000 at 10. Five warm-up requests are excluded from measured CSV results. The replacement A@1 run ID was `0b3f3baf5d3145e5b9a0495ce38ae862`: 100 measured rows, 100 unique orders, 100 successful HTTP responses, and 100 matching consumer completions were verified. The runner window was 9.8323179 seconds.

Scenarios B and C were NOT EXECUTED. Earlier A@1 runs `4a6f174ec8554dff8b1e4d65f6fbd42f` and `f4fff1ecbc71482ba02230ac9f83b4f5` remain separate historical runs. Their queueing and end-to-end values are unsuitable for publication-based interpretation because their timestamp preceded RabbitMQ connection and topology setup.

## 10. Functional testing results

Automated tests passed for HTTP validation, mocked publishing, W3C injection/extraction, consumer acknowledgement, retry decisions, terminal nack, span parentage, and error events. The live RabbitMQ round trip and isolated retry/DLQ integration test both passed. A real order sent to the controlled HTTP producer returned 202 and completed in the live consumer.

## 11. Trace verification results

The final live Jaeger sample passed span-name, service-name, span-kind, and parent-relationship checks for 20/20 sampled traces. A separate saved error trace contains two failed consumer attempts with ERROR status and exception events, as described in Section 6.

## 12. Structured log correlation

For order `trace-log-66b1e14f1a6d4011af9185fab292770d`, the actual consumer stdout JSON line contained trace ID `c23028d256afb6f440af7af2d50ffd16` and span ID `9aa88a613de4d70c`. Jaeger returned the same trace ID and CONSUMER span ID. The trace contained SERVER span `59301e9ed1bcb1c0`, PRODUCER span `1d8f215dcd5523e7` parented to SERVER, and CONSUMER span parented to PRODUCER. Raw stdout and comparison are saved in `results/evidence/consumer-stdout-final.jsonl` and `results/evidence/stdout-log-correlation-final.json`. Separately, completion JSONL trace IDs matched Jaeger for 20/20 traces in the sampled query.

## 13. Error handling and DLQ

Mock retry/nack tests passed. The isolated live lifecycle used order ID `retry-dlq-02c8480f69e7453c9a146f3fffdaa251`: first attempt had retry header 0, the retry queue became nonempty, the second attempt had retry header 1, and the message reached the isolated DLQ with retry header 1 and broker `x-death` history. All isolated test queues were empty after acknowledgement. The test did not purge or consume shared project queues.

The shared DLQ had one pre-existing ready message before and after the experiments; it was not touched. The final Management API snapshot showed main queue ready/unacknowledged counts 0/0 with one consumer, retry queue 0/0, and DLQ 1/0. The pre-run snapshot used for restart safety was taken before the consumer restart, not as an atomic three-queue snapshot immediately before the benchmark request.

### Statistical method

Percentiles use nearest rank, `sorted[ceil(p*n)-1]`. P95 and P99 describe the 95th and 99th percentile latency thresholds. Missing consumer records are not assigned zero; incomplete records are counted separately.

## 14. HTTP latency

Replacement A@1, n=100: P50=94.63765 ms; P90=113.3304 ms; P95=121.5601 ms; P99=136.7672 ms. HTTP latency is measured around the full POST request and includes producer-side RabbitMQ connection and topology work.

## 15. Queueing delay

Replacement A@1, n=100: P50=1.8537 ms; P90=2.6941 ms; P95=2.8921 ms; P99=3.6883 ms. This is consumer start epoch minus corrected application publish-call initiation epoch. It includes broker transit/scheduling and waiting until the consumer callback starts; it assumes synchronized UTC clocks.

## 16. Consumer processing duration

Replacement A@1, n=100: P50=0.1544 ms; P90=0.2287 ms; P95=0.2572 ms; P99=0.3505 ms. This is measured with `time.perf_counter_ns()` within the consumer process. It covers message decoding/validation and `process_order`; the current `process_order` is a validation stub, not real notification delivery.

## 17. End-to-end asynchronous latency

Replacement A@1, n=100: P50=2.0057 ms; P90=2.8599 ms; P95=3.0662 ms; P99=3.9071 ms. This is consumer completion epoch minus application publish-call initiation epoch. It excludes connection/topology setup and is not broker-confirmation latency. The epoch difference assumes synchronized clocks.

## 18. Percentiles

| Measure | n | P50 ms | P90 ms | P95 ms | P99 ms |
|---|---:|---:|---:|---:|---:|
| HTTP latency | 100 | 94.63765 | 113.3304 | 121.5601 | 136.7672 |
| Queueing delay | 100 | 1.8537 | 2.6941 | 2.8921 | 3.6883 |
| Consumer processing duration | 100 | 0.1544 | 0.2287 | 0.2572 | 0.3505 |
| End-to-end asynchronous latency | 100 | 2.0057 | 2.8599 | 3.0662 | 3.9071 |

The raw observations are in `results/replacement-a1/0b3f3baf5d3145e5b9a0495ce38ae862-raw.csv`; run metadata is in the matching `-metadata.json`. The summary, metric CSV, latency chart, and generated analysis are in `results/replacement-a1/analysis/`. Verification checks and timing limitations are recorded in `results/evidence/latency-replacement-a1.json` and `.txt`.

For context only, the two older runs contain 200 observations. Their HTTP latency P95/P99 (100.8134/107.1932 ms) and consumer processing P95/P99 (0.0979/0.1281 ms) are descriptive. Their queueing and end-to-end measurements are invalid for publication-based interpretation because the original timestamp preceded connection/topology setup; those values are not included in the table above.

## 19. Throughput

Replacement A@1 throughput was 10.170541780385523 messages/s: 100 measured submissions divided by a 9.8323179-second runner window, including consumer completion polling. HTTP success was 100%; consumer completion was 100%; explicit message failure was 0%; incomplete count was 0. This rate is specific to this run and timing definition.

## 20. Performance comparison

Only one corrected A@1 replacement run was measured. Scenarios B and C are NOT EXECUTED, so there is no workload comparison and no evidence to claim the system is faster or more efficient under another configuration.

## 21. Limitations and threats to validity

Cross-process queueing and end-to-end values depend on UTC clock synchronization. The publication marker records the start of the `basic_publish` call, not RabbitMQ acceptance or persistence. Only one corrected A@1 run was collected; B/C comparison was not performed. Hardware details were not collected. Host load, broker state, network conditions, tracing, and logging add variance. The consumer business operation remains a validation stub. The final queue snapshot had one ready message in the shared DLQ; it was present before testing and was not touched. The original assignment PDF was unavailable for direct inspection.

## 22. Conclusion and reproducibility

With RabbitMQ, Jaeger, the corrected consumer writing to the specified observations file, and the corrected order service listening on port 5001, the A@1 run can be reproduced with:

```powershell
.venv\Scripts\python.exe -m benchmark.run_benchmark --url http://127.0.0.1:5001/orders --scenario A --count 100 --concurrency 1 --warmup 5 --timeout 30 --observations results/evidence/consumer-observations-final.jsonl --output-dir results/replacement-a1
.venv\Scripts\python.exe -m benchmark.analyze_results results/replacement-a1/0b3f3baf5d3145e5b9a0495ce38ae862-raw.csv --output-dir results/replacement-a1/analysis
```

The latest test suite used `RUN_LIVE_INTEGRATION=1` with `.venv\Scripts\python.exe -m pytest -v`. Evidence confirms automated functional behavior, live isolated RabbitMQ round-trip and retry/DLQ behavior, actual stdout/Jaeger correlation, and sampled live Jaeger traces. Only corrected A@1 performance results are reported; no comparative performance claim is made. `README.md` was not changed as part of this report update.
