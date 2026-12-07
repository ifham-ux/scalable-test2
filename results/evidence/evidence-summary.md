# Assignment verification evidence

Checked: 2026-12-07. Application source and existing README/report were inspected. Neither README.md nor report/development-report.md was modified.

## Status

| Requirement | Status | Result |
|---|---|---|
| Consumer completion JSONL trace ID vs Jaeger | PARTIAL | Exact IDs matched; exact stdout JsonFormatter line was not retrievable from the already-running consumer process. |
| SERVER/PRODUCER/CONSUMER spans and parent links | PASS | Verified for the correlation order in Jaeger. |
| Existing 100-message tail data integrity | PASS | Two separate 100-message, concurrency-1 runs; 200 measured rows pooled; warm-up rows excluded. |
| Queueing/end-to-end measurement semantics | NOT VERIFIED | Arithmetic is exact, but the publication timestamp is taken before RabbitMQ connection/topology setup. These values include pre-publish time. |
| Consumer processing P95/P99 | PASS WITH LIMITATION | Local monotonic duration validated; the consumer's process_order is a validation stub, not real delivery work. |
| Live retry -> delayed retry -> DLQ lifecycle | PASS | Dedicated unique auto-delete queues; two intentional failures; same message reached DLQ after one retry. |
| Live test suite | PASS | 15 passed, 2 deprecation warnings. |

## Trace correlation observation

- HTTP order ID: `trace-log-e483bab35f904ea1aa9ef94cbca52d15` (HTTP 202).
- Consumer completion JSONL trace ID: `8b68436bf9e693d22a49f10d81b919d5`.
- Jaeger trace ID: `8b68436bf9e693d22a49f10d81b919d5` (exact match).
- Consumer span ID: `884577f7090bc219`.
- Jaeger contains `POST /orders` (SERVER), `publish_order_created` (PRODUCER), and `process_notification` (CONSUMER); producer is child of server and consumer is child of producer.
- The consumer completion JSONL record was retrieved. Its separate stdout JsonFormatter line was not captured, so the strict stdout-log requirement remains partial.

## Latency data

The two raw runs are A@1, each with 100 measured messages and 5 warm-ups. The CSVs contain only measured IDs. Both runs have 100 HTTP 202 responses and 100 consumer completions. Percentiles are nearest rank: sorted index `ceil(p*n)-1`.

| Measure (pooled n=200) | P95 | P99 | Interpretation |
|---|---:|---:|---|
| HTTP request latency | 100.8134 ms | 107.1932 ms | Valid client-observed POST latency. |
| Queueing delay | 23.6644 ms | 28.6163 ms | Observed formula is exact, but timestamp precedes publish connection/topology setup; not pure broker queue wait. |
| Consumer processing duration | 0.0979 ms | 0.1281 ms | Local `perf_counter_ns`; process_order is currently a no-op validation stub. |
| End-to-end asynchronous latency | 23.7492 ms | 28.8284 ms | Observed formula is exact, but starts before actual publish; not publication-to-completion latency. |

Run IDs: `4a6f174ec8554dff8b1e4d65f6fbd42f` (7.9284 s) and `f4fff1ecbc71482ba02230ac9f83b4f5` (7.6934 s). Per-run HTTP rates were 12.6128 and 12.9981 messages/s; aggregate over summed run windows was 12.8026 messages/s. Cross-process measurements assume synchronized clocks. The maximum wall-vs-monotonic consumer-duration residual was 700 ns and 800 ns in the two runs.

No replacement benchmark was run. Correcting the publication timestamp and rerunning A@1 requires explicit authorization. Scenarios B and C were not run.

## Retry/DLQ observation

Order ID `retry-dlq-f04e0e6e2828400282b1fb78db743183` failed twice: attempt 1 had retry header 0; attempt 2 had retry header 1. The isolated retry queue was observed with one message, then the isolated DLQ with one message. RabbitMQ `x-death` recorded `expired` from the retry queue and `rejected` from the main test queue. After acknowledging the evidence message and closing the connection, all three exclusive test queues were empty and the Management API showed no remaining `it.*` test queues. No normal application queue was consumed, purged, or deleted by this test.

## Evidence files

- `trace-log-correlation.json` and `.txt`
- `latency-verification.json` and `.txt`
- `retry-dlq-verification.json` and `.txt`
- `full-test-suite.txt`
- Raw sources: `../4a6f174ec8554dff8b1e4d65f6fbd42f-raw.csv`, `../f4fff1ecbc71482ba02230ac9f83b4f5-raw.csv`, their metadata files, and `../consumer-observations.jsonl`

The retry test uses `tests/test_live_retry_dlq.py`. Latency verification is implemented in `scripts/verify_latency_results.py`; live correlation capture is in `scripts/verify_trace_log_correlation.py`.
