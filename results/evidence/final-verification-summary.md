# Final verification evidence summary

Execution date: 2026-12-07 (UTC; see individual artifacts for exact timestamps where recorded).

## Outcomes

| Area | Status | Evidence and result |
|---|---|---|
| Publication timing correction | PASS | `order_service.py::publish_order` timestamps immediately before `basic_publish`; the controlled restarted consumer loaded the updated code. The replacement benchmark collected valid timestamp metadata for 100 messages. |
| Full automated suite | PASS | `full-test-suite-final.txt`: 16 passed, no failed/skipped tests, 2 Pika `BlockingConnection` deprecation warnings. The two live tests used RabbitMQ; other tests are unit/in-memory tests. |
| Live Jaeger trace shape | PASS for sampled traces | `trace-verification-final.json`: Jaeger API available, 20 returned traces; all 20 had SERVER, PRODUCER, CONSUMER spans, expected service names and kinds, both parent links, and a matching consumer completion JSONL trace ID. This is a sampled query, not proof about every trace. |
| Consumer stdout JSON-to-Jaeger correlation | PASS | `stdout-log-correlation-final.json` records an actual stdout JSON line: order `trace-log-66b1e14f1a6d4011af9185fab292770d`, trace ID `c23028d256afb6f440af7af2d50ffd16`, consumer span ID `9aa88a613de4d70c`; both IDs exactly match the Jaeger consumer span. |
| Replacement A@1 benchmark | PASS | `latency-replacement-a1.json/.txt` and raw files: 100 measured messages at concurrency 1, five warm-ups excluded, 100 HTTP 202s, 100 matching consumer completions; run ID `0b3f3baf5d3145e5b9a0495ce38ae862`. B and C were not run. |
| Prior A@1 measurement data | PARTIAL | Existing raw runs remain untouched. Each has 100 measured rows, HTTP 202, consumer completion, correct run ID, and five warm-ups excluded. Old publication time predates connection/topology setup; their queueing and end-to-end measurements are invalid as publication-based timing. HTTP and local consumer duration remain descriptive. |
| Live retry and DLQ lifecycle | PASS | Latest isolated run in `retry-dlq-verification.json`, summarized in `retry-dlq-verification-final.txt`: order/run ID `02c8480f69e7453c9a146f3fffdaa251`; attempts had retry header 0 then 1; retry queue observed; message reached isolated DLQ; isolated queues empty after read/ack. |
| Assignment PDF inspection | NOT VERIFIED | No assignment PDF was found in the project or the inspected nearby project paths. The other PDFs found nearby were unrelated. |

## Important interpretation

The corrected publisher header is set at publish-call initiation after connection, topology declaration, serialization, and trace injection. This is compatible with consumer UTC epoch timestamps only under clock synchronization. Consumer processing duration uses a monotonic local clock and is not derived from cross-process epoch subtraction. The timestamp does not mark broker confirmation/persistence.

Replacement A@1 (n=100) P95/P99 values are in `latency-replacement-a1.json`: HTTP 121,560,100/136,767,200 ns; queueing 2,892,100/3,688,300 ns; consumer processing 257,200/350,500 ns; end-to-end 3,066,200/3,907,100 ns. Throughput was 10.1705 messages/s over a runner window that includes completion polling. Old pooled n=200 HTTP P95/P99 were 100,813,400/107,193,200 ns; consumer processing duration P95/P99 were 97,900/128,100 ns. Queueing and end-to-end values from those older runs must not be interpreted as publication-based.

The current live Jaeger query sampled 20 traces with no error spans. A separate older saved Jaeger sample contains error traces, including trace `70d6a49627c0b1127e9b5d20428d8a96` with two failed consumer attempts having ERROR status and exception events. These are distinct samples, explaining the report's apparently conflicting statements; the error instrumentation is present in `notification_service.py` and tested in memory.

`notification_service.process_order` validates an order and supports a simulated failure; it does not perform actual notification delivery.

## Files

- `full-test-suite-final.txt`
- `trace-verification-final.json`
- `trace-verification-final-console.txt`
- `stdout-log-correlation-final.json`
- `stdout-log-correlation-final.txt`
- `stdout-log-correlation-verified.json`
- `stdout-log-correlation-verified.txt`
- `consumer-stdout-final.jsonl`
- `consumer-observations-final.jsonl`
- `latency-replacement-a1.json`
- `latency-replacement-a1.txt`
- `retry-dlq-verification.json` (refreshed by the latest passing live test)
- `retry-dlq-verification-final.txt`
- `results/replacement-a1/<run-id>-raw.csv` and run metadata
- `results/replacement-a1/analysis/` (JSON, CSV, PNG chart, Markdown analysis)
- `proposed-documentation-updates.md`

Existing raw benchmark files were not modified. `report/development-report.md` was updated after explicit user authorization; `README.md` remains unchanged.
