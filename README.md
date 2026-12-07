# End-to-end distributed tracing: RabbitMQ pipeline

A Flask order API publishes order events to RabbitMQ. A separate Python consumer processes them. OpenTelemetry propagates W3C Trace Context through AMQP headers, and both services export spans over OTLP gRPC to Jaeger.

## Architecture

```text
HTTP client -> order-service (SERVER -> PRODUCER) -> RabbitMQ -> notification-service (CONSUMER)
                                        |                                  |
                                        +------- OTLP gRPC -> Jaeger <------+ 
```

All services run locally except RabbitMQ and Jaeger, which run in Docker. Therefore apps use `localhost:5672` and `localhost:4317`; do not use Docker service names from the host. The publisher injects `traceparent` (and `tracestate` when present). The consumer extracts it and starts a remote-parented CONSUMER span.

## Requirements and setup

- Python 3.10 or newer
- Docker Engine/Desktop with Compose

From this directory:

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
docker compose up -d
```

Wait until `docker compose ps` reports both containers healthy. RabbitMQ data is kept in the named `rabbitmq_data` volume. The example credentials (`tracing` / `tracing-local`) are for local coursework only; change them before exposing the stack.

## Project structure

```text
docker-compose.yml
requirements.txt
tracing_common.py
order_service.py
notification_service.py
tests/
report/development-report.md
```

`tracing_common.py` centralizes resources/export, JSON logging, connection settings, and durable queue declarations. Queue topology is declared by either service at startup/use.

## Start applications

Open two terminals with the virtual environment active:

```powershell
python notification_service.py
```

```powershell
python order_service.py
```

Optional host overrides: `RABBITMQ_HOST`, `RABBITMQ_PORT`, `RABBITMQ_USER`, `RABBITMQ_PASSWORD`, `OTEL_EXPORTER_OTLP_ENDPOINT` (default `http://localhost:4317`), `FLASK_HOST`, `FLASK_PORT`, and `LOG_LEVEL`.

## Send orders

PowerShell:

```powershell
Invoke-RestMethod -Method Post -Uri http://127.0.0.1:5000/orders -ContentType 'application/json' -Body '{"order_id":"order-1001","customer":"Ada","item":"book"}'
```

Or curl:

```sh
curl -i -X POST http://127.0.0.1:5000/orders -H 'Content-Type: application/json' -d '{"order_id":"order-1001","customer":"Ada","item":"book"}'
```

Successful publishing returns HTTP 202 with the order ID. Invalid JSON objects return 400; broker failures return 503 and are recorded on the server span. To demonstrate consumer failure and DLQ behavior, submit `{"order_id":"bad-1","simulate_failure":true}`. It is attempted once immediately, retried once after five seconds, then dead-lettered.

## Dashboards and queues

- Jaeger: <http://localhost:16686>. Select `order-service` or `notification-service`; a successful trace should contain `POST /orders`, `publish_order_created`, and `process_notification` sharing a trace ID. The consumer span's parent is the producer span.
- RabbitMQ management: <http://localhost:15672>, user `tracing`, password `tracing-local`. Inspect `order_notifications`, `order_notifications.retry.5s`, and `order_notifications.dlq`.
- OTLP gRPC receiver: `localhost:4317`.

Queue policy: consumer failures are republished to a durable 5-second TTL retry queue with `x-app-retry-count=1`, then acknowledged from the original queue. The retry queue dead-letters back to the main exchange. A subsequent failure is negatively acknowledged with `requeue=False`; the main queue dead-letters it to `order_notifications.dlq`. This is a single retry, not an unbounded loop. The application header is used to bound retries; RabbitMQ's `x-death` metadata also provides broker-level history.

## Tests

```powershell
python -m pytest -q
```

The tests mock broker connections for deterministic API, publisher, propagation, consumer success/failure, logging, and retry/DLQ-routing decisions. They do not require Docker. The final DLQ placement itself is a broker integration behavior; validate it against a running stack by submitting the failure example and checking the DLQ queue count in the management UI.

## Benchmark and verification tools

The local test suite also verifies span relationships with the OpenTelemetry in-memory exporter. Install optional analysis and coverage dependencies with `python -m pip install -r requirements.txt`.

Start the services as above, then run `python scripts/run_all_tests.py --mode functional` for tests or `python scripts/run_all_tests.py --mode benchmark` for scenarios A/B/C (100@1, 500@5, 1000@10). The notification process must have `CONSUMER_OBSERVATIONS_FILE=results/consumer-observations.jsonl` set for completion measurements; relative paths resolve from its working directory. Benchmark runs write unique raw CSV and metadata files under `results/`. Run `python -m benchmark.analyze_results` to analyze all `results/*-raw.csv` files, or pass CSV paths to select runs. With no raw CSVs it writes explicit empty summaries and a blank chart labeled as having no measurements. `python scripts/verify_rabbitmq.py` and `python scripts/verify_jaeger.py` save read-only evidence snapshots. No tooling clears queues.

Publication-to-consumer delays use UTC epoch nanoseconds and assume synchronized clocks. Consumer execution duration uses `time.perf_counter_ns()`. Missing completion observations remain missing rather than being interpreted as zero.

## Troubleshooting

- **Connection refused to RabbitMQ:** run `docker compose ps` and `docker compose logs rabbitmq`; check host port 5672 and credentials.
- **No Jaeger traces:** ensure Jaeger is healthy and OTLP gRPC port 4317 is free and mapped. For host-run apps use `localhost`, not `jaeger`.
- **Message remains queued:** confirm the consumer is running and check its JSON logs; malformed payloads also follow retry/DLQ policy.
- **DLQ absent:** topology is declared when the API publishes or consumer starts. Start either application and refresh the Queues page.
- **Port conflicts:** change the left side of Compose port mappings and corresponding app environment variables.

Stop containers with `docker compose down`. This retains RabbitMQ data; `docker compose down -v` removes it.
